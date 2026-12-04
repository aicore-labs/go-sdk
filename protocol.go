package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
)

// ProtocolVersion is the as-ext protocol this SDK speaks.
const ProtocolVersion = 1

const jsonrpcVersion = "2.0"

// Protocol method names from methods.json.
const (
	methodInitialize = "initialize"
	methodShutdown   = "$/shutdown"
	methodCancel     = "$/cancel"
	methodProgress   = "$/progress"

	// DefaultServiceReadyMethod is the notification a process uses to publish
	// its loopback service endpoint.
	DefaultServiceReadyMethod = "service.ready"
)

// isReservedMethod reports whether name belongs to the protocol itself and must
// never be exposed through the handler map.
func isReservedMethod(name string) bool {
	return name == methodInitialize || strings.HasPrefix(name, "$/")
}

func (s *Server) run() {
	defer s.cancelAll()
	defer s.finish(nil)

	frames := make(chan []byte)
	readErr := make(chan error, 1)
	go s.readFrames(frames, readErr)

	for {
		select {
		case <-s.rootCtx.Done():
			return
		case err := <-readErr:
			s.stopOnReadError(err)
			return
		case line := <-frames:
			if s.dispatch(line) {
				return
			}
		}
	}
}

func (s *Server) readFrames(frames chan<- []byte, readErr chan<- error) {
	for {
		line, err := s.reader.ReadFrame()
		if err != nil {
			readErr <- err
			return
		}
		select {
		case frames <- line:
		case <-s.rootCtx.Done():
			return
		}
	}
}

// stopOnReadError turns a reader failure into the Wait outcome. A bad frame on
// stdin ends the generation, so the loop always stops.
func (s *Server) stopOnReadError(err error) {
	switch {
	case errors.Is(err, io.EOF):
		return
	case errors.Is(err, ErrFrameTooLarge):
		s.logf("as-ext: %v", err)
		s.finish(NewError(CodeResourceLimit, map[string]string{"message": err.Error()}))
	default:
		s.logf("as-ext: read frame: %v", err)
		s.finish(err)
	}
}

// dispatch handles one frame and reports whether the loop must stop.
func (s *Server) dispatch(line []byte) bool {
	message, rpcErr := decodeMessage(line)
	if rpcErr != nil {
		s.reject(message, rpcErr)
		return false
	}
	switch message.kind {
	case messageRequest:
		s.dispatchRequest(message)
	case messageNotification:
		return s.dispatchNotification(message)
	case messageResponse:
		s.handleResponse(message)
	}
	return false
}

// reject answers a frame that is not valid JSON-RPC when it carries an
// answerable id; otherwise it only logs, because the host cannot correlate an
// answer without an id.
func (s *Server) reject(message *message, rpcErr *RPCError) {
	if message != nil && len(message.id) > 0 {
		s.sendError(message.id, rpcErr)
		return
	}
	s.logf("as-ext: rejected frame: %v", rpcErr)
}

func (s *Server) dispatchNotification(message *message) bool {
	switch message.method {
	case methodInitialize:
		return s.handleInitialize(message.params)
	case methodShutdown:
		s.handleShutdown()
		return true
	case methodCancel:
		s.handleCancel(message.params)
	}
	return false
}

func (s *Server) dispatchRequest(message *message) {
	handler, ok := s.options.Handlers[message.method]
	if !ok {
		s.sendError(message.id, NewError(CodeMethodNotFound, nil))
		return
	}
	if s.isClosed() {
		s.sendError(message.id, NewError(CodeProcessUnavailable, nil))
		return
	}
	select {
	case s.slots <- struct{}{}:
	default:
		s.sendError(message.id, NewError(CodeResourceLimit, nil))
		return
	}

	ctx, cancel := context.WithCancel(s.rootCtx)
	call := &pendingCall{key: message.idKey(), id: message.id, cancel: cancel}
	s.registerPending(call)
	s.inflight.Add(1)
	go s.invoke(handler, message, ctx, cancel, call)
}

func (s *Server) invoke(handler Handler, message *message, ctx context.Context, cancel context.CancelFunc, call *pendingCall) {
	defer s.inflight.Done()
	defer s.releasePending(call)
	defer cancel()
	defer func() {
		<-s.slots
	}()
	defer func() {
		if recovered := recover(); recovered != nil {
			s.logf("as-ext: handler %q panicked: %v", message.method, recovered)
			if call.claim() {
				s.sendError(message.id, NewError(CodeInternalError, map[string]string{"message": "handler panic"}))
			}
		}
	}()

	callCtx := &Context{
		Context:   ctx,
		ID:        message.idText(),
		Method:    message.method,
		Extension: s.extensionInfo(),
		Host:      s.hostInfo(),
		Env:       s.env,
		srv:       s,
	}
	result, err := handler(callCtx, message.params)
	if !call.claim() {
		return
	}
	if err != nil {
		s.sendError(message.id, toRPCError(err))
		return
	}
	s.sendResult(message.id, result)
}

func (s *Server) handleInitialize(params json.RawMessage) bool {
	var info InitializeInfo
	if len(params) > 0 {
		if err := json.Unmarshal(params, &info); err != nil {
			s.logf("as-ext: initialize params: %v", err)
			return false
		}
	}
	if info.Protocol != ProtocolVersion {
		s.logf("as-ext: unsupported protocol %d, this SDK implements as-ext v%d", info.Protocol, ProtocolVersion)
		s.finish(ErrProtocolMismatch)
		s.exit(1)
		return true
	}

	s.mu.Lock()
	first := !s.initialized
	s.initialized = true
	if info.Extension.ID != "" {
		s.extension = info.Extension
	}
	if info.Host.Name != "" || info.Host.Version != "" || info.Host.Locale != "" {
		s.host = info.Host
	}
	s.hostRequests = append([]string(nil), info.Capabilities.HostRequests...)
	s.mu.Unlock()

	if first && s.options.OnInitialize != nil {
		s.options.OnInitialize(info)
	}
	return false
}

// handleCancel cancels the matching handler and answers -32002 immediately.
// Any later result for that id is dropped because the call is already claimed.
func (s *Server) handleCancel(params json.RawMessage) {
	var payload struct {
		ID json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(params, &payload); err != nil {
		return
	}
	call := s.lookupPending(payload.ID)
	if call == nil {
		return
	}
	if call.claim() {
		s.sendError(call.id, NewError(CodeCancelled, nil))
	}
	call.cancel()
}

// handleShutdown stops accepting work, drains inflight handlers for up to five
// seconds, then reports exit code 0.
func (s *Server) handleShutdown() {
	if !s.waitInflight(shutdownTimeout) {
		s.logf("as-ext: shutdown timed out after %s with handlers still running", shutdownTimeout)
	}
	if s.options.OnShutdown != nil {
		s.options.OnShutdown()
	}
	s.exit(0)
}

func (s *Server) registerPending(call *pendingCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending[call.key] = call
}

func (s *Server) releasePending(call *pendingCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, ok := s.pending[call.key]; ok && current == call {
		delete(s.pending, call.key)
	}
}

// lookupPending accepts both the raw id and its stringified form, because the
// host sends $/cancel with the JSON-RPC id stringified.
func (s *Server) lookupPending(id json.RawMessage) *pendingCall {
	text := idText(id)
	if text == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if call, ok := s.pending["s:"+text]; ok {
		return call
	}
	return s.pending["n:"+text]
}

func (s *Server) sendResult(id json.RawMessage, result any) {
	payload, err := json.Marshal(resultEnvelope{JSONRPC: jsonrpcVersion, ID: id, Result: result})
	if err != nil {
		s.sendError(id, NewError(CodeInternalError, map[string]string{"message": err.Error()}))
		return
	}
	s.writeFrame(payload)
}

func (s *Server) sendError(id json.RawMessage, rpcErr *RPCError) {
	failure := errorObject{Code: rpcErr.Code, Message: rpcErr.Message, Data: rpcErr.Data}
	if failure.Message == "" {
		failure.Message = CanonicalMessage(failure.Code)
	}
	payload, err := json.Marshal(errorEnvelope{JSONRPC: jsonrpcVersion, ID: id, Error: failure})
	if err != nil {
		s.logf("as-ext: encode error response: %v", err)
		return
	}
	s.writeFrame(payload)
}

func (s *Server) writeFrame(payload []byte) {
	if err := s.writer.WriteFrame(payload); err != nil {
		s.logf("as-ext: write frame: %v", err)
	}
}

type resultEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result"`
}

type errorEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   errorObject     `json:"error"`
}

type notificationEnvelope struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type errorObject struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type serviceReadyParams struct {
	Port int    `json:"port"`
	Path string `json:"path"`
}

// serviceParams validates a service.ready payload: the port must be bindable
// and the path must be absolute, defaulting to "/".
func serviceParams(port int, path string) (serviceReadyParams, error) {
	if port < 1 || port > 65535 {
		return serviceReadyParams{}, fmt.Errorf("sdk: service port %d is outside 1-65535", port)
	}
	if path == "" {
		path = "/"
	}
	if !strings.HasPrefix(path, "/") {
		return serviceReadyParams{}, fmt.Errorf("sdk: service path %q must start with /", path)
	}
	return serviceReadyParams{Port: port, Path: path}, nil
}

type pendingCall struct {
	key      string
	id       json.RawMessage
	cancel   context.CancelFunc
	answered atomic.Bool
}

// claim makes responses idempotent per request id: the first writer wins and
// every later result, including one produced after $/cancel, is dropped.
func (c *pendingCall) claim() bool {
	return c.answered.CompareAndSwap(false, true)
}
