package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
)

// ErrHostRequestUnsupported is returned when the host did not advertise the
// requested method in initialize.params.capabilities.hostRequests.
var ErrHostRequestUnsupported = errors.New("sdk: host request is not supported by the host")

type outboundCall struct {
	id     json.RawMessage
	result chan outboundResult
}

type outboundResult struct {
	result json.RawMessage
	err    error
}

type requestEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  any             `json:"params,omitempty"`
}

// HostRequests returns the host methods advertised by initialize.
func (s *Server) HostRequests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.hostRequests...)
}

// SupportsHostRequest reports whether the host advertised method.
func (s *Server) SupportsHostRequest(method string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, item := range s.hostRequests {
		if item == method {
			return true
		}
	}
	return false
}

// Request sends a request from the process to the host.
//
// The host must advertise method in initialize.params.capabilities.hostRequests;
// otherwise ErrHostRequestUnsupported is returned without touching the wire.
func (s *Server) Request(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if method == "" {
		return nil, NewError(CodeInvalidRequest, map[string]string{"message": "method is required"})
	}
	if !s.SupportsHostRequest(method) {
		return nil, ErrHostRequestUnsupported
	}
	if s.isClosed() {
		return nil, ErrServerClosed
	}

	sequence := atomic.AddInt64(&s.nextOutbound, 1)
	idText := "sdk-" + strconv.FormatInt(sequence, 10)
	id := json.RawMessage(strconv.Quote(idText))
	call := &outboundCall{id: id, result: make(chan outboundResult, 1)}
	key := "s:" + idText

	s.mu.Lock()
	if s.outbound == nil {
		s.outbound = make(map[string]*outboundCall)
	}
	s.outbound[key] = call
	s.mu.Unlock()

	payload, err := json.Marshal(requestEnvelope{
		JSONRPC: jsonrpcVersion,
		ID:      id,
		Method:  method,
		Params:  params,
	})
	if err != nil {
		s.removeOutbound(key)
		return nil, fmt.Errorf("sdk: encode %s request: %w", method, err)
	}
	if err := s.writer.WriteFrame(payload); err != nil {
		s.removeOutbound(key)
		return nil, fmt.Errorf("sdk: write %s request: %w", method, err)
	}

	select {
	case result := <-call.result:
		return result.result, result.err
	case <-ctx.Done():
		s.cancelOutboundCall(key, idText)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, NewError(CodeTimeout, nil)
		}
		return nil, NewError(CodeCancelled, nil)
	case <-s.done:
		s.removeOutbound(key)
		return nil, ErrServerClosed
	}
}

func (s *Server) handleResponse(message *message) {
	key := message.idKey()
	s.mu.Lock()
	call := s.outbound[key]
	if call != nil {
		delete(s.outbound, key)
	}
	s.mu.Unlock()
	if call == nil {
		s.logf("as-ext: dropping unsolicited response for id %s", message.idText())
		return
	}
	if message.failure != nil {
		call.result <- outboundResult{err: NewErrorMessage(message.failure.Code, message.failure.Message, message.failure.Data)}
		return
	}
	call.result <- outboundResult{result: message.result}
}

func (s *Server) removeOutbound(key string) {
	s.mu.Lock()
	delete(s.outbound, key)
	s.mu.Unlock()
}

func (s *Server) cancelOutboundCall(key, idText string) {
	s.mu.Lock()
	_, exists := s.outbound[key]
	delete(s.outbound, key)
	s.mu.Unlock()
	if !exists {
		return
	}
	_ = s.Notify(methodCancel, map[string]string{"id": idText})
}

func (s *Server) cancelOutbound(err error) {
	s.mu.Lock()
	calls := make([]*outboundCall, 0, len(s.outbound))
	for key := range s.outbound {
		calls = append(calls, s.outbound[key])
		delete(s.outbound, key)
	}
	s.mu.Unlock()
	for _, call := range calls {
		select {
		case call.result <- outboundResult{err: err}:
		default:
		}
	}
}
