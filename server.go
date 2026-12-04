package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// DefaultMaxConcurrent bounds handler goroutines when Options.MaxConcurrent is
// left unset. It matches the process link default from methods.json.
const DefaultMaxConcurrent = 4

const (
	shutdownTimeout = 5 * time.Second
	closeTimeout    = 5 * time.Second
)

// ErrProtocolMismatch is returned by Wait when the host announced a protocol
// version this SDK does not implement. The process must exit non-zero.
var ErrProtocolMismatch = errors.New("sdk: unsupported as-ext protocol version")

// ErrServerClosed is returned when a host request is attempted after Close.
var ErrServerClosed = errors.New("sdk: server is closed")

// Handler serves one bridge method. params is the raw request params, and the
// returned value becomes the JSON-RPC result. Returning an *RPCError (directly
// or wrapped) picks the wire error; any other error becomes -32603.
type Handler func(ctx *Context, params json.RawMessage) (any, error)

// ExtensionInfo identifies the active extension package.
type ExtensionInfo struct {
	ID      string `json:"id"`
	Version string `json:"version"`
}

// HostInfo identifies the host that launched the process.
type HostInfo struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
	Locale  string `json:"locale,omitempty"`
}

// HostCapabilities advertises host-side methods the process may call.
type HostCapabilities struct {
	HostRequests []string `json:"hostRequests,omitempty"`
}

// InitializeInfo is the params payload of the initialize notification.
type InitializeInfo struct {
	Protocol     int              `json:"protocol"`
	Extension    ExtensionInfo    `json:"extension"`
	Host         HostInfo         `json:"host"`
	Capabilities HostCapabilities `json:"capabilities,omitempty"`
}

// Options configures Serve. Every field has a production default, so a minimal
// process only sets Handlers.
type Options struct {
	// Handlers maps bridge method names to implementations. Registering a
	// reserved protocol method (initialize or any $/ method) is rejected.
	Handlers map[string]Handler
	// OnInitialize runs once, on the first valid initialize notification.
	OnInitialize func(InitializeInfo)
	// OnShutdown runs after $/shutdown drained or timed out the inflight calls
	// and right before Exit(0).
	OnShutdown func()
	// MaxFrameBytes overrides DefaultMaxFrameBytes (4 MiB).
	MaxFrameBytes int
	// MaxConcurrent overrides DefaultMaxConcurrent (4) handler goroutines.
	MaxConcurrent int
	// Input is the frame stream from the host; os.Stdin by default.
	Input io.Reader
	// Output carries protocol frames only; os.Stdout by default.
	Output io.Writer
	// ErrorOutput receives logs and diagnostics; os.Stderr by default.
	ErrorOutput io.Writer
	// Exit terminates the process; os.Exit by default and injected in tests.
	Exit func(code int)
}

// Server is one running process generation. It reads frames on its own
// goroutine and answers requests concurrently.
type Server struct {
	options Options
	reader  *FrameReader
	writer  *FrameWriter
	logMu   sync.Mutex
	logw    io.Writer

	rootCtx   context.Context
	cancelAll context.CancelFunc
	slots     chan struct{}
	inflight  sync.WaitGroup

	mu           sync.Mutex
	state        serverState
	pending      map[string]*pendingCall
	outbound     map[string]*outboundCall
	nextOutbound int64
	extension    ExtensionInfo
	host         HostInfo
	hostRequests []string
	initialized  bool
	waitErr      error

	env      Env
	done     chan struct{}
	doneOnce sync.Once
	exitOnce sync.Once
}

type serverState int

const (
	stateRunning serverState = iota
	stateClosed
)

// Serve starts the dispatch loop and returns immediately. The caller decides
// what to do with the outcome of Wait.
func Serve(options Options) (*Server, error) {
	if options.Input == nil {
		options.Input = os.Stdin
	}
	if options.Output == nil {
		options.Output = os.Stdout
	}
	if options.ErrorOutput == nil {
		options.ErrorOutput = os.Stderr
	}
	if options.Exit == nil {
		options.Exit = os.Exit
	}
	if options.MaxFrameBytes <= 0 {
		options.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if options.MaxConcurrent <= 0 {
		options.MaxConcurrent = DefaultMaxConcurrent
	}
	if options.Handlers == nil {
		options.Handlers = map[string]Handler{}
	}
	for name := range options.Handlers {
		if name == "" {
			return nil, errors.New("sdk: handler name is empty")
		}
		if isReservedMethod(name) {
			return nil, fmt.Errorf("sdk: handler %q shadows a reserved protocol method", name)
		}
	}

	rootCtx, cancelAll := context.WithCancel(context.Background())
	env := ReadEnv()
	server := &Server{
		options:   options,
		reader:    NewFrameReader(options.Input, options.MaxFrameBytes),
		writer:    NewFrameWriter(options.Output),
		logw:      options.ErrorOutput,
		rootCtx:   rootCtx,
		cancelAll: cancelAll,
		slots:     make(chan struct{}, options.MaxConcurrent),
		pending:   make(map[string]*pendingCall),
		outbound:  make(map[string]*outboundCall),
		extension: ExtensionInfo{ID: env.ID, Version: env.Version},
		env:       env,
		done:      make(chan struct{}),
	}
	go server.run()
	return server, nil
}

// Wait blocks until the input stream ends, the host shut the process down, or
// the stream failed. It returns nil for a clean EOF or a $/shutdown and the
// fatal error (ErrProtocolMismatch, ErrFrameTooLarge, or an I/O error)
// otherwise.
func (s *Server) Wait() error {
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waitErr
}

// Close stops the server: pending handler contexts are cancelled, Input is
// closed when it is an io.Closer, and Close waits up to five seconds for the
// dispatch loop to stop.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.state == stateClosed {
		s.mu.Unlock()
		return nil
	}
	s.state = stateClosed
	s.mu.Unlock()

	s.cancelAll()
	s.cancelOutbound(ErrServerClosed)
	if closer, ok := s.options.Input.(io.Closer); ok {
		_ = closer.Close()
	}
	select {
	case <-s.done:
		return nil
	case <-time.After(closeTimeout):
		return fmt.Errorf("sdk: server did not stop within %s", closeTimeout)
	}
}

// Notify writes a process → host notification. The manifest must whitelist the
// name in process.bridge.events or the host drops it.
func (s *Server) Notify(method string, params any) error {
	if method == "" {
		return errors.New("sdk: notification method is empty")
	}
	payload, err := json.Marshal(notificationEnvelope{
		JSONRPC: jsonrpcVersion,
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return fmt.Errorf("sdk: encode %s notification: %w", method, err)
	}
	if err := s.writer.WriteFrame(payload); err != nil {
		return fmt.Errorf("sdk: write %s notification: %w", method, err)
	}
	return nil
}

// ReportService announces the loopback service the process just bound, using
// the default service.ready method. The host rebuilds the URL from port and
// path and never trusts a process-supplied host.
func (s *Server) ReportService(port int, path string) error {
	params, err := serviceParams(port, path)
	if err != nil {
		return err
	}
	return s.Notify(DefaultServiceReadyMethod, params)
}

func (s *Server) finish(err error) {
	s.doneOnce.Do(func() {
		s.mu.Lock()
		s.waitErr = err
		s.mu.Unlock()
		close(s.done)
	})
}

func (s *Server) exit(code int) {
	s.exitOnce.Do(func() {
		if s.options.Exit != nil {
			s.options.Exit(code)
		}
	})
}

func (s *Server) logf(format string, args ...any) {
	if s.logw == nil {
		return
	}
	s.logMu.Lock()
	defer s.logMu.Unlock()
	fmt.Fprintf(s.logw, format+"\n", args...)
}

func (s *Server) extensionInfo() ExtensionInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.extension
}

func (s *Server) hostInfo() HostInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.host
}

func (s *Server) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state == stateClosed
}

// waitInflight reports whether every handler finished within timeout.
func (s *Server) waitInflight(timeout time.Duration) bool {
	finished := make(chan struct{})
	go func() {
		s.inflight.Wait()
		close(finished)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-finished:
		return true
	case <-timer.C:
		return false
	}
}
