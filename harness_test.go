package sdk

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

const (
	testFrameTimeout = 3 * time.Second
	testSilence      = 100 * time.Millisecond
)

// syncBuffer collects server diagnostics from the dispatch goroutine.
type syncBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *syncBuffer) Write(payload []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(payload)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

// testServer drives a Serve instance over real io.Pipe streams so frames cross
// goroutine boundaries exactly like they do on stdio.
type testServer struct {
	t        *testing.T
	server   *Server
	input    *io.PipeWriter
	output   *io.PipeWriter
	frames   chan []byte
	exits    chan int
	stderr   *syncBuffer
	stopped  chan struct{}
	stopOnce sync.Once
	pumpDone chan struct{}
}

// startTestServer boots a server with the canonical handlers and an injected
// Exit so no test ever terminates the test binary.
func startTestServer(t *testing.T, customize func(*Options)) *testServer {
	t.Helper()

	inputReader, inputWriter := io.Pipe()
	outputReader, outputWriter := io.Pipe()
	stderr := &syncBuffer{}
	exits := make(chan int, 2)

	options := Options{
		Handlers:    canonicalHandlers(),
		Input:       inputReader,
		Output:      outputWriter,
		ErrorOutput: stderr,
		Exit:        func(code int) { exits <- code },
	}
	if customize != nil {
		customize(&options)
	}
	server, err := Serve(options)
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}

	harness := &testServer{
		t:        t,
		server:   server,
		input:    inputWriter,
		output:   outputWriter,
		frames:   make(chan []byte),
		exits:    exits,
		stderr:   stderr,
		stopped:  make(chan struct{}),
		pumpDone: make(chan struct{}),
	}
	go harness.pump(outputReader)
	t.Cleanup(harness.stop)
	return harness
}

func (h *testServer) pump(reader io.Reader) {
	defer close(h.pumpDone)
	defer close(h.frames)
	framer := NewFrameReader(reader, DefaultMaxFrameBytes)
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return
		}
		select {
		case h.frames <- frame:
		case <-h.stopped:
			return
		}
	}
}

func (h *testServer) stop() {
	h.stopOnce.Do(func() {
		close(h.stopped)
		_ = h.input.Close()
		_ = h.server.Close()
		_ = h.output.Close()
		select {
		case <-h.pumpDone:
		case <-time.After(testFrameTimeout):
			h.t.Logf("frame pump did not stop in time")
		}
	})
}

func (h *testServer) sendFrame(frame string) {
	h.t.Helper()
	if _, err := io.WriteString(h.input, frame+"\n"); err != nil {
		h.t.Fatalf("write frame %q: %v", frame, err)
	}
}

func (h *testServer) sendJSON(value any) {
	h.t.Helper()
	payload, err := json.Marshal(value)
	if err != nil {
		h.t.Fatalf("marshal frame: %v", err)
	}
	h.sendFrame(string(payload))
}

// next returns the next emitted frame and false when the output stream ended.
func (h *testServer) next(within time.Duration) (map[string]any, bool) {
	h.t.Helper()
	select {
	case frame, ok := <-h.frames:
		if !ok {
			return nil, false
		}
		var decoded map[string]any
		if err := json.Unmarshal(frame, &decoded); err != nil {
			h.t.Fatalf("decode emitted frame %q: %v", frame, err)
		}
		return decoded, true
	case <-time.After(within):
		h.t.Fatalf("timed out after %s waiting for a frame", within)
		return nil, false
	}
}

func (h *testServer) expectFrame(want map[string]any) {
	h.t.Helper()
	got, ok := h.next(testFrameTimeout)
	if !ok {
		h.t.Fatalf("output stream ended, want frame %v", want)
	}
	if !reflect.DeepEqual(got, want) {
		h.t.Fatalf("frame mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func (h *testServer) expectSilence(within time.Duration) {
	h.t.Helper()
	select {
	case frame, ok := <-h.frames:
		if ok {
			h.t.Fatalf("unexpected frame %s", frame)
		}
	case <-time.After(within):
	}
}

func (h *testServer) expectExit(code int, within time.Duration) {
	h.t.Helper()
	select {
	case got := <-h.exits:
		if got != code {
			h.t.Fatalf("exit code = %d, want %d", got, code)
		}
	case <-time.After(within):
		h.t.Fatalf("no exit within %s", within)
	}
}

func (h *testServer) expectNoMoreFrames(within time.Duration) {
	h.t.Helper()
	select {
	case frame, ok := <-h.frames:
		if ok {
			h.t.Fatalf("unexpected frame after exit: %s", frame)
		}
	case <-time.After(within):
	}
}

func readConformanceFile(t *testing.T, name string, target any) {
	t.Helper()
	path := filepath.Join("protocol", "conformance", name)
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if err := json.Unmarshal(payload, target); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
}

func request(id any, method string, params any) map[string]any {
	frame := map[string]any{"jsonrpc": "2.0", "id": id, "method": method}
	if params != nil {
		frame["params"] = params
	}
	return frame
}

func notification(method string, params any) map[string]any {
	frame := map[string]any{"jsonrpc": "2.0", "method": method}
	if params != nil {
		frame["params"] = params
	}
	return frame
}

func resultResponse(id any, result any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "result": result}
}

func errorResponse(id any, code int) map[string]any {
	return map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error":   map[string]any{"code": float64(code), "message": CanonicalMessage(code)},
	}
}

func errorResponseWithData(id any, code int, data any) map[string]any {
	frame := errorResponse(id, code)
	frame["error"].(map[string]any)["data"] = data
	return frame
}
