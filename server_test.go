package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestServeRejectsReservedHandlerNames(t *testing.T) {
	cases := []string{"initialize", "$/cancel", "$/shutdown", "$/progress", ""}
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Serve(Options{
				Handlers: map[string]Handler{name: canonicalEcho},
				Input:    strings.NewReader(""),
				Output:   io.Discard,
				Exit:     func(int) {},
			})
			if err == nil {
				t.Fatalf("Serve accepted handler %q", name)
			}
		})
	}
}

func TestUnknownMethodReturnsMethodNotFound(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(request("u1", "missing.method", map[string]any{}))
	h.expectFrame(errorResponse("u1", CodeMethodNotFound))
}

func TestUnknownNotificationProducesNoFrame(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(notification("watch.changed", map[string]any{"symbol": "600519"}))
	h.expectSilence(testSilence)
}

func TestMalformedFrameDoesNotKillTheStream(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendFrame(`{"jsonrpc":"2.0","id":6,"method":`)
	h.expectSilence(testSilence)
	if !strings.Contains(h.stderr.String(), "rejected frame") {
		t.Fatalf("stderr = %q, want a rejection note", h.stderr.String())
	}
	h.sendJSON(request("ok", "echo", map[string]any{"value": float64(1)}))
	h.expectFrame(resultResponse("ok", map[string]any{"value": float64(1)}))
}

func TestInvalidRequestWithAnswerableIDIsAnswered(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendFrame(`{"jsonrpc":"1.0","id":9,"method":"echo"}`)
	h.expectFrame(errorResponse(float64(9), CodeInvalidRequest))
}

func TestBooleanIDIsRejectedWithoutAnswer(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendFrame(`{"jsonrpc":"2.0","id":true,"method":"echo"}`)
	h.expectSilence(testSilence)
}

func TestNotificationWithNullIDIsNotAnswered(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendFrame(`{"jsonrpc":"2.0","id":null,"method":"echo","params":{}}`)
	h.expectSilence(testSilence)
}

func TestEmptyLineIsIgnored(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendFrame("")
	h.sendFrame("")
	h.sendJSON(request("e", "echo", map[string]any{}))
	h.expectFrame(resultResponse("e", map[string]any{}))
}

func TestCancelUnknownIDIsANoOp(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(notification("$/cancel", map[string]any{"id": "never-issued"}))
	h.expectSilence(testSilence)
	h.sendJSON(notification("$/cancel", map[string]any{"percent": float64(1)}))
	h.expectSilence(testSilence)
	h.sendJSON(request("after", "echo", map[string]any{"value": "ok"}))
	h.expectFrame(resultResponse("after", map[string]any{"value": "ok"}))
}

func TestCancelDropsLaterResult(t *testing.T) {
	release := make(chan struct{})
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{
			"late": func(ctx *Context, params json.RawMessage) (any, error) {
				<-release
				return map[string]any{"late": true}, nil
			},
		}
	})

	h.sendJSON(request("late-1", "late", nil))
	h.sendJSON(notification("$/cancel", map[string]any{"id": "late-1"}))
	h.expectFrame(errorResponse("late-1", CodeCancelled))
	close(release)
	h.expectSilence(testSilence)
}

func TestSecondInitializeIsIdempotent(t *testing.T) {
	var calls atomic.Int32
	h := startTestServer(t, func(options *Options) {
		options.OnInitialize = func(info InitializeInfo) { calls.Add(1) }
		options.Handlers = map[string]Handler{
			"who": func(ctx *Context, params json.RawMessage) (any, error) {
				return map[string]any{"id": ctx.Extension.ID, "version": ctx.Extension.Version}, nil
			},
		}
	})

	h.sendJSON(notification("initialize", map[string]any{
		"protocol":  float64(1),
		"extension": map[string]any{"id": "com.example.conformance", "version": "0.0.1"},
		"host":      map[string]any{"name": "Agent Studio"},
	}))
	h.sendJSON(notification("initialize", map[string]any{
		"protocol":  float64(1),
		"extension": map[string]any{"id": "com.example.conformance", "version": "0.0.2"},
	}))
	h.expectSilence(testSilence)

	if got := calls.Load(); got != 1 {
		t.Fatalf("OnInitialize calls = %d, want 1", got)
	}
	h.sendJSON(request("who-1", "who", nil))
	h.expectFrame(resultResponse("who-1", map[string]any{"id": "com.example.conformance", "version": "0.0.2"}))
}

func TestProtocolMismatchExitsOne(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(notification("initialize", map[string]any{"protocol": float64(2)}))
	h.expectExit(1, testFrameTimeout)
	h.expectNoMoreFrames(testSilence)
	if !strings.Contains(h.stderr.String(), "unsupported protocol 2") {
		t.Fatalf("stderr = %q, want a protocol mismatch note", h.stderr.String())
	}
	if err := h.server.Wait(); !errors.Is(err, ErrProtocolMismatch) {
		t.Fatalf("Wait err = %v, want ErrProtocolMismatch", err)
	}
}

func TestMalformedInitializeIsIgnored(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendFrame(`{"jsonrpc":"2.0","method":"initialize","params":"not-an-object"}`)
	h.expectSilence(testSilence)
	h.sendJSON(request("e", "echo", map[string]any{"value": "ok"}))
	h.expectFrame(resultResponse("e", map[string]any{"value": "ok"}))
}

func TestShutdownExitsZeroAfterOnShutdown(t *testing.T) {
	var shutdownCalls atomic.Int32
	h := startTestServer(t, func(options *Options) {
		options.OnShutdown = func() { shutdownCalls.Add(1) }
	})

	h.sendJSON(notification("$/shutdown", nil))
	h.expectExit(0, testFrameTimeout)
	h.expectNoMoreFrames(testSilence)
	if got := shutdownCalls.Load(); got != 1 {
		t.Fatalf("OnShutdown calls = %d, want 1", got)
	}
	if err := h.server.Wait(); err != nil {
		t.Fatalf("Wait err = %v, want nil", err)
	}
}

func TestShutdownWaitsForInflightHandler(t *testing.T) {
	release := make(chan struct{})
	finished := make(chan struct{})
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{
			"work": func(ctx *Context, params json.RawMessage) (any, error) {
				defer close(finished)
				<-release
				return map[string]any{"done": true}, nil
			},
		}
	})

	h.sendJSON(request("w1", "work", nil))
	h.sendJSON(notification("$/shutdown", nil))

	// The drain must keep the process alive while a handler is still running.
	select {
	case code := <-h.exits:
		t.Fatalf("exited with %d while a handler was still running", code)
	case <-time.After(testSilence):
	}
	close(release)
	h.expectExit(0, testFrameTimeout)
	select {
	case <-finished:
	default:
		t.Fatalf("process exited before the inflight handler finished")
	}
}

func TestConcurrencyLimitAnswersResourceLimit(t *testing.T) {
	release := make(chan struct{})
	h := startTestServer(t, func(options *Options) {
		options.MaxConcurrent = 1
		options.Handlers = map[string]Handler{
			"hold": func(ctx *Context, params json.RawMessage) (any, error) {
				<-release
				return map[string]any{"held": true}, nil
			},
			"echo": canonicalEcho,
		}
	})

	h.sendJSON(request("a", "hold", nil))
	h.sendJSON(request("b", "echo", map[string]any{"value": "blocked"}))
	h.expectFrame(errorResponse("b", CodeResourceLimit))
	close(release)
	h.expectFrame(resultResponse("a", map[string]any{"held": true}))
}

func TestOversizedFrameStopsServer(t *testing.T) {
	h := startTestServer(t, func(options *Options) {
		options.MaxFrameBytes = 64
	})
	h.sendFrame(`{"jsonrpc":"2.0","id":1,"method":"echo","params":{"value":"` + strings.Repeat("a", 64) + `"}}`)
	err := h.server.Wait()
	rpc, ok := AsRPCError(err)
	if !ok || rpc.Code != CodeResourceLimit {
		t.Fatalf("Wait err = %v, want -32004", err)
	}
}

func TestReadErrorIsReportedByWait(t *testing.T) {
	boom := errors.New("boom")
	server, err := Serve(Options{
		Input:       errReader{err: boom},
		Output:      io.Discard,
		ErrorOutput: io.Discard,
		Exit:        func(int) {},
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if waitErr := server.Wait(); !errors.Is(waitErr, boom) {
		t.Fatalf("Wait err = %v, want boom", waitErr)
	}
}

func TestWaitReturnsNilOnEOF(t *testing.T) {
	inputReader, inputWriter := io.Pipe()
	server, err := Serve(Options{
		Input:       inputReader,
		Output:      io.Discard,
		ErrorOutput: io.Discard,
		Exit:        func(int) {},
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if err := inputWriter.Close(); err != nil {
		t.Fatalf("close input: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Wait() }()
	select {
	case waitErr := <-done:
		if waitErr != nil {
			t.Fatalf("Wait err = %v, want nil", waitErr)
		}
	case <-time.After(testFrameTimeout):
		t.Fatalf("Wait did not return after EOF")
	}
	if err := server.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestCloseStopsServer(t *testing.T) {
	inputReader, inputWriter := io.Pipe()
	defer inputWriter.Close()
	server, err := Serve(Options{
		Input:       inputReader,
		Output:      io.Discard,
		ErrorOutput: io.Discard,
		Exit:        func(int) {},
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if err := server.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := server.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestHandlerErrorsAreMapped(t *testing.T) {
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{
			"boom": func(ctx *Context, params json.RawMessage) (any, error) {
				return nil, errors.New("kaput")
			},
			"cancel": func(ctx *Context, params json.RawMessage) (any, error) {
				return nil, context.Canceled
			},
			"timeout": func(ctx *Context, params json.RawMessage) (any, error) {
				return nil, context.DeadlineExceeded
			},
			"business": func(ctx *Context, params json.RawMessage) (any, error) {
				return nil, NewErrorMessage(-32010, "symbol unknown", map[string]string{"reason": "unknown_symbol"})
			},
			"panic": func(ctx *Context, params json.RawMessage) (any, error) {
				panic("exploded")
			},
		}
	})

	h.sendJSON(request("boom-1", "boom", nil))
	h.expectFrame(errorResponseWithData("boom-1", CodeInternalError, map[string]any{"message": "kaput"}))
	h.sendJSON(request("cancel-1", "cancel", nil))
	h.expectFrame(errorResponse("cancel-1", CodeCancelled))
	h.sendJSON(request("timeout-1", "timeout", nil))
	h.expectFrame(errorResponse("timeout-1", CodeTimeout))
	h.sendJSON(request("business-1", "business", nil))
	h.expectFrame(map[string]any{
		"jsonrpc": "2.0",
		"id":      "business-1",
		"error": map[string]any{
			"code":    float64(-32010),
			"message": "symbol unknown",
			"data":    map[string]any{"reason": "unknown_symbol"},
		},
	})
	h.sendJSON(request("panic-1", "panic", nil))
	h.expectFrame(errorResponseWithData("panic-1", CodeInternalError, map[string]any{"message": "handler panic"}))
	if !strings.Contains(h.stderr.String(), "panicked") {
		t.Fatalf("stderr = %q, want a panic note", h.stderr.String())
	}
}

func TestReportServiceValidation(t *testing.T) {
	h := startTestServer(t, nil)

	invalid := []struct {
		name string
		port int
		path string
	}{
		{"port zero", 0, "/quotes"},
		{"port too large", 65536, "/quotes"},
		{"relative path", 54321, "quotes"},
	}
	for _, testCase := range invalid {
		t.Run(testCase.name, func(t *testing.T) {
			if err := h.server.ReportService(testCase.port, testCase.path); err == nil {
				t.Fatalf("ReportService(%d, %q) accepted invalid input", testCase.port, testCase.path)
			}
		})
	}
	h.expectSilence(testSilence)

	if err := h.server.ReportService(54321, ""); err != nil {
		t.Fatalf("ReportService: %v", err)
	}
	h.expectFrame(notification(DefaultServiceReadyMethod, map[string]any{"port": float64(54321), "path": "/"}))

	if err := h.server.ReportService(54322, "/quotes"); err != nil {
		t.Fatalf("ReportService: %v", err)
	}
	h.expectFrame(notification(DefaultServiceReadyMethod, map[string]any{"port": float64(54322), "path": "/quotes"}))
}

func TestNotifyRejectsEmptyMethod(t *testing.T) {
	h := startTestServer(t, nil)
	if err := h.server.Notify("", map[string]any{}); err == nil {
		t.Fatalf("Notify accepted an empty method")
	}
	h.expectSilence(testSilence)
}

func TestNotifyReportsWriteFailure(t *testing.T) {
	boom := errors.New("closed")
	writer := NewFrameWriter(errWriter{err: boom})
	server := &Server{writer: writer, logw: io.Discard, done: make(chan struct{})}
	if err := server.Notify("service.ready", map[string]any{}); !errors.Is(err, boom) {
		t.Fatalf("Notify err = %v, want boom", err)
	}
}

func TestContextCarriesRequestIdentity(t *testing.T) {
	var captured Context
	var once sync.Once
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{
			"inspect": func(ctx *Context, params json.RawMessage) (any, error) {
				once.Do(func() {
					captured = *ctx
				})
				return map[string]any{"method": ctx.Method}, nil
			},
		}
	})

	h.sendJSON(request("id-42", "inspect", nil))
	h.expectFrame(resultResponse("id-42", map[string]any{"method": "inspect"}))
	if captured.ID != "id-42" || captured.Method != "inspect" {
		t.Fatalf("context = %+v, want id and method", captured)
	}
	if captured.Env.ID != ReadEnv().ID {
		t.Fatalf("context env id = %q, want the process env", captured.Env.ID)
	}
}

func TestContextReportService(t *testing.T) {
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{
			"serve": func(ctx *Context, params json.RawMessage) (any, error) {
				if err := ctx.ReportService(6000, "/feed"); err != nil {
					return nil, err
				}
				return map[string]any{"ok": true}, nil
			},
		}
	})

	h.sendJSON(request("s1", "serve", nil))
	h.expectFrame(notification(DefaultServiceReadyMethod, map[string]any{"port": float64(6000), "path": "/feed"}))
	h.expectFrame(resultResponse("s1", map[string]any{"ok": true}))
}
