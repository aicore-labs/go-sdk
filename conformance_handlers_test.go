package sdk

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

// canonicalHandlers are the fixed points from conformance/README.md: every SDK
// must expose echo, fail, slow and progress with exactly these semantics.
func canonicalHandlers() map[string]Handler {
	return map[string]Handler{
		"echo":     canonicalEcho,
		"fail":     canonicalFail,
		"slow":     canonicalSlow,
		"progress": canonicalProgress,
	}
}

// canonicalEcho returns params verbatim. It decodes with json.Unmarshal into a
// map, so an array, a scalar or absent params fail with -32602 instead of being
// echoed back.
func canonicalEcho(ctx *Context, params json.RawMessage) (any, error) {
	var object map[string]any
	if err := json.Unmarshal(params, &object); err != nil || object == nil {
		return nil, NewError(CodeInvalidParams, nil)
	}
	return object, nil
}

// canonicalFail never returns a result.
func canonicalFail(ctx *Context, params json.RawMessage) (any, error) {
	return nil, NewError(CodeInternalError, nil)
}

// canonicalSlow waits for $/cancel and reports the cancellation. The server
// already answered -32002 for the id, so this result is dropped.
func canonicalSlow(ctx *Context, params json.RawMessage) (any, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// canonicalProgress emits one $/progress notification before returning. The
// notification and the result are written from the same goroutine, so ordering
// is guaranteed.
func canonicalProgress(ctx *Context, params json.RawMessage) (any, error) {
	if err := ctx.Progress(50, "half way", "work"); err != nil {
		return nil, err
	}
	return map[string]any{"ok": true}, nil
}

func TestCanonicalEchoRejectsNonObjectParams(t *testing.T) {
	h := startTestServer(t, nil)

	cases := []struct {
		name   string
		params string
	}{
		{"array params", `[]`},
		{"scalar params", `"text"`},
		{"null params", `null`},
		{"numeric params", `123`},
	}
	for index, testCase := range cases {
		id := float64(index + 1)
		h.sendFrame(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"echo","params":%s}`, index+1, testCase.params))
		h.expectFrame(errorResponse(id, CodeInvalidParams))
	}

	h.sendFrame(`{"jsonrpc":"2.0","id":99,"method":"echo"}`)
	h.expectFrame(errorResponse(float64(99), CodeInvalidParams))
}

func TestCanonicalEchoReturnsParamsVerbatim(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(request("e1", "echo", map[string]any{"value": "中", "count": 2}))
	h.expectFrame(resultResponse("e1", map[string]any{"value": "中", "count": float64(2)}))
}

func TestCanonicalSlowIsCancelledThroughContext(t *testing.T) {
	started := make(chan struct{})
	cancelled := make(chan error, 1)
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{
			"slow": func(ctx *Context, params json.RawMessage) (any, error) {
				close(started)
				<-ctx.Done()
				cancelled <- ctx.Err()
				return nil, ctx.Err()
			},
		}
	})

	h.sendJSON(request("slow-1", "slow", map[string]any{}))
	select {
	case <-started:
	case <-time.After(testFrameTimeout):
		t.Fatalf("slow handler never started")
	}
	h.expectSilence(testSilence)

	h.sendJSON(notification("$/cancel", map[string]any{"id": "slow-1"}))
	h.expectFrame(errorResponse("slow-1", CodeCancelled))

	select {
	case err := <-cancelled:
		if err == nil {
			t.Fatalf("handler context error is nil after cancel")
		}
	case <-time.After(testFrameTimeout):
		t.Fatalf("handler context was not cancelled")
	}
}

func TestCanonicalFailReturnsInternalError(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(request("f1", "fail", map[string]any{"reason": "boom"}))
	h.expectFrame(errorResponse("f1", CodeInternalError))
}

func TestCanonicalProgressEmitsNotificationBeforeResult(t *testing.T) {
	h := startTestServer(t, nil)
	h.sendJSON(request("p1", "progress", map[string]any{"steps": 1}))
	h.expectFrame(notification("$/progress", map[string]any{
		"id":      "p1",
		"percent": float64(50),
		"message": "half way",
		"stage":   "work",
	}))
	h.expectFrame(resultResponse("p1", map[string]any{"ok": true}))
}

// TestProgressOmitsEmptyDetail checks the optional message/stage fields are
// absent instead of empty strings.
func TestProgressOmitsEmptyDetail(t *testing.T) {
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{
			"bare": func(ctx *Context, params json.RawMessage) (any, error) {
				if err := ctx.Progress(120, "", ""); err != nil {
					return nil, err
				}
				return map[string]any{"done": true}, nil
			},
		}
	})

	h.sendJSON(request(7, "bare", nil))
	frame := notification("$/progress", map[string]any{"id": "7", "percent": float64(100)})
	h.expectFrame(frame)
	h.expectFrame(resultResponse(float64(7), map[string]any{"done": true}))
}

// TestProgressWithoutServerContextIsRejected covers the nil-context branch.
func TestProgressWithoutServerContextIsRejected(t *testing.T) {
	ctx := &Context{ID: "x"}
	if err := ctx.Progress(10, "", ""); err == nil {
		t.Fatalf("Progress on a detached context must fail")
	}
	if err := ctx.ReportService(1234, "/"); err == nil {
		t.Fatalf("ReportService on a detached context must fail")
	}
	var nilContext *Context
	if err := nilContext.Progress(10, "", ""); err == nil {
		t.Fatalf("Progress on a nil context must fail")
	}
}
