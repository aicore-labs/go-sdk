package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// echoParams and echoResult stand in for the structs `agentstudio-ext types
// . --lang go` generates for a bridge method.
type echoParams struct {
	Value string `json:"value"`
	Count int    `json:"count"`
}

type echoResult struct {
	Value string `json:"value"`
	Count int    `json:"count"`
}

// typedEcho and typedNoParams back the compile-time assertions below.
func typedEcho(_ context.Context, _ *Context, in echoParams) (echoResult, error) {
	return echoResult{Value: in.Value, Count: in.Count}, nil
}

func typedNoParams(_ context.Context, _ *Context, in NoParams) (NoParams, error) {
	return in, nil
}

// Compile-time assertions: both constructors must satisfy Handler for a struct
// pair and for the NoParams marker, always with a real function.
var (
	_ Handler = NewHandler[echoParams, echoResult](typedEcho)
	_ Handler = NewHandler[NoParams, NoParams](typedNoParams)
	_ Handler = NewHandlerFunc(func(in echoParams) (echoResult, error) {
		return echoResult{Value: in.Value, Count: in.Count}, nil
	})
	_ Handler = NewHandlerFunc(func(in NoParams) (NoParams, error) { return in, nil })
)

func TestNewHandlerEchoesTypedStructWithUTF8(t *testing.T) {
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{"typed.echo": NewHandler[echoParams, echoResult](typedEcho)}
	})

	h.sendJSON(request("typed-1", "typed.echo", map[string]any{"value": "中 — 🚀", "count": 2}))
	h.expectFrame(resultResponse("typed-1", map[string]any{"value": "中 — 🚀", "count": float64(2)}))
}

func TestNewHandlerEmptyParamsDecodeZeroValue(t *testing.T) {
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{"typed.echo": NewHandler[echoParams, echoResult](typedEcho)}
	})

	h.sendFrame(`{"jsonrpc":"2.0","id":"zero-1","method":"typed.echo"}`)
	h.expectFrame(resultResponse("zero-1", map[string]any{"value": "", "count": float64(0)}))

	h.sendFrame(`{"jsonrpc":"2.0","id":"zero-2","method":"typed.echo","params":null}`)
	h.expectFrame(resultResponse("zero-2", map[string]any{"value": "", "count": float64(0)}))
}

func TestNewHandlerNoParamsIgnoresProvidedParams(t *testing.T) {
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{"typed.nop": NewHandler[NoParams, NoParams](typedNoParams)}
	})

	suffixes := []string{
		``,
		`,"params":null`,
		`,"params":{}`,
		`,"params":{"ignored":true}`,
		`,"params":[1,2]`,
		`,"params":"text"`,
		`,"params":123`,
	}
	for index, suffix := range suffixes {
		id := fmt.Sprintf("np-%d", index)
		h.sendFrame(fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"method":"typed.nop"%s}`, id, suffix))
		h.expectFrame(resultResponse(id, map[string]any{}))
	}

	// NoParams skips decoding before any JSON is parsed, so a malformed payload
	// is ignored as well instead of becoming -32602.
	handler := NewHandler[NoParams, NoParams](typedNoParams)
	result, err := handler(nil, json.RawMessage(`{"value":`))
	if err != nil {
		t.Fatalf("NoParams handler rejected malformed params: %v", err)
	}
	if _, ok := result.(NoParams); !ok {
		t.Fatalf("result = %T, want NoParams", result)
	}
}

func TestNewHandlerDecodeRules(t *testing.T) {
	handler := NewHandler[echoParams, echoResult](typedEcho)

	cases := []struct {
		name    string
		params  string
		wantErr bool
	}{
		{"absent params", ``, false},
		{"null params", `null`, false},
		{"whitespace params", " \t\r\n ", false},
		{"object params", `{"value":"a","count":1}`, false},
		{"malformed json", `{"value":`, true},
		{"truncated object", `{"value":"a"`, true},
		{"wrong scalar type", `{"value":1}`, true},
		{"array for object", `[]`, true},
		{"scalar for object", `"text"`, true},
		{"trailing garbage", `{"value":"a"} {}`, true},
		{"count overflow", `{"value":"a","count":1e99}`, true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result, err := handler(nil, json.RawMessage(testCase.params))
			if !testCase.wantErr {
				if err != nil {
					t.Fatalf("handler error = %v, want success", err)
				}
				if _, ok := result.(echoResult); !ok {
					t.Fatalf("result = %T, want echoResult", result)
				}
				return
			}
			if err == nil {
				t.Fatalf("handler accepted params %q", testCase.params)
			}
			rpc, ok := AsRPCError(err)
			if !ok {
				t.Fatalf("error %v is not an *RPCError", err)
			}
			if rpc.Code != CodeInvalidParams {
				t.Fatalf("code = %d, want %d", rpc.Code, CodeInvalidParams)
			}
			if rpc.Message != CanonicalMessage(CodeInvalidParams) {
				t.Fatalf("message = %q, want %q", rpc.Message, CanonicalMessage(CodeInvalidParams))
			}
			data, ok := rpc.Data.(map[string]string)
			if !ok || data["message"] == "" {
				t.Fatalf("error data = %#v, want the decoder message", rpc.Data)
			}
		})
	}
}

func TestNewHandlerErrorSelection(t *testing.T) {
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{
			"typed.fail": NewHandler(func(_ context.Context, _ *Context, in echoParams) (echoResult, error) {
				return echoResult{}, errors.New("typed boom")
			}),
			"typed.timeout": NewHandler(func(_ context.Context, _ *Context, in echoParams) (echoResult, error) {
				return echoResult{}, NewError(CodeTimeout, nil)
			}),
		}
	})

	h.sendJSON(request("fail-1", "typed.fail", map[string]any{"value": "x"}))
	h.expectFrame(errorResponseWithData("fail-1", CodeInternalError, map[string]any{"message": "typed boom"}))

	h.sendJSON(request("timeout-1", "typed.timeout", map[string]any{"value": "x"}))
	h.expectFrame(errorResponse("timeout-1", CodeTimeout))
}

func TestNewHandlerCancelReachesHandlerAndDropsLateResult(t *testing.T) {
	started := make(chan struct{})
	observed := make(chan error, 1)
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{
			"typed.slow": NewHandler(func(ctx context.Context, c *Context, in echoParams) (echoResult, error) {
				if got, ok := ctx.(*Context); !ok || got != c {
					t.Errorf("context argument = %T, want the *Context %p", ctx, c)
				}
				close(started)
				<-ctx.Done()
				observed <- ctx.Err()
				return echoResult{Value: "late"}, nil
			}),
		}
	})

	h.sendJSON(request("slow-1", "typed.slow", map[string]any{"value": "x"}))
	select {
	case <-started:
	case <-time.After(testFrameTimeout):
		t.Fatalf("typed handler never started")
	}
	h.expectSilence(testSilence)

	h.sendJSON(notification("$/cancel", map[string]any{"id": "slow-1"}))
	h.expectFrame(errorResponse("slow-1", CodeCancelled))

	select {
	case err := <-observed:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler context error = %v, want context.Canceled", err)
		}
	case <-time.After(testFrameTimeout):
		t.Fatalf("cancel never reached the typed handler")
	}

	// The handler returned a result after $/cancel; the id is already claimed,
	// so the server must not emit a second frame for it.
	h.expectSilence(testSilence)
}

func TestNewHandlerNilFunctionAnswersInternalError(t *testing.T) {
	cases := []struct {
		name    string
		handler Handler
	}{
		{"NewHandler", NewHandler[echoParams, echoResult](nil)},
		{"NewHandlerFunc", NewHandlerFunc[echoParams, echoResult](nil)},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result, err := testCase.handler(nil, json.RawMessage(`{"value":"x"}`))
			if result != nil {
				t.Fatalf("result = %#v, want nil", result)
			}
			rpc, ok := AsRPCError(err)
			if !ok {
				t.Fatalf("error %v is not an *RPCError", err)
			}
			if rpc.Code != CodeInternalError {
				t.Fatalf("code = %d, want %d", rpc.Code, CodeInternalError)
			}
		})
	}
}

func TestNewHandlerNilResultWritesNull(t *testing.T) {
	h := startTestServer(t, func(options *Options) {
		options.Handlers = map[string]Handler{
			"typed.nil": NewHandler(func(_ context.Context, _ *Context, in NoParams) (*echoResult, error) {
				return nil, nil
			}),
		}
	})

	h.sendJSON(request("nil-1", "typed.nil", nil))
	h.expectFrame(resultResponse("nil-1", nil))
}

func TestNewHandlerFuncDecodesAndPassesErrorsThrough(t *testing.T) {
	handler := NewHandlerFunc(func(in echoParams) (echoResult, error) {
		if in.Value == "" {
			return echoResult{}, errors.New("value is required")
		}
		return echoResult{Value: strings.ToUpper(in.Value), Count: in.Count}, nil
	})

	out, err := handler(nil, json.RawMessage(`{"value":"abc","count":3}`))
	if err != nil {
		t.Fatalf("handler error = %v", err)
	}
	result, ok := out.(echoResult)
	if !ok || result.Value != "ABC" || result.Count != 3 {
		t.Fatalf("result = %#v, want echoResult{Value:ABC Count:3}", out)
	}

	if _, err := handler(nil, json.RawMessage(`{"value":1}`)); err == nil {
		t.Fatalf("handler accepted a mistyped value")
	} else if rpc, ok := AsRPCError(err); !ok || rpc.Code != CodeInvalidParams {
		t.Fatalf("error = %v, want -32602 invalid params", err)
	}

	_, err = handler(nil, json.RawMessage(`{"value":""}`))
	if err == nil || err.Error() != "value is required" {
		t.Fatalf("error = %v, want the handler error unchanged", err)
	}
	if rpc, ok := AsRPCError(err); ok {
		t.Fatalf("handler error must not become an *RPCError, got code %d", rpc.Code)
	}
}
