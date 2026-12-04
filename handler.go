package sdk

import (
	"bytes"
	"context"
	"encoding/json"
)

// NoParams is the zero-argument marker for typed handlers. Passing it as In to
// NewHandler or NewHandlerFunc skips decoding entirely, so whatever the host
// sends in params is ignored instead of rejected.
type NoParams struct{}

// NewHandler adapts a strongly typed function to the Handler the server
// dispatches to. It is the typed path for process-side bridge methods.
//
// params is decoded by value into In; there is no pointer trick. Absent, null
// and whitespace-only params decode to the zero value of In. A malformed
// payload or a type mismatch answers -32602 invalid params, with the decoder
// message in error.data.message, and never panics. With In = NoParams decoding
// is skipped and any provided params are ignored.
//
// fn also receives the call's *Context as a plain context.Context, so it can
// select on the same cancellation that $/cancel, $/shutdown and Server.Close
// trigger. Its error is returned unchanged: *RPCError keeps its code, a wrapped
// context.Canceled or context.DeadlineExceeded maps to -32002 or -32001, and
// anything else becomes -32603. Out is returned as-is, so a nil Out is written
// as a null result.
//
// Params and results should be the omitempty-friendly structs produced by
// `agentstudio-ext types <dir> --lang go`, so optional fields stay absent on
// the wire.
func NewHandler[In any, Out any](fn func(ctx context.Context, c *Context, in In) (Out, error)) Handler {
	if fn == nil {
		return failedHandler("sdk: NewHandler needs a non-nil function")
	}
	return func(c *Context, params json.RawMessage) (any, error) {
		in, err := decodeParams[In](params)
		if err != nil {
			return nil, err
		}
		out, err := fn(handlerContext(c), c, in)
		if err != nil {
			return nil, err
		}
		return out, nil
	}
}

// NewHandlerFunc is NewHandler without the context arguments: decoding rules,
// NoParams handling and error mapping are identical.
func NewHandlerFunc[In any, Out any](fn func(in In) (Out, error)) Handler {
	if fn == nil {
		return failedHandler("sdk: NewHandlerFunc needs a non-nil function")
	}
	return NewHandler(func(_ context.Context, _ *Context, in In) (Out, error) {
		return fn(in)
	})
}

// decodeParams unmarshals raw params into In, treating absent, null and
// whitespace-only payloads as "use the zero value".
func decodeParams[In any](params json.RawMessage) (In, error) {
	var in In
	if isNoParams[In]() {
		return in, nil
	}
	trimmed := bytes.TrimSpace(params)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return in, nil
	}
	if err := json.Unmarshal(trimmed, &in); err != nil {
		return in, NewError(CodeInvalidParams, map[string]string{"message": err.Error()})
	}
	return in, nil
}

// isNoParams reports whether In is the NoParams marker type.
func isNoParams[In any]() bool {
	var zero In
	_, ok := any(zero).(NoParams)
	return ok
}

// handlerContext hands fn the call context unchanged because *Context embeds
// context.Context. Only a detached (nil) Context falls back to Background so a
// directly invoked handler never passes a nil context.
func handlerContext(c *Context) context.Context {
	if c == nil {
		return context.Background()
	}
	return c
}

// failedHandler answers every call with an internal error, so a misconfigured
// typed handler reports on the wire instead of panicking at startup.
func failedHandler(reason string) Handler {
	return func(*Context, json.RawMessage) (any, error) {
		return nil, NewError(CodeInternalError, map[string]string{"message": reason})
	}
}
