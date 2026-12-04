package sdk

import (
	"context"
	"errors"
	"fmt"
)

// Canonical JSON-RPC error codes from protocol/methods.json.
//
// Extensions must not use codes in the reserved -32001 … -32005 range for
// business reasons; extension-defined codes live at CodeBusinessErrorFloor and
// below, with a stable reason in error.data.
const (
	CodeParseError         = -32700
	CodeInvalidRequest     = -32600
	CodeMethodNotFound     = -32601
	CodeInvalidParams      = -32602
	CodeInternalError      = -32603
	CodeTimeout            = -32001
	CodeCancelled          = -32002
	CodeProcessUnavailable = -32003
	CodeResourceLimit      = -32004
	CodeUINotOpen          = -32005
	CodeBusinessErrorFloor = -32010
)

var canonicalMessages = map[int]string{
	CodeParseError:         "parse error",
	CodeInvalidRequest:     "invalid request",
	CodeMethodNotFound:     "method not found or unauthorized",
	CodeInvalidParams:      "invalid params",
	CodeInternalError:      "internal error",
	CodeTimeout:            "timeout",
	CodeCancelled:          "cancelled",
	CodeProcessUnavailable: "process unavailable",
	CodeResourceLimit:      "resource limit",
	CodeUINotOpen:          "ui not open",
	CodeBusinessErrorFloor: "business error floor",
}

// CanonicalMessage returns the frozen message text for a protocol code and a
// generic "error <code>" text for extension-defined codes.
func CanonicalMessage(code int) string {
	if message, ok := canonicalMessages[code]; ok {
		return message
	}
	return fmt.Sprintf("error %d", code)
}

// RPCError is a JSON-RPC error object. Handlers return it (directly or wrapped)
// to choose the code, message and data the host sees; any other error becomes
// -32603 internal error.
type RPCError struct {
	Code    int
	Message string
	Data    any
}

// NewError builds an RPCError with the canonical message for code.
func NewError(code int, data any) *RPCError {
	return &RPCError{Code: code, Message: CanonicalMessage(code), Data: data}
}

// NewErrorMessage is NewError with an explicit message. An empty message falls
// back to the canonical text for code.
func NewErrorMessage(code int, message string, data any) *RPCError {
	if message == "" {
		message = CanonicalMessage(code)
	}
	return &RPCError{Code: code, Message: message, Data: data}
}

// Error implements the error interface.
func (e *RPCError) Error() string {
	message := e.Message
	if message == "" {
		message = CanonicalMessage(e.Code)
	}
	if e.Data == nil {
		return fmt.Sprintf("%s (%d)", message, e.Code)
	}
	return fmt.Sprintf("%s (%d): %v", message, e.Code, e.Data)
}

// AsRPCError reports whether err is or wraps an *RPCError.
func AsRPCError(err error) (*RPCError, bool) {
	var rpc *RPCError
	if errors.As(err, &rpc) {
		return rpc, true
	}
	return nil, false
}

// toRPCError maps a handler error onto the wire error object. Context errors
// keep their protocol meaning instead of degrading to internal error.
func toRPCError(err error) *RPCError {
	if err == nil {
		return nil
	}
	if rpc, ok := AsRPCError(err); ok {
		return NewErrorMessage(rpc.Code, rpc.Message, rpc.Data)
	}
	switch {
	case errors.Is(err, context.Canceled):
		return NewError(CodeCancelled, nil)
	case errors.Is(err, context.DeadlineExceeded):
		return NewError(CodeTimeout, nil)
	}
	return NewError(CodeInternalError, map[string]string{"message": err.Error()})
}
