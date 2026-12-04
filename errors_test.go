package sdk

import "testing"

func TestReadEnvFromMapsEveryVariable(t *testing.T) {
	values := map[string]string{
		EnvExtensionID:      "com.example.stock",
		EnvExtensionRoot:    `C:\ext\1.2.0`,
		EnvExtensionVersion: "1.2.0",
		EnvExtensionData:    `C:\data\stock`,
		EnvExtensionToken:   "deadbeef",
	}
	env := ReadEnvFrom(func(key string) string { return values[key] })
	want := Env{
		ID:      "com.example.stock",
		Root:    `C:\ext\1.2.0`,
		Version: "1.2.0",
		DataDir: `C:\data\stock`,
		Token:   "deadbeef",
	}
	if env != want {
		t.Fatalf("env = %+v, want %+v", env, want)
	}
}

// TestReadEnvFromMissingVariables keeps the zero value for a host that injects
// nothing, which is the normal case for a hand-started process.
func TestReadEnvFromMissingVariables(t *testing.T) {
	env := ReadEnvFrom(func(string) string { return "" })
	if env != (Env{}) {
		t.Fatalf("env = %+v, want the zero value", env)
	}
}

func TestReadEnvFromNilLookup(t *testing.T) {
	if env := ReadEnvFrom(nil); env != (Env{}) {
		t.Fatalf("env = %+v, want the zero value", env)
	}
}

func TestRPCErrorMessageFormatting(t *testing.T) {
	plain := NewError(CodeMethodNotFound, nil)
	if got := plain.Error(); got != "method not found or unauthorized (-32601)" {
		t.Fatalf("Error() = %q", got)
	}
	withData := NewErrorMessage(CodeInvalidParams, "", map[string]string{"field": "params"})
	if got := withData.Error(); got != "invalid params (-32602): map[field:params]" {
		t.Fatalf("Error() with data = %q", got)
	}
}

func TestAsRPCErrorFindsWrappedError(t *testing.T) {
	original := NewError(CodeCancelled, nil)
	wrapped := wrapError("handler failed", original)
	rpc, ok := AsRPCError(wrapped)
	if !ok || rpc.Code != CodeCancelled {
		t.Fatalf("AsRPCError = %+v, %v", rpc, ok)
	}
	if mapped := toRPCError(wrapped); mapped.Code != CodeCancelled || mapped.Message != "cancelled" {
		t.Fatalf("toRPCError = %+v, want the wrapped -32002", mapped)
	}
}

func TestToRPCErrorRejectsNil(t *testing.T) {
	if mapped := toRPCError(nil); mapped != nil {
		t.Fatalf("toRPCError(nil) = %+v, want nil", mapped)
	}
}

type wrappedError struct {
	message string
	err     error
}

func (e wrappedError) Error() string { return e.message + ": " + e.err.Error() }
func (e wrappedError) Unwrap() error { return e.err }

func wrapError(message string, err error) error {
	return wrappedError{message: message, err: err}
}
