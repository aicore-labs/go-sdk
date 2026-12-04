package sdk

import (
	"os"
	"testing"
)

// TestReadEnvUsesProcessEnvironment pins the variable names the host injects.
// It restores the previous values so it can run beside other tests.
func TestReadEnvUsesProcessEnvironment(t *testing.T) {
	for _, key := range []string{EnvExtensionID, EnvExtensionRoot, EnvExtensionVersion, EnvExtensionData, EnvExtensionToken} {
		previous, hadPrevious := os.LookupEnv(key)
		if err := os.Unsetenv(key); err != nil {
			t.Fatalf("unset %s: %v", key, err)
		}
		t.Cleanup(func() {
			if hadPrevious {
				_ = os.Setenv(key, previous)
				return
			}
			_ = os.Unsetenv(key)
		})
	}

	if env := ReadEnv(); env != (Env{}) {
		t.Fatalf("env with every variable unset = %+v, want the zero value", env)
	}

	values := map[string]string{
		EnvExtensionID:      "com.example.conformance",
		EnvExtensionVersion: "0.0.1",
		EnvExtensionToken:   "token",
	}
	for key, value := range values {
		if err := os.Setenv(key, value); err != nil {
			t.Fatalf("set %s: %v", key, err)
		}
	}
	env := ReadEnv()
	if env.ID != values[EnvExtensionID] || env.Version != values[EnvExtensionVersion] || env.Token != values[EnvExtensionToken] {
		t.Fatalf("env = %+v, want the injected values", env)
	}
	if env.Root != "" || env.DataDir != "" {
		t.Fatalf("env = %+v, want unset directories to stay empty", env)
	}
}
