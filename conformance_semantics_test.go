package sdk

import (
	"testing"
	"time"
)

type conformanceSilence struct {
	Ms int `json:"ms"`
}

type conformanceExit struct {
	Code     int `json:"code"`
	WithinMs int `json:"withinMs"`
}

type conformanceStep struct {
	Send          map[string]any      `json:"send"`
	Expect        map[string]any      `json:"expect"`
	ExpectSilence *conformanceSilence `json:"expectSilence"`
	ExpectExit    *conformanceExit    `json:"expectExit"`
}

type conformanceScenario struct {
	Name  string            `json:"name"`
	Steps []conformanceStep `json:"steps"`
}

// TestConformanceSemantics replays every scenario in
// conformance/semantics.json against a fresh in-memory server. Expected frames
// are compared exactly (same keys, same values) because the vectors define the
// canonical error messages and notification shapes.
func TestConformanceSemantics(t *testing.T) {
	var file struct {
		Protocol  int    `json:"protocol"`
		Transport string `json:"transport"`
		Handlers  []struct {
			Name string `json:"name"`
		} `json:"handlers"`
		Scenarios []conformanceScenario `json:"scenarios"`
	}
	readConformanceFile(t, "semantics.json", &file)

	if file.Protocol != ProtocolVersion {
		t.Fatalf("semantics protocol = %d, want %d", file.Protocol, ProtocolVersion)
	}
	if file.Transport != "ndjson" {
		t.Fatalf("semantics transport = %q, want ndjson", file.Transport)
	}
	declared := make(map[string]bool, len(file.Handlers))
	for _, handler := range file.Handlers {
		declared[handler.Name] = true
	}
	if handlers := canonicalHandlers(); len(handlers) != len(declared) {
		t.Fatalf("canonical handlers = %d, vectors declare %d", len(handlers), len(declared))
	}
	if len(file.Scenarios) == 0 {
		t.Fatalf("semantics.json has no scenarios")
	}

	for _, scenario := range file.Scenarios {
		t.Run(scenario.Name, func(t *testing.T) {
			harness := startTestServer(t, nil)
			for index, step := range scenario.Steps {
				runStep(t, harness, index, step)
			}
		})
	}
}

func runStep(t *testing.T, harness *testServer, index int, step conformanceStep) {
	t.Helper()
	actions := 0
	if step.Send != nil {
		actions++
	}
	if step.Expect != nil {
		actions++
	}
	if step.ExpectSilence != nil {
		actions++
	}
	if step.ExpectExit != nil {
		actions++
	}
	if actions != 1 {
		t.Fatalf("step %d has %d actions, want exactly one", index, actions)
	}

	switch {
	case step.Send != nil:
		harness.sendJSON(step.Send)
	case step.Expect != nil:
		harness.expectFrame(step.Expect)
	case step.ExpectSilence != nil:
		harness.expectSilence(time.Duration(step.ExpectSilence.Ms) * time.Millisecond)
	case step.ExpectExit != nil:
		within := time.Duration(step.ExpectExit.WithinMs) * time.Millisecond
		harness.expectExit(step.ExpectExit.Code, within)
		harness.expectNoMoreFrames(testSilence)
	}
}

// TestSemanticsIDStylesAreInterchangeable checks the vector ids work both as
// strings and as numbers, since the contract allows both client id types.
func TestSemanticsIDStylesAreInterchangeable(t *testing.T) {
	harness := startTestServer(t, nil)

	harness.sendJSON(request(float64(21), "echo", map[string]any{"n": float64(1)}))
	harness.expectFrame(resultResponse(float64(21), map[string]any{"n": float64(1)}))

	harness.sendJSON(request("s-21", "fail", nil))
	harness.expectFrame(errorResponse("s-21", CodeInternalError))

	harness.sendJSON(notification("$/cancel", map[string]any{"id": "unknown"}))
	harness.expectSilence(testSilence)
}
