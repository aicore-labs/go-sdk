# Agent Studio extension SDK for Go

Process side of the frozen **as-ext v1** contract: an NDJSON JSON-RPC 2.0 link on
stdin/stdout plus the lifecycle notifications the host sends. Host requests are
limited to `initialize.params.capabilities.hostRequests` (V1: `host/llm.models`,
`host/llm.chat`), exposed as `Server.Request` and the typed `LLMModels`/`LLMChat` helpers.

- Module: `github.com/aicore-labs/go-sdk`
- Go: 1.22+, no external dependencies
- Contract: [`protocol/as-ext-v1.md`](protocol/as-ext-v1.md), names and
  limits from [`protocol/methods.json`](protocol/methods.json)
- Conformance: [`protocol/conformance/`](protocol/conformance/)

## Quick start

```go
package main

import (
	"encoding/json"
	"log"
	"os"

	"github.com/aicore-labs/go-sdk"
)

func main() {
	srv, err := sdk.Serve(sdk.Options{
		Handlers: map[string]sdk.Handler{
			"quotes.get": func(ctx *sdk.Context, params json.RawMessage) (any, error) {
				var request struct {
					Symbol string `json:"symbol"`
				}
				if err := json.Unmarshal(params, &request); err != nil || request.Symbol == "" {
					return nil, sdk.NewError(sdk.CodeInvalidParams, nil)
				}
				if err := ctx.Progress(50, "downloading", "fetch"); err != nil {
					return nil, err
				}
				return map[string]any{"symbol": request.Symbol, "price": 1680.5}, nil
			},
		},
		OnInitialize: func(info sdk.InitializeInfo) {
			log.Printf("host %s launched %s %s", info.Host.Name, info.Extension.ID, info.Extension.Version)
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	// Wait blocks until stdin ends, $/shutdown arrives, or the stream fails.
	if err := srv.Wait(); err != nil {
		log.Printf("extension stopped: %v", err)
		os.Exit(1)
	}
}
```

`Serve` returns immediately and runs the dispatch loop on its own goroutine. The
process exits with code 0 on `$/shutdown` and with code 1 when the host announced
an unsupported `protocol`; any other fatal stream error is only reported through
`Wait`, so the caller decides whether to exit non-zero.

## Typed handlers

`NewHandler` is the typed path: it adapts a strongly typed function to
`sdk.Handler`. `NewHandlerFunc` is the same adapter for functions that do not
need the context.

```go
type QuotesGetParams struct {
	Symbol string `json:"symbol"`
}
type QuotesGetResult struct {
	Symbol string  `json:"symbol"`
	Price  float64 `json:"price,omitempty"`
}

func quotesGet(ctx context.Context, c *sdk.Context, in QuotesGetParams) (QuotesGetResult, error) {
	return QuotesGetResult{Symbol: in.Symbol, Price: 1680.5}, nil
}

func ping(in sdk.NoParams) (sdk.NoParams, error) { return in, nil }

srv, err := sdk.Serve(sdk.Options{
	Handlers: map[string]sdk.Handler{
		"quotes.get": sdk.NewHandler(quotesGet),
		"ping":       sdk.NewHandlerFunc(ping),
	},
})
```

- `In` is decoded by value; there is no pointer trick. Absent, `null` and
  whitespace-only params decode to the zero value of `In`.
- Malformed JSON or a type mismatch is answered with `-32602` (`invalid params`)
  and the decoder message in `error.data.message`; the handler never panics on
  bad input.
- `In = sdk.NoParams` skips decoding entirely and ignores any params the host
  sends.
- The function gets the call's `*sdk.Context` (also as the plain
  `context.Context` argument), so `$/cancel`, `$/shutdown` and `Server.Close`
  cancellation reach it.
- Errors are returned unchanged: `*sdk.RPCError` keeps its code, wrapped
  `context.Canceled` / `context.DeadlineExceeded` become `-32002` / `-32001`,
  anything else becomes `-32603`. A nil `Out` is written as `null`.

Generate the param and result structs with
`agentstudio-ext types . --lang go --package exttypes`, and let optional fields
carry `omitempty` so they stay absent on the wire.

## Stdout is protocol-only

`stdout` carries frames and nothing else. A single `fmt.Println` or `print`
corrupts the stream for the whole process generation, and the host discards the
traffic after the first unparsable frame.

- Send every log, trace and warning to `stderr`: `log.SetOutput(os.Stderr)`,
  `Options.ErrorOutput`, or your own writer.
- Never write to `os.Stdout` from a handler or from a goroutine a handler starts.
- Report structured output through the result of a handler, `ctx.Progress`, or
  `srv.Notify`; never through `print`.

## Environment variables

The host injects these on every start (as-ext v1 §9). `sdk.ReadEnv()` returns them
as a struct, and every `*sdk.Context` already carries it as `ctx.Env`:

| Variable | Meaning |
| --- | --- |
| `AGENT_STUDIO_EXTENSION_ID` | extension id |
| `AGENT_STUDIO_EXTENSION_ROOT` | absolute package directory of the active version |
| `AGENT_STUDIO_EXTENSION_VERSION` | active version string |
| `AGENT_STUDIO_EXTENSION_DATA` | per-extension data directory, when configured |
| `AGENT_STUDIO_EXTENSION_TOKEN` | per-launch token for the loopback service |

The token is rotated on every launch and must never be logged, written to disk or
placed in a URL.

## Local service

A `served` extension binds a loopback port, then announces it:

```go
listener, err := net.Listen("tcp", "127.0.0.1:0")
if err != nil {
	return err
}
port := listener.Addr().(*net.TCPAddr).Port
if err := srv.ReportService(port, "/quotes"); err != nil {
	return err
}
```

`ReportService` publishes the `service.ready` notification with `{"port":…,"path":…}`.
The host builds `http://127.0.0.1:<port><path>` (or `ws://` for
`transport=websocket`) and never trusts a process-supplied host. The port must be
1-65535 and the path must start with `/`; an empty path defaults to `/`.
`ctx.ReportService` is the same call from inside a handler.

## Cancellation and shutdown

Each handler receives a `*sdk.Context` whose embedded `context.Context` is
cancelled when the host sends `$/cancel` for that request id:

```go
func slow(ctx *sdk.Context, params json.RawMessage) (any, error) {
	select {
	case result := <-work(ctx): // pass ctx down so the work is interruptible
		return result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
```

- The server answers `-32002` (`cancelled`) for the id itself as soon as `$/cancel`
  arrives; whatever the handler returns afterwards is dropped, so responses stay
  idempotent per id.
- Cancelling an unknown id is a no-op and never produces a frame.
- `$/shutdown` stops reading new requests, waits up to five seconds for inflight
  handlers, runs `Options.OnShutdown`, and exits with code 0.
- `Server.Close()` cancels every handler context and stops the loop; `Wait` then
  returns nil.

## Concurrency and limits

- `Options.MaxConcurrent` (default 4) bounds handler goroutines. A request that
  arrives while the limit is saturated is answered with `-32004` (`resource limit`)
  immediately; the SDK never queues it.
- `Options.MaxFrameBytes` (default 4 MiB) bounds one NDJSON line. An oversized
  line is a fatal stream error: the reader stops, `Wait` returns an error whose
  `RPCError.Code` is `-32004`.
- Handler errors become JSON-RPC errors: return `*sdk.RPCError` (for example
  `sdk.NewError(sdk.CodeInvalidParams, nil)`) to pick code and data, return a
  wrapped `context.Canceled` / `context.DeadlineExceeded` to get `-32002` /
  `-32001`, or return any other error to get `-32603` with the message in
  `error.data.message`. A panicking handler is recovered and answered with
  `-32603`.

## Notifications

`srv.Notify(name, params)` writes a process → host notification. The manifest must
whitelist the name in `process.bridge.events`; `$/`-prefixed names are never
forwarded as extension events.

`ctx.Progress(percent, message, stage)` emits `$/progress` for the current request
id, with `percent` clamped to 0-100 and empty `message`/`stage` omitted.

## Errors

| Code | Constant | Message |
| --- | --- | --- |
| `-32700` | `CodeParseError` | parse error |
| `-32600` | `CodeInvalidRequest` | invalid request |
| `-32601` | `CodeMethodNotFound` | method not found or unauthorized |
| `-32602` | `CodeInvalidParams` | invalid params |
| `-32603` | `CodeInternalError` | internal error |
| `-32001` | `CodeTimeout` | timeout |
| `-32002` | `CodeCancelled` | cancelled |
| `-32003` | `CodeProcessUnavailable` | process unavailable |
| `-32004` | `CodeResourceLimit` | resource limit |
| `-32005` | `CodeUINotOpen` | ui not open |

Business codes start at `-32010` and below (`CodeBusinessErrorFloor`). The
`-32001 … -32005` range is reserved for the protocol.

## Conformance

`go test ./...` replays every vector from `protocol/conformance`:

- `frames.json` — NDJSON framing and reader strictness (`FrameReader` + frame
  classification);
- `semantics.json` — request/response/notification sequences for the canonical
  `echo`, `fail`, `slow` and `progress` handlers.

Tests use in-memory pipes and an injected `Exit`, so no test spawns a process or
writes to the real stdout.

```bash
go vet ./...
go test -count=1 ./...
```
