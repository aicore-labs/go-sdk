package sdk

import (
	"context"
	"encoding/json"
	"errors"
)

// Context is the per-call view a handler receives.
//
// The embedded context.Context is cancelled when the host sends $/cancel for
// this call, when $/shutdown arrives, or when the server is closed. Long
// running work must select on it.
type Context struct {
	context.Context

	// ID is the JSON-RPC id of the request, stringified as the contract
	// requires for $/progress.
	ID string
	// Method is the bridge method being served.
	Method string
	// Extension is the extension identity announced by initialize, falling back
	// to AGENT_STUDIO_EXTENSION_ID / _VERSION.
	Extension ExtensionInfo
	// Host is the host identity announced by initialize.
	Host HostInfo
	// Env holds the AGENT_STUDIO_EXTENSION_* variables of this launch.
	Env Env

	srv *Server
}

// Progress reports $/progress for this call. The host drops progress for ids
// that are not pending, and percent is clamped to 0-100. message and stage are
// omitted from the frame when empty.
func (c *Context) Progress(percent int, message, stage string) error {
	if c == nil || c.srv == nil {
		return errors.New("sdk: Progress needs a server context")
	}
	if percent < 0 {
		percent = 0
	}
	if percent > 100 {
		percent = 100
	}
	return c.srv.Notify(methodProgress, progressParams{
		ID:      c.ID,
		Percent: percent,
		Message: message,
		Stage:   stage,
	})
}

// ReportService announces this call's loopback service endpoint through
// service.ready. It is the same notification as Server.ReportService and only
// depends on the process having bound a port.
func (c *Context) ReportService(port int, path string) error {
	if c == nil || c.srv == nil {
		return errors.New("sdk: ReportService needs a server context")
	}
	return c.srv.ReportService(port, path)
}

// Request sends a host request using this handler's cancellation context.
func (c *Context) Request(method string, params any) (json.RawMessage, error) {
	if c == nil || c.srv == nil {
		return nil, errors.New("sdk: Request needs a server context")
	}
	return c.srv.Request(c.Context, method, params)
}

type progressParams struct {
	ID      string `json:"id"`
	Percent int    `json:"percent"`
	Message string `json:"message,omitempty"`
	Stage   string `json:"stage,omitempty"`
}
