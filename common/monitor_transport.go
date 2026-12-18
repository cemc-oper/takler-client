package common

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type monitorConnection interface {
	request(context.Context, map[string]any) (*monitorDocument, error)
	close()
}

type monitorTransport interface {
	queryDocumentTransport
	Open() error
	Close()
}

type monitorWire struct {
	transport   monitorTransport
	credentials *Credentials
	opened      bool
	identity    [32]byte
	bound       bool
}

func (c *TaklerServiceClient) monitorWire() (*monitorWire, error) {
	var transport monitorTransport
	switch t := c.transport.(type) {
	case *HttpTransport:
		transport = NewHttpTransport(t.host, t.port, t.security)
	case *GrpcTransport:
		transport = NewGrpcTransport(t.host, t.port, t.security)
	default:
		return nil, &MonitorError{"unsupported_transport"}
	}
	return &monitorWire{transport: transport, credentials: c.credentials}, nil
}

func (w *monitorWire) metadata() (metadata.MD, error) {
	md, err := w.credentials.BuildMetadata(KindQuery)
	if err != nil {
		return nil, &MonitorError{"permission_denied"}
	}
	raw, _ := json.Marshal(md)
	identity := sha256.Sum256(raw)
	if w.bound && identity != w.identity {
		return nil, &MonitorError{"permission_denied"}
	}
	w.identity, w.bound = identity, true
	return md, nil
}

func (w *monitorWire) close() {
	w.transport.Close()
	w.opened = false
}

var (
	errMonitorMissing   = errors.New("monitor endpoint missing")
	errMonitorLegacy    = errors.New("legacy query service")
	errMonitorTransport = errors.New("monitor transport interrupted")
)

func monitorWireError(err error) error {
	var response *httpStatusError
	var invalid *httpResponseError
	switch {
	case errors.As(err, &response):
		switch response.statusCode {
		case 404:
			return errMonitorMissing
		case 401, 403:
			return &MonitorError{"permission_denied"}
		case 408, 502, 503, 504:
			return errMonitorTransport
		}
	case errors.As(err, &invalid):
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return errMonitorTransport
	default:
		st, ok := status.FromError(err)
		if !ok {
			return errMonitorTransport
		}
		switch st.Code() {
		case codes.Unimplemented:
			return errMonitorMissing
		case codes.PermissionDenied, codes.Unauthenticated:
			return &MonitorError{"permission_denied"}
		case codes.ResourceExhausted:
			return errMonitorBudget
		case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
			return errMonitorTransport
		}
	}
	return &MonitorError{"invalid_response"}
}

func (w *monitorWire) send(ctx context.Context, kind string, data []byte) ([]byte, error) {
	md, err := w.metadata()
	if err != nil {
		return nil, err
	}
	if !w.opened {
		if err := w.transport.Open(); err != nil {
			return nil, &MonitorError{"connection_configuration"}
		}
		// Only this read-only connection can pool HTTP sockets. Commands
		// retain their original no-replay lifecycle.
		if t, ok := w.transport.(*HttpTransport); ok {
			pool := t.client.Transport.(*http.Transport)
			pool.DisableKeepAlives = false
			pool.DisableCompression = true
		}
		w.opened = true
	}
	data, err = w.transport.QueryDocument(metadata.NewOutgoingContext(ctx, md), kind, data)
	if _, changed := w.metadata(); changed != nil {
		return nil, changed
	}
	if err != nil {
		return nil, monitorWireError(err)
	}
	return data, nil
}

func (w *monitorWire) request(ctx context.Context, document map[string]any) (*monitorDocument, error) {
	data, err := json.Marshal(document)
	if err != nil {
		return nil, &MonitorError{"invalid_request"}
	}
	if _, err = decodeMonitor(data, true); err != nil {
		return nil, err
	}
	result, err := w.send(ctx, "monitor", data)
	if err == errMonitorMissing {
		// A malformed reply, a plugin error, a timeout and a denied
		// request must never enable legacy display.
		if document["op"] != "capabilities" {
			return nil, &MonitorError{"invalid_response"}
		}
		probe, _ := json.Marshal(QueryCapabilitiesRequest{Kind: "capabilities_request", SchemaVersion: 1})
		raw, err := w.send(ctx, "capabilities_request", probe)
		if err != nil && err != errMonitorMissing {
			return nil, err
		}
		decoded, err := DecodeQueryV1(raw, "capabilities")
		if _, ok := decoded.(*QueryCapabilities); err != nil || !ok {
			return nil, &MonitorError{"invalid_response"}
		}
		return nil, errMonitorLegacy
	}
	if err != nil {
		return nil, err
	}
	return decodeMonitor(result, false)
}
