package common

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"

	pb "github.com/cemc-oper/takler-client/takler_protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// NewRecoveryRequest validates all fields and assigns the write ID before
// opening a socket. Keep the returned request to look up a lost reply.
func NewRecoveryRequest(name string, fields map[string]string) (RecoveryDocument, error) {
	req := RecoveryDocument{"op": name, "version": 1}
	if name == "capabilities" {
		req["versions"] = []int{1}
	}
	for k, s := range fields {
		if _, exists := req[k]; exists {
			return nil, NewExitError(ExitRequestError, "invalid recovery fields")
		}
		req[k] = s
	}
	if name == "resolve" || name == "confirm" || name == "cancel" {
		if _, exists := req["operation"]; !exists {
			var id [16]byte
			if _, err := rand.Read(id[:]); err != nil {
				return nil, NewExitError(ExitServerError, "could not allocate operation UUID")
			}
			id[6] = (id[6] & 0x0f) | 0x40
			id[8] = (id[8] & 0x3f) | 0x80
			req["operation"] = fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
		}
	}
	if _, err := EncodeRecoveryV1(req, true); err != nil {
		return nil, NewExitError(ExitRequestError, "invalid recovery request")
	}
	return req, nil
}

// CancellationTarget binds a single attempt to a service instance.
type CancellationTarget struct {
	Instance   string
	Path       string
	Generation string
	Attempt    string
}

// NewCancellationRequest reserves a unique operation before calling Recovery.
// Save request["operation"] to look up the result after a lost response.
func NewCancellationRequest(target CancellationTarget, reason string) (RecoveryDocument, error) {
	return NewRecoveryRequest("cancel", map[string]string{
		"instance": target.Instance, "path": target.Path, "generation": target.Generation,
		"attempt": target.Attempt, "reason": reason,
	})
}

// RecoveryOperation reads a single stored outcome. It never retries the write.
func (c *TaklerServiceClient) RecoveryOperation(ctx context.Context, operation string) (RecoveryDocument, error) {
	request, err := NewRecoveryRequest("operation", map[string]string{"operation": operation})
	if err != nil {
		return nil, err
	}
	return c.Recovery(ctx, request)
}

// TerminationConfirmed distinguishes a verified cancellation from registration,
// backend acceptance, non-start, natural completion or a natural failure.
func (m RecoveryDocument) TerminationConfirmed() bool {
	// A caller can also construct a document directly or modify a reply.
	if _, err := EncodeRecoveryV1(m, false); err != nil {
		return false
	}
	return m["op"] == "result" && m["kind"] == "cancel" && m["phase"] == "settled" &&
		m["backend"] == "terminated" && m["state"] == "aborted" && m["verified"] == true &&
		m.Flag() == 0
}

func recoveryFailure(code string, request RecoveryDocument) RecoveryDocument {
	id, _ := request["operation"].(string)
	return RecoveryDocument{"op": "error", "version": json.Number("1"), "flag": json.Number(fmt.Sprint(recoveryFlag(code))), "code": code, "operation": id}
}

// Flag reports the business outcome of a validated recovery response.
func (m RecoveryDocument) Flag() int32 {
	if _, ok := m["flag"].(json.Number); !ok {
		return 0
	}
	return int32(m.number("flag"))
}

type recoveryTransport interface {
	recoveryCall(context.Context, string, []byte) ([]byte, error)
}

func (t *GrpcTransport) recoveryCall(ctx context.Context, name string, raw []byte) ([]byte, error) {
	route := "/" + pb.TaklerRecovery_ServiceDesc.ServiceName + "/" + recoveryMethods[name]
	var reply pb.RecoveryDocumentPayload
	err := t.conn.Invoke(ctx, route, &pb.RecoveryDocumentPayload{Json: raw}, &reply, grpc.MaxCallRecvMsgSize(RecoveryMaxPage+64))
	switch status.Code(err) {
	case codes.OK:
		return reply.Json, nil
	case codes.Unimplemented:
		return EncodeRecoveryV1(recoveryFailure("unsupported", nil), false)
	case codes.Unauthenticated, codes.PermissionDenied:
		return nil, NewExitError(ExitRequestError, "recovery access denied")
	case codes.DeadlineExceeded, codes.Unavailable, codes.Canceled:
		return nil, NewExitError(ExitUnreachable, "no recovery reply")
	default:
		return nil, NewExitError(ExitServerError, "invalid recovery response")
	}
}

func (t *HttpTransport) recoveryCall(ctx context.Context, name string, raw []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.baseURL+RecoveryPrefix+name, bytes.NewReader(raw))
	if err != nil {
		return nil, NewExitError(ExitRequestError, "invalid recovery address")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	md, _ := metadata.FromOutgoingContext(ctx)
	for key, values := range md {
		for _, v := range values {
			req.Header.Add(key, v)
		}
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, NewExitError(ExitUnreachable, "no recovery reply")
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNotFound, http.StatusMethodNotAllowed:
		return EncodeRecoveryV1(recoveryFailure("unsupported", nil), false)
	case http.StatusUnauthorized, http.StatusForbidden:
		return nil, NewExitError(ExitRequestError, "recovery access denied")
	case http.StatusOK, http.StatusBadRequest, http.StatusRequestEntityTooLarge:
	default:
		return nil, NewExitError(ExitServerError, "invalid recovery status")
	}
	encoding := resp.Header.Get("Content-Encoding")
	if !jsonContentType(resp.Header.Get("Content-Type")) || encoding != "" && encoding != "identity" {
		return nil, NewExitError(ExitServerError, "invalid recovery content")
	}
	answer, err := io.ReadAll(io.LimitReader(resp.Body, RecoveryMaxPage+1))
	if err != nil {
		return nil, NewExitError(ExitUnreachable, "no recovery reply")
	}
	if resp.StatusCode != http.StatusOK {
		if _, err = DecodeRecoveryV1(answer, false, "error"); err != nil {
			return nil, NewExitError(ExitServerError, "invalid recovery error")
		}
	}
	return answer, nil
}

func recoveryExchange(ctx context.Context, t recoveryTransport, req RecoveryDocument, raw []byte, limits RecoveryDocument) (RecoveryDocument, error) {
	if ctx.Err() != nil {
		return nil, NewExitError(ExitUnreachable, "recovery request interrupted")
	}
	call, cancel := context.WithTimeout(ctx, DefaultSingleTimeout)
	defer cancel()
	answer, err := t.recoveryCall(call, req["op"].(string), raw)
	if err != nil {
		return nil, err
	}
	reply, err := recoveryResponseTo(req, answer)
	if err != nil {
		return nil, NewExitError(ExitServerError, "invalid recovery response")
	}
	if reply["op"] == "inventory" {
		cursor, _ := req["cursor"].(string)
		if reply["session"] != limits["instance"] || int64(len(answer)) > limits.number("page_bytes") ||
			int64(len(reply["entries"].([]any))) > limits.number("page_items") || cursor == "" && reply.number("offset") != 0 {
			return nil, NewExitError(ExitServerError, "unrelated recovery page")
		}
	}
	return reply, nil
}

// Recovery checks capabilities on the same transport before one command.
// Business refusals are documents. Transport failures preserve the original
// operation ID and never initiate another mutation or a legacy command.
func (c *TaklerServiceClient) Recovery(ctx context.Context, request RecoveryDocument) (RecoveryDocument, error) {
	raw, err := EncodeRecoveryV1(request, true)
	if err != nil {
		return nil, NewExitError(ExitRequestError, "invalid recovery request")
	}
	req, _ := DecodeRecoveryV1(raw, true, "")
	md, err := c.credentials.BuildMetadata(KindControl)
	if err != nil {
		return nil, err
	}
	ctx = metadata.NewOutgoingContext(ctx, md)
	var reply RecoveryDocument
	err = c.withTransport(func(transport Transport) error {
		t, ok := transport.(recoveryTransport)
		if !ok {
			return NewExitError(ExitRequestError, "unsupported recovery transport")
		}
		if req["op"] == "capabilities" {
			var e error
			reply, e = recoveryExchange(ctx, t, req, raw, nil)
			return e
		}
		hello := RecoveryDocument{"op": "capabilities", "version": 1, "versions": []int{1}}
		body, _ := EncodeRecoveryV1(hello, true)
		limits, e := recoveryExchange(ctx, t, hello, body, nil)
		if e != nil {
			return e
		}
		if limits["op"] == "error" {
			reply = recoveryFailure(limits["code"].(string), req)
			return nil
		}
		switch {
		case limits["access"] != "operator":
			reply = recoveryFailure("forbidden", req)
		case !slices.Contains(limits["operations"].([]any), req["op"]):
			code := "unsupported"
			if req["op"] == "cancel" {
				code = "unsupported_backend"
			}
			reply = recoveryFailure(code, req)
		case int64(len(raw)) > limits.number("request_bytes"):
			reply = recoveryFailure("oversize", req)
		case req["session"] != nil && req["session"] != limits["instance"] || req["instance"] != nil && req["instance"] != limits["instance"]:
			reply = recoveryFailure("stale_session", req)
		default:
			reply, e = recoveryExchange(ctx, t, req, raw, limits)
		}
		return e
	})
	if failure, ok := err.(*ExitError); ok && req["operation"] != nil {
		err = NewExitError(failure.Code, fmt.Sprintf("%s operation=%s", failure.Message, req["operation"]))
	}
	return reply, err
}
