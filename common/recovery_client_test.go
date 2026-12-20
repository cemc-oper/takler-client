package common

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/cemc-oper/takler-client/takler_protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type recoveryRecorder struct {
	mu    sync.Mutex
	names []string
	mode  string
	raw   map[string][]byte
}

func (r *recoveryRecorder) exchange(ctx context.Context, method string, payload []byte, user string) ([]byte, int) {
	req, err := DecodeRecoveryV1(payload, true, "")
	if err != nil || user == "" {
		return nil, 400
	}
	name := req["op"].(string)
	r.mu.Lock()
	r.names = append(r.names, name)
	mode := r.mode
	r.mu.Unlock()
	if method != recoveryMethods[name] {
		return nil, 400
	}
	switch mode {
	case "controlled", "cancel_lost", "cancel_corrupt":
		switch name {
		case "capabilities":
			return r.raw["controlled"], 200
		case "cancel":
			if mode == "cancel_lost" {
				<-ctx.Done()
				return nil, 500
			}
			if mode == "cancel_corrupt" {
				return r.raw["approved"], 200
			}
			return r.raw["accepted"], 200
		case "operation":
			return r.raw["settled"], 200
		}
	case "old":
		return nil, 404
	case "denied":
		return nil, 403
	case "corrupt":
		return []byte("private-diagnostic"), 200
	case "oversize":
		return make([]byte, RecoveryMaxPage+1), 200
	case "bad_status":
		return nil, 500
	case "lost":
		if name == "confirm" {
			<-ctx.Done()
			return nil, 500
		}
	case "refused":
		if name == "confirm" {
			return r.raw["unresolved"], 200
		}
	}
	return r.raw[map[string]string{"capabilities": "supported", "resolve": "resolved", "confirm": "approved", "operation": "approved", "inspect": "inventory"}[name]], 200
}

func (r *recoveryRecorder) listen(t *testing.T, kind string) *TaklerServiceClient {
	t.Helper()
	var addr string
	if kind == TransportHttp {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Method != "POST" || !strings.HasPrefix(req.URL.Path, RecoveryPrefix) || !jsonContentType(req.Header.Get("Content-Type")) {
				w.WriteHeader(400)
				return
			}
			input, _ := io.ReadAll(req.Body)
			body, code := r.exchange(req.Context(), recoveryMethods[strings.TrimPrefix(req.URL.Path, RecoveryPrefix)], input, req.Header.Get(MetadataUser))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_, _ = w.Write(body)
		}))
		t.Cleanup(srv.Close)
		addr = srv.Listener.Addr().String()
	} else {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
			md, _ := metadata.FromIncomingContext(ctx)
			input := req.(*pb.RecoveryDocumentPayload).Json
			body, code := r.exchange(ctx, strings.TrimPrefix(info.FullMethod, "/"+pb.TaklerRecovery_ServiceDesc.ServiceName+"/"), input, strings.Join(md.Get(MetadataUser), ""))
			if code != 200 {
				return nil, status.Error(map[int]codes.Code{400: codes.InvalidArgument, 403: codes.PermissionDenied, 404: codes.Unimplemented, 500: codes.Internal}[code], "private-diagnostic")
			}
			return &pb.RecoveryDocumentPayload{Json: body}, nil
		}))
		pb.RegisterTaklerRecoveryServer(srv, &pb.UnimplementedTaklerRecoveryServer{})
		go func() { _ = srv.Serve(ln) }()
		t.Cleanup(srv.Stop)
		addr = ln.Addr().String()
	}
	host, port, _ := net.SplitHostPort(addr)
	client, err := NewTaklerServiceClient(host, port, kind, SecurityLevels{})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func recoverySamples(t *testing.T) map[string][]byte {
	t.Helper()
	raw, err := os.ReadFile("testdata/recovery_v1_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Cases []struct {
			ID, Raw string
			Valid   bool
		}
	}
	if err = json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	examples := map[string][]byte{}
	for _, c := range fixture.Cases {
		if c.Valid {
			examples[c.ID] = []byte(c.Raw)
		}
	}
	doc, err := DecodeRecoveryV1(examples["supported_local"], false, "supported")
	if err != nil {
		t.Fatal(err)
	}
	doc["access"] = "operator"
	examples["controlled"], err = EncodeRecoveryV1(doc, false)
	if err != nil {
		t.Fatal(err)
	}
	return examples
}

func TestRecoveryCalls(t *testing.T) {
	examples := recoverySamples(t)
	for _, kind := range []string{TransportHttp, TransportGrpc} {
		t.Run(kind, func(t *testing.T) {
			r := &recoveryRecorder{raw: examples}
			client := r.listen(t, kind)
			send := func(name, mode string, exit, flag int, calls ...string) {
				t.Helper()
				r.mu.Lock()
				r.mode, r.names = mode, nil
				r.mu.Unlock()
				request, e := DecodeRecoveryV1(examples[name], true, "")
				if e != nil {
					t.Fatal(e)
				}
				if mode == "invalid" {
					request["version"] = 3
				}
				if mode == "stale" {
					request["session"] = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
				}
				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				defer cancel()
				reply, e := client.Recovery(ctx, request)
				if exit != 0 {
					var failure *ExitError
					if !errors.As(e, &failure) || exit != failure.Code || strings.Contains(e.Error(), "private-diagnostic") {
						t.Fatalf("%s: exit %d, %v", mode, exit, e)
					}
					if (mode == "lost" || mode == "cancel_lost") && !strings.Contains(e.Error(), request["operation"].(string)) {
						t.Fatal("lost operation ID")
					}
				} else if e != nil || reply == nil || int(reply.Flag()) != flag {
					t.Fatalf("%s: %v, %v", mode, reply, e)
				}
				r.mu.Lock()
				defer r.mu.Unlock()
				if !slices.Equal(r.names, calls) {
					t.Fatalf("%s: methods %v, expected %v", mode, r.names, calls)
				}
			}
			send("capabilities", "", 0, 0, "capabilities")
			for _, op := range []string{"inspect", "resolve", "confirm", "operation"} {
				send(op, "", 0, 0, "capabilities", op)
			}
			send("confirm", "invalid", 1, 0)
			send("confirm", "old", 0, 13, "capabilities")
			send("confirm", "stale", 0, 33, "capabilities")
			send("cancel", "", 0, 13, "capabilities")
			send("cancel", "controlled", 0, 0, "capabilities", "cancel")
			send("cancel", "cancel_corrupt", 3, 0, "capabilities", "cancel")
			send("cancel", "cancel_lost", 4, 0, "capabilities", "cancel")
			send("operation", "controlled", 0, 0, "capabilities", "operation")
			send("confirm", "denied", 1, 0, "capabilities")
			for _, mode := range []string{"oversize", "corrupt", "bad_status"} {
				send("confirm", mode, 3, 0, "capabilities")
			}
			send("confirm", "refused", 0, 33, "capabilities", "confirm")
			send("confirm", "lost", 4, 0, "capabilities", "confirm")
			send("operation", "", 0, 0, "capabilities", "operation")
		})
	}
}

func TestNewRecoveryRequest(t *testing.T) {
	if _, err := NewRecoveryRequest("capabilities", nil); err != nil {
		t.Fatal(err)
	}
	fields := map[string]string{"revision": strings.Repeat("1", 64), "session": "11111111-1111-1111-1111-111111111111", "manifest": strings.Repeat("2", 64), "evidence": strings.Repeat("3", 64)}
	first, err := NewRecoveryRequest("confirm", fields)
	if err != nil || first["operation"] == nil {
		t.Fatal(err)
	}
	next, err := NewRecoveryRequest("confirm", fields)
	if err != nil || first["operation"] == next["operation"] {
		t.Fatal("reused request ID")
	}
	for _, key := range []string{"version", "op", "operation", "path"} {
		fields[key] = "*"
		if _, err := NewRecoveryRequest("confirm", fields); err == nil {
			t.Fatal(key)
		}
		delete(fields, key)
	}
}

func TestRecoveryCancellationAndReadback(t *testing.T) {
	raw := recoverySamples(t)
	known, err := DecodeRecoveryV1(raw["cancel"], true, "cancel")
	if err != nil {
		t.Fatal(err)
	}
	target := CancellationTarget{
		Instance: known["instance"].(string), Path: known["path"].(string),
		Generation: known["generation"].(string), Attempt: known["attempt"].(string),
	}
	req, err := NewCancellationRequest(target, "scheduled withdrawal")
	if err != nil || req["operation"] == nil || req["operation"] == known["operation"] {
		t.Fatal(err)
	}
	if _, err := NewCancellationRequest(CancellationTarget{}, "invalid"); err == nil {
		t.Fatal("accepted empty target")
	}
	for _, kind := range []string{TransportGrpc, TransportHttp} {
		t.Run(kind, func(t *testing.T) {
			recorder := &recoveryRecorder{raw: raw, mode: "controlled"}
			client := recorder.listen(t, kind)
			ctx, stop := context.WithCancel(context.Background())
			stop()
			if _, err := client.Recovery(ctx, req); err == nil || !strings.Contains(err.Error(), req["operation"].(string)) {
				t.Fatalf("no interrupt witness: %v", err)
			}
			if _, err := client.RecoveryOperation(context.Background(), "*"); err == nil {
				t.Fatal("accepted missing operation")
			}
			reply, err := client.Recovery(context.Background(), known)
			if err != nil || reply["phase"] != "accepted" || reply.TerminationConfirmed() {
				t.Fatalf("invalid acceptance %v %v", reply, err)
			}
			reply, err = client.RecoveryOperation(context.Background(), known["operation"].(string))
			if err != nil || !reply.TerminationConfirmed() {
				t.Fatalf("missing termination %v %v", reply, err)
			}
			proof := reply["snapshot"]
			reply["snapshot"] = "corrupt"
			if reply.TerminationConfirmed() {
				t.Fatal("invalid snapshot witness")
			}
			reply["snapshot"] = proof
			for _, other := range []string{"not_started", "exited", "unknown", "accepted"} {
				reply["backend"] = other
				if reply.TerminationConfirmed() {
					t.Fatal("false termination", other)
				}
			}
			recorder.mu.Lock()
			defer recorder.mu.Unlock()
			if !slices.Equal(recorder.names, []string{"capabilities", "cancel", "capabilities", "operation"}) {
				t.Fatal(recorder.names)
			}
		})
	}
}
