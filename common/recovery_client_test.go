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

func TestRecoveryCalls(t *testing.T) {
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
					if mode == "lost" && !strings.Contains(e.Error(), request["operation"].(string)) {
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
