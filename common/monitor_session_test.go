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
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/cemc-oper/takler-client/takler_protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type sessionPeer struct {
	f      monitorFixtures
	hook   func(context.Context, string, map[string]any) (*monitorDocument, error)
	counts map[string]int
}

func (p *sessionPeer) close() {}
func (p *sessionPeer) request(ctx context.Context, req map[string]any) (*monitorDocument, error) {
	op := req["op"].(string)
	p.counts[op]++
	if p.hook != nil {
		if doc, err := p.hook(ctx, op, req); doc != nil || err != nil {
			return doc, err
		}
	}
	h := p.f.header(true)
	switch op {
	case "capabilities":
		h.Op = "supported"
	case "open":
	case "page":
		return testMonitorPage(h, p.f.payload(p.f.Baseline)), nil
	case "poll":
		h.Op = "unchanged"
		h.Position = req["position"].(MonitorPosition)
	case "ack":
		h.Op = "acked"
		h.Position = req["position"].(MonitorPosition)
	case "close":
		h.Op = "closed"
	default:
		panic(op)
	}
	return h, nil
}

func testSession(t *testing.T, p *sessionPeer, opt MonitorOptions) (*MonitorSession, context.Context) {
	t.Helper()
	p.f = monitorCases(t)
	p.counts = make(map[string]int)
	opt.Selection = p.f.Selection
	if opt.Interval == 0 {
		opt.Interval = time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	s, err := startMonitor(ctx, opt, p)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer cancel()
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s, ctx
}
func waitMonitorState(t *testing.T, s *MonitorSession, state string) {
	t.Helper()
	for {
		s.mu.Lock()
		match, next := s.status.State == state, s.changed
		s.mu.Unlock()
		if match {
			return
		}
		select {
		case <-next:
		case <-s.ctx.Done():
			t.Fatal(state, s.Status())
		}
	}
}

func TestMonitorRefreshPauseAndClose(t *testing.T) {
	p := &sessionPeer{}
	first := make(chan struct{})
	release := make(chan struct{})
	p.hook = func(ctx context.Context, op string, req map[string]any) (*monitorDocument, error) {
		if op == "page" && p.counts[op] == 1 {
			close(first)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return nil, nil
	}
	s, ctx := testSession(t, p, MonitorOptions{})
	<-first
	if s.View() != nil || s.Status().State != "receiving" {
		t.Fatal("partial baseline")
	}
	timeout, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.WaitReady(timeout); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.RequestRefresh(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	close(release)
	v, err := s.WaitReady(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.WaitUntil(ctx, v.SessionID(), v.Position()); err != nil {
		t.Fatal(err)
	}
	if _, err = s.WaitUntil(ctx, "different", v.Position()); err == nil {
		t.Fatal("accepted stale service")
	}
	if after, err := s.Refresh(ctx); err != nil || after != v {
		t.Fatal("reinstalled unchanged", err)
	}
	if err = s.Pause(); err != nil {
		t.Fatal(err)
	}
	waitMonitorState(t, s, "paused")
	st, old := s.Snapshot()
	if !st.Stale || old != v || st.PausedAt.IsZero() {
		t.Fatal(st)
	}
	manual, err := s.Refresh(ctx)
	if err != nil || manual == old {
		t.Fatal(err)
	}
	waitMonitorState(t, s, "paused")
	if err = s.Resume(); err != nil {
		t.Fatal(err)
	}
	next, err := s.WaitNext(ctx, manual)
	if err != nil || next == manual {
		t.Fatal(err)
	}
	if _, err = s.WaitUntil(ctx, next.SessionID(), next.Position()); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil || s.View() != nil || s.RequestRefresh() == nil || s.Pause() == nil {
		t.Fatal("closed session", err)
	}
	if p.counts["close"] != 3 || p.counts["open"] != 3 || p.counts["poll"] > 3 {
		t.Fatal(p.counts)
	}
}

func TestMonitorRetriesIdenticalRequestsAndInstallsOnce(t *testing.T) {
	for _, op := range []string{"open", "page", "ack", "poll"} {
		t.Run(op, func(t *testing.T) {
			p := &sessionPeer{}
			var initial map[string]any
			var installed, disconnected atomic.Int32
			p.hook = func(ctx context.Context, k string, req map[string]any) (*monitorDocument, error) {
				if k == "ack" && installed.Load() != 1 {
					t.Error("ack before installation")
				}
				if k == op {
					switch p.counts[k] {
					case 1:
						initial = req
						return nil, errMonitorTransport
					case 2:
						if !reflect.DeepEqual(initial, req) {
							t.Error("changed retry")
						}
					}
				}
				return nil, nil
			}
			s, ctx := testSession(t, p, MonitorOptions{OnUpdate: func(st MonitorStatus, v *MonitorView) {
				if st.State == "confirming" && v != nil && st.ProofSHA256 != "" {
					installed.Add(1)
				}
				if st.State == "disconnected" && st.Stale {
					disconnected.Add(1)
				}
			}})
			if _, err := s.WaitReady(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Refresh(ctx); err != nil {
				t.Fatal(err)
			}
			if st := s.Status(); st.Installations != 1 || st.Reconnects != 1 || st.Rebuilds != 0 || st.Stale || installed.Load() != 1 || disconnected.Load() != 1 {
				t.Fatal(st)
			}
		})
	}
}
func TestMonitorRebuildOrDeny(t *testing.T) {
	for _, code := range []string{"session_changed", "expired", "permission_denied", "scope_missing", "unsupported_projection", "invalid_request", "not_ready", "corrupt", "wrong_ack"} {
		t.Run(code, func(t *testing.T) {
			p := &sessionPeer{}
			p.hook = func(ctx context.Context, op string, req map[string]any) (*monitorDocument, error) {
				if op == "ack" && code == "wrong_ack" {
					return &monitorDocument{Op: "acked"}, nil
				}
				if op != "poll" || code == "wrong_ack" {
					return nil, nil
				}
				if code == "corrupt" {
					return &monitorDocument{Op: "unchanged"}, nil
				}
				if code == "session_changed" && p.counts[op] > 1 {
					return nil, nil
				}
				return &monitorDocument{Op: "error", Code: code}, nil
			}
			limit := 1
			s, ctx := testSession(t, p, MonitorOptions{MaxRebuilds: &limit})
			if code == "session_changed" {
				if _, err := s.Refresh(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Refresh(ctx); err != nil {
					t.Fatal(err)
				}
				st := s.Status()
				if st.Rebuilds != 1 || st.Installations != 2 || st.Stale {
					t.Fatal(st)
				}
				return
			}
			select {
			case <-s.Done():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			st, v := s.Snapshot()
			if !st.Stale || st.Legacy || st.Reason == "" || st.Rebuilds > 1 || p.counts["close"] != st.Rebuilds+1 {
				t.Fatal(st, p.counts)
			}
			if (v == nil) != (code == "permission_denied" || code == "scope_missing" || code == "unsupported_projection") {
				t.Fatal(st)
			}
			if _, err := s.WaitReady(ctx); err == nil {
				t.Fatal("served terminal session")
			}
		})
	}
}

func TestMonitorCancelInFlightIgnoresLatePage(t *testing.T) {
	p := &sessionPeer{}
	blocked := make(chan struct{})
	p.hook = func(ctx context.Context, op string, _ map[string]any) (*monitorDocument, error) {
		if op == "page" && p.counts[op] == 1 {
			close(blocked)
			<-ctx.Done()
		}
		return nil, nil
	}
	s, ctx := testSession(t, p, MonitorOptions{})
	<-blocked
	if err := s.Pause(); err != nil {
		t.Fatal(err)
	}
	waitMonitorState(t, s, "paused")
	if st := s.Status(); st.Installations != 0 || s.View() != nil {
		t.Fatal(st)
	}
	if err := s.Resume(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil || p.counts["ack"] > 1 || p.counts["close"] != 2 {
		t.Fatal(p.counts, err)
	}
}

func TestMonitorOptionsAndTimeout(t *testing.T) {
	negative := -1
	for _, opts := range []MonitorOptions{
		{Interval: -1}, {Interval: 2 * time.Minute}, {Timeout: 16 * time.Second}, {MaxRebuilds: &negative},
		{Selection: MonitorSelection{FieldGroups: []string{}}}, {Selection: MonitorSelection{ScopePath: "/.."}}, {Selection: MonitorSelection{Depth: &negative}},
	} {
		if _, err := startMonitor(context.Background(), opts, nil); err == nil {
			t.Fatal(opts)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := startMonitor(ctx, MonitorOptions{}, nil); err == nil {
		t.Fatal("cancelled context")
	}
	p := &sessionPeer{}
	p.hook = func(ctx context.Context, op string, _ map[string]any) (*monitorDocument, error) {
		if op == "page" && p.counts[op] == 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return nil, nil
	}
	s, ctx := testSession(t, p, MonitorOptions{Timeout: 10 * time.Millisecond})
	if _, err := s.WaitReady(ctx); err != nil || s.Status().Reconnects != 1 {
		t.Fatal(s.Status(), err)
	}
}

type monitorEndpoint struct {
	pb.UnimplementedTaklerQueryServer
	f      monitorFixtures
	legacy []byte
	mode   string
	closed atomic.Int32
}

func (e *monitorEndpoint) respond(raw []byte) ([]byte, error) {
	req, err := decodeMonitor(raw, true)
	if err != nil {
		return nil, err
	}
	h := e.f.header(true)
	answer := h.request(req.Op)
	delete(answer, "batch_id")
	switch req.Op {
	case "capabilities":
		answer = map[string]any{"op": "supported", "version": 1, "field_groups": monitorGroups, "explanations": []string{"time"}, "page_bytes": QueryMaxPageBytes, "page_nodes": QueryMaxPageNodes, "chunk_bytes": QueryMaxChunkBytes, "field_bytes": monitorFieldLimit, "batch_bytes": FullSnapshotEncodedBudget, "idle_seconds": 120, "batch_seconds": 120}
	case "open":
		answer["op"], answer["batch_id"], answer["source"], answer["target"], answer["cursor"], answer["as_of"] = "batch", h.BatchID, nil, h.Target, h.Cursor, h.AsOf
	case "page":
		p := testMonitorPage(h, e.f.payload(e.f.Baseline))
		answer["op"], answer["batch_id"], answer["index"], answer["count"], answer["payload"], answer["blob"], answer["proof"], answer["next_cursor"] = "data", h.BatchID, 0, p.Count, p.Payload, nil, p.Proof, nil
	case "poll":
		answer["op"], answer["position"] = "unchanged", h.Target
	case "ack":
		answer["op"], answer["batch_id"], answer["position"] = "acked", h.BatchID, h.Target
	case "close":
		answer["op"] = "closed"
		e.closed.Add(1)
	}
	return json.Marshal(answer)
}
func (e *monitorEndpoint) Monitor(ctx context.Context, req *pb.QueryDocumentPayload) (*pb.QueryDocumentPayload, error) {
	switch e.mode {
	case "legacy", "broken":
		return nil, status.Error(codes.Unimplemented, "absent")
	case "denied":
		return nil, status.Error(codes.PermissionDenied, "private")
	case "cancel":
		<-ctx.Done()
		return nil, ctx.Err()
	}
	raw, err := e.respond(req.Json)
	return &pb.QueryDocumentPayload{Json: raw}, err
}
func (e *monitorEndpoint) GetCapabilities(context.Context, *pb.QueryDocumentPayload) (*pb.QueryDocumentPayload, error) {
	return &pb.QueryDocumentPayload{Json: e.legacy}, nil
}
func (e *monitorEndpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	raw, _ := io.ReadAll(r.Body)
	if r.URL.Path == "/v1/query/capabilities" {
		_, _ = w.Write(e.legacy)
		return
	}
	if r.URL.Path != "/v1/query/monitor" {
		w.WriteHeader(400)
		return
	}
	switch e.mode {
	case "legacy", "broken":
		w.WriteHeader(404)
		return
	case "denied":
		w.WriteHeader(403)
		return
	case "cancel":
		<-r.Context().Done()
		return
	}
	reply, err := e.respond(raw)
	if err != nil {
		w.WriteHeader(400)
		return
	}
	_, _ = w.Write(reply)
}

func TestMonitorIndependentRealTransports(t *testing.T) {
	t.Setenv(TaklerTlsCaFile, "")
	legacy, err := os.ReadFile("testdata/legacy_capabilities.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"grpc", "http"} {
		for _, mode := range []string{"current", "legacy", "broken", "denied", "rotate", "cancel"} {
			t.Run(kind+"-"+mode, func(t *testing.T) {
				endpoint := &monitorEndpoint{f: monitorCases(t), mode: mode, legacy: legacy}
				if mode == "broken" {
					endpoint.legacy = []byte("{}")
				}
				var address string
				if kind == "grpc" {
					l, err := net.Listen("tcp", "127.0.0.1:0")
					if err != nil {
						t.Fatal(err)
					}
					server := grpc.NewServer()
					pb.RegisterTaklerQueryServer(server, endpoint)
					go server.Serve(l)
					defer server.Stop()
					address = l.Addr().String()
				} else {
					server := httptest.NewServer(endpoint)
					defer server.Close()
					address = server.Listener.Addr().String()
				}
				host, port, _ := net.SplitHostPort(address)
				secret := filepath.Join(t.TempDir(), "operator")
				if err := os.WriteFile(secret, []byte("initial"), 0600); err != nil {
					t.Fatal(err)
				}
				client, err := NewTaklerServiceClient(host, port, kind, SecurityLevels{CredFlags: CredentialSettings{SecretFile: secret}})
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				s, err := client.OpenMonitor(ctx, MonitorOptions{Selection: endpoint.f.Selection, Interval: time.Minute})
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				if mode == "cancel" {
					short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
					defer stop()
					if _, err = s.WaitReady(short); !errors.Is(err, context.DeadlineExceeded) {
						t.Fatal(err)
					}
					cancel()
					select {
					case <-s.Done():
					case <-time.After(time.Second):
						t.Fatal("in-flight call survived cancel")
					}
					if s.Status().State != "closed" {
						t.Fatal(s.Status())
					}
					return
				}
				v, err := s.WaitReady(ctx)
				if mode == "current" || mode == "rotate" {
					if err != nil || v.Len() != 3 {
						t.Fatal(err)
					}
					if _, err = s.WaitUntil(ctx, v.SessionID(), v.Position()); err != nil {
						t.Fatal(err)
					}
					if mode == "current" {
						if _, err = s.Refresh(ctx); err != nil {
							t.Fatal(err)
						}
						if err = s.Close(); err != nil || endpoint.closed.Load() != 1 {
							t.Fatal(err, endpoint.closed.Load())
						}
						return
					}
					if err = os.WriteFile(secret, []byte("replaced"), 0600); err != nil {
						t.Fatal(err)
					}
					_, err = s.Refresh(ctx)
				}
				st := s.Status()
				if err == nil || s.View() != nil || st.Legacy != (mode == "legacy") || (st.State == "denied") != (mode == "denied" || mode == "rotate") || st.Reason == "" {
					t.Fatal(st, err)
				}
			})
		}
	}
}
func TestMonitorErrorCategories(t *testing.T) {
	for _, item := range []struct {
		err  error
		code string
	}{
		{status.Error(codes.Internal, "sensitive"), "invalid_response"},
		{status.Error(codes.ResourceExhausted, "sensitive"), "resource_exhausted"},
		{&httpResponseError{io.EOF}, "invalid_response"},
		{&httpStatusError{statusCode: 500}, "invalid_response"},
	} {
		err := monitorWireError(item.err)
		if err.Error() != "monitor: "+item.code {
			t.Fatal(err)
		}
	}
	for _, err := range []error{status.Error(codes.Unavailable, "sensitive"), context.DeadlineExceeded, &httpStatusError{statusCode: 503}, io.EOF} {
		if monitorWireError(err) != errMonitorTransport {
			t.Fatal("lost transport category")
		}
	}
}

func TestMonitorRepeatedOpenClose(t *testing.T) {
	f := monitorCases(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := 0; i < 100; i++ {
		peer := &sessionPeer{f: f, counts: map[string]int{}}
		s, err := startMonitor(ctx, MonitorOptions{Selection: f.Selection}, peer)
		if err != nil {
			t.Fatal(i, err)
		}
		if _, err = s.WaitUntil(ctx, "service", MonitorPosition{Tree: 7}); err != nil {
			t.Fatal(i, err)
		}
		if err = s.Close(); err != nil || peer.counts["close"] != 1 || s.View() != nil {
			t.Fatal(i, err, peer.counts)
		}
		select {
		case <-s.Done():
		default:
			t.Fatal("unfinished reader")
		}
	}
}

func TestMonitorContextCancellationNeverPublishesOldReplies(t *testing.T) {
	first := make(chan struct{})
	unblock := make(chan struct{})
	p := &sessionPeer{}
	p.hook = func(ctx context.Context, op string, _ map[string]any) (*monitorDocument, error) {
		if op == "page" && p.counts[op] == 1 {
			close(first)
			<-unblock
		}
		return nil, nil
	}
	s, ctx := testSession(t, p, MonitorOptions{})
	<-first
	if err := s.Pause(); err != nil {
		t.Fatal(err)
	}
	if err := s.Resume(); err != nil {
		t.Fatal(err)
	}
	close(unblock)
	if _, err := s.WaitUntil(ctx, "service", MonitorPosition{Tree: 7}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil || s.Status().Installations != 1 || p.counts["close"] != 2 || p.counts["ack"] != 1 {
		t.Fatal(err, p.counts, s.Status())
	}
}
