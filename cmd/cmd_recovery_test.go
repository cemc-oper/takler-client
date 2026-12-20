package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRecoveryCommand(t *testing.T) {
	t.Setenv(TaklerConnectFile, "")
	t.Setenv("TAKLER_TRANSPORT", "http")
	t.Setenv("TAKLER_SECRET_FILE", "")
	t.Setenv("TAKLER_TLS_CA_FILE", "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/recovery/capabilities":
			_, _ = w.Write([]byte(`{"op":"supported","version":1,"instance":"00000000-0000-0000-0000-00abcdef0137","operations":["capabilities","inspect","operation"],"access":"operator","backend":"none","request_bytes":16384,"page_items":256,"page_bytes":262144}`))
		case "/v1/recovery/inspect":
			_, _ = w.Write([]byte(`{"op":"error","version":1,"flag":33,"operation":"","code":"stale_revision"}`))
		default:
			_, _ = w.Write([]byte("bad reply"))
		}
	}))
	defer srv.Close()
	host, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	run := func(code int, expect string, args ...string) {
		t.Helper()
		root := newCommandsBuilder().addAll().build().getCommand()
		var out bytes.Buffer
		root.SetOut(&out)
		root.SetArgs(append([]string{"recovery", "--host", host, "--port", port}, args...))
		err := root.ExecuteContext(context.Background())
		if (err == nil) != (code == 0) {
			t.Fatalf("%v: %v", args, err)
		}
		if err != nil {
			if actual, _ := exitStatusForError(err); actual != code {
				t.Fatalf("want %d: %v", code, err)
			}
		}
		if expect != "" {
			if !json.Valid(out.Bytes()) || !strings.Contains(out.String(), expect) {
				t.Fatalf("%v: %s", args, out.String())
			}
		} else if out.Len() != 0 {
			t.Fatal(out.String())
		}
	}
	run(0, "supported", "capabilities")
	run(1, "stale_revision", "inspect", "--cursor", "c1")
	run(1, "", "resolve", "--item", "*")
	run(1, "", "unknown")
	id := "00000000-0000-0000-0000-00abcdef0137"
	target := []string{"cancel", "--instance", id, "--generation", id, "--attempt", id, "--operation", id, "--reason", "withdraw"}
	run(1, "unsupported_backend", append(target, "--path", "/f/a")...)
	run(1, "", append(target, "--path", "/f/*")...)
	run(1, "", target...)
	run(3, "", "operation", "--operation", "00000000-0000-0000-0000-00abcdef0137")
	srv.Close()
	run(4, "", "capabilities")
}
