package cmd

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/cemc-oper/takler-client/common"
)

func TestLegacyQueryShowPrintsOnlySummary(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/query/pages" || r.Method != "POST" {
			t.Errorf("unexpected call %s", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"kind":"page","schema_version":1,"session_id":"s","query_id":"q","snapshot_id":"x","base_revision":5,"as_of":"2026-10-08T00:00:00Z","expires_at":"2026-10-08T00:02:00Z","page_index":0,"complete":true,"next_cursor":null,"root_name":"root","flow_generations":{"/f":"g"},"nodes":[{"path":"/","node_kind":"bunch","type_id":"takler.bunch","status":"queued","suspended":false},{"path":"/f","node_kind":"flow","type_id":"takler.flow","status":"queued","suspended":false}]}`)
	}))
	defer server.Close()
	t.Setenv(common.EnvTransport, "http")
	t.Setenv(TaklerConnectFile, "")
	command := newShowCommand()
	var err error
	command.host, command.port, err = net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	output := captureStdout(t, func() { err = command.runCommand(nil, nil) })
	if err != nil || output != "# summary as_of=2026-10-08T00:00:00Z\n|- f [queued]\n" {
		t.Fatalf("show: %v %q", err, output)
	}
}
