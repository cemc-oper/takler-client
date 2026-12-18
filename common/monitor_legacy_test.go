package common

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"
)

func TestLegacyQueryCapabilitiesRejectMonitorFlag(t *testing.T) {
	raw, err := os.ReadFile("testdata/legacy_capabilities.json")
	if err != nil {
		t.Fatal(err)
	}
	caps, err := DecodeQueryV1(raw, "capabilities")
	if err != nil || *caps.(*QueryCapabilities) != fullTestCaps() {
		t.Fatalf("capabilities: %v, %v", caps, err)
	}
	extended := bytes.Replace(raw, []byte("{"), []byte(`{"monitor_v1":true,`), 1)
	if _, err := DecodeQueryV1(extended, "capabilities"); err == nil {
		t.Fatal("v1 accepted an unknown field")
	}
}

func TestLegacyQueryFullSnapshotCancellationAfterChunkFault(t *testing.T) {
	ref := map[string]any{"pointer": "/service/message", "blob_id": "blob", "total_bytes": 8, "sha256": strings.Repeat("a", 64)}
	page := fullTestPage(t, []string{"summary", "service"}, append(fullTestRow(), []any{ref}))
	page.Service = map[string]any{"message": map[string]any{"blob_id": "blob"}}
	fullTestSeal(t, &page)
	cancel := CancelFullSnapshotReply{Kind: "cancel_full_snapshot_reply", SchemaVersion: 1, Cancelled: true}
	fault := FullSnapshotChunk{Kind: "full_snapshot_chunk", SchemaVersion: 1, SessionID: "session", FullSnapshotID: "other", StateVersion: 5, AsOf: page.AsOf, BlobID: "blob", TotalBytes: 8, SHA256: strings.Repeat("a", 64), DataBase64: "QUJDREVGR0g=", Complete: true}
	client, transport := queryTestClient(t, fullTestCaps(), page, fault, cancel)
	view, err := client.ReadFullSnapshot(FullSnapshotSelection{FieldGroups: page.FieldGroups})
	if err == nil || view != nil {
		t.Fatalf("cross-lease chunk published: %v", view)
	}
	if got := strings.Join(transport.requests, ","); got != "capabilities_request,full_snapshot_request,full_snapshot_chunk_request,cancel_full_snapshot_request" {
		t.Fatal(got)
	}

	client, transport = queryTestClient(t, fullTestCaps(), fullTestPage(t, []string{"summary"}, fullTestRow()), cancel)
	stop := errors.New("consumer stopped")
	done, err := client.IterFullSnapshot(FullSnapshotSelection{FieldGroups: []string{"summary"}}, func(map[string]any) error { return stop })
	if done != nil || !errors.Is(err, stop) || transport.requests[len(transport.requests)-1] != "cancel_full_snapshot_request" {
		t.Fatalf("stop: %v %v %v", done, err, transport.requests)
	}
}

func TestLegacyQuerySyncRebuildsOnlyAfterHistoryExpires(t *testing.T) {
	reset := QueryReset{Kind: "reset", SchemaVersion: 1, SessionID: "session", QueryID: "query", SinceRevision: 6, ResetScope: "/", Reason: "history_expired"}
	fresh := sinceTestPage()
	*fresh.BaseRevision = 1031
	client, tr := queryTestClient(t, sinceTestPage(), fullTestCaps(), sinceTestDelta(0, true, 6), fullTestCaps(), reset, fresh)
	var out bytes.Buffer
	view, err := client.RunQuerySyncShow(QuerySelection{}, 2, 0, &out)
	if err != nil || view.Revision != 1031 || !strings.HasPrefix(out.String(), "# revision=1031 session=session\n") {
		t.Fatalf("sync: %v %v %q %v", view, err, out.String(), tr.requests)
	}
	if got := strings.Join(tr.requests, ","); got != "page_request,capabilities_request,since_request,capabilities_request,since_request,page_request" {
		t.Fatal(got)
	}
}
