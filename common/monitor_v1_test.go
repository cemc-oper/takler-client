package common

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"testing"

	pb "github.com/cemc-oper/takler-client/takler_protocol"
	"google.golang.org/protobuf/proto"
)

func TestMonitorWire(t *testing.T) {
	if pb.TaklerQuery_Monitor_FullMethodName != "/takler_protocol.TaklerQuery/Monitor" {
		t.Fatal("monitor route changed")
	}
	raw, err := os.ReadFile("testdata/monitor_v1_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Cases []struct {
			ID, Raw        string
			Request, Valid bool
		}
	}
	if err = json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	var selection, hash string
	for _, row := range fixture.Cases {
		t.Run(row.ID, func(t *testing.T) {
			wire, err := proto.Marshal(&pb.QueryDocumentPayload{Json: []byte(row.Raw)})
			if err != nil {
				t.Fatal(err)
			}
			var payload pb.QueryDocumentPayload
			if err = proto.Unmarshal(wire, &payload); err != nil {
				t.Fatal(err)
			}
			doc, err := decodeMonitor(payload.Json, row.Request)
			var typed *MonitorError
			if (err == nil) != row.Valid || err != nil && !errors.As(err, &typed) {
				t.Fatalf("valid=%v error=%v", row.Valid, err)
			}
			if !row.Valid {
				return
			}
			if _, err := decodeMonitor(payload.Json, !row.Request); err == nil {
				t.Fatal("wrong direction")
			}
			switch row.ID {
			case "open":
				selection = doc.Selection.digest()
			case "page":
				hash = doc.SelectionHash
			case "batch":
				if doc.Target.Tree != 9007199254740993 {
					t.Fatal("lost precision")
				}
			case "error":
				if doc.Code != "expired" {
					t.Fatal(doc.Code)
				}
			}
		})
	}
	if selection == "" || selection != hash {
		t.Fatal("selection hash mismatch")
	}
}

func TestMonitorWireLimit(t *testing.T) {
	raw := []byte(`{"op":"capabilities","version":1}`)
	for _, extra := range []int{-1, 0, 1} {
		padded := append(raw, bytes.Repeat([]byte(" "), QueryMaxPageBytes+extra-len(raw))...)
		_, err := decodeMonitor(padded, true)
		if (err == nil) != (extra <= 0) {
			t.Fatal(extra, err)
		}
	}
}
