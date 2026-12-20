package common

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	pb "github.com/cemc-oper/takler-client/takler_protocol"
	"google.golang.org/protobuf/proto"
)

func recoveryExamples(t *testing.T) map[string][]byte {
	t.Helper()
	data, err := os.ReadFile("testdata/recovery_v1_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Methods map[string]string
		HTTP    struct{ Prefix string }
		Cases   []struct {
			ID, Raw        string
			Valid, Request bool
			Pad            int
			Exit           *int
		}
	}
	if err = json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(recoveryMethods, fixture.Methods) || RecoveryPrefix != fixture.HTTP.Prefix || len(pb.TaklerRecovery_ServiceDesc.Methods) != len(recoveryMethods) {
		t.Fatal("method mismatch")
	}
	for _, method := range pb.TaklerRecovery_ServiceDesc.Methods {
		found := false
		for _, name := range fixture.Methods {
			found = found || name == method.MethodName
		}
		if !found {
			t.Fatal(method.MethodName)
		}
	}
	examples := map[string][]byte{}
	for _, c := range fixture.Cases {
		raw := []byte(c.Raw)
		if c.Pad > len(raw) {
			raw = append(raw, bytes.Repeat([]byte(" "), c.Pad-len(raw))...)
		}
		if c.Valid {
			examples[c.ID] = raw
		}
		t.Run(c.ID, func(t *testing.T) {
			wrapped, err := proto.Marshal(&pb.RecoveryDocumentPayload{Json: raw})
			if err != nil {
				t.Fatal(err)
			}
			var payload pb.RecoveryDocumentPayload
			if err = proto.Unmarshal(wrapped, &payload); err != nil {
				t.Fatal(err)
			}
			for _, b := range [][]byte{raw, payload.Json} {
				m, err := DecodeRecoveryV1(b, c.Request, "")
				if (err == nil) != c.Valid {
					t.Fatalf("valid=%t, err=%v", c.Valid, err)
				}
				if !c.Valid {
					continue
				}
				if c.Exit != nil && ExitCodeForErrorCode(int32(m.number("flag"))) != *c.Exit {
					t.Fatal("exit code")
				}
				if _, err = DecodeRecoveryV1(b, !c.Request, ""); err == nil {
					t.Fatal("opposite direction")
				}
				if _, err = DecodeRecoveryV1(b, c.Request, "unexpected"); err == nil {
					t.Fatal("wrong method")
				}
				encoded, err := EncodeRecoveryV1(m, c.Request)
				if err != nil {
					t.Fatal(err)
				}
				got, err := DecodeRecoveryV1(encoded, c.Request, m["op"].(string))
				if err != nil || !reflect.DeepEqual(m, got) {
					t.Fatal("round trip")
				}
				m["version"] = 2
				if _, err = EncodeRecoveryV1(m, c.Request); err == nil {
					t.Fatal("mutated")
				}
			}
		})
	}
	return examples
}

func TestRecoveryV1(t *testing.T) {
	e := recoveryExamples(t)
	for cmd, id := range map[string]string{"capabilities": "supported", "inspect": "inventory", "confirm": "approved", "resolve": "resolved", "operation": "settled", "cancel": "accepted"} {
		req, err := DecodeRecoveryV1(e[cmd], true, cmd)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = recoveryResponseTo(req, e[id]); err != nil {
			t.Fatal(cmd, err)
		}
		other := e["inventory"]
		if cmd == "inspect" {
			other = e["supported"]
		}
		if _, err = recoveryResponseTo(req, other); err == nil {
			t.Fatal("unrelated reply")
		}
		if _, err = recoveryResponseTo(req, nil); err == nil {
			t.Fatal("empty reply")
		}
		if _, ok := req["operation"]; ok {
			req["operation"] = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
			if _, err = recoveryResponseTo(req, e[id]); err == nil {
				t.Fatal("mismatched operation")
			}
		}
	}
	cancel, _ := DecodeRecoveryV1(e["cancel"], true, "")
	cancel["reason"] = "bad\xff"
	if _, err := EncodeRecoveryV1(cancel, true); err == nil {
		t.Fatal("invalid UTF-8")
	}

	for _, key := range []string{"item", "action", "session", "operation", "proof"} {
		m, _ := DecodeRecoveryV1(e["resolve"], true, "")
		m[key] = "*"
		if _, err := EncodeRecoveryV1(m, true); err == nil {
			t.Fatal(key)
		}
	}
}
