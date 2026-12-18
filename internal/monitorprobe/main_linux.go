// Private Linux integration probe. Its JSON lines contain reader identities.
// Supply a fresh owner-only directory if any records should be persisted.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cemc-oper/takler-client/common"
	pb "github.com/cemc-oper/takler-client/takler_protocol"
	"golang.org/x/sys/unix"
)

func now() int64 {
	var value unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC_RAW, &value); err != nil {
		panic(err)
	}
	return value.Nano()
}

type probe struct {
	mu             sync.Mutex
	out            *json.Encoder
	dir            string
	all, armed     bool
	targets, saved map[int]bool
}

func (p *probe) dump(index int, view *common.MonitorView) bool {
	if p.dir == "" || view == nil {
		return false
	}
	if p.saved[index] {
		return true
	}
	name := filepath.Join(p.dir, fmt.Sprintf("installed-%06d.ndjson", index))
	file, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return false
	}
	buf := bufio.NewWriterSize(file, 256<<10)
	_, err = view.WriteTo(buf)
	if err == nil {
		err = buf.Flush()
	}
	closed := file.Close()
	p.saved[index] = err == nil && closed == nil
	return p.saved[index]
}

func (p *probe) emit(kind string, at int64, st common.MonitorStatus, v *common.MonitorView, ok bool) {
	record := map[string]any{"event": kind, "ns": at, "state": st.State, "reason": st.Reason, "stale": st.Stale, "legacy": st.Legacy, "position": st.Position, "target": st.Target, "index": st.Installations, "pages": st.Pages, "records": st.Records, "bytes": st.BytesReceived, "proof": st.ProofSHA256, "reconnects": st.Reconnects, "rebuilds": st.Rebuilds, "sequence": st.Sequence, "ok": ok}
	if v != nil {
		record["session_id"], record["monitor_id"], record["selection_hash"] = v.SessionID(), v.MonitorID(), v.SelectionHash()
		record["nodes"], record["estimated_bytes"], record["as_of"] = v.Len(), v.EstimatedBytes(), v.AsOf()
	}
	if err := p.out.Encode(record); err != nil {
		os.Exit(2)
	}
}

func (p *probe) update(st common.MonitorStatus, v *common.MonitorView) {
	at := now()
	if st.State == "receiving" && st.Pages > 1 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.emit("update", at, st, v, true)
	if st.State == "confirming" && (p.all || p.armed || p.targets[st.Installations]) {
		p.armed = false
		ok := p.dump(st.Installations, v)
		p.emit("saved", now(), st, v, ok)
	}
}

func run() error {
	host := flag.String("host", "127.0.0.1", "server")
	port := flag.String("port", "33083", "port")
	transport := flag.String("transport", "grpc", "grpc or http")
	scope := flag.String("scope", "/", "subtree root")
	dir := flag.String("directory", "", "private directory for records")
	capture := flag.String("capture", "", "installation indices separated by commas, or all for small trees")
	interval := flag.Duration("interval", 250*time.Millisecond, "poll interval")
	timeout := flag.Duration("timeout", 15*time.Second, "per request timeout")
	flag.Parse()
	p := &probe{dir: *dir, out: json.NewEncoder(os.Stdout), targets: map[int]bool{}, saved: map[int]bool{}, all: *capture == "all"}
	if p.dir != "" {
		info, err := os.Lstat(p.dir)
		if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
			return fmt.Errorf("private directory required")
		}
	}
	if *capture != "" && p.dir == "" {
		return fmt.Errorf("missing capture directory")
	}
	if !p.all && *capture != "" {
		for _, raw := range strings.Split(*capture, ",") {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 {
				return fmt.Errorf("invalid target")
			}
			p.targets[n] = true
		}
	}
	client, err := common.NewTaklerServiceClient(*host, *port, *transport, common.SecurityLevels{})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.emit("open", now(), common.MonitorStatus{State: "opening", Stale: true}, nil, true)
	reader, err := client.OpenMonitor(ctx, common.MonitorOptions{Selection: common.MonitorSelection{ScopePath: *scope}, Interval: *interval, Timeout: *timeout, OnUpdate: p.update})
	if err != nil {
		return err
	}
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		command := scanner.Text()
		if command == "close" {
			break
		}
		ok := true
		switch command {
		case "refresh":
			ok = reader.RequestRefresh() == nil
		case "pause":
			ok = reader.Pause() == nil
		case "resume":
			ok = reader.Resume() == nil
		case "ping":
			_, err := common.CallCommand(client, "ping", common.KindQuery, &pb.PingRequest{}, common.Transport.RunRequestPing)
			ok = err == nil
		case "arm", "dump", "status":
		default:
			command = "invalid"
			ok = false
		}
		p.mu.Lock()
		st, v := reader.Snapshot()
		switch command {
		case "arm":
			p.armed = p.dir != ""
			ok = p.armed
		case "dump":
			ok = !st.Stale && p.dump(st.Installations, v)
		}
		p.emit(command, now(), st, v, ok)
		p.mu.Unlock()
	}
	start := now()
	err = reader.Close()
	var usage unix.Rusage
	if unix.Getrusage(unix.RUSAGE_SELF, &usage) != nil {
		return fmt.Errorf("resource accounting unavailable")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if writeErr := p.out.Encode(map[string]any{"event": "closed", "start_ns": start, "ns": now(), "ok": err == nil, "peak_kib": usage.Maxrss}); writeErr != nil {
		return writeErr
	}
	if err != nil {
		return err
	}
	return scanner.Err()
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "monitor probe failed")
		os.Exit(1)
	}
}
