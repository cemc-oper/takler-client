package common

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// MonitorOptions defaults to the entire public tree, 250 ms polling, a
// 15 second per-request timeout and two consecutive rebuilds. OnUpdate runs
// on the reader goroutine. Return promptly and never wait on the reader there.
type MonitorOptions struct {
	Selection         MonitorSelection
	Interval, Timeout time.Duration
	MaxRebuilds       *int
	OnUpdate          func(MonitorStatus, *MonitorView)
}

// MonitorStatus and the view from Snapshot describe the same instant.
// A zero Position has no installed version. InstalledAt precedes acknowledgement,
// CheckedAt follows it or a successful unchanged poll.
type MonitorStatus struct {
	State, Reason                                 string
	Stale, Legacy                                 bool
	Position, Target                              MonitorPosition
	InstalledAt, CheckedAt, PausedAt              time.Time
	Pages, Records, BytesReceived                 int
	ProofSHA256                                   string
	Installations, Reconnects, Rebuilds, Sequence int
}

type MonitorSession struct {
	mu                sync.Mutex
	ctx, cycle        context.Context
	cancel, interrupt context.CancelFunc
	paused            bool
	wanted, handled   uint64
	status            MonitorStatus
	view              *MonitorView
	changed, done     chan struct{}
	options           MonitorOptions
}

// OpenMonitor starts one cancellable reader on its own connection. Closing
// that connection cannot cancel or replay a command on the original client.
func (c *TaklerServiceClient) OpenMonitor(ctx context.Context, options MonitorOptions) (*MonitorSession, error) {
	wire, err := c.monitorWire()
	if err != nil {
		return nil, err
	}
	return startMonitor(ctx, options, wire)
}

func startMonitor(parent context.Context, options MonitorOptions, conn monitorConnection) (*MonitorSession, error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	selection := options.Selection.clone()
	if selection.ScopePath == "" {
		selection.ScopePath = "/"
	}
	if selection.FieldGroups == nil {
		selection.FieldGroups = monitorGroups
	}
	options.Selection = selection
	if options.Interval == 0 {
		options.Interval = 250 * time.Millisecond
	}
	if options.Timeout == 0 {
		options.Timeout = 15 * time.Second
	}
	limit := 2
	if options.MaxRebuilds != nil {
		limit = *options.MaxRebuilds
	}
	if options.Interval <= 0 || options.Interval >= 120*time.Second || options.Timeout <= 0 || options.Timeout > 15*time.Second || limit < 0 ||
		!utf8.ValidString(selection.ScopePath) || len(selection.ScopePath) > 4096 || !validQueryPath(selection.ScopePath) || !validQueryGroups(selection.FieldGroups, false) ||
		selection.Depth != nil && (*selection.Depth < 0 || *selection.Depth > 1<<31-1) {
		return nil, &MonitorError{"invalid_request"}
	}
	options.MaxRebuilds = &limit
	ctx, cancel := context.WithCancel(parent)
	cycle, interrupt := context.WithCancel(ctx)
	s := &MonitorSession{ctx: ctx, cancel: cancel, cycle: cycle, interrupt: interrupt, options: options, status: MonitorStatus{State: "opening", Stale: true}, changed: make(chan struct{}), done: make(chan struct{})}
	worker := &monitorWorker{session: s, conn: conn}
	go worker.run()
	return s, nil
}

func (s *MonitorSession) Snapshot() (MonitorStatus, *MonitorView) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status, s.view
}
func (s *MonitorSession) View() *MonitorView    { _, v := s.Snapshot(); return v }
func (s *MonitorSession) Status() MonitorStatus { st, _ := s.Snapshot(); return st }
func (s *MonitorSession) Done() <-chan struct{} { return s.done }

func (s *MonitorSession) running() error {
	switch s.status.State {
	case "failed", "unsupported", "denied":
		return &MonitorError{s.status.Reason}
	case "closed":
		return &MonitorError{"closed"}
	}
	return s.ctx.Err()
}

func (s *MonitorSession) wait(ctx context.Context, ready func() (bool, error)) (*MonitorView, error) {
	for {
		s.mu.Lock()
		if err := s.running(); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		if s.view != nil {
			ok, err := ready()
			if err != nil {
				s.mu.Unlock()
				return nil, err
			}
			if ok {
				v := s.view
				s.mu.Unlock()
				return v, nil
			}
		}
		next := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		case <-next:
		}
	}
}

func (s *MonitorSession) WaitReady(ctx context.Context) (*MonitorView, error) {
	return s.WaitNext(ctx, nil)
}
func (s *MonitorSession) WaitNext(ctx context.Context, previous *MonitorView) (*MonitorView, error) {
	return s.wait(ctx, func() (bool, error) { return !s.status.Stale && s.view != previous, nil })
}
func (s *MonitorSession) WaitUntil(ctx context.Context, sessionID string, p MonitorPosition) (*MonitorView, error) {
	return s.wait(ctx, func() (bool, error) {
		if s.view.sessionID != sessionID {
			return false, &MonitorError{"session_changed"}
		}
		return !s.status.Stale && s.status.State == "current" && s.view.position.Covers(p), nil
	})
}

func (s *MonitorSession) signal() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *MonitorSession) refreshTicket() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.running(); err != nil {
		return 0, err
	}
	s.wanted++
	s.signal()
	return s.wanted, nil
}
func (s *MonitorSession) RequestRefresh() error { _, err := s.refreshTicket(); return err }

// Refresh waits for a check begun after this request, even when unchanged.
// Requests coalesce. While paused, a manual refresh opens a one-shot reader.
func (s *MonitorSession) Refresh(ctx context.Context) (*MonitorView, error) {
	ticket, err := s.refreshTicket()
	if err != nil {
		return nil, err
	}
	return s.wait(ctx, func() (bool, error) { return s.handled >= ticket, nil })
}

func (s *MonitorSession) setPaused(paused bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.running(); err != nil {
		return err
	}
	if paused != s.paused {
		s.paused = paused
		s.interrupt()
		s.cycle, s.interrupt = context.WithCancel(s.ctx)
		s.status.Stale = true
		s.signal()
	}
	return nil
}
func (s *MonitorSession) Pause() error  { return s.setPaused(true) }
func (s *MonitorSession) Resume() error { return s.setPaused(false) }

// Close cancels any active request, drops the cached view and waits for the
// bounded close attempt. Callers owning views must also discard them on denial.
func (s *MonitorSession) Close() error {
	s.cancel()
	s.mu.Lock()
	s.dropLocked()
	s.status.State, s.status.Stale = "closed", true
	s.signal()
	s.mu.Unlock()
	select {
	case <-s.done:
		return nil
	case <-time.After(5 * time.Second):
		return context.DeadlineExceeded
	}
}

func (s *MonitorSession) dropLocked() {
	s.view = nil
	st := &s.status
	st.Position, st.Target = MonitorPosition{}, MonitorPosition{}
	st.InstalledAt, st.CheckedAt = time.Time{}, time.Time{}
	st.Pages, st.Records, st.BytesReceived = 0, 0, 0
	st.ProofSHA256 = ""
}

// All network state is owned by one goroutine. Every new pause/resume epoch
// invalidates in-flight replies, including a late acknowledgement.
type monitorWorker struct {
	session *MonitorSession
	conn    monitorConnection
	cycle   context.Context
	address *monitorDocument
}

func (w *monitorWorker) publish(update func(*MonitorStatus)) error {
	s := w.session
	s.mu.Lock()
	if err := w.cycle.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	update(&s.status)
	s.status.Sequence++
	s.signal()
	status, view := s.status, s.view
	s.mu.Unlock()
	if notify := s.options.OnUpdate; notify != nil {
		notify(status, view)
	}
	return nil
}

func monitorDelay(ctx context.Context, delay time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
		return nil
	}
}

func (w *monitorWorker) call(req map[string]any) (*monitorDocument, error) {
	delay := 100 * time.Millisecond
	for {
		if err := w.cycle.Err(); err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(w.cycle, w.session.options.Timeout)
		reply, err := w.conn.request(ctx, req)
		cancel()
		if w.cycle.Err() != nil {
			return nil, w.cycle.Err()
		}
		if err != errMonitorTransport && !errors.Is(err, context.DeadlineExceeded) {
			if err == nil && reply.Op == "error" {
				return nil, &MonitorError{reply.Code}
			}
			return reply, err
		}
		if err = w.publish(func(st *MonitorStatus) {
			st.State, st.Stale, st.Reason = "disconnected", true, "transport_error"
			st.Reconnects++
		}); err != nil {
			return nil, err
		}
		w.conn.close()
		if err = monitorDelay(w.cycle, delay); err != nil {
			return nil, err
		}
		delay = min(5*time.Second, delay*2)
		// Retry exactly the same read-only request, including batch proof.
	}
}

func (w *monitorWorker) release() {
	if w.address != nil {
		ctx, cancel := context.WithTimeout(context.Background(), min(2*time.Second, w.session.options.Timeout))
		_, _ = w.conn.request(ctx, w.address.request("close"))
		cancel()
		w.address = nil
	}
	w.conn.close()
}

func (w *monitorWorker) sync() error {
	s := w.session
	var previous *MonitorView
	var request map[string]any
	if w.address == nil {
		reply, err := w.call(map[string]any{"version": 1, "op": "capabilities"})
		if err != nil {
			return err
		}
		if reply.Op != "supported" {
			return errMonitorBatch
		}
		var id [24]byte
		if _, err = rand.Read(id[:]); err != nil {
			return &MonitorError{"reader_error"}
		}
		request = map[string]any{"version": 1, "op": "open", "selection": s.options.Selection, "request_id": hex.EncodeToString(id[:])}
	} else {
		previous = s.View()
		if previous == nil {
			return context.Canceled
		}
		request = w.address.request("poll")
		request["position"] = previous.position
	}
	h, err := w.call(request)
	if err != nil {
		return err
	}
	if h.Op == "unchanged" {
		if previous == nil || !h.matches(w.address) || h.Position != previous.position {
			return errMonitorBatch
		}
	} else {
		if h.Op != "batch" || h.SelectionHash != s.options.Selection.digest() {
			return errMonitorBatch
		}
		if w.address == nil {
			w.address = h
		}
		if err = w.publish(func(st *MonitorStatus) {
			st.State, st.Target = "receiving", h.Target
			st.Pages, st.Records, st.BytesReceived = 0, 0, 0
			st.ProofSHA256 = ""
		}); err != nil {
			return err
		}
		view, ack, err := receiveMonitorBatch(h, s.options.Selection, previous, w.call, func(pages, records, size int) {
			_ = w.publish(func(st *MonitorStatus) {
				st.State = "receiving"
				st.Pages, st.Records, st.BytesReceived = pages, records, size
			})
		})
		if err != nil {
			return err
		}
		if err = w.publish(func(st *MonitorStatus) {
			s.view = view
			st.State, st.Stale, st.Reason = "confirming", false, ""
			st.InstalledAt, st.Position = time.Now(), view.position
			st.ProofSHA256 = ack["proof"].(monitorProof).SHA256
			st.Installations++
		}); err != nil {
			return err
		}
		reply, err := h.get(w.call, ack, "acked")
		if err != nil {
			return err
		}
		if reply.Position != view.position {
			return errMonitorBatch
		}
	}
	return w.publish(func(st *MonitorStatus) {
		st.State, st.Stale, st.Reason = "current", false, ""
		st.CheckedAt, st.PausedAt = time.Now(), time.Time{}
	})
}

func monitorReset(reason string) bool {
	switch reason {
	case "expired", "batch_expired", "history_lost", "session_changed", "pending_keys", "pending_bytes", "cancelled", "stopped", "not_ready":
		return true
	}
	return false
}

func (w *monitorWorker) next(delay time.Duration, paused bool) (uint64, error) {
	s := w.session
	var timer <-chan time.Time
	if !paused && delay > 0 {
		timer = time.After(delay)
	}
	for {
		s.mu.Lock()
		ticket, handled, wake := s.wanted, s.handled, s.changed
		s.mu.Unlock()
		if ticket != handled || (!paused && delay <= 0) {
			return ticket, w.cycle.Err()
		}
		select {
		case <-w.cycle.Done():
			return 0, w.cycle.Err()
		case <-wake:
		case <-timer:
			delay = 0
		}
	}
}

func (w *monitorWorker) runCycle(paused bool) error {
	s := w.session
	var failures int
	var delay time.Duration
	for w.cycle.Err() == nil {
		if paused {
			if w.address != nil {
				w.release()
			}
			if err := w.publish(func(st *MonitorStatus) { st.State, st.Stale, st.PausedAt = "paused", true, time.Now() }); err != nil {
				return err
			}
		} else if s.Status().State == "paused" {
			if err := w.publish(func(st *MonitorStatus) { st.State, st.Stale = "opening", true }); err != nil {
				return err
			}
		}
		ticket, err := w.next(delay, paused)
		if err != nil {
			return err
		}
		started, opening := time.Now(), w.address == nil
		err = w.sync()
		if err != nil {
			var failure *MonitorError
			if !errors.As(err, &failure) || !monitorReset(failure.Code) || failures >= *s.options.MaxRebuilds {
				return err
			}
			failures++
			if err = w.publish(func(st *MonitorStatus) {
				st.State, st.Reason, st.Stale = "rebuilding", failure.Code, true
				st.Rebuilds++
				if failure.Code == "session_changed" {
					s.dropLocked()
				}
			}); err != nil {
				return err
			}
			w.release()
			if err = monitorDelay(w.cycle, 100*time.Millisecond<<min(failures-1, 4)); err != nil {
				return err
			}
			delay = 0
			continue
		}
		s.mu.Lock()
		if w.cycle.Err() == nil {
			s.handled = ticket
			s.signal()
		}
		s.mu.Unlock()
		delay = 0
		if !opening {
			failures = 0
			delay = s.options.Interval - time.Since(started)
		}
	}
	return w.cycle.Err()
}

func (w *monitorWorker) fail(err error) error {
	reason := "invalid_response"
	var failure *MonitorError
	if errors.As(err, &failure) {
		reason = failure.Code
	}
	if err == errMonitorLegacy {
		reason = "unsupported_capability"
	}
	return w.publish(func(st *MonitorStatus) {
		st.Reason, st.Legacy, st.Stale = reason, err == errMonitorLegacy, true
		switch {
		case reason == "permission_denied":
			st.State = "denied"
		case strings.HasPrefix(reason, "unsupported_"):
			st.State = "unsupported"
		default:
			st.State = "failed"
		}
		if st.State != "failed" || reason == "scope_missing" || reason == "session_changed" || reason == "selection_changed" {
			w.session.dropLocked()
		}
	})
}

func (w *monitorWorker) run() {
	s := w.session
	defer close(s.done)
	defer w.release()
	for s.ctx.Err() == nil {
		s.mu.Lock()
		w.cycle = s.cycle
		paused := s.paused
		s.mu.Unlock()
		err := w.runCycle(paused)
		if w.cycle.Err() == nil && w.fail(err) == nil {
			return
		}
		if s.ctx.Err() == nil {
			w.release()
		}
	}
	s.mu.Lock()
	s.dropLocked()
	s.status.State, s.status.Stale = "closed", true
	s.signal()
	s.mu.Unlock()
}
