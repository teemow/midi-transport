package midicontrol

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// deviceHeader is the header the tests' deviceOf reads; a real server tells
// the device by its own means.
const deviceHeader = "X-Test-Device"

// events records the receiver's callbacks in order.
type events struct {
	mu   sync.Mutex
	list []string
}

func (e *events) add(s string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.list = append(e.list, s)
}

func (e *events) get() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.list)
}

// controlServer serves mux and signals on the returned channel each time a
// /midi-control handler has returned (its deferred disconnect included), so a
// test can wait for a read loop to end instead of sleeping.
func controlServer(t *testing.T, mux *http.ServeMux) (wsURL string, ended <-chan struct{}) {
	t.Helper()
	done := make(chan struct{}, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r)
		done <- struct{}{}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/midi-control", done
}

func dialBrain(t *testing.T, ctx context.Context, wsURL, device string) *websocket.Conn {
	t.Helper()
	var opts *websocket.DialOptions
	if device != "" {
		opts = &websocket.DialOptions{HTTPHeader: http.Header{deviceHeader: {device}}}
	}
	c, _, err := websocket.Dial(ctx, wsURL, opts)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.CloseNow() })
	return c
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitEnded(t *testing.T, ended <-chan struct{}) {
	t.Helper()
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a read loop to end")
	}
}

func readCommand(t *testing.T, ctx context.Context, c *websocket.Conn) Command {
	t.Helper()
	_, data, err := c.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var cmd Command
	if err := json.Unmarshal(data, &cmd); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return cmd
}

// TestReplacedBrainIsClosed: a newer brain connects while the old one's read
// loop still runs. The hub closes the old socket with a normal close naming
// the replacement, the old loop's late end does not report "no brain", and
// commands reach the newer brain.
func TestReplacedBrainIsClosed(t *testing.T) {
	hub := NewHub()
	var ev events
	endedGenerations := make(chan uint64, 2)
	mux := http.NewServeMux()
	Register(mux, hub, Callbacks{
		OnConnect:        func(remote string) { ev.add("connect " + remote) },
		OnDisconnect:     func(remote string) { ev.add("disconnect " + remote) },
		OnPeerDisconnect: func(_ string, g uint64) { endedGenerations <- g },
	})
	wsURL, ended := controlServer(t, mux)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	oldBrain := dialBrain(t, ctx, wsURL, "")
	waitFor(t, "the first brain", func() bool { return len(ev.get()) == 1 })
	newBrain := dialBrain(t, ctx, wsURL, "")
	waitFor(t, "the second brain", func() bool { return len(ev.get()) == 2 })

	_, _, err := oldBrain.Read(ctx)
	var ce websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != websocket.StatusNormalClosure || ce.Reason != CloseReasonReplaced {
		t.Fatalf("old brain read = %v, want a normal close %q", err, CloseReasonReplaced)
	}
	waitEnded(t, ended) // the old brain's read loop
	if len(endedGenerations) != 1 || <-endedGenerations != 1 {
		t.Fatal("missing disconnect for replaced generation 1")
	}

	got := ev.get()
	if len(got) != 2 || !strings.HasPrefix(got[0], "connect ") || !strings.HasPrefix(got[1], "connect ") {
		t.Fatalf("callbacks = %q, want two connects and no disconnect", got)
	}
	if !hub.Connected() || "connect "+hub.Remote() != got[1] {
		t.Fatalf("hub connected=%v remote=%q, want the newer brain (%s)", hub.Connected(), hub.Remote(), got[1])
	}
	if err := hub.Send(ctx, Command{Type: "cc", Channel: 1, Controller: 7, Value: 99}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if cmd := readCommand(t, ctx, newBrain); cmd.Controller != 7 || cmd.Value != 99 {
		t.Fatalf("newer brain got %+v", cmd)
	}

	// The newer brain leaving does report it.
	_ = newBrain.Close(websocket.StatusNormalClosure, "done")
	waitEnded(t, ended)
	if got := ev.get(); len(got) != 3 || got[2] != "disconnect "+strings.TrimPrefix(got[1], "connect ") {
		t.Fatalf("callbacks = %q, want the newer brain's disconnect last", got)
	}
	if hub.Connected() {
		t.Fatal("hub still connected after the newer brain left")
	}
}

// TestOldBrainEndsFirst: the old brain's read loop ends before a newer one
// connects. Its disconnect is reported, and the newer brain is then the hub's.
func TestOldBrainEndsFirst(t *testing.T) {
	hub := NewHub()
	var ev events
	mux := http.NewServeMux()
	Register(mux, hub, Callbacks{
		OnConnect:    func(string) { ev.add("connect") },
		OnDisconnect: func(string) { ev.add("disconnect") },
	})
	wsURL, ended := controlServer(t, mux)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	oldBrain := dialBrain(t, ctx, wsURL, "")
	waitFor(t, "the first brain", func() bool { return len(ev.get()) == 1 })
	_ = oldBrain.Close(websocket.StatusNormalClosure, "done")
	waitEnded(t, ended)
	if hub.Connected() {
		t.Fatal("hub still connected after the only brain left")
	}

	newBrain := dialBrain(t, ctx, wsURL, "")
	waitFor(t, "the second brain", func() bool { return len(ev.get()) == 3 })
	if got := ev.get(); !slices.Equal(got, []string{"connect", "disconnect", "connect"}) {
		t.Fatalf("callbacks = %q", got)
	}
	if err := hub.Send(ctx, Command{Type: "pc", Channel: 2, Program: 4}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if cmd := readCommand(t, ctx, newBrain); cmd.Type != "pc" || cmd.Program != 4 {
		t.Fatalf("newer brain got %+v", cmd)
	}
}
