package midicontrol

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestReleaseDuringStall(t *testing.T) {
	h := NewHub()
	mux := http.NewServeMux()
	Register(mux, h, Callbacks{})
	url, _ := controlServer(t, mux)
	c := liveBrain(t, h, url, "")
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	h.mu.Lock()
	p := h.peer
	h.mu.Unlock()
	// Hold the actual WebSocket writer. This stalls the next Write without
	// depending on TCP buffer sizes or the speed of the test machine.
	stall, err := p.conn.Writer(ctx, websocket.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if stall != nil {
			_ = stall.Close()
		}
	}()

	req := fixture[LiveRouter](t, "liveRouter")
	stalled, stop := context.WithCancel(ctx)
	defer stop()
	results := make(chan error, queueDepth+1)
	go func() {
		_, err := h.SetLiveRouter(stalled, req)
		results <- err
	}()
	waitFor(t, "switch in Write", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(p.pending) == 1 && len(p.queue) == 0
	})
	for range queueDepth {
		go func() { results <- h.Send(stalled, Command{Type: "cc", Channel: 1, Controller: 7}) }()
	}
	waitFor(t, "controller flood", func() bool { return len(p.queue) == queueDepth })
	if err := h.Send(ctx, Command{Type: "noteOn", Velocity: 90}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("ordinary queue should be full: %v", err)
	}

	releases := []Command{
		{Type: "noteOff", Channel: 1, Note: 61},
		{Type: "noteOn", Channel: 1, Note: 62, Velocity: 0},
		{Type: "cc", Channel: 1, Controller: 120},
		{Type: "cc", Channel: 1, Controller: 123},
		{Type: "cc", Channel: 1, Controller: 64, Value: 0},
	}
	sent := make(chan error, len(releases))
	for i, release := range releases {
		go func() { sent <- h.Send(stalled, release) }()
		waitFor(t, "release admitted", func() bool { return len(p.queue) == queueDepth+i+1 })
	}
	stop()
	for range queueDepth + 1 {
		if err := <-results; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled caller: %v", err)
		}
	}
	for range releases {
		if err := <-sent; !errors.Is(err, context.Canceled) {
			t.Fatalf("release caller: %v", err)
		}
	}

	if err := stall.Close(); err != nil {
		t.Fatal(err)
	}
	stall = nil
	if _, _, err := c.Read(ctx); err != nil { // the empty stall message
		t.Fatal(err)
	}
	var got LiveRouter
	if err := wsjson.Read(ctx, c, &got); err != nil || got.RequestID != req.RequestID {
		t.Fatalf("in-flight request %+v: %v", got, err)
	}
	for _, want := range releases {
		if got := readCommand(t, ctx, c); got != want {
			t.Fatalf("release %+v, want %+v", got, want)
		}
	}
	writeFrame(t, c, fixture[LiveRouterApplied](t, "liveRouterApplied"))
	waitFor(t, "late receipt after stall", func() bool {
		st := h.Status()
		return st.Generation == 1 && st.Hello != nil && st.Hello.Revision == 1
	})
}

func TestReleaseWaitsForRoom(t *testing.T) {
	h := NewHub()
	p := &peer{queue: make(chan write, 1), done: make(chan struct{})}
	h.peer = p
	p.queue <- write{}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := h.Send(ctx, Command{Type: "noteOff"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("full release reserve should wait for caller deadline: %v", err)
	}
}

func TestReleaseAfterCancellation(t *testing.T) {
	h := NewHub()
	mux := http.NewServeMux()
	Register(mux, h, Callbacks{})
	url, _ := controlServer(t, mux)
	c := liveBrain(t, h, url, "")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	expired, stop := context.WithCancel(ctx)
	stop()
	for _, cmd := range []Command{
		{Type: "noteOn", Channel: 1, Note: 62, Velocity: 90},
		{Type: "cc", Channel: 1, Controller: 66, Value: 64},
		{Type: TypePitchBend, Channel: 1, Value: PitchBendCentre + 1},
		{Type: TypeChannelPressure, Channel: 1, Value: 1},
	} {
		if err := h.Send(expired, cmd); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled ordinary command %+v: %v", cmd, err)
		}
	}
	for _, cmd := range []Command{
		{Type: "noteOff", Channel: 1, Note: 61},
		{Type: "cc", Channel: 1, Controller: 66, Value: 63},
		{Type: TypePitchBend, Channel: 1, Value: PitchBendCentre},
		{Type: TypeChannelPressure, Channel: 1, Value: 0},
	} {
		if err := h.Send(expired, cmd); err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("cleanup %+v: %v", cmd, err)
		}
		if got := readCommand(t, ctx, c); got != cmd {
			t.Fatalf("cleanup %+v, want %+v", got, cmd)
		}
	}
}

func TestDeadSocketWriteIsDisconnected(t *testing.T) {
	mux := http.NewServeMux()
	Register(mux, NewHub(), Callbacks{})
	url, _ := controlServer(t, mux)
	c := dialBrain(t, t.Context(), url, "")
	_ = c.CloseNow()
	// Use a hub without a read loop so the write, rather than a racing
	// deferred disconnect, is guaranteed to report the dead socket.
	h := NewHub()
	h.Connect("closed", c)
	defer h.Disconnect(c)
	if err := h.Send(t.Context(), Command{Type: "noteOff"}); !errors.Is(err, ErrDisconnected) {
		t.Fatalf("dead socket: %v", err)
	}
}
