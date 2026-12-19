package midicontrol

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestAppliedTiming(t *testing.T) {
	a := fixture[LiveRouterApplied](t, "liveRouterApplied")
	transport, render, receipt, ok := a.Timing(2 * time.Millisecond)
	if !ok || transport != 500*time.Microsecond || render != time.Millisecond || receipt != 500*time.Microsecond {
		t.Fatalf("timing = %v %v %v, %v", transport, render, receipt, ok)
	}
	for _, bad := range []LiveRouterApplied{
		{}, {ReceivedNS: 3, RenderNS: 2, SentNS: 4}, {ReceivedNS: 1, RenderNS: 3, SentNS: 2}, a,
	} {
		if _, _, _, ok := bad.Timing(time.Microsecond); ok {
			t.Fatalf("accepted invalid timing %+v", bad)
		}
	}
}

// timedPeer runs a simulated 48 kHz render clock across a real TCP
// WebSocket. After adopting the route the peer waits for a receipt poll.
func timedPeer(ctx context.Context, c *websocket.Conn, frames, requests int) error {
	origin := time.Now()
	now := func() uint64 { return uint64(time.Since(origin)) }
	quantum := time.Duration(frames) * time.Second / 48000
	const poll = 500 * time.Microsecond
	for requests > 0 {
		var req LiveRouter
		if err := wsjson.Read(ctx, c, &req); err != nil {
			return err
		}
		if req.Type != LiveRouterType {
			continue
		}
		ack := LiveRouterApplied{Type: LiveRouterAppliedType, SessionID: req.SessionID,
			RequestID: req.RequestID, Target: req.Target, Revision: req.ExpectedRevision + 1,
			Zones: req.Zones, ReceivedNS: now()}
		time.Sleep(quantum - time.Since(origin)%quantum)
		ack.RenderNS = now()
		ack.RenderSample = int64(ack.RenderNS * 48000 / 1e9)
		time.Sleep(poll - time.Since(origin)%poll)
		ack.SentNS = now()
		if err := wsjson.Write(ctx, c, ack); err != nil {
			return err
		}
		requests--
	}
	return nil
}

// Each sender has its own note and waits for its writes, like independent
// tracks sharing a peer. Stop only between bursts to finish each note pair.
func midiLoad(ctx, load context.Context, h *Hub, note int) error {
	tick := time.NewTicker(6 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-load.Done():
			return nil
		case <-tick.C:
			for _, cmd := range []Command{
				{Type: "noteOn", Channel: 2, Note: note, Velocity: 100},
				{Type: "cc", Channel: 2, Controller: 7, Value: 80},
				{Type: "cc", Channel: 2, Controller: 1, Value: 60},
				{Type: "noteOff", Channel: 2, Note: note},
			} {
				if err := h.Send(ctx, cmd); err != nil {
					return err
				}
			}
		}
	}
}

// Hold an open WebSocket frame until a switch queues behind at least four
// MIDI frames. Include the wait for the writer in the measured round trip.
func queuedSwitch(t *testing.T, ctx context.Context, h *Hub, req LiveRouter) (LiveRouterApplied, time.Duration) {
	t.Helper()
	h.mu.Lock()
	p := h.peer
	h.mu.Unlock()
	gate, err := p.conn.Writer(ctx, websocket.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.Write([]byte(`{"type":"cc","channel":2,"controller":7,"value":80}`)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "MIDI backlog", func() bool { return len(p.queue) >= 4 })
	result := make(chan outcome, 1)
	start := time.Now()
	go func() {
		ack, err := h.SetLiveRouter(ctx, req)
		result <- outcome{ack, err}
	}()
	waitFor(t, "queued switch", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(p.pending) == 1
	})
	if err := gate.Close(); err != nil {
		t.Fatal(err)
	}
	got := <-result
	if got.err != nil {
		t.Fatal(got.err)
	}
	return got.ack, time.Since(start)
}

// TestLiveRouterTiming measures an independent MIDI load and a forced
// backlog on every eighth switch. No iPad or audio is involved.
func TestLiveRouterTiming(t *testing.T) {
	for _, frames := range []int{64, 128} {
		t.Run(fmt.Sprint(frames), func(t *testing.T) {
			h := NewHub()
			mux := http.NewServeMux()
			Register(mux, h, Callbacks{})
			url, _ := controlServer(t, mux)
			c := liveBrain(t, h, url, "")
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			const n = 128
			done := make(chan error, 1)
			go func() { done <- timedPeer(ctx, c, frames, n) }()
			load, stop := context.WithCancel(ctx)
			defer stop()
			const senders = 6
			midi := make(chan error, senders)
			for i := range senders {
				go func() { midi <- midiLoad(ctx, load, h, 60+i) }()
			}
			req := fixture[LiveRouter](t, "liveRouter")
			req.RequestID = ""
			var total, transport, render, receipt [n]time.Duration
			for i := range total {
				var ack LiveRouterApplied
				if i%8 == 0 {
					ack, total[i] = queuedSwitch(t, ctx, h, req)
				} else {
					start := time.Now()
					var err error
					ack, err = h.SetLiveRouter(ctx, req)
					total[i] = time.Since(start)
					if err != nil {
						t.Fatal(err)
					}
				}
				var ok bool
				transport[i], render[i], receipt[i], ok = ack.Timing(total[i])
				if !ok {
					t.Fatalf("missing intervals for %+v (%v)", ack, total[i])
				}
				req.ExpectedRevision = ack.Revision
			}
			stop()
			for range senders {
				if err := <-midi; err != nil {
					t.Fatal(err)
				}
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			sent := h.Status().Sent - n
			if sent < n {
				t.Fatalf("insufficient load: only %d MIDI frames in %d switches", sent, n)
			}
			t.Logf("%d switches (%d behind a forced backlog), %d senders, %d MIDI frames", n, n/8, senders, sent)
			report := func(name string, d []time.Duration) time.Duration {
				slices.Sort(d)
				p95 := d[(95*n+99)/100-1]
				t.Logf("%s: median %v, p95 %v, worst %v", name, (d[n/2-1]+d[n/2])/2, p95, d[n-1])
				return p95
			}
			report("transport", transport[:])
			report("peer receive to render", render[:])
			report("render to reply", receipt[:])
			if p95 := report("round trip", total[:]); p95 >= 50*time.Millisecond {
				t.Errorf("request to acknowledgement p95 %v, want <50ms", p95)
			}
		})
	}
}
