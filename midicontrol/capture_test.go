package midicontrol

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// fakePeer is a brain that reads the server's frames on its own goroutine,
// so a test can write captures while commands keep arriving.
type fakePeer struct {
	t      *testing.T
	conn   *websocket.Conn
	frames chan []byte
	mu     sync.Mutex
}

func newFakePeer(t *testing.T, h *Hub, url, device string, hello *Hello) *fakePeer {
	t.Helper()
	old := h.Status().Generation
	p := &fakePeer{t: t, conn: dialBrain(t, t.Context(), url, device), frames: make(chan []byte, 256)}
	go func() {
		for {
			_, data, err := p.conn.Read(context.Background())
			if err != nil {
				close(p.frames)
				return
			}
			p.frames <- data
		}
	}()
	if hello != nil {
		p.write(*hello)
		waitFor(t, "hello", func() bool {
			st := h.Status()
			return st.Generation > old && st.Hello != nil
		})
	} else {
		waitFor(t, "connection", func() bool { return h.Status().Generation > old })
	}
	return p
}

func (p *fakePeer) write(frame any) {
	p.t.Helper()
	data, err := json.Marshal(frame)
	if err == nil {
		p.mu.Lock()
		err = p.conn.Write(p.t.Context(), websocket.MessageText, data)
		p.mu.Unlock()
	}
	if err != nil {
		p.t.Error(err) // also called from a test's goroutines
	}
}

// next returns the next frame of type typ, skipping others into skipped.
func (p *fakePeer) next(typ string, out any) {
	p.t.Helper()
	timeout := time.After(2 * time.Second)
	for {
		select {
		case data, ok := <-p.frames:
			if !ok {
				p.t.Fatalf("connection ended waiting for %s", typ)
			}
			var head struct{ Type string }
			_ = json.Unmarshal(data, &head)
			if head.Type != typ {
				continue
			}
			if err := json.Unmarshal(data, out); err != nil {
				p.t.Fatal(err)
			}
			return
		case <-timeout:
			p.t.Fatalf("timed out waiting for %s", typ)
		}
	}
}

func captureHub(t *testing.T) (*Hub, string, <-chan struct{}) {
	t.Helper()
	hub := NewHub()
	mux := http.NewServeMux()
	Register(mux, hub, Callbacks{})
	url, ended := controlServer(t, mux)
	return hub, url, ended
}

// startCapture runs StartCapture against p, answering with ready.
func startCapture(t *testing.T, h *Hub, p *fakePeer, ready CaptureReady) (*Capture, error) {
	t.Helper()
	type result struct {
		c   *Capture
		err error
	}
	done := make(chan result, 1)
	go func() {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		req := fixture[CaptureStart](t, "captureStart")
		req.Generation = 0 // the current connection's
		c, err := h.StartCapture(ctx, req)
		done <- result{c, err}
	}()
	var req CaptureStart
	p.next(CaptureStartType, &req)
	if req.Generation != h.Status().Generation {
		t.Fatalf("start %+v for generation %d", req, h.Status().Generation)
	}
	ready.Generation = req.Generation
	p.write(ready)
	r := <-done
	return r.c, r.err
}

func batch(t *testing.T, seq uint64, events int) MIDICapture {
	b := fixture[MIDICapture](t, "midiCapture")
	b.Seq = seq
	b.Entries = nil
	for i := range events {
		b.Entries = append(b.Entries, CaptureEntry{Sample: int64(seq*100) + int64(i), Event: &CapturedEvent{
			ID: seq*1000 + uint64(i), Revision: 1, Emitted: []CapturedMIDI{},
			Input: &CapturedMIDI{Bytes: []int{0x9F, 60, 100}, Channel: 16},
		}})
	}
	return b
}

func collect(t *testing.T, s *Subscription) (batches []uint64, end *CaptureResult) {
	t.Helper()
	timeout := time.After(2 * time.Second)
	for {
		select {
		case ev := <-s.Events():
			switch {
			case ev.Batch != nil:
				batches = append(batches, ev.Batch.Seq)
			case ev.End != nil:
				return batches, ev.End
			}
		case <-timeout:
			t.Fatal("timed out waiting for the end of the capture")
		}
	}
}

func TestCaptureWireContract(t *testing.T) {
	start := fixture[CaptureStart](t, "captureStart")
	ready := fixture[CaptureReady](t, "captureReady")
	refused := fixture[CaptureReady](t, "captureRefused")
	capture := fixture[MIDICapture](t, "midiCapture")
	stop := fixture[CaptureStop](t, "captureStop")
	end := fixture[CaptureEnd](t, "captureEnd")
	f := fixture[Footswitch](t, "footswitch")
	play := fixture[PlayAlong](t, "playAlong")
	hello := fixture[Hello](t, "hello")
	if start.Type != CaptureStartType || ready.Type != CaptureReadyType || refused.Error != ErrBusy ||
		capture.Type != MIDICaptureType || stop.Type != CaptureEndType || end.Type != CaptureEndType ||
		f.Type != FootswitchType || !f.valid() || play.Type != PlayAlongType || !play.Active ||
		!hello.Supports(CaptureFeature) || !hello.Supports(PlayAlongFeature) {
		t.Fatal("fixture types")
	}
	if !capture.valid() || int(end.Events) != 3 {
		t.Fatalf("capture fixture %+v", capture)
	}
	for _, bad := range []CaptureEntry{
		{Sample: 1},
		{Context: &CaptureContext{}, TransportEdge: &TransportEdge{}},
		{Event: &CapturedEvent{Input: &CapturedMIDI{Bytes: []int{256}, Channel: 1}}},
		{Event: &CapturedEvent{Emitted: []CapturedMIDI{{Bytes: []int{0x90, 1, 2}, Channel: 17}}}},
	} {
		if (MIDICapture{Entries: []CaptureEntry{bad}}).valid() {
			t.Errorf("accepted %+v", bad)
		}
	}
}

// TestCaptureCompletes: duplicate, reordered and stale batches; the
// server's stop overtakes the last batch; a clean take adds up.
func TestCaptureCompletes(t *testing.T) {
	hub, url, _ := captureHub(t)
	hello := fixture[Hello](t, "hello")
	hello.MaxFrameBytes = 1 << 20
	p := newFakePeer(t, hub, url, "", &hello)
	sub := hub.Subscribe(0)
	defer sub.Close()

	c, err := startCapture(t, hub, p, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}
	if c.Start().MaxFrameBytes != maxMessageBytes || c.Ready().RenderSample != 4096 {
		t.Fatalf("start %+v ready %+v", c.Start(), c.Ready())
	}
	if _, err := hub.StartCapture(t.Context(), fixture[CaptureStart](t, "captureStart")); !errors.Is(err, ErrBusy) {
		t.Fatalf("second take: %v", err)
	}

	gen := c.Start().Generation
	first := fixture[MIDICapture](t, "midiCapture")
	first.Generation = gen
	p.write(first)
	third := batch(t, 3, 2)
	third.Generation = gen
	p.write(third) // ahead of 2
	p.write(first) // duplicate
	other := batch(t, 2, 5)
	other.TakeID = "t0"
	other.Generation = gen
	p.write(other) // another take
	old := batch(t, 2, 5)
	old.Generation = gen - 1
	p.write(old) // a stale generation
	waitFor(t, "reordered batch held", func() bool { return c.Result().Duplicates == 1 && c.Result().Rejected == 2 })

	ended := make(chan CaptureResult, 1)
	go func() {
		res, err := c.End(t.Context(), 250*time.Millisecond)
		if err != nil {
			t.Error(err)
		}
		ended <- res
	}()
	var stop CaptureStop
	p.next(CaptureEndType, &stop)
	if stop.DrainMS != 250 || stop.TakeID != "t1" || stop.Generation != gen {
		t.Fatalf("stop %+v", stop)
	}
	second := batch(t, 2, 1)
	second.Generation = gen
	p.write(second) // the stop came before the last batch
	p.write(CaptureEnd{Type: CaptureEndType, TakeID: "t1", Generation: gen, LastSeq: 3, Events: 6})
	res := <-ended
	if !res.Complete || res.Reason != "" || res.Events != 6 || res.Batches != 3 || res.Duplicates != 1 || res.Rejected != 2 {
		t.Fatalf("result %+v", res)
	}
	seqs, end := collect(t, sub)
	if !reflect.DeepEqual(seqs, []uint64{1, 2, 3}) || !reflect.DeepEqual(*end, res) {
		t.Fatalf("delivered %v, end %+v", seqs, end)
	}
	if hub.Status().Capture != "" || hub.Status().Stale == 0 {
		t.Fatalf("status %+v", hub.Status())
	}
	// A late frame of a finished take is stale.
	p.write(second)
	waitFor(t, "late frame", func() bool { return hub.Status().Stale >= 3 })
}

func TestCaptureEmptyTakeAndLostFinalBatch(t *testing.T) {
	hub, url, _ := captureHub(t)
	hello := fixture[Hello](t, "hello")
	p := newFakePeer(t, hub, url, "", &hello)

	end := func(c *Capture, final CaptureEnd) CaptureResult {
		t.Helper()
		ended := make(chan CaptureResult, 1)
		go func() {
			res, _ := c.End(t.Context(), 0)
			ended <- res
		}()
		var stop CaptureStop
		p.next(CaptureEndType, &stop)
		final.Type, final.TakeID, final.Generation = CaptureEndType, "t1", stop.Generation
		p.write(final)
		return <-ended
	}

	c, err := startCapture(t, hub, p, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}
	if res := end(c, CaptureEnd{}); !res.Complete || res.Events != 0 || res.LastSeq != 0 {
		t.Fatalf("empty take %+v", res)
	}

	c, err = startCapture(t, hub, p, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}
	b := batch(t, 1, 2)
	b.Generation = c.Start().Generation
	p.write(b)
	res := end(c, CaptureEnd{LastSeq: 2, Events: 3})
	if res.Complete || res.Reason != CaptureGap || !reflect.DeepEqual(res.Missing, []uint64{2}) || res.Events != 2 {
		t.Fatalf("lost final batch %+v", res)
	}

	c, err = startCapture(t, hub, p, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}
	b.Generation = c.Start().Generation
	b.Drops = 4
	p.write(b)
	if res := end(c, CaptureEnd{LastSeq: 1, Events: 2, Drops: 4}); res.Complete || res.Reason != CapturePeerDrops {
		t.Fatalf("peer drops %+v", res)
	}

	c, err = startCapture(t, hub, p, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}
	b.Drops = 0
	p.write(b)
	if res := end(c, CaptureEnd{LastSeq: 1, Events: 3}); res.Complete || res.Reason != CaptureCountDiffers {
		t.Fatalf("count %+v", res)
	}

	// The peer ends a take itself (its render resources went away).
	c, err = startCapture(t, hub, p, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}
	p.write(CaptureEnd{Type: CaptureEndType, TakeID: "t1", Generation: c.Start().Generation, Reason: "deallocated"})
	<-c.Done()
	if res := c.Result(); res.Complete || res.Reason != CapturePeerEnded || res.PeerReason != "deallocated" {
		t.Fatalf("peer ended %+v", res)
	}
}

func TestCaptureRefusedAndTimeout(t *testing.T) {
	hub, url, _ := captureHub(t)
	hello := fixture[Hello](t, "hello")
	p := newFakePeer(t, hub, url, "", &hello)

	if _, err := startCapture(t, hub, p, fixture[CaptureReady](t, "captureRefused")); !errors.Is(err, ErrBusy) {
		t.Fatalf("refusal: %v", err)
	}
	if hub.Status().Capture != "" {
		t.Fatal("refused take still active")
	}

	// No answer: the peer is told to stop.
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := hub.StartCapture(ctx, fixture[CaptureStart](t, "captureStart")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unanswered start: %v", err)
	}
	var stop CaptureStop
	p.next(CaptureEndType, &stop)

	c, err := startCapture(t, hub, p, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	res, err := c.End(ctx, 0)
	if !errors.Is(err, context.DeadlineExceeded) || res.Complete || res.Reason != CaptureTimeout {
		t.Fatalf("timeout %+v %v", res, err)
	}
	stale := hub.Status().Stale
	p.write(CaptureEnd{Type: CaptureEndType, TakeID: "t1", Generation: c.Start().Generation})
	waitFor(t, "late end refused", func() bool { return hub.Status().Stale > stale })
	if c.Result().Reason != CaptureTimeout {
		t.Fatal("late end changed the result")
	}
}

func TestCaptureReconnectAndReplacedPeer(t *testing.T) {
	hub, url, ended := captureHub(t)
	hello := fixture[Hello](t, "hello")
	p := newFakePeer(t, hub, url, "", &hello)
	sub := hub.Subscribe(0)
	defer sub.Close()

	c, err := startCapture(t, hub, p, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}
	gen := c.Start().Generation
	newer := newFakePeer(t, hub, url, "", &hello)
	<-c.Done()
	if res := c.Result(); res.Complete || res.Reason != CaptureReplaced {
		t.Fatalf("replaced %+v", res)
	}
	// The newer connection carries no frames of the old take.
	b := batch(t, 1, 1)
	b.Generation = gen
	newer.write(b)
	waitFor(t, "old take refused", func() bool { return hub.Status().Stale > 0 })
	if _, end := collect(t, sub); end.Reason != CaptureReplaced {
		t.Fatalf("subscriber end %+v", end)
	}
	if res, err := c.End(t.Context(), 0); err != nil || res.Reason != CaptureReplaced {
		t.Fatalf("end after replacement %+v %v", res, err)
	}
	waitEnded(t, ended)

	c, err = startCapture(t, hub, newer, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}
	_ = newer.conn.Close(websocket.StatusNormalClosure, "")
	<-c.Done()
	if res := c.Result(); res.Reason != CaptureDisconnected {
		t.Fatalf("reconnect %+v", res)
	}
	if _, err := hub.StartCapture(t.Context(), fixture[CaptureStart](t, "captureStart")); !errors.Is(err, ErrNoBrain) {
		t.Fatalf("start without a brain: %v", err)
	}
}

// TestCaptureSlowSubscriberAndFrameLimits: a full subscriber never holds the
// hub or another subscriber back; the start names the smaller frame limit,
// and a larger frame ends the connection and the take.
func TestCaptureSlowSubscriberAndFrameLimits(t *testing.T) {
	hub, url, _ := captureHub(t)
	hello := fixture[Hello](t, "hello")
	hello.MaxFrameBytes = 4096
	p := newFakePeer(t, hub, url, "", &hello)
	slow := hub.Subscribe(1)
	defer slow.Close()
	fast := hub.Subscribe(0)
	defer fast.Close()

	c, err := startCapture(t, hub, p, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}
	if c.Start().MaxFrameBytes != 4096 {
		t.Fatalf("frame limit %d", c.Start().MaxFrameBytes)
	}
	const n = 200
	for seq := uint64(1); seq <= n; seq++ {
		b := batch(t, seq, 1)
		b.Generation = c.Start().Generation
		p.write(b)
	}
	waitFor(t, "all batches", func() bool { return c.Result().Batches == n })
	if slow.Dropped() == 0 || fast.Dropped() != 0 {
		t.Fatalf("dropped slow %d fast %d", slow.Dropped(), fast.Dropped())
	}
	if ev := <-fast.Events(); ev.Ready == nil {
		t.Fatalf("first event %+v", ev)
	}
	for want := uint64(1); want <= n; want++ {
		if ev := <-fast.Events(); ev.Batch == nil || ev.Batch.Seq != want {
			t.Fatalf("batch %d: %+v", want, ev)
		}
	}

	huge := batch(t, n+1, 1)
	huge.Generation = c.Start().Generation
	huge.Entries[0].Event.Input.Bytes = make([]int, maxMessageBytes)
	data, _ := json.Marshal(huge)
	_ = p.conn.Write(t.Context(), websocket.MessageText, data)
	<-c.Done()
	if res := c.Result(); res.Complete || res.Reason != CaptureDisconnected || res.Batches != n {
		t.Fatalf("oversized frame %+v", res)
	}
}

// TestFootswitchPerDevice: raw switch events reach only their device's
// subscribers, from a peer without hello or live routing, once per ID.
func TestFootswitchPerDevice(t *testing.T) {
	hubs := NewHubs()
	mux := http.NewServeMux()
	RegisterHubs(mux, hubs, func(r *http.Request) string { return r.Header.Get(deviceHeader) }, DeviceCallbacks{})
	url, _ := controlServer(t, mux)
	a := newFakePeer(t, hubs.Hub("a"), url, "a", nil)
	b := newFakePeer(t, hubs.Hub("b"), url, "b", nil)
	subA := hubs.Hub("a").Subscribe(0)
	defer subA.Close()
	subB := hubs.Hub("b").Subscribe(0)
	defer subB.Close()

	press := fixture[Footswitch](t, "footswitch")
	a.write(press)
	a.write(press) // a duplicate
	release := press
	release.EventID++
	release.Value = 0
	a.write(release)
	invalid := release
	invalid.EventID++
	invalid.Channel = 0
	a.write(invalid)
	other := press
	other.Controller = 61
	b.write(other)

	next := func(s *Subscription) Footswitch {
		t.Helper()
		select {
		case ev := <-s.Events():
			if ev.Footswitch == nil {
				t.Fatalf("event %+v", ev)
			}
			return *ev.Footswitch
		case <-time.After(2 * time.Second):
			t.Fatal("no footswitch event")
		}
		return Footswitch{}
	}
	if got := next(subA); got != press {
		t.Fatalf("press %+v", got)
	}
	if got := next(subA); got != release {
		t.Fatalf("release %+v", got)
	}
	if got := next(subB); got != other {
		t.Fatalf("device b %+v", got)
	}
	select {
	case ev := <-subA.Events():
		t.Fatalf("extra event %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}
	if hubs.Hub("a").Status().Stale != 1 {
		t.Fatalf("duplicate not counted: %+v", hubs.Hub("a").Status())
	}
	if err := hubs.Hub("a").SetPlayAlong(t.Context(), true); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("play along without the feature: %v", err)
	}
	if _, err := hubs.Hub("a").StartCapture(t.Context(), fixture[CaptureStart](t, "captureStart")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("capture without the feature: %v", err)
	}
}

func TestPlayAlong(t *testing.T) {
	hub, url, _ := captureHub(t)
	hello := fixture[Hello](t, "hello")
	p := newFakePeer(t, hub, url, "", &hello)
	if err := hub.SetPlayAlong(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	var got PlayAlong
	p.next(PlayAlongType, &got)
	if got != fixture[PlayAlong](t, "playAlong") || !hub.Status().Hello.PlayAlong {
		t.Fatalf("play along %+v", got)
	}
}

// TestCaptureDrainsDuringCommands: a live capture streams while notes and a
// route change go out. Neither waits for the other, and every event counts.
func TestCaptureDrainsDuringCommands(t *testing.T) {
	hub, url, _ := captureHub(t)
	hello := fixture[Hello](t, "hello")
	p := newFakePeer(t, hub, url, "", &hello)
	sub := hub.Subscribe(4096)
	defer sub.Close()
	c, err := startCapture(t, hub, p, fixture[CaptureReady](t, "captureReady"))
	if err != nil {
		t.Fatal(err)
	}

	const batches, notes = 500, 300
	streamed := make(chan struct{})
	go func() {
		defer close(streamed)
		for seq := uint64(1); seq <= batches; seq++ {
			b := batch(t, seq, 4)
			b.Generation = c.Start().Generation
			p.write(b)
		}
	}()
	// The route change is answered by the peer between batches.
	routed := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		_, err := hub.SetLiveRouter(ctx, fixture[LiveRouter](t, "liveRouter"))
		routed <- err
	}()
	sent := 0
	for i := range notes {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err := hub.Send(ctx, Command{Type: "noteOn", Channel: 1, Note: i % 128, Velocity: 100})
		cancel()
		if err != nil {
			t.Fatalf("note %d stalled: %v", i, err)
		}
		sent++
	}
	received, route := 0, false
	deadline := time.After(3 * time.Second)
	for received < sent || !route {
		select {
		case data := <-p.frames:
			switch {
			case strings.Contains(string(data), `"noteOn"`):
				received++
			case strings.Contains(string(data), LiveRouterType):
				route = true
				ack := fixture[LiveRouterApplied](t, "liveRouterApplied")
				p.write(ack)
			}
		case <-deadline:
			t.Fatalf("commands stalled: %d of %d, route %v", received, sent, route)
		}
	}
	if err := <-routed; err != nil {
		t.Fatal(err)
	}
	<-streamed

	done := make(chan CaptureResult, 1)
	go func() {
		res, _ := c.End(t.Context(), 0)
		done <- res
	}()
	var stop CaptureStop
	p.next(CaptureEndType, &stop)
	p.write(CaptureEnd{Type: CaptureEndType, TakeID: "t1", Generation: stop.Generation, LastSeq: batches, Events: batches * 4})
	if res := <-done; !res.Complete || res.Events != batches*4 {
		t.Fatalf("result %+v", res)
	}
	if seqs, end := collect(t, sub); len(seqs) != batches || !end.Complete || sub.Dropped() != 0 {
		t.Fatalf("subscriber saw %d batches, %+v, dropped %d", len(seqs), end, sub.Dropped())
	}
}
