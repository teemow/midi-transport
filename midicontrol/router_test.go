package midicontrol

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func fixture[T any](t *testing.T, name string) T {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var out T
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	var before, after any
	if json.Unmarshal(data, &before) != nil || json.Unmarshal(encoded, &after) != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("wire contract changed for %s: %s", name, encoded)
	}
	return out
}

func writeFrame(t *testing.T, c *websocket.Conn, frame any) {
	t.Helper()
	if err := wsjson.Write(t.Context(), c, frame); err != nil {
		t.Fatal(err)
	}
}

func liveBrain(t *testing.T, h *Hub, url, device string) *websocket.Conn {
	t.Helper()
	old := h.Status().Generation
	c := dialBrain(t, t.Context(), url, device)
	writeFrame(t, c, fixture[Hello](t, "hello"))
	waitFor(t, "peer hello", func() bool {
		st := h.Status()
		return st.Generation > old && st.Hello.Supports(LiveRouterType)
	})
	return c
}

type outcome struct {
	ack LiveRouterApplied
	err error
}

// request reads back the complete outbound frame before the test sends a
// response or replaces the socket.
func request(t *testing.T, ctx context.Context, h *Hub, c *websocket.Conn, req LiveRouter) <-chan outcome {
	t.Helper()
	result := make(chan outcome, 1)
	go func() {
		ack, err := h.SetLiveRouter(ctx, req)
		result <- outcome{ack, err}
	}()
	var got LiveRouter
	timeout, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := wsjson.Read(timeout, c, &got); err != nil {
		t.Fatal(err)
	}
	req.Generation = 0
	if !reflect.DeepEqual(got, req) {
		t.Fatalf("request = %+v, want %+v", got, req)
	}
	return result
}

func TestLiveRouter(t *testing.T) {
	hub := NewHub()
	mux := http.NewServeMux()
	events := make(chan LiveRouterApplied, 8)
	Register(mux, hub, Callbacks{OnLiveRouterApplied: func(g uint64, ack LiveRouterApplied) {
		if st := hub.Status(); g != st.Generation || g != 1 {
			t.Errorf("ack generation %d, status %+v", g, st)
		}
		events <- ack
	}})
	url, _ := controlServer(t, mux)
	c := liveBrain(t, hub, url, "")
	st := hub.Status()
	if st.Hello.SampleRate != 48000 || st.Hello.MIDIOutputs[1] != "LiveKeys" {
		t.Fatalf("hello %+v", st.Hello)
	}
	st.Hello.Features[0] = "changed"
	if !hub.Status().Hello.Supports(LiveRouterType) {
		t.Fatal("status shared the peer's features")
	}
	if err := hub.SendJSON(t.Context(), strings.Repeat("x", st.Hello.MaxFrameBytes)); err == nil {
		t.Fatal("ignored peer's advertised byte limit")
	}
	pressure := fixture[Command](t, "polyPressure")
	if err := hub.Send(t.Context(), pressure); err != nil {
		t.Fatal(err)
	}
	if got := readCommand(t, t.Context(), c); got != pressure {
		t.Fatalf("poly pressure %+v", got)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req := fixture[LiveRouter](t, "liveRouter")
	req.Generation = st.Generation
	result := request(t, ctx, hub, c, req)
	ack := fixture[LiveRouterApplied](t, "liveRouterApplied")
	for _, field := range []string{"request", "session", "revision", "destination"} {
		bad := ack
		switch field {
		case "request":
			bad.RequestID = "old"
		case "session":
			bad.SessionID = "old"
		case "revision":
			bad.Revision = 0
		case "destination":
			bad.Target = "wrong"
		}
		writeFrame(t, c, bad)
	}
	writeFrame(t, c, ack)
	ack.Zones = req.Zones // normalized from the request on receipt
	if got := <-result; got.err != nil || !reflect.DeepEqual(got.ack, ack) {
		t.Fatalf("switch %+v", got)
	}
	if len(events) != 1 || !reflect.DeepEqual(<-events, ack) {
		t.Fatal("stale or absent callback")
	}
	hello := hub.Status().Hello
	if hello.Revision != 1 || hello.Target != "piano" || !reflect.DeepEqual(hello.Zones, req.Zones) {
		t.Fatalf("route %+v", hello)
	}

	req.RequestID = "r2"
	result = request(t, ctx, hub, c, req)
	failure := fixture[LiveRouterApplied](t, "staleRevision")
	writeFrame(t, c, failure)
	if got := <-result; got.err == nil || !reflect.DeepEqual(got.ack, failure) {
		t.Fatalf("failure %+v", got)
	}
	if len(events) != 1 || (<-events).Error != "staleRevision" {
		t.Fatal("missing failure")
	}
	if !reflect.DeepEqual(hello, hub.Status().Hello) {
		t.Fatal("failure changed route")
	}

	writeFrame(t, c, ack) // duplicate
	ack.RequestID = ""
	ack.Revision = 2
	ack.Target = "synth"
	ack.Zones = []LiveZone{{Target: "synth", Channel: 3}}
	writeFrame(t, c, ack)
	activity := fixture[LiveKeysActivity](t, "liveKeysActivity")
	writeFrame(t, c, activity)
	activity.Revision--
	activity.EventCount++
	writeFrame(t, c, activity)
	waitFor(t, "MIDI activity", func() bool { return hub.Status().Hello.EventCount == 123 })
	select {
	case got := <-events:
		if !reflect.DeepEqual(got, ack) || hub.Status().Hello.Target != "synth" {
			t.Fatalf("local change %+v", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestLegacyPeer(t *testing.T) {
	hub := NewHub()
	mux := http.NewServeMux()
	programs := make(chan uint64, 2)
	Register(mux, hub, Callbacks{OnPeerSessionSwitch: func(g uint64, _ int) { programs <- g }})
	url, _ := controlServer(t, mux)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	c := dialBrain(t, ctx, url, "")
	for range 2 {
		writeFrame(t, c, map[string]any{"type": "sessionSwitch", "program": 0})
		select {
		case generation := <-programs:
			if generation != 1 {
				t.Fatal(generation)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		writeFrame(t, c, fixture[Hello](t, "hello")) // too late
	}
	if hub.Status().Hello != nil {
		t.Fatal("accepted late hello")
	}
	if _, err := hub.SetLiveRouter(ctx, fixture[LiveRouter](t, "liveRouter")); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if err := hub.Send(ctx, fixture[Command](t, "polyPressure")); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	cmd := Command{Type: "pc", Channel: 2, Program: 0}
	if err := hub.Send(ctx, cmd); err != nil || cmd != readCommand(t, ctx, c) {
		t.Fatalf("legacy command: %v", err)
	}
}

func TestRouterTimeoutAndReplacement(t *testing.T) {
	hubs := NewHubs()
	a, b := hubs.Hub("a"), hubs.Hub("b")
	mux := http.NewServeMux()
	var ev events
	cb := DeviceCallbacks{
		OnPeerSessionSwitch: func(device string, _ uint64, _ int) { ev.add("switch " + device) },
		OnLiveRouterApplied: func(device string, _ uint64, _ LiveRouterApplied) { ev.add("applied " + device) },
	}
	RegisterHubs(mux, hubs, func(r *http.Request) string { return r.Header.Get(deviceHeader) }, cb)
	url, _ := controlServer(t, mux)
	old := liveBrain(t, a, url, "a")
	other := liveBrain(t, b, url, "b")

	req := fixture[LiveRouter](t, "liveRouter")
	req.Generation = a.Status().Generation
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if got := <-request(t, ctx, a, old, req); !errors.Is(got.err, context.DeadlineExceeded) {
		t.Fatalf("timeout %+v", got)
	}
	ack := fixture[LiveRouterApplied](t, "liveRouterApplied")
	writeFrame(t, old, ack)
	waitFor(t, "late acknowledgement", func() bool { return len(ev.get()) == 1 })
	if hello := a.Status().Hello; hello.Revision != 1 || !reflect.DeepEqual(hello.Zones, req.Zones) {
		t.Fatalf("late route %+v", hello)
	}
	req.RequestID = "new"
	ctx2, cancel2 := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel2()
	result := request(t, ctx2, a, old, req)
	stillPending := request(t, ctx2, b, other, req)
	replacement := liveBrain(t, a, url, "a")
	if got := <-result; !errors.Is(got.err, ErrDisconnected) {
		t.Fatalf("replace %+v", got)
	}
	if _, err := a.SetLiveRouter(ctx2, req); !errors.Is(err, ErrDisconnected) {
		t.Fatalf("stale generation: %v", err)
	}

	// Simulate frames that were already read and buffered at replacement.
	a.receive("a", req.Generation, false, []byte(`{"type":"sessionSwitch","program":1}`), cb)
	ack.RequestID = req.RequestID
	ackBytes, _ := json.Marshal(ack)
	req.Generation = a.Status().Generation
	newResult := request(t, ctx2, a, replacement, req)
	a.receive("a", req.Generation-1, false, ackBytes, cb)
	writeFrame(t, other, ack)
	if got := <-stillPending; got.err != nil {
		t.Fatalf("other peer %+v", got)
	}
	if a.Status().Hello.Revision != 0 || !slices.Equal(ev.get(), []string{"applied a", "applied b"}) {
		t.Fatalf("late dispatch %v", ev.get())
	}
	writeFrame(t, replacement, ack)
	if got := <-newResult; got.err != nil || !slices.Equal(ev.get(), []string{"applied a", "applied b", "applied a"}) {
		t.Fatalf("replacement %+v, events %v", got, ev.get())
	}
}

func TestWriterBounded(t *testing.T) {
	// With no consumer the queue stays full, like a stalled writer. A
	// canceled caller and a disconnect both leave immediately.
	h := NewHub()
	p := &peer{conn: &websocket.Conn{}, queue: make(chan write, queueDepth), done: make(chan struct{})}
	h.peer = p
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- h.Send(ctx, Command{Type: "pc"}) }()
	waitFor(t, "queued write", func() bool { return len(p.queue) == 1 })
	for len(p.queue) < cap(p.queue) {
		p.queue <- write{}
	}
	if err := h.Send(ctx, Command{Type: "pc"}); !errors.Is(err, ErrQueueFull) {
		t.Fatal(err)
	}
	if !h.Status().Connected || !h.Disconnect(p.conn) {
		t.Fatal("stalled write blocked status or disconnect")
	}
	if err := <-result; !errors.Is(err, ErrDisconnected) {
		t.Fatalf("blocked sender: %v", err)
	}
}

// Exercise a real TCP WebSocket while CC commands share the same writer.
// This measures transport alone. The peer does not wait for a render block.
func TestLiveRouterTiming(t *testing.T) {
	h := NewHub()
	mux := http.NewServeMux()
	Register(mux, h, Callbacks{})
	url, _ := controlServer(t, mux)
	c := liveBrain(t, h, url, "")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const n = 128
	peerDone := make(chan error, 1)
	go func() {
		for i := 0; i < n*5; i++ {
			var frame LiveRouter
			if err := wsjson.Read(ctx, c, &frame); err != nil {
				peerDone <- err
				return
			}
			if frame.Type != LiveRouterType {
				continue
			}
			ack := LiveRouterApplied{Type: LiveRouterAppliedType, SessionID: frame.SessionID, RequestID: frame.RequestID, Target: frame.Target, Revision: frame.ExpectedRevision + 1}
			if err := wsjson.Write(ctx, c, ack); err != nil {
				peerDone <- err
				return
			}
		}
		peerDone <- nil
	}()
	req := fixture[LiveRouter](t, "liveRouter")
	req.RequestID = ""
	durations := make([]time.Duration, n)
	for i := range durations {
		sent := make(chan error, 4)
		for j := range 4 {
			go func() { sent <- h.Send(ctx, Command{Type: "cc", Channel: 1, Controller: 7, Value: j}) }()
		}
		start := time.Now()
		ack, err := h.SetLiveRouter(ctx, req)
		durations[i] = time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		req.ExpectedRevision = ack.Revision
		for range 4 {
			if err := <-sent; err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := <-peerDone; err != nil {
		t.Fatal(err)
	}
	slices.Sort(durations)
	t.Logf("%d route acknowledgements with %d CC frames: median %v, p95 %v, worst %v", n, 4*n, (durations[n/2-1]+durations[n/2])/2, durations[(95*n+99)/100-1], durations[n-1])
}
