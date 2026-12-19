package midicontrol

import (
	"bytes"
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
	// Swift and Go encode keys in different orders. Sort the typed
	// round-trip, then require a byte-identical compact fixture, newline
	// included. UseNumber preserves large peer timestamps and revisions.
	var fields map[string]any
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	if err := decoder.Decode(&fields); err != nil {
		t.Fatal(err)
	}
	sorted, err := json.Marshal(fields)
	if err != nil || !bytes.Equal(data, append(sorted, '\n')) {
		t.Fatalf("wire contract changed for %s: %s (%v)", name, sorted, err)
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
	c := dialBrain(t, t.Context(), url, "")
	initial := fixture[Hello](t, "hello")
	block := int64(4123)
	initial.TakeFrame = &block
	writeFrame(t, c, initial)
	waitFor(t, "initial transport position", func() bool {
		hello := hub.Status().Hello
		return hello != nil && hello.TakeFrame != nil && *hello.TakeFrame == block
	})
	st := hub.Status()
	if st.Hello.SampleRate != 48000 || st.Hello.MIDIOutputs[1] != "LiveKeys" {
		t.Fatalf("hello %+v", st.Hello)
	}
	st.Hello.Features[0] = "changed"
	if !hub.Status().Hello.Supports(LiveRouterType) {
		t.Fatal("status shared the peer's features")
	}
	large := fixture[LiveRouter](t, "liveRouter")
	large.Targets[0].Name = strings.Repeat("x", st.Hello.MaxFrameBytes)
	if _, err := hub.SetLiveRouter(t.Context(), large); err == nil {
		t.Fatal("ignored peer's advertised route byte limit")
	}
	c.SetReadLimit(2 * int64(st.Hello.MaxFrameBytes))
	if err := hub.SendJSON(t.Context(), map[string]string{"type": "surface", "name": large.Targets[0].Name}); err != nil {
		t.Fatalf("manifest limited by route byte limit: %v", err)
	}
	if _, data, err := c.Read(t.Context()); err != nil || len(data) <= st.Hello.MaxFrameBytes {
		t.Fatalf("manifest read: %d bytes, %v", len(data), err)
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
	if got := <-result; got.err != nil || !reflect.DeepEqual(got.ack, ack) {
		t.Fatalf("switch %+v", got)
	}
	if len(events) != 1 || !reflect.DeepEqual(<-events, ack) {
		t.Fatal("stale or absent callback")
	}
	hello := hub.Status().Hello
	if hello.TakeFrame != nil || hello.Revision != 1 || hello.Target != "piano" || !reflect.DeepEqual(hello.Zones, req.Zones) {
		t.Fatalf("route %+v", hello)
	}

	req.RequestID = "r2"
	result = request(t, ctx, hub, c, req)
	failure := fixture[LiveRouterApplied](t, "staleRevision")
	writeFrame(t, c, failure)
	if got := <-result; !errors.Is(got.err, ErrStaleRevision) || !reflect.DeepEqual(got.ack, failure) {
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
	activityState := hub.Status().Hello
	if activityState.FirstNoteSample == nil || *activityState.FirstNoteSample != 1800 ||
		activityState.TakeFrame != nil {
		t.Fatalf("missing route timing %+v", activityState)
	}
	*activityState.FirstNoteSample = 0
	if *hub.Status().Hello.FirstNoteSample != 1800 {
		t.Fatal("status shared the peer's timing fields")
	}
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
	if _, err := hub.SetLiveRouter(ctx, fixture[LiveRouter](t, "liveRouter")); !errors.Is(err, ErrUnavailable) || !errors.Is(err, ErrUnsupportedFeature) {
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
	ack.Zones = nil // an older responder omitted these, reconstruct from the request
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

func TestLiveRouterValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		modify func(*LiveRouter)
		want   RouterError
	}{
		{"threefoot", func(r *LiveRouter) { r.InputChannel = 14 }, ErrAmbiguousSource},
		{"channel", func(r *LiveRouter) { r.InputChannel = 17 }, ErrAmbiguousSource},
		{"duplicate", func(r *LiveRouter) { r.Targets[0].Channel = 3 }, ErrWrongRoster},
		{"channel zero", func(r *LiveRouter) { r.Targets[0].Channel = 0 }, ErrWrongRoster},
		{"count", func(r *LiveRouter) { r.Zones = make([]LiveZone, 9) }, ErrTooManyZones},
		{"range", func(r *LiveRouter) { r.Zones[0].Low = 128 }, ErrInvalidZone},
		{"curve", func(r *LiveRouter) { r.Zones[0].Velocity = "wrong" }, ErrInvalidZone},
		{"mode", func(r *LiveRouter) { r.Zones[0].Handoff = "wrong" }, ErrInvalidZone},
		{"target", func(r *LiveRouter) { r.Target = "synth" }, ErrInvalidTarget},
		{"zone", func(r *LiveRouter) { r.Zones[0].Channel = 3 }, ErrInvalidZone},
		{"filters", func(r *LiveRouter) {
			r.Zones = append(r.Zones, r.Zones[0])
			r.Zones[1].Bend = false
		}, ErrConflictingFilters},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := fixture[LiveRouter](t, "liveRouter")
			tc.modify(&r)
			if _, err := NewHub().SetLiveRouter(t.Context(), r); !errors.Is(err, tc.want) {
				t.Fatalf("SetLiveRouter: %v, want %v", err, tc.want)
			}
		})
	}
	r := fixture[LiveRouter](t, "liveRouter")
	r.Target, r.Zones, r.InputChannel = "", nil, 1
	if err := r.Validate(); err != nil {
		t.Fatalf("release on channel 1: %v", err)
	}
}

func TestLiveRouterRetryAndReconnect(t *testing.T) {
	h := NewHub()
	mux := http.NewServeMux()
	Register(mux, h, Callbacks{})
	url, ended := controlServer(t, mux)
	old := liveBrain(t, h, url, "")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req := fixture[LiveRouter](t, "liveRouter")
	req.Generation = h.Status().Generation
	first, stop := context.WithCancel(ctx)
	result := request(t, first, h, old, req)
	stop()
	if got := <-result; !errors.Is(got.err, context.Canceled) {
		t.Fatalf("canceled: %+v", got)
	}
	req.Zones[0].Transpose = 1
	if _, err := h.SetLiveRouter(ctx, req); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("reused ID with different zones: %v", err)
	}
	req.Zones[0].Transpose = 0
	ack := fixture[LiveRouterApplied](t, "liveRouterApplied")
	for _, code := range []RouterError{ErrBusy, ErrStaleRevision} {
		retry := request(t, ctx, h, old, req)
		rejection := ack
		rejection.Error = code
		writeFrame(t, old, rejection)
		if got := <-retry; !errors.Is(got.err, code) || got.ack.Error != code {
			t.Fatalf("retry should report %s: %+v", code, got)
		}
		if h.Status().Hello.Revision != 0 {
			t.Fatal("retry rejection advanced the revision")
		}
	}
	writeFrame(t, old, ack)
	waitFor(t, "original late receipt", func() bool { return h.Status().Hello.Revision == 1 })

	req.ExpectedRevision = 1
	req.RequestID = "next"
	disconnected := request(t, ctx, h, old, req)
	_ = old.Close(websocket.StatusNormalClosure, "done")
	waitEnded(t, ended)
	if got := <-disconnected; !errors.Is(got.err, ErrDisconnected) || h.Status().Hello != nil {
		t.Fatalf("disconnect: %+v, status %+v", got, h.Status())
	}
	c := liveBrain(t, h, url, "")
	if h.Status().Generation != 2 || h.Status().Hello.Revision != 0 {
		t.Fatalf("new connection: %+v", h.Status())
	}
	req.Generation, req.ExpectedRevision = 2, 0
	result = request(t, ctx, h, c, req)
	writeFrame(t, c, LiveRouterApplied{Type: LiveRouterAppliedType, RequestID: req.RequestID, Error: ErrInvalidRequest})
	if got := <-result; !errors.Is(got.err, ErrInvalidRequest) || got.ack.SessionID != req.SessionID {
		t.Fatalf("invalid request: %+v", got)
	}
	req.RequestID = ack.RequestID
	result = request(t, ctx, h, c, req)
	writeFrame(t, c, ack)
	if got := <-result; got.err != nil || got.ack.Revision != 1 {
		t.Fatalf("reconnected: %+v", got)
	}
}

func TestLiveKeysActivityBeforeNextSwitch(t *testing.T) {
	h := NewHub()
	mux := http.NewServeMux()
	received := make(chan LiveKeysActivity, 4)
	switched := make(chan struct{}, 2)
	Register(mux, h, Callbacks{
		OnLiveKeysActivity: func(gen uint64, a LiveKeysActivity) {
			if st := h.Status(); gen != st.Generation || st.Hello.EventCount != a.EventCount {
				t.Errorf("activity outside current generation: %+v", st)
			}
			if a.FirstNoteSample != nil {
				*a.FirstNoteSample = -1 // callers must not mutate the cached status
				if *h.Status().Hello.FirstNoteSample != 1800 {
					t.Error("shared first note sample")
				}
			}
			received <- a
		},
		OnLiveRouterApplied: func(_ uint64, ack LiveRouterApplied) {
			switched <- struct{}{}
		},
	})
	url, _ := controlServer(t, mux)
	c := liveBrain(t, h, url, "")
	ack := fixture[LiveRouterApplied](t, "liveRouterApplied")
	ack.RequestID = ""
	ack.Revision = 2
	writeFrame(t, c, ack)
	a := fixture[LiveKeysActivity](t, "liveKeysActivity")
	countOnly := a
	countOnly.FirstNoteSample = nil
	writeFrame(t, c, countOnly)
	writeFrame(t, c, a)
	writeFrame(t, c, a) // duplicate
	a.Revision--
	writeFrame(t, c, a) // previous route
	ack.Revision++
	writeFrame(t, c, ack)
	waitFor(t, "second switch", func() bool { return len(switched) == 2 })
	if len(received) != 2 || (<-received).FirstNoteSample != nil || (<-received).FirstNoteSample == nil {
		t.Fatal("expected only the count and its first note before the next switch")
	}
	if st := h.Status(); st.Hello.FirstNoteSample != nil || st.Hello.EventCount != 0 {
		t.Fatal("new route inherited activity")
	}
}
