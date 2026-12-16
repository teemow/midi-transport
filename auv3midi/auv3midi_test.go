package auv3midi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/teemow/midi-transport"
	"github.com/teemow/midi-transport/midicontrol"
)

func TestID(t *testing.T) {
	if got := New(midicontrol.NewHub()).ID(); got != "auv3midi" {
		t.Fatalf("ID() = %q, want auv3midi", got)
	}
}

// TestSendNoBrain: with no brain connected the hub reports ErrNoBrain, which
// Send surfaces so the caller knows the channel is down.
func TestSendNoBrain(t *testing.T) {
	tr := New(midicontrol.NewHub())
	err := tr.Send(context.Background(), "brain", transport.Event{
		Kind: transport.MIDIEvent,
		Data: []byte{0xB0, 21, 64},
	})
	if err != midicontrol.ErrNoBrain {
		t.Fatalf("Send with no brain = %v, want ErrNoBrain", err)
	}
}

// TestSendSkipsUnsendable: non-MIDI events and MIDI the brain protocol cannot
// carry are dropped silently (no error), even with no brain connected, so they
// never surface a spurious ErrNoBrain.
func TestSendSkipsUnsendable(t *testing.T) {
	tr := New(midicontrol.NewHub())
	cases := []transport.Event{
		{Kind: transport.OSCEvent, OSCAddr: "/foo"},
		{Kind: transport.MIDIEvent, Data: []byte{0xF0, 0x7F, 0x7F, 0x06, 0x02, 0xF7}}, // SysEx
		{Kind: transport.MIDIEvent, Data: nil},                                        // empty
	}
	for _, ev := range cases {
		if err := tr.Send(context.Background(), "brain", ev); err != nil {
			t.Fatalf("Send(%v) = %v, want nil (skipped)", ev, err)
		}
	}
	// Pitch bend and pressure are the brain's to send: with none
	// connected they report it rather than vanish.
	for _, data := range [][]byte{{0xE0, 0, 64}, {0xD0, 64}, {0xA0, 60, 64}} {
		if err := tr.Send(context.Background(), "brain", transport.Event{Kind: transport.MIDIEvent, Data: data}); err != midicontrol.ErrNoBrain {
			t.Fatalf("Send(% X) with no brain = %v, want ErrNoBrain", data, err)
		}
	}
}

// TestListenClosesOnCtx: the brain channel is outbound-only, so Listen yields no
// events and closes when the context is cancelled.
func TestListenClosesOnCtx(t *testing.T) {
	tr := New(midicontrol.NewHub())
	ctx, cancel := context.WithCancel(context.Background())
	ch, err := tr.Listen(ctx, "brain")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	cancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected no events from the brain channel")
		}
	case <-time.After(time.Second):
		t.Fatal("Listen channel did not close on ctx cancel")
	}
}

// TestSendRoutesToBrain dials the receiver as a real WebSocket client (standing
// in for ProbeMidiBrain) and asserts a rendered MIDI event is decoded into a
// command frame and pushed through the hub to the brain.
func TestSendRoutesToBrain(t *testing.T) {
	hub := midicontrol.NewHub()
	var connects atomic.Int32

	mux := http.NewServeMux()
	midicontrol.Register(mux, hub, midicontrol.Callbacks{
		OnConnect: func(string) { connects.Add(1) },
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/midi-control"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = c.Close(websocket.StatusNormalClosure, "done") }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && connects.Load() != 1 {
		time.Sleep(10 * time.Millisecond)
	}
	if !hub.Connected() {
		t.Fatal("expected hub to report connected")
	}

	if !discovered(t, ctx, New(hub)) {
		t.Fatal("Discover did not surface the connected brain")
	}

	tr := New(hub)
	// A legacy brain did not advertise poly pressure. The CC below must
	// still be the first message it receives.
	if err := tr.Send(ctx, "brain", transport.Event{
		Kind: transport.MIDIEvent,
		Data: []byte{0xA2, 60, 64},
	}); err != nil {
		t.Fatalf("skipping legacy poly pressure: %v", err)
	}
	// A control change on channel 3 (status 0xB2).
	if err := tr.Send(ctx, "brain", transport.Event{
		Kind: transport.MIDIEvent,
		Data: []byte{0xB2, 102, 64},
	}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	typ, data, err := c.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if typ != websocket.MessageText {
		t.Fatalf("frame type = %v, want text", typ)
	}
	var got midicontrol.Command
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Type != "cc" || got.Channel != 3 || got.Controller != 102 || got.Value != 64 {
		t.Fatalf("command not delivered as sent: %+v", got)
	}
}

func discovered(t *testing.T, ctx context.Context, tr *Transport) bool {
	t.Helper()
	eps, err := tr.Discover(ctx)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	for _, ep := range eps {
		if ep.Transport == "auv3midi" && ep.Connected {
			return true
		}
	}
	return false
}

// TestEndpointFor: EndpointFor and ParseEndpoint are each other's inverse, the
// default device's endpoint is BrainEndpoint, and endpoints that name no
// device do not parse.
func TestEndpointFor(t *testing.T) {
	for _, device := range []string{midicontrol.DefaultDevice, "pad-a", "pad@b"} {
		ep := EndpointFor(device)
		got, ok := ParseEndpoint(ep)
		if !ok || got != device {
			t.Fatalf("ParseEndpoint(EndpointFor(%q) = %q) = %q, %v", device, ep, got, ok)
		}
	}
	if got := EndpointFor(midicontrol.DefaultDevice); got != BrainEndpoint {
		t.Fatalf("EndpointFor(default) = %q, want %q", got, BrainEndpoint)
	}
	if got := EndpointFor("pad-b"); got != "brain@pad-b" {
		t.Fatalf("EndpointFor(pad-b) = %q, want brain@pad-b", got)
	}
	if got, ok := ParseEndpoint(""); !ok || got != midicontrol.DefaultDevice {
		t.Fatalf("ParseEndpoint(\"\") = %q, %v, want the default device", got, ok)
	}
	for _, bad := range []string{"brain@", "brainy", "Brain", "pad-b", "@pad-b"} {
		if got, ok := ParseEndpoint(bad); ok {
			t.Fatalf("ParseEndpoint(%q) = %q, want no device", bad, got)
		}
	}
}

// TestSendUnroutable: an endpoint that names no device, or a device without a
// hub, is an error before any event is looked at; a known device without a
// brain reports ErrNoBrain, naming the device.
func TestSendUnroutable(t *testing.T) {
	ctx := context.Background()
	cc := transport.Event{Kind: transport.MIDIEvent, Data: []byte{0xB0, 21, 64}}
	hubs := midicontrol.NewHubs()
	hubs.Hub("pad-a")

	for _, tr := range []*Transport{New(midicontrol.NewHub()), NewHubs(hubs)} {
		err := tr.Send(ctx, "brain@pad-c", transport.Event{Kind: transport.OSCEvent})
		if !errors.Is(err, ErrUnknownDevice) || !strings.Contains(err.Error(), `"pad-c"`) {
			t.Fatalf("Send to an unknown device = %v, want ErrUnknownDevice naming it", err)
		}
		err = tr.Send(ctx, "pad-c", cc)
		if err == nil || errors.Is(err, ErrUnknownDevice) || errors.Is(err, midicontrol.ErrNoBrain) {
			t.Fatalf("Send to a malformed endpoint = %v, want an endpoint error", err)
		}
	}
	err := NewHubs(hubs).Send(ctx, "brain@pad-a", cc)
	if !errors.Is(err, midicontrol.ErrNoBrain) || !strings.Contains(err.Error(), `"pad-a"`) {
		t.Fatalf("Send to a device without a brain = %v, want ErrNoBrain naming it", err)
	}
	if err := NewHubs(hubs).Send(ctx, "brain@pad-a", transport.Event{Kind: transport.OSCEvent}); err != nil {
		t.Fatalf("Send of an unsendable event to a known device = %v, want nil (skipped)", err)
	}
}

// TestHubsRouteByEndpoint dials one brain for the default device and one for
// pad-b over midicontrol.RegisterHubs, and asserts Discover lists both (the
// default first) and Send reaches only the endpoint's brain.
func TestHubsRouteByEndpoint(t *testing.T) {
	const deviceHeader = "X-Test-Device"
	hubs := midicontrol.NewHubs()
	mux := http.NewServeMux()
	midicontrol.RegisterHubs(mux, hubs, func(r *http.Request) string { return r.Header.Get(deviceHeader) }, midicontrol.DeviceCallbacks{})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/midi-control"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dial := func(device string) *websocket.Conn {
		c, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{HTTPHeader: http.Header{deviceHeader: {device}}})
		if err != nil {
			t.Fatalf("dial %q: %v", device, err)
		}
		t.Cleanup(func() { _ = c.CloseNow() })
		return c
	}
	padB := dial("pad-b")
	def := dial("")

	tr := NewHubs(hubs)
	var eps []transport.Endpoint
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && len(eps) < 2 {
		time.Sleep(5 * time.Millisecond)
		var err error
		if eps, err = tr.Discover(ctx); err != nil {
			t.Fatalf("Discover: %v", err)
		}
	}
	if len(eps) != 2 || eps[0].ID != BrainEndpoint || eps[1].ID != "brain@pad-b" ||
		!strings.Contains(eps[1].Name, "pad-b") || eps[1].Transport != ID || !eps[1].Connected {
		t.Fatalf("Discover = %+v, want brain then brain@pad-b", eps)
	}

	for _, s := range []struct {
		endpoint string
		brain    *websocket.Conn
		value    byte
	}{{"brain@pad-b", padB, 2}, {BrainEndpoint, def, 1}} {
		if err := tr.Send(ctx, s.endpoint, transport.Event{Kind: transport.MIDIEvent, Data: []byte{0xB0, 21, s.value}}); err != nil {
			t.Fatalf("Send(%s): %v", s.endpoint, err)
		}
		_, data, err := s.brain.Read(ctx)
		if err != nil {
			t.Fatalf("read %s: %v", s.endpoint, err)
		}
		var got midicontrol.Command
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if got.Type != "cc" || got.Value != int(s.value) {
			t.Fatalf("%s's brain got %+v, want its own cc value %d", s.endpoint, got, s.value)
		}
	}
}
