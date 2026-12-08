package midicontrol

import (
	"context"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// TestRegisterHubsRoutesPerDevice: brains of two devices dial the same route;
// each lands in its device's hub, commands reach only that device's brain, and
// every callback names the device.
func TestRegisterHubsRoutesPerDevice(t *testing.T) {
	hubs := NewHubs()
	var ev events
	switches := make(chan string, 4)
	mux := http.NewServeMux()
	RegisterHubs(mux, hubs, func(r *http.Request) string { return r.Header.Get(deviceHeader) }, DeviceCallbacks{
		OnConnect:    func(device, _ string) { ev.add("connect " + device) },
		OnDisconnect: func(device, _ string) { ev.add("disconnect " + device) },
		OnSessionSwitch: func(device string, program int) {
			switches <- device + " " + strconv.Itoa(program)
		},
	})
	wsURL, ended := controlServer(t, mux)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	padA := dialBrain(t, ctx, wsURL, "pad-a")
	waitFor(t, "pad-a's brain", func() bool { return len(ev.get()) == 1 })
	padB := dialBrain(t, ctx, wsURL, "pad-b")
	waitFor(t, "pad-b's brain", func() bool { return len(ev.get()) == 2 })
	if got := ev.get(); !slices.Equal(got, []string{"connect pad-a", "connect pad-b"}) {
		t.Fatalf("callbacks = %q", got)
	}
	if got := hubs.Devices(); !slices.Equal(got, []string{"pad-a", "pad-b"}) {
		t.Fatalf("Devices() = %q", got)
	}

	if err := hubs.Hub("pad-b").Send(ctx, Command{Type: "cc", Channel: 1, Controller: 2, Value: 22}); err != nil {
		t.Fatalf("send pad-b: %v", err)
	}
	if err := hubs.Hub("pad-a").Send(ctx, Command{Type: "cc", Channel: 1, Controller: 1, Value: 11}); err != nil {
		t.Fatalf("send pad-a: %v", err)
	}
	if cmd := readCommand(t, ctx, padA); cmd.Controller != 1 {
		t.Fatalf("pad-a got %+v, want its own command", cmd)
	}
	if cmd := readCommand(t, ctx, padB); cmd.Controller != 2 {
		t.Fatalf("pad-b got %+v, want its own command", cmd)
	}
	if _, ok := hubs.Lookup(DefaultDevice); ok {
		t.Fatal("the default device got a hub though no brain dialed in for it")
	}

	if err := padB.Write(ctx, websocket.MessageText, []byte(`{"type":"sessionSwitch","program":7}`)); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case got := <-switches:
		if got != "pad-b 7" {
			t.Fatalf("session switch = %q, want pad-b 7", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sessionSwitch frame never dispatched")
	}

	// One device's brain leaving leaves the other's in place.
	_ = padA.Close(websocket.StatusNormalClosure, "done")
	waitEnded(t, ended)
	if got := ev.get(); got[len(got)-1] != "disconnect pad-a" {
		t.Fatalf("callbacks = %q, want pad-a's disconnect last", got)
	}
	if hubs.Hub("pad-a").Connected() || !hubs.Hub("pad-b").Connected() {
		t.Fatal("pad-a's brain leaving touched pad-b's")
	}
}

// TestRegisterHubsNilDeviceOf: without a deviceOf every brain is the default
// device's.
func TestRegisterHubsNilDeviceOf(t *testing.T) {
	hubs := NewHubs()
	mux := http.NewServeMux()
	RegisterHubs(mux, hubs, nil, DeviceCallbacks{})
	wsURL, _ := controlServer(t, mux)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dialBrain(t, ctx, wsURL, "pad-a") // the header is not looked at
	waitFor(t, "the brain", func() bool {
		h, ok := hubs.Lookup(DefaultDevice)
		return ok && h.Connected()
	})
	if got := hubs.Devices(); !slices.Equal(got, []string{DefaultDevice}) {
		t.Fatalf("Devices() = %q, want only the default device", got)
	}
}

// TestHubs covers the set itself: the zero value works, Hub adds a device once,
// Lookup never adds one, and Devices sorts the default device first.
func TestHubs(t *testing.T) {
	var hubs Hubs
	if _, ok := hubs.Lookup("pad-b"); ok {
		t.Fatal("Lookup found a device in an empty set")
	}
	if got := hubs.Devices(); len(got) != 0 {
		t.Fatalf("Devices() = %q, want none", got)
	}
	b := hubs.Hub("pad-b")
	if hubs.Hub("pad-b") != b {
		t.Fatal("Hub returned a new hub for a known device")
	}
	if h, ok := hubs.Lookup("pad-b"); !ok || h != b {
		t.Fatal("Lookup did not return the device's hub")
	}
	hubs.Hub("pad-a")
	hubs.Hub(DefaultDevice)
	if got := hubs.Devices(); !slices.Equal(got, []string{DefaultDevice, "pad-a", "pad-b"}) {
		t.Fatalf("Devices() = %q", got)
	}
	if b.Connected() {
		t.Fatal("a new hub reports a brain")
	}
}
