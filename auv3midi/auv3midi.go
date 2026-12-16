// Package auv3midi implements the auv3midi transport: the LAN control channel
// into AUM that drives AUv3 plugins. It is a thin adapter over
// midicontrol.Hub — the off-MCP WebSocket the ProbeMidiBrain dials —
// presented as a transport.Transport so a device type can simply declare
// `transport: auv3midi` and the engine resolves/sends it like any other backend.
//
// The brain is the agent's "hands": each rendered MIDI event is decoded into a
// midicontrol.Command and pushed to the connected brain, which re-emits it on
// its host MIDI-out inside AUM. The channel is outbound-only — there is no
// inbound MIDI from the brain — so Listen yields no events, and Connect/Pair are
// no-ops (the brain dials the server, not the other way round).
//
// Each device has its own brain. Over a set of hubs (NewHubs) the endpoint
// names the device: BrainEndpoint ("brain") is the default device's brain,
// "brain@<device>" another device's (EndpointFor and ParseEndpoint build and
// read the form).
package auv3midi

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/teemow/midi-transport"
	"github.com/teemow/midi-transport/midicontrol"
)

// ID is the transport id device types declare to route over the brain channel.
const ID = "auv3midi"

// BrainEndpoint is the endpoint of the default device's brain. The brain
// re-emits inside AUM whatever the target plugin, so one endpoint per device
// is all the routing there is. It is exported so the bind/discovery surface
// can name the brain endpoint from one source instead of re-typing the literal.
const BrainEndpoint = "brain"

// EndpointFor returns the endpoint of device's brain: BrainEndpoint for the
// default device (midicontrol.DefaultDevice), "brain@<device>" for any other.
func EndpointFor(device string) string {
	if device == midicontrol.DefaultDevice {
		return BrainEndpoint
	}
	return BrainEndpoint + "@" + device
}

// ParseEndpoint returns the device whose brain endpointID names; ok is false
// when it names none. BrainEndpoint and the empty endpoint (a device bound
// without one) name the default device, "brain@<device>" names device.
func ParseEndpoint(endpointID string) (device string, ok bool) {
	if endpointID == "" || endpointID == BrainEndpoint {
		return midicontrol.DefaultDevice, true
	}
	device, ok = strings.CutPrefix(endpointID, BrainEndpoint+"@")
	if !ok || device == "" {
		return "", false
	}
	return device, true
}

// ErrUnknownDevice is returned (wrapped) by Send for an endpoint whose device
// has no hub. midicontrol.ErrNoBrain instead means the device is known but its
// brain is not connected.
var ErrUnknownDevice = errors.New("unknown device")

// hubSet is what the transport routes over: a *midicontrol.Hubs, or a single
// hub as the default device's.
type hubSet interface {
	Lookup(device string) (*midicontrol.Hub, bool)
	Devices() []string
}

// singleHub is one hub, the default device's.
type singleHub struct{ hub *midicontrol.Hub }

func (s singleHub) Lookup(device string) (*midicontrol.Hub, bool) {
	if device != midicontrol.DefaultDevice {
		return nil, false
	}
	return s.hub, true
}

func (s singleHub) Devices() []string { return []string{midicontrol.DefaultDevice} }

// Transport adapts the ProbeMidiBrain control hubs to the transport.Transport
// interface. The hubs hold the live brain connections and serialize command
// frames to them; this type only routes an endpoint to its device's hub and
// translates between wire MIDI events and the hub's command frames.
type Transport struct {
	hubs hubSet
}

// New returns an auv3midi transport over a single control hub, the default
// device's: its endpoint is BrainEndpoint. hub must be non-nil (it is shared
// with the LAN receiver that registers the brain connection).
func New(hub *midicontrol.Hub) *Transport {
	return &Transport{hubs: singleHub{hub}}
}

// NewHubs returns an auv3midi transport over a set of control hubs, one per
// device: EndpointFor(device) reaches device's brain. hubs must be non-nil (it
// is shared with the LAN receiver, midicontrol.RegisterHubs, that registers
// the brain connections).
func NewHubs(hubs *midicontrol.Hubs) *Transport {
	return &Transport{hubs: hubs}
}

// hub resolves endpointID to its device and the device's hub.
func (t *Transport) hub(endpointID string) (string, *midicontrol.Hub, error) {
	device, ok := ParseEndpoint(endpointID)
	if !ok {
		return "", nil, fmt.Errorf("auv3midi: endpoint %q is neither %q nor %q", endpointID, BrainEndpoint, EndpointFor("<device>"))
	}
	hub, ok := t.hubs.Lookup(device)
	if !ok {
		return "", nil, fmt.Errorf("auv3midi: endpoint %q: %w %q", endpointID, ErrUnknownDevice, device)
	}
	return device, hub, nil
}

func (t *Transport) ID() string { return ID }

// Discover surfaces each connected brain as an endpoint, the default device's
// first, so a discovery pass can show which devices' auv3midi channels are
// live. It returns nothing when no brain is connected.
func (t *Transport) Discover(ctx context.Context) ([]transport.Endpoint, error) {
	var eps []transport.Endpoint
	for _, device := range t.hubs.Devices() {
		hub, ok := t.hubs.Lookup(device)
		if !ok {
			continue
		}
		st := hub.Status()
		if !st.Connected {
			continue
		}
		name := "ProbeMidiBrain (" + st.Remote + ")"
		if device != midicontrol.DefaultDevice {
			name = "ProbeMidiBrain on " + device + " (" + st.Remote + ")"
		}
		eps = append(eps, transport.Endpoint{
			ID:        EndpointFor(device),
			Name:      name,
			Transport: ID,
			Connected: true,
		})
	}
	return eps, nil
}

// Pair is a no-op: the brain channel has no pairing.
func (t *Transport) Pair(ctx context.Context, endpointID string) error { return nil }

// Connect is a no-op: the brain dials the server (the hub registers the
// connection from the LAN receiver), so there is nothing to open here. Send
// surfaces midicontrol.ErrNoBrain when nothing is connected.
func (t *Transport) Connect(ctx context.Context, endpointID string) error { return nil }

// Disconnect is a no-op: the brain connection is owned by the hub/receiver.
func (t *Transport) Disconnect(ctx context.Context, endpointID string) error { return nil }

// Send decodes a rendered MIDI event into a brain command frame and pushes it
// through the endpoint's hub, where the brain re-emits it inside AUM. An
// endpoint that names no device, or a device with no hub (ErrUnknownDevice),
// is an error; a known device whose brain is not connected reports
// midicontrol.ErrNoBrain. Non-MIDI events and MIDI the brain protocol cannot
// carry (such as SysEx) are skipped silently; device types
// that need those should speak a hardware transport instead.
func (t *Transport) Send(ctx context.Context, endpointID string, ev transport.Event) error {
	device, hub, err := t.hub(endpointID)
	if err != nil {
		return err
	}
	if ev.Kind != transport.MIDIEvent {
		return nil
	}
	cmd, ok := midicontrol.CommandFromMIDI(ev.Data)
	if !ok {
		return nil
	}
	err = hub.Send(ctx, cmd)
	if cmd.Type == midicontrol.TypePolyPressure && errors.Is(err, midicontrol.ErrUnavailable) {
		return nil // An older brain cannot carry polyphonic aftertouch.
	}
	if device != midicontrol.DefaultDevice && errors.Is(err, midicontrol.ErrNoBrain) {
		return fmt.Errorf("device %q: %w", device, err)
	}
	return err
}

// Listen returns a channel that yields no events and closes when ctx is done:
// the brain channel is outbound-only (the agent's "hands", not its "ears"), so
// there is no inbound MIDI to reverse-map for feedback/learn. Returning a live
// no-op channel keeps StartInboundForDevices uniform across transports.
func (t *Transport) Listen(ctx context.Context, endpointID string) (<-chan transport.Event, error) {
	out := make(chan transport.Event)
	go func() {
		<-ctx.Done()
		close(out)
	}()
	return out, nil
}
