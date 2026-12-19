# midi-transport

MIDI/OSC transport backends extracted from
[roadie](https://github.com/teemow/roadie). This is the
IO layer: the pluggable `Transport` interface and its implementations (OSC over
UDP, USB MIDI via ALSA, vendor USB HID, BLE-MIDI over BlueZ/D-Bus, and the AUv3
bridge), plus the off-MCP control hub and the LAN probe-dump receiver.

It pairs with [midi-device](https://github.com/teemow/midi-device) (the
declarative device kernel). Transports move bytes; bring your own control loop —
orchestration (desired/observed state, feedback, scene recall) stays in the
consumer.

## Install

```
go get github.com/teemow/midi-transport
```

## Packages

- `transport` (module root) — the `Transport` interface plus the shared value
  types (`Event`, `EventKind`, `Endpoint`). Implement `Transport` to add a new
  protocol.
- `transport/osc` — OSC over UDP (e.g. a Behringer X32).
- `transport/usbmidi` — USB MIDI ports via ALSA (gomidi). Cgo-gated, with a
  `!cgo` stub.
- `transport/usbhid` — vendor USB HID pipes (raw reports). Linux-gated, with a
  `!linux` stub.
- `transport/blemidi` — BLE-MIDI discovery/pairing/data path over BlueZ/D-Bus.
  Cgo-gated ALSA helper, with a `!cgo` stub.
- `transport/auv3midi` — bridges the AUv3 brain plugin over the `midicontrol`
  WebSocket hubs, one endpoint per device's brain.
- `transport/midicontrol` — the off-MCP WebSocket hub the AUv3 brain dials in
  to, one per device.
- `transport/auv3` — the LAN listener that ingests AUv3 parameter-tree dumps
  POSTed by the [stagebox](https://github.com/teemow/stagebox) iPad app.

Platform note: the BLE-MIDI and USB-HID/USB-MIDI backends are Linux/cgo
specific and ship build-tagged stubs, so cross-platform and kernel-only
consumers still compile.

## Brains on several devices

Each device (a tablet running the host app with the AUv3 brain) dials the same
`GET /midi-control` route. A single-device server keeps one `midicontrol.Hub`,
mounts it with `midicontrol.Register` and sends over `auv3midi.New(hub)` to the
endpoint `brain`. A server that reaches several devices keeps a hub per device
and tells each request's device itself; the library never guesses:

```go
hubs := midicontrol.NewHubs()
hubs.Hub("pad-b") // known before its brain dials in: sends report ErrNoBrain, not ErrUnknownDevice
midicontrol.RegisterHubs(mux, hubs,
	func(r *http.Request) string { return deviceFromContext(r.Context()) }, // nil: the default device
	midicontrol.DeviceCallbacks{
		OnConnect:    func(device, remote string) { /* ... */ },
		OnDisconnect: func(device, remote string) { /* ... */ },
	})
brains := auv3midi.NewHubs(hubs)
err := brains.Send(ctx, auv3midi.EndpointFor("pad-b"), ev) // "brain@pad-b"; "brain" is the default device ("")
```

A newer brain for a device replaces the older one: the hub closes the old
socket with a normal close (`midicontrol.CloseReasonReplaced`), and
`OnDisconnect` fires only when a device is left without a brain.
`OnPeerDisconnect` also reports the end of each replaced generation.

## Live keyboard routing

The peer sends [hello](midicontrol/testdata/hello.json) first. Check
`hub.Status().Hello.Supports(midicontrol.LiveRouterType)` before offering
switches. A legacy peer can still receive MIDI commands and report
`sessionSwitch`. The hub returns `ErrUnavailable` for unannounced features,
including [poly pressure](midicontrol/testdata/polyPressure.json).
The `auv3midi` adapter skips unsupported poly pressure on legacy peers.
An invalid first hello is logged. Its connection remains available for legacy
MIDI. The peer's `maxFrameBytes` applies to route requests.

Each writer has one FIFO with 64 ordinary slots and another 16 reserved for
releases. Ordinary commands can fail with `ErrQueueFull`. Note-offs, zero
velocity note-ons, sustain and sostenuto releases, CC 120/121/123, pitch
bend to centre and channel pressure to zero wait for space until the caller's
deadline. Even with an expired context a release tries to take a free slot.
Once admitted, releases stay queued even if the caller times out.

**A context error from `Send` or `SendJSON` leaves delivery uncertain.** An
in-progress socket write has its own five-second timeout and can still
complete after the caller returns. Pair a note-on with a release even on
error unless `ErrNoBrain`, `ErrQueueFull` or `ErrUnavailable` confirms rejection
before admission. A failed write or replacement reports `ErrDisconnected`.
The old queue is discarded, so the receiving peer must release its held notes
when the connection ends.

Use `Hub.SetLiveRouter` with a deadline, the observed generation and revision,
and the prepared session's [roster and zones](midicontrol/testdata/liveRouter.json).
Channels are 1-based. The keyboard can use 1–16 except ThreeFoot's input
channel 14. Each destination has a different output channel. Up to eight zones
can split or layer the keyboard. `LiveRouter.Validate` checks the roster,
note ranges, transposition, velocity curve (`linear`, `soft`, `hard`), handoff
(`seamless`, `cut`) and matching controller filters on shared outputs. An empty
target with an empty zones array switches off. Request IDs are generated by
default. A successful [render acknowledgement](midicontrol/testdata/liveRouterApplied.json)
advances the revision by one. An [explicit rejection](midicontrol/testdata/staleRevision.json)
returns the reply and a wrapped `RouterError` matched with `errors.Is`. On
timeout the result is unknown. Late replies can still advance the route.
Read status before retrying. An identical request can reuse its ID after
timeout while the peer generation and route revision remain unchanged.
A retry reports `busy` or `staleRevision` immediately. A late successful
receipt for the original request can still update the route.

`OnLiveRouterApplied` receives matched replies and local changes (no request
ID). Match both device and generation when consuming callbacks asynchronously.
The latest acknowledged state is available in `Status.Hello`. A throttled
[activity count](midicontrol/testdata/liveKeysActivity.json) belongs only to
the current session and revision. `OnLiveKeysActivity` delivers each accepted
update before the next switch, so a recorder can capture short-lived routes.
`firstNoteSample` identifies the first emitted note on that route in the
brain's render clock. While recording, hello's `takeFrame` describes the
latest block at connection time. An acknowledgement's `takeFrame` describes
the switch itself. A switch clears `Status.Hello.TakeFrame` so clients never
confuse the two positions.

The six [wire fixtures](midicontrol/testdata) are shared byte for byte with
stagebox's `Tests/ProbeMidiBrainTests/testdata`. Keep both sets in sync.
Tests use compact sorted JSON with a final newline.

### Measuring switch latency

Pass the elapsed time around `SetLiveRouter` to `ack.Timing`. The peer's
monotonic `receivedNs`, `renderNs` and `sentNs` separate receive-to-render
and render-to-reply time. Subtracting both intervals from the round trip
estimates transport, including queueing, serialization and callback overhead.
No clock synchronization is needed. A missing or inconsistent stamp yields
`ok == false`.

Run `go test -count=1 -v ./midicontrol -run TestLiveRouterTiming` for median,
p95 and worst times with six independent senders playing notes and CCs. For
every eighth switch, the test holds the writer until the switch queues behind
at least four MIDI frames. This wait counts towards the round trip. The test
uses a real loopback TCP WebSocket and simulates a 48 kHz peer at 64 and 128 frames
with a 500 µs receipt poll. It checks a round-trip p95 below 50 ms. Measure
the actual iPad link separately. UI latency, preset readiness and audible
onset remain independent of the render acknowledgement.

## License

See [LICENSE](LICENSE).
