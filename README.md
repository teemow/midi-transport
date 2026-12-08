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

## License

See [LICENSE](LICENSE).
