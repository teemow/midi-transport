# Release notes

## Unreleased

### MIDI control

- Peers can announce their features, play polyphonic pressure and acknowledge
  live keyboard route changes. Match typed `RouterError` rejections using
  `errors.Is`. Callbacks include the connection generation, and
  `OnPeerDisconnect` also fires when a newer connection replaces the peer.
- Each peer now has a bounded writer queue. `ErrQueueFull` rejects ordinary
  commands when full. Releases have reserved space, try a free slot even
  after cancellation and stay queued once accepted.
- Capture the MIDI a peer received and routed during a take with
  `Hub.StartCapture`, `Capture.End` and `Hub.Subscribe`. A `CaptureResult`
  is complete only when sequence and counts agree; otherwise its `Reason`
  says why. Peers forward raw `footswitch` events, and `Hub.SetPlayAlong`
  holds back the peer's scenes. Hello gains `playAlong` and the features
  `midiCapture` and `playAlong`.
- `Hub.WriteAUMFile` has a peer with the feature `aumFile` put a preset or a
  project into AUM's folder, and waits until it is in place. A refusal is an
  `AUMFileError`.
- `Locate` puts the host's transport at a time, on a peer with the feature
  `locate`. `Command` gains `Seconds` for it.
- A context error from `Send` or `SendJSON` leaves delivery uncertain because
  the socket write has its own deadline. Release notes even after a failed
  note-on unless `ErrNoBrain`, `ErrQueueFull` or `ErrUnavailable` confirms
  rejection. Failed socket writes now match `ErrDisconnected`.

### OSC

- Use `Query` to read an address without subscribing to desk changes.
  Concurrent calls for the same endpoint and address share one request
  and its first matching reply. Each caller has its own deadline and its
  own copy of the arguments. `WithoutXRemote` disables the subscription
  for listeners regardless of option order.
- Use `EncodeMessage` and `DecodePacket` to work with OSC packets directly.

When upgrading, keep a listener active if you need every event. The first
`Listen` or `Query` starts a reader that drains the socket until `Disconnect`.
Previously the kernel buffered packets between listeners. Now the reader
drops packets with no listener or matching query.

Drain each listener promptly. If a sole listener's buffer fills, starting
a query or a second listener can drop the event waiting for delivery. While
the reader is shared, a full listener can miss events so the others can
keep receiving them.

### AUv3 dumps

- `auv3.Handler` takes a plugin dump of up to 32 MiB, up from 8 MiB. A synth
  that publishes the parameters of all 16 parts sends more than 8 MiB.
