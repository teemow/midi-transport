# Release notes

## Unreleased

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
