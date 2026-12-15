package osc

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/teemow/midi-transport"
)

// A connected socket has exactly one reader, shared by every listener and
// query. Start it lazily so packets sent before the first Listen stay queued.
type endpoint struct {
	*net.UDPConn
	mu         sync.Mutex
	reading    bool
	pending    map[string]chan reply
	listeners  map[chan transport.Event]func() bool // stop the context callback
	stopRemote context.CancelFunc
	interrupt  func()
	closed     bool
}

type reply struct {
	args []any
	err  error
}

// Keep the original backpressure for a single listener. If it fills its
// buffer, adding a query or another listener must still make progress.
// Interrupt the blocked delivery and wait until it has let go of the channel
// before closing a listener or changing who shares the reader.
func (e *endpoint) lockForUpdate() {
	e.mu.Lock()
	if e.interrupt != nil {
		e.interrupt()
		e.interrupt = nil
	}
}

func (e *endpoint) Close() error {
	e.lockForUpdate()
	e.closed = true
	e.mu.Unlock()
	return e.UDPConn.Close()
}

// Query sends address without arguments and returns the first matching
// reply's arguments. Give ctx a deadline to override the one-second timeout.
// Queries for distinct addresses can run concurrently. OSC has no request ID,
// so a second outstanding query for the same address is refused. A mirrored
// change at that address is indistinguishable from a reply.
func (t *Transport) Query(ctx context.Context, endpointID, address string) ([]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := t.connFor(endpointID)
	if err != nil {
		return nil, err
	}
	pkt, err := EncodeMessage(address, nil)
	if err != nil {
		return nil, err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Second)
		defer cancel()
	}

	ch := make(chan reply, 1)
	conn.lockForUpdate()
	if conn.pending[address] != nil {
		conn.mu.Unlock()
		return nil, fmt.Errorf("osc: already querying %s on %s", address, endpointID)
	}
	conn.pending[address] = ch
	conn.startReader()
	conn.mu.Unlock()
	defer func() {
		conn.lockForUpdate()
		delete(conn.pending, address)
		conn.mu.Unlock()
	}()

	if _, err := conn.Write(pkt); err != nil {
		return nil, fmt.Errorf("osc: query %s on %s: %w", address, endpointID, err)
	}
	select {
	case r := <-ch:
		return r.args, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Listen streams incoming messages, including query replies, until ctx is
// done or the socket closes. Listeners share one /xremote subscription unless
// WithoutXRemote was set. Drain each listener promptly. An overflowing listener
// can lose messages but never blocks other listeners or queries.
func (t *Transport) Listen(ctx context.Context, endpointID string) (<-chan transport.Event, error) {
	conn, err := t.connFor(endpointID)
	if err != nil {
		return nil, err
	}
	out := make(chan transport.Event, 64)
	conn.lockForUpdate()
	defer conn.mu.Unlock()
	if len(conn.listeners) == 0 && t.xremoteEvery > 0 {
		remote, cancel := context.WithCancel(context.Background())
		conn.stopRemote = cancel
		go t.xremoteLoop(remote, conn.UDPConn)
	}
	conn.listeners[out] = context.AfterFunc(ctx, func() {
		conn.lockForUpdate()
		defer conn.mu.Unlock()
		conn.removeListener(out)
	})
	conn.startReader()
	return out, nil
}

// removeListener and startReader are called with e.mu held.
func (e *endpoint) removeListener(out chan transport.Event) {
	if stop, ok := e.listeners[out]; ok {
		stop()
		delete(e.listeners, out)
		close(out)
		if len(e.listeners) == 0 && e.stopRemote != nil {
			e.stopRemote()
			e.stopRemote = nil
		}
	}
}

func (e *endpoint) startReader() {
	if !e.reading {
		e.reading = true
		go e.readLoop()
	}
}

func (e *endpoint) readLoop() {
	buf := make([]byte, 64*1024)
	for {
		n, err := e.Read(buf)
		if err != nil {
			e.mu.Lock()
			e.reading = false
			for out := range e.listeners {
				e.removeListener(out)
			}
			for _, ch := range e.pending {
				select {
				case ch <- reply{err: err}:
				default: // already answered
				}
			}
			e.mu.Unlock()
			return
		}
		msgs, err := DecodePacket(buf[:n])
		if err != nil {
			continue
		}
		for _, m := range msgs {
			e.dispatch(m)
		}
	}
}

func (e *endpoint) dispatch(m Message) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}
	query := e.pending[m.Addr]
	for out := range e.listeners {
		args := m.Args
		// Every caller owns its slice, including any blob arguments.
		if query != nil || len(e.listeners) > 1 {
			args = slices.Clone(args)
			for i, a := range args {
				if b, ok := a.([]byte); ok {
					args[i] = slices.Clone(b)
				}
			}
		}
		ev := transport.Event{Kind: transport.OSCEvent, OSCAddr: m.Addr, OSCArgs: args}
		select {
		case out <- ev:
		default:
			if len(e.listeners) == 1 && len(e.pending) == 0 {
				wake, done := make(chan struct{}), make(chan struct{})
				e.interrupt = func() { close(wake); <-done }
				e.mu.Unlock()
				select {
				case out <- ev:
				case <-wake:
				}
				close(done)
				e.mu.Lock()
				e.interrupt = nil
				return
			}
		}
	}
	if query != nil {
		select {
		case query <- reply{args: m.Args}:
		default: // the first reply wins
		}
	}
}
