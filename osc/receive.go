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
	pending    map[string]*pendingQuery
	listeners  map[chan transport.Event]func() bool // stop the context callback
	stopRemote context.CancelFunc
	interrupt  func()
	closed     bool
}

type reply struct {
	args []any
	err  error
}

// Protected by endpoint.mu until done closes, then immutable.
type pendingQuery struct {
	done    chan struct{}
	waiters int
	reply
}

// finish runs with e.mu held. A late write error must not complete a new
// query for the same address after the reader already delivered a reply.
func (e *endpoint) finish(address string, q *pendingQuery, r reply) {
	if e.pending[address] == q {
		delete(e.pending, address)
		q.reply = r
		close(q.done)
	}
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
// Concurrent callers for the same endpoint and address share one request.
// Each has its own deadline and receives its own copy of the arguments.
// OSC has no request ID, so a mirrored change at that address is
// indistinguishable from a reply.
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

	conn.lockForUpdate()
	q := conn.pending[address]
	first := q == nil
	if first {
		q = &pendingQuery{done: make(chan struct{})}
		conn.pending[address] = q
		conn.startReader()
	}
	q.waiters++
	conn.mu.Unlock()

	if first {
		if _, err := conn.Write(pkt); err != nil {
			conn.mu.Lock()
			conn.finish(address, q, reply{err: fmt.Errorf("osc: query %s on %s: %w", address, endpointID, err)})
			conn.mu.Unlock()
		}
	}
	select {
	case <-q.done:
		if q.waiters > 1 {
			return cloneArgs(q.args), q.err
		}
		return q.args, q.err
	case <-ctx.Done():
		conn.mu.Lock()
		if conn.pending[address] == q {
			q.waiters--
			if q.waiters == 0 {
				delete(conn.pending, address)
			}
		}
		conn.mu.Unlock()
		return nil, ctx.Err()
	}
}

// Listen streams incoming messages, including query replies, until ctx is
// done or the socket closes. Listeners share one /xremote subscription unless
// WithoutXRemote was set. Drain each listener promptly. A new listener or
// query can interrupt delivery to a full buffer and drop the event in flight.
// Once started by Listen or Query, the reader drains the socket even between
// calls. Messages with no listener or matching query are discarded.
func (t *Transport) Listen(ctx context.Context, endpointID string) (<-chan transport.Event, error) {
	conn, err := t.connFor(endpointID)
	if err != nil {
		return nil, err
	}
	out := make(chan transport.Event, 64)
	conn.lockForUpdate()
	defer conn.mu.Unlock()
	if len(conn.listeners) == 0 && !t.noXRemote {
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
			for addr, q := range e.pending {
				e.finish(addr, q, reply{err: err})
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

// Each listener or query caller owns its slice, including blob arguments.
func cloneArgs(args []any) []any {
	out := slices.Clone(args)
	for i, a := range out {
		if b, ok := a.([]byte); ok {
			out[i] = slices.Clone(b)
		}
	}
	return out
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
		if query != nil || len(e.listeners) > 1 {
			args = cloneArgs(args)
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
		e.finish(m.Addr, query, reply{args: m.Args})
	}
}
