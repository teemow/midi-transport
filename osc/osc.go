// Package osc implements the OSC/UDP transport, used for the Behringer X32.
// Endpoints are host:port targets (port defaults to 10023, the X32's OSC
// server). Send, Query and Listen share one connected socket per endpoint.
// Query reads a value without subscribing. By default Listen periodically
// sends /xremote so the X32 mirrors changes back to the caller.
package osc

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/teemow/midi-transport"
)

// defaultPort is the X32's OSC/UDP server port (X-Air/XR uses 10024 — a
// different surface). Appended to an endpoint id that omits a port.
const defaultPort = "10023"

// defaultXRemoteInterval is how often Listen re-sends /xremote. The console
// stops mirroring changes if it does not hear from us within ~10s, so we renew
// comfortably inside that window.
const defaultXRemoteInterval = 9 * time.Second

// Transport is the OSC/UDP backend.
type Transport struct {
	xremoteEvery time.Duration
	noXRemote    bool

	mu    sync.Mutex
	conns map[string]*endpoint // endpoint id -> connected UDP socket
}

// Option configures the transport.
type Option func(*Transport)

// WithXRemoteInterval overrides how often Listen renews /xremote.
func WithXRemoteInterval(d time.Duration) Option {
	return func(t *Transport) {
		if d > 0 {
			t.xremoteEvery = d
		}
	}
}

// WithoutXRemote disables both the initial /xremote and renewals in Listen.
// It takes precedence over WithXRemoteInterval in either order.
// Query never subscribes, regardless of this option.
func WithoutXRemote() Option {
	return func(t *Transport) { t.noXRemote = true }
}

// New returns an OSC transport.
func New(opts ...Option) (*Transport, error) {
	t := &Transport{
		xremoteEvery: defaultXRemoteInterval,
		conns:        map[string]*endpoint{},
	}
	for _, o := range opts {
		o(t)
	}
	return t, nil
}

func (t *Transport) ID() string { return "osc" }

// Discover is a no-op for OSC: endpoints are configured as host:port via
// bindings, not auto-enumerated. (A LAN /info broadcast probe would need raw
// SO_BROADCAST handling and a known subnet; reachability is instead validated
// lazily — Connect resolves the address and Listen's /xremote elicits replies.)
func (t *Transport) Discover(ctx context.Context) ([]transport.Endpoint, error) {
	return nil, nil
}

// Pair is a no-op for OSC.
func (t *Transport) Pair(ctx context.Context, endpointID string) error { return nil }

// Connect resolves endpointID (host[:port]) and opens a connected UDP socket.
// UDP is connectionless, so this never round-trips the console; it only fails
// if the address cannot be resolved.
func (t *Transport) Connect(ctx context.Context, endpointID string) error {
	addr, err := resolve(endpointID)
	if err != nil {
		return err
	}
	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		return fmt.Errorf("osc: dial %s: %w", addr, err)
	}
	t.mu.Lock()
	if old := t.conns[endpointID]; old != nil {
		_ = old.Close()
	}
	t.conns[endpointID] = &endpoint{
		UDPConn:   conn,
		listeners: make(map[chan transport.Event]func() bool),
		pending:   make(map[string]*pendingQuery),
	}
	t.mu.Unlock()
	return nil
}

// Disconnect closes the endpoint's UDP socket, listeners and pending queries.
func (t *Transport) Disconnect(ctx context.Context, endpointID string) error {
	t.mu.Lock()
	conn := t.conns[endpointID]
	delete(t.conns, endpointID)
	t.mu.Unlock()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

// Send marshals ev.OSCAddr + ev.OSCArgs into an OSC packet and writes it.
func (t *Transport) Send(ctx context.Context, endpointID string, ev transport.Event) error {
	if ev.Kind != transport.OSCEvent {
		return fmt.Errorf("osc: cannot send %v event (OSC only)", ev.Kind)
	}
	conn, err := t.connFor(endpointID)
	if err != nil {
		return err
	}
	pkt, err := EncodeMessage(ev.OSCAddr, ev.OSCArgs)
	if err != nil {
		return err
	}
	if _, err := conn.Write(pkt); err != nil {
		return fmt.Errorf("osc: send to %s: %w", endpointID, err)
	}
	return nil
}

// xremoteLoop sends /xremote immediately and then every xremoteEvery until ctx
// is done, keeping the console's change-mirroring subscription alive.
func (t *Transport) xremoteLoop(ctx context.Context, conn *net.UDPConn) {
	pkt, err := EncodeMessage("/xremote", nil)
	if err != nil {
		return
	}
	ticker := time.NewTicker(t.xremoteEvery)
	defer ticker.Stop()
	for {
		// Stop promptly when the socket is closed (Disconnect) instead of
		// spinning writes at a dead fd until ctx is cancelled.
		if _, err := conn.Write(pkt); err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (t *Transport) connFor(endpointID string) (*endpoint, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	conn := t.conns[endpointID]
	if conn == nil {
		return nil, fmt.Errorf("osc: endpoint %s not connected", endpointID)
	}
	return conn, nil
}

// resolve turns a host[:port] endpoint id into a UDP address, defaulting the
// port to the X32's 10023 when omitted.
func resolve(endpointID string) (*net.UDPAddr, error) {
	if endpointID == "" {
		return nil, fmt.Errorf("osc: empty endpoint (want host[:port])")
	}
	hostport := endpointID
	if _, _, err := net.SplitHostPort(endpointID); err != nil {
		// No port (or a bare IPv6) — append the default and retry.
		hostport = net.JoinHostPort(strings.Trim(endpointID, "[]"), defaultPort)
	}
	addr, err := net.ResolveUDPAddr("udp", hostport)
	if err != nil {
		return nil, fmt.Errorf("osc: resolve %q: %w", endpointID, err)
	}
	return addr, nil
}
