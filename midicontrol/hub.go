// Package midicontrol is the off-MCP LAN listener that terminates the
// ProbeMidiBrain control channel (github.com/teemow/stagebox) and lets an
// agent push MIDI into the rig — notes, CC, program change, pitch bend,
// pressure and transport — by having the brain AUv3 emit them on its
// host MIDI-out at render time.
//
// It is the symmetric counterpart of internal/audiotap: where the audio tap is
// the agent's "ears" (an inbound stream the server receives), the MIDI control
// channel is the agent's "hands" (an outbound stream the server pushes). Both
// are SEPARATE listeners from the loopback-only MCP endpoint (the iPad cannot
// reach loopback) and both reuse the iPad app's ServerClient/webSocketURL.
//
// The brain is the WebSocket *client* (it dials the server, like the tap), so
// a Hub holds at most one live connection and writes command frames to it.
// A server that reaches several devices (one brain each) keeps a Hub per device
// in Hubs and mounts it with RegisterHubs, telling each request's device
// itself; a single-device server keeps one Hub and mounts it with Register.
// Nothing is written to disk; the channel is volatile rig control.
package midicontrol

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// Command is a single control frame pushed to the connected ProbeMidiBrain. The
// brain decodes it off its networking thread, enqueues it on a lock-free ring,
// and emits the corresponding MIDI 1.0 bytes from its realtime render block.
//
// Type is one of: "noteOn", "noteOff", "cc", "pc", "pitchBend",
// "channelPressure", "polyPressure", "transport". Channel is 1-16 (ignored for transport).
// The remaining fields are interpreted per Type. A brain that does not know a
// type drops the frame, so a newer type reaches an older brain harmlessly.
type Command struct {
	Type string `json:"type"`

	Channel int `json:"channel,omitempty"`

	// noteOn / noteOff / polyPressure. Not omitempty: note 0 and velocity 0 are meaningful
	// (note 0 = C-1; velocity 0 = note-off), so the field must stay on the wire
	// rather than relying on the brain's zero-default.
	Note     int `json:"note"`
	Velocity int `json:"velocity"`

	// cc. Not omitempty: controller 0 (Bank Select MSB) and value 0 (knob to
	// minimum) are common and meaningful. Value is also a pitchBend's 14-bit
	// value (0..PitchBendMax, PitchBendCentre at rest) and a channelPressure or polyPressure command's
	// value (0..127).
	Controller int `json:"controller"`
	Value      int `json:"value"`

	// pc. Not omitempty: program 0 is a valid program.
	Program int `json:"program"`

	// transport: "start" | "stop" | "continue"
	Action string `json:"action,omitempty"`
}

// Hub owns one peer per device. Its mutex protects the current generation,
// status and in-flight requests. It is never held across network I/O.
type Hub struct {
	mu         sync.Mutex
	peer       *peer
	generation uint64
	lastSendAt time.Time
	sent       int64
}

type peer struct {
	conn        *websocket.Conn
	remote      string
	connectedAt time.Time
	hello       *Hello
	pending     map[string]*pendingRoute
	queue       chan write
	done        chan struct{}
}

type write struct {
	ctx    context.Context
	data   []byte
	result chan error
}

const queueDepth = 64

// NewHub returns an empty hub with no brain connected.
func NewHub() *Hub { return &Hub{} }

// CloseReasonReplaced tells an older brain not to dial straight back in.
const CloseReasonReplaced = "replaced by a newer connection"

// Connect returns a generation unique within this hub. Replacement invalidates
// the old writer and its waiters immediately, before the close handshake.
func (h *Hub) Connect(remote string, conn *websocket.Conn) uint64 {
	h.mu.Lock()
	old := h.peer
	if old != nil {
		if old.conn == conn {
			gen := h.generation
			h.mu.Unlock()
			return gen
		}
		close(old.done)
	}
	p := &peer{
		conn: conn, remote: remote, connectedAt: time.Now(),
		pending: make(map[string]*pendingRoute),
		queue:   make(chan write, queueDepth), done: make(chan struct{}),
	}
	h.generation++
	gen := h.generation
	h.peer = p
	h.mu.Unlock()

	go h.writer(p)
	if old != nil {
		go func() { _ = old.conn.Close(websocket.StatusNormalClosure, CloseReasonReplaced) }()
	}
	return gen
}

// Disconnect clears only the given connection, so a late read loop can never
// tear down its replacement.
func (h *Hub) Disconnect(conn *websocket.Conn) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if conn == nil || h.peer == nil || h.peer.conn != conn {
		return false
	}
	close(h.peer.done)
	h.peer = nil
	return true
}

func (h *Hub) Connected() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.peer != nil
}

// Remote returns the address of the connected brain (empty when none).
func (h *Hub) Remote() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.peer == nil {
		return ""
	}
	return h.peer.remote
}

// ErrNoBrain is returned by Send when no ProbeMidiBrain is connected.
var ErrNoBrain = errNoBrain{}

type errNoBrain struct{}

func (errNoBrain) Error() string {
	return "no ProbeMidiBrain connected to the /midi-control channel"
}

// Send writes a MIDI command. Only new commands require an announced feature.
func (h *Hub) Send(ctx context.Context, cmd Command) error {
	return h.SendJSON(ctx, cmd)
}

// SendJSON queues one frame and waits for the write. A full queue returns
// ErrQueueFull immediately. A canceled queued frame is skipped by the writer.
func (h *Hub) SendJSON(ctx context.Context, frame any) error {
	data, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	var feature string
	if cmd, ok := frame.(Command); ok && cmd.Type == TypePolyPressure {
		feature = cmd.Type
	}
	_, err = h.enqueue(ctx, data, feature, nil)
	return err
}

// enqueue registers the reply and submits the write on the same connection.
// Reconnecting between these steps must never forward a stale command.
func (h *Hub) enqueue(ctx context.Context, data []byte, feature string, route *pendingRoute) (*peer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w := write{ctx, data, make(chan error, 1)}
	h.mu.Lock()
	p, err := h.submit(w, feature, route)
	h.mu.Unlock()
	if err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return p, ctx.Err()
	case <-p.done:
		return p, ErrDisconnected
	case err := <-w.result:
		return p, err
	}
}

// submit runs under h.mu. The writer never waits for space here.
func (h *Hub) submit(w write, feature string, route *pendingRoute) (*peer, error) {
	p := h.peer
	if p == nil {
		return nil, ErrNoBrain
	}
	if feature != "" && !p.hello.Supports(feature) {
		return nil, fmt.Errorf("%w: %s", ErrUnavailable, feature)
	}
	if p.hello != nil && len(w.data) > p.hello.MaxFrameBytes {
		return nil, fmt.Errorf("frame of %d bytes exceeds peer's limit of %d", len(w.data), p.hello.MaxFrameBytes)
	}
	if route != nil {
		req := route.request
		if req.Generation != 0 && req.Generation != h.generation {
			return nil, ErrDisconnected
		}
		if p.pending[req.RequestID] != nil {
			return nil, fmt.Errorf("duplicate liveRouter request %q", req.RequestID)
		}
		if len(p.pending) >= queueDepth {
			// Evict a timed-out request before refusing a new one.
			for id, waiting := range p.pending {
				if waiting.result == nil {
					delete(p.pending, id)
					break
				}
			}
		}
		if len(p.pending) >= queueDepth {
			return nil, ErrQueueFull
		}
	}
	select {
	case p.queue <- w:
		if route != nil {
			p.pending[route.request.RequestID] = route
		}
		return p, nil
	default:
		return nil, ErrQueueFull
	}
}

func (h *Hub) writer(p *peer) {
	for {
		select {
		case <-p.done:
			return
		case w := <-p.queue:
			if w.ctx.Err() != nil {
				continue
			}
			select {
			case <-p.done:
				return
			default:
			}
			err := p.conn.Write(w.ctx, websocket.MessageText, w.data)
			h.mu.Lock()
			if h.peer != p {
				h.mu.Unlock()
				return
			}
			if err == nil {
				h.lastSendAt = time.Now()
				h.sent++
			}
			h.mu.Unlock()
			w.result <- err
		}
	}
}

// Status is the read-only view of the control channel.
type Status struct {
	Generation     uint64 `json:"generation"`
	Hello          *Hello `json:"hello,omitempty"`
	Connected      bool   `json:"connected"`
	Remote         string `json:"remote,omitempty"`
	ConnectedForMS int64  `json:"connected_for_ms,omitempty"`
	LastSendAgeMS  int64  `json:"last_send_age_ms,omitempty"`
	Sent           int64  `json:"sent"`
}

// Status returns a snapshot of the channel state for reporting.
func (h *Hub) Status() Status {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := Status{Generation: h.generation, Sent: h.sent}
	now := time.Now()
	if p := h.peer; p != nil {
		st.Connected = true
		st.Remote = p.remote
		st.ConnectedForMS = now.Sub(p.connectedAt).Milliseconds()
		st.Hello = p.hello.clone()
	}
	if !h.lastSendAt.IsZero() {
		st.LastSendAgeMS = now.Sub(h.lastSendAt).Milliseconds()
	}
	return st
}
