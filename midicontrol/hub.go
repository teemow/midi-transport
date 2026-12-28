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
	"slices"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// Command is a single control frame pushed to the connected ProbeMidiBrain. The
// brain decodes it off its networking thread, enqueues it on a lock-free ring,
// and emits the corresponding MIDI 1.0 bytes from its realtime render block.
//
// Type is one of: "noteOn", "noteOff", "cc", "pc", "pitchBend",
// "channelPressure", "polyPressure", "transport", "locate". Channel is 1-16
// (ignored for transport and locate).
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

	// locate: the time from the start of the timeline (see Locate). A pointer,
	// so that 0, the top, stays on the wire and other commands don't carry it.
	Seconds *float64 `json:"seconds,omitempty"`
}

// Hub owns one peer per device. Its mutex protects the current generation,
// status and in-flight requests. It is never held across network I/O.
type Hub struct {
	mu         sync.Mutex
	peer       *peer
	generation uint64
	lastSendAt time.Time
	sent       int64
	// subs receive capture and footswitch events (Subscribe).
	subs map[*Subscription]struct{}
	// stale counts capture and footswitch frames refused for an old
	// generation, another take or a duplicate event ID.
	stale int64
}

type peer struct {
	conn        *websocket.Conn
	remote      string
	connectedAt time.Time
	hello       *Hello
	pending     map[string]*pendingRoute
	files       map[string]chan AUMFileWritten // WriteAUMFile's requests
	queue       chan write
	done        chan struct{}
	capture     *Capture // the take being captured, if any
	footswitch  uint64   // the last footswitch event ID accepted
}

type write struct {
	ctx     context.Context
	data    []byte
	result  chan error
	release bool
	// generation, when set, binds the write to that connection: a
	// reconnect in between refuses it instead of sending it to the new peer.
	generation uint64
}

const (
	queueDepth = 64
	// Keep room for releases even under controller floods. Use one FIFO
	// so a release never passes its own note-on.
	releaseReserve = 16
	// coder/websocket closes the connection if Write's context expires.
	// An individual caller's shorter deadline must never do that.
	socketWriteTimeout = 5 * time.Second
)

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
		h.endCapture(old, CaptureReplaced)
	}
	p := &peer{
		conn: conn, remote: remote, connectedAt: time.Now(),
		pending: make(map[string]*pendingRoute), files: make(map[string]chan AUMFileWritten),
		queue: make(chan write, queueDepth+releaseReserve), done: make(chan struct{}),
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
	h.endCapture(h.peer, CaptureDisconnected)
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
// A context error leaves delivery uncertain. Send a corresponding release
// even after a failed note-on unless ErrNoBrain, ErrQueueFull or ErrUnavailable
// confirms rejection before admission. See SendJSON for cancellation behavior.
func (h *Hub) Send(ctx context.Context, cmd Command) error {
	return h.SendJSON(ctx, cmd)
}

// release reports whether dropping this command could leave a voice or
// controller active.
func (cmd Command) release() bool {
	switch cmd.Type {
	case "noteOff":
		return true
	case "noteOn":
		return cmd.Velocity == 0
	case "cc":
		return cmd.Controller == 120 || cmd.Controller == 121 || cmd.Controller == 123 ||
			((cmd.Controller == 64 || cmd.Controller == 66) && cmd.Value < 64)
	case TypePitchBend:
		return cmd.Value == PitchBendCentre
	case TypeChannelPressure:
		return cmd.Value == 0
	}
	return false
}

// SendJSON queues one frame and waits for the write. A context error after
// admission means the outcome is unknown. A write already in progress can
// finish after SendJSON returns, up to the independent socket deadline.
//
// Command releases try to enqueue even with an expired context. If full,
// they wait for space until ctx expires. Once accepted they survive caller
// cancellation. Other frames fail fast on saturation and are skipped if
// canceled while still queued. A disconnect discards this peer's queue.
func (h *Hub) SendJSON(ctx context.Context, frame any) error {
	data, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	var feature string
	cmd, _ := frame.(Command)
	if ptr, ok := frame.(*Command); ok && ptr != nil {
		cmd = *ptr
	}
	if cmd.Type == TypePolyPressure || cmd.Type == TypeLocate {
		feature = cmd.Type
	}
	_, err = h.enqueue(ctx, write{data: data, release: cmd.release()}, feature, nil)
	return err
}

// enqueue registers the reply and submits the write on the same connection.
// Reconnecting between these steps must never forward a stale command.
func (h *Hub) enqueue(ctx context.Context, w write, feature string, route *pendingRoute) (*peer, error) {
	if err := ctx.Err(); err != nil && !w.release {
		return nil, err
	}
	w.ctx, w.result = ctx, make(chan error, 1)
	h.mu.Lock()
	p := h.peer
	if p == nil {
		h.mu.Unlock()
		return nil, ErrNoBrain
	}
	if w.release {
		h.mu.Unlock()
		// Give cleanup sent immediately after cancellation the first
		// available slot. A single select could choose ctx.Done instead.
		select {
		case p.queue <- w:
		default:
			select {
			case p.queue <- w:
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-p.done:
				return nil, ErrDisconnected
			}
		}
	} else {
		err := h.submit(p, w, feature, route)
		h.mu.Unlock()
		if err != nil {
			return nil, err
		}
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
func (h *Hub) submit(p *peer, w write, feature string, route *pendingRoute) error {
	if w.generation != 0 && w.generation != h.generation {
		return ErrDisconnected
	}
	if feature != "" && !p.hello.Supports(feature) {
		return fmt.Errorf("%w: %s (%w)", ErrUnavailable, feature, ErrUnsupportedFeature)
	}
	if route != nil {
		if len(w.data) > p.hello.MaxFrameBytes {
			return fmt.Errorf("liveRouter frame of %d bytes exceeds peer's limit of %d", len(w.data), p.hello.MaxFrameBytes)
		}
		req := route.request
		if old := p.pending[req.RequestID]; old != nil {
			// Late replies can satisfy the retry only when every field matches.
			prev := old.request
			if old.result != nil || prev.SessionID != req.SessionID || prev.ExpectedRevision != req.ExpectedRevision ||
				prev.InputChannel != req.InputChannel || prev.Target != req.Target ||
				!slices.Equal(prev.Targets, req.Targets) || !slices.Equal(prev.Zones, req.Zones) {
				return fmt.Errorf("duplicate liveRouter request %q", req.RequestID)
			}
			route.original = old
		} else if len(p.pending) >= queueDepth {
			// Evict a timed-out request before refusing a new one.
			for id, waiting := range p.pending {
				if waiting.result == nil {
					delete(p.pending, id)
					break
				}
			}
			if len(p.pending) >= queueDepth {
				return ErrQueueFull
			}
		}
	}
	if len(p.queue) >= queueDepth {
		return ErrQueueFull
	}
	select {
	case p.queue <- w:
		if route != nil {
			p.pending[route.request.RequestID] = route
		}
		return nil
	default:
		return ErrQueueFull
	}
}

func (h *Hub) writer(p *peer) {
	for {
		select {
		case <-p.done:
			return
		case w := <-p.queue:
			if !w.release && w.ctx.Err() != nil {
				continue
			}
			select {
			case <-p.done:
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), socketWriteTimeout)
			err := p.conn.Write(ctx, websocket.MessageText, w.data)
			cancel()
			h.mu.Lock()
			if h.peer != p {
				h.mu.Unlock()
				return
			}
			if err == nil {
				h.lastSendAt = time.Now()
				h.sent++
			} else {
				// A failed WebSocket write closes this connection. The read
				// loop owns teardown and disconnect notifications.
				err = fmt.Errorf("%w: %w", ErrDisconnected, err)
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
	// Capture is the take being captured ("" when none).
	Capture string `json:"capture,omitempty"`
	// Stale counts capture and footswitch frames refused for an old
	// generation, another take or a repeated event ID.
	Stale int64 `json:"stale,omitempty"`
}

// Status returns a snapshot of the channel state for reporting.
func (h *Hub) Status() Status {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := Status{Generation: h.generation, Sent: h.sent, Stale: h.stale}
	now := time.Now()
	if p := h.peer; p != nil {
		if p.capture != nil {
			st.Capture = p.capture.start.TakeID
		}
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
