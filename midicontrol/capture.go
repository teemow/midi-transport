package midicontrol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

// The capture contract. A server records audio while the peer captures the
// MIDI it received and routed. The JSON fixtures in testdata are the contract
// the peer encodes and decodes byte for byte.
const (
	// CaptureFeature in hello: the peer answers captureStart.
	CaptureFeature = "midiCapture"
	// PlayAlongFeature in hello: the peer holds back its scenes on request.
	PlayAlongFeature = "playAlong"

	CaptureStartType = "captureStart"
	CaptureReadyType = "captureReady"
	MIDICaptureType  = "midiCapture"
	// CaptureEndType names both the server's stop (CaptureStop) and the
	// peer's final account (CaptureEnd).
	CaptureEndType = "captureEnd"
	FootswitchType = "footswitch"
	PlayAlongType  = "playAlong"
)

// ErrSampleRate refuses a capture whose sample rate the peer does not render.
const ErrSampleRate RouterError = "sampleRateMismatch"

// CaptureStart binds a capture to a session, a take, the connection
// generation, the sample rate and the route revision and target in force.
// MaxFrameBytes is the largest midiCapture frame the server reads; the peer
// chunks its batches under it.
type CaptureStart struct {
	Type          string  `json:"type"`
	TakeID        string  `json:"takeId"`
	SessionID     string  `json:"sessionId"`
	Generation    uint64  `json:"generation"`
	SampleRate    float64 `json:"sampleRate"`
	Revision      uint64  `json:"revision"`
	Target        string  `json:"target"`
	MaxFrameBytes int     `json:"maxFrameBytes"`
}

// CaptureReady is the peer's answer, sent once its render thread captures.
// RenderSample is the first render block captured. Error refuses the take:
// wrongSession, staleRevision, busy, noOutput, sampleRateMismatch,
// invalidRequest or renderTimeout.
type CaptureReady struct {
	Type         string      `json:"type"`
	TakeID       string      `json:"takeId"`
	SessionID    string      `json:"sessionId"`
	Generation   uint64      `json:"generation"`
	Revision     uint64      `json:"revision"`
	Target       string      `json:"target"`
	RenderSample int64       `json:"renderSample"`
	TakeFrame    *int64      `json:"takeFrame,omitempty"`
	Error        RouterError `json:"error,omitempty"`
}

// MIDICapture is one batch. Seq counts batches of the take from 1. Drops is
// the peer's cumulative count of records it could not keep.
type MIDICapture struct {
	Type       string         `json:"type"`
	TakeID     string         `json:"takeId"`
	Generation uint64         `json:"generation"`
	Seq        uint64         `json:"seq"`
	Drops      uint64         `json:"drops"`
	Entries    []CaptureEntry `json:"entries"`
}

// CaptureEntry holds exactly one of Event, Context and TransportEdge, in the
// order the render thread saw them. Sample is the render sample: the event's
// own, or the start of the block for a context or an edge.
type CaptureEntry struct {
	Sample        int64           `json:"sample"`
	Event         *CapturedEvent  `json:"event,omitempty"`
	Context       *CaptureContext `json:"context,omitempty"`
	TransportEdge *TransportEdge  `json:"transportEdge,omitempty"`
}

// CapturedEvent is one input event and what the route emitted for it, under
// one ID. An event without Input is one the route emitted by itself, such as
// a release when the route changed.
type CapturedEvent struct {
	ID       uint64         `json:"id"`
	Revision uint64         `json:"revision"`
	Input    *CapturedMIDI  `json:"input,omitempty"`
	Emitted  []CapturedMIDI `json:"emitted"`
}

// CapturedMIDI is a MIDI 1.0 message. Channel is 1-based. Target is the
// route's destination for an emitted message, empty for the input.
type CapturedMIDI struct {
	Bytes   []int  `json:"bytes"`
	Channel int    `json:"channel"`
	Target  string `json:"target,omitempty"`
}

// CaptureContext is the host's musical context for a render block that
// has events. Beats, tempo and meter are the host's; TransportSample is the
// host's transport position, which AUM derives from beat and tempo.
type CaptureContext struct {
	Beat            float64 `json:"beat"`
	TransportSample float64 `json:"transportSample"`
	Tempo           float64 `json:"tempo"`
	Numerator       float64 `json:"numerator"`
	Denominator     int     `json:"denominator"`
	Cycling         bool    `json:"cycling"`
	CycleStart      float64 `json:"cycleStart"`
	CycleEnd        float64 `json:"cycleEnd"`
	Moving          bool    `json:"moving"`
	Recording       bool    `json:"recording"`
}

// TransportEdge is the transport's new state where it started, stopped,
// began or ended recording, or jumped (a loop or a relocation).
type TransportEdge struct {
	Moving    bool `json:"moving"`
	Recording bool `json:"recording"`
	Jump      bool `json:"jump"`
}

// CaptureStop asks the peer to end the take. The peer keeps capturing
// note-offs and pedal-ups for DrainMS, then answers with CaptureEnd.
type CaptureStop struct {
	Type       string `json:"type"`
	TakeID     string `json:"takeId"`
	Generation uint64 `json:"generation"`
	DrainMS    int    `json:"drainMs"`
}

// CaptureEnd is the peer's final account, after its last batch. Reason is
// set when the peer ended the take itself (for example "deallocated").
type CaptureEnd struct {
	Type       string `json:"type"`
	TakeID     string `json:"takeId"`
	Generation uint64 `json:"generation"`
	LastSeq    uint64 `json:"lastSeq"`
	Events     uint64 `json:"events"`
	Drops      uint64 `json:"drops"`
	Reason     string `json:"reason,omitempty"`
}

// Footswitch is a raw switch event. The server maps it to an action. EventID
// rises with every event of a peer; a repeated or older ID is dropped.
type Footswitch struct {
	Type         string `json:"type"`
	EventID      uint64 `json:"eventId"`
	Channel      int    `json:"channel"`
	Controller   int    `json:"controller"`
	Value        int    `json:"value"`
	RenderSample int64  `json:"renderSample"`
	Source       string `json:"source,omitempty"`
}

// PlayAlong tells the peer whether a Play Along is loaded. While one is, the
// peer plays none of its own scenes.
type PlayAlong struct {
	Type   string `json:"type"`
	Active bool   `json:"active"`
}

// Why a capture is incomplete. A complete capture has no reason.
const (
	CaptureTimeout      = "timeout"
	CaptureDisconnected = "disconnected"
	CaptureReplaced     = "replaced"
	CaptureRefused      = "refused"
	CaptureGap          = "gap"
	CaptureCountDiffers = "countDiffers"
	CapturePeerDrops    = "peerDrops"
	CapturePeerEnded    = "peerEnded"
)

// CaptureResult accounts for a take. Complete is true only when the server
// ended the take, the peer's final sequence and event count match what
// arrived, and the peer dropped nothing. Otherwise Reason says why; the
// caller keeps the audio it recorded separately.
type CaptureResult struct {
	TakeID     string `json:"takeId"`
	Generation uint64 `json:"generation"`
	Complete   bool   `json:"complete"`
	Reason     string `json:"reason,omitempty"`
	// PeerReason is the reason in the peer's CaptureEnd, if any.
	PeerReason string `json:"peerReason,omitempty"`
	// Ended reports that the peer's CaptureEnd arrived.
	Ended      bool     `json:"ended"`
	LastSeq    uint64   `json:"lastSeq"`
	Batches    uint64   `json:"batches"`
	Events     uint64   `json:"events"`
	PeerEvents uint64   `json:"peerEvents"`
	PeerDrops  uint64   `json:"peerDrops"`
	Missing    []uint64 `json:"missing,omitempty"`
	Duplicates uint64   `json:"duplicates"`
	Rejected   uint64   `json:"rejected"`
}

// Event is one item of a Subscription: exactly one field is set.
type Event struct {
	Generation uint64
	Ready      *CaptureReady
	Batch      *MIDICapture
	End        *CaptureResult
	Footswitch *Footswitch
}

// Subscription receives a hub's capture and footswitch events in order.
// The hub never waits for it: an event that does not fit the buffer is
// dropped for this subscriber alone and counted in Dropped.
type Subscription struct {
	hub     *Hub
	events  chan Event
	dropped atomic.Uint64
	closed  bool // under hub.mu
}

const (
	defaultSubscriptionBuffer = 1024
	// A batch more than this far ahead of a gap gives the gap up.
	reorderWindow = 64
	// maxMissing bounds Missing; Reason still names the gap.
	maxMissing = 64
)

// Subscribe returns a subscription with room for buffer events (a default
// when buffer is not positive). Subscribe before starting a capture to see
// all of it.
func (h *Hub) Subscribe(buffer int) *Subscription {
	if buffer <= 0 {
		buffer = defaultSubscriptionBuffer
	}
	s := &Subscription{hub: h, events: make(chan Event, buffer)}
	h.mu.Lock()
	if h.subs == nil {
		h.subs = map[*Subscription]struct{}{}
	}
	h.subs[s] = struct{}{}
	h.mu.Unlock()
	return s
}

// Events is closed by Close.
func (s *Subscription) Events() <-chan Event { return s.events }

// Dropped counts the events this subscriber missed because its buffer was
// full. A missed batch also shows as a gap in Seq.
func (s *Subscription) Dropped() uint64 { return s.dropped.Load() }

// Close stops delivery and closes Events.
func (s *Subscription) Close() {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	delete(s.hub.subs, s)
	close(s.events)
}

// publish runs under h.mu, so events reach every subscriber in the order
// they were accepted. The sends never wait.
func (h *Hub) publish(ev Event) {
	for s := range h.subs {
		select {
		case s.events <- ev:
		default:
			s.dropped.Add(1)
		}
	}
}

// Capture is one take on one connection. It ends when the peer reports its
// final account, the caller gives up, or the connection ends.
type Capture struct {
	hub   *Hub
	peer  *peer
	start CaptureStart
	ready chan CaptureReady

	// Under hub.mu.
	readyAck CaptureReady
	next     uint64
	pending  map[uint64]MIDICapture
	stopped  bool
	result   CaptureResult
	done     chan struct{}
}

// StartCapture asks the peer to capture a take and waits for its answer. Give
// ctx a deadline. Generation, when set, refuses a capture after a reconnect;
// SampleRate defaults to the peer's. The peer refuses a session, revision or
// sample rate that is not current, or a second take, with an error matching
// the RouterError code.
func (h *Hub) StartCapture(ctx context.Context, req CaptureStart) (*Capture, error) {
	if req.TakeID == "" || req.SessionID == "" {
		return nil, ErrInvalidRequest
	}
	req.Type = CaptureStartType
	h.mu.Lock()
	p := h.peer
	switch {
	case p == nil:
		h.mu.Unlock()
		return nil, ErrNoBrain
	case !p.hello.Supports(CaptureFeature):
		h.mu.Unlock()
		return nil, fmt.Errorf("%w: %s (%w)", ErrUnavailable, CaptureFeature, ErrUnsupportedFeature)
	case req.Generation != 0 && req.Generation != h.generation:
		h.mu.Unlock()
		return nil, ErrDisconnected
	case p.capture != nil:
		h.mu.Unlock()
		return nil, fmt.Errorf("capture %q in progress: %w", p.capture.start.TakeID, ErrBusy)
	}
	req.Generation = h.generation
	if req.SampleRate == 0 {
		req.SampleRate = p.hello.SampleRate
	}
	req.MaxFrameBytes = min(p.hello.MaxFrameBytes, maxMessageBytes)
	c := &Capture{
		hub: h, peer: p, start: req, ready: make(chan CaptureReady, 1),
		next: 1, pending: map[uint64]MIDICapture{}, done: make(chan struct{}),
		result: CaptureResult{TakeID: req.TakeID, Generation: req.Generation},
	}
	p.capture = c
	h.mu.Unlock()

	data, err := json.Marshal(req)
	if err == nil {
		_, err = h.enqueue(ctx, write{data: data, generation: req.Generation}, "", nil)
	}
	if err != nil {
		c.abandon(err)
		return nil, err
	}
	select {
	case ack := <-c.ready:
		return c.accepted(ack)
	case <-c.done:
		// A refusal both answers and ends the take.
		select {
		case ack := <-c.ready:
			return c.accepted(ack)
		default:
		}
		return nil, fmt.Errorf("capture %s before ready: %w", c.Result().Reason, ErrDisconnected)
	case <-ctx.Done():
		c.abandon(ctx.Err())
		return nil, ctx.Err()
	}
}

func (c *Capture) accepted(ack CaptureReady) (*Capture, error) {
	if ack.Error != "" {
		return nil, fmt.Errorf("capture refused: %w", ack.Error)
	}
	return c, nil
}

// abandon ends a take the caller gave up on. A peer that armed it anyway is
// told to stop; its late frames are refused as stale.
func (c *Capture) abandon(cause error) {
	h := c.hub
	h.mu.Lock()
	if h.peer == c.peer && c.peer.capture == c {
		h.finish(c, CaptureTimeout)
	}
	h.mu.Unlock()
	if errors.Is(cause, ErrNoBrain) || errors.Is(cause, ErrDisconnected) {
		return
	}
	stop, _ := json.Marshal(CaptureStop{Type: CaptureEndType, TakeID: c.start.TakeID, Generation: c.start.Generation})
	ctx, cancel := context.WithTimeout(context.Background(), socketWriteTimeout)
	defer cancel()
	_, _ = h.enqueue(ctx, write{data: stop, generation: c.start.Generation}, "", nil)
}

// Start is the request the peer accepted, with its defaults filled in.
func (c *Capture) Start() CaptureStart { return c.start }

// Ready is the peer's acceptance.
func (c *Capture) Ready() CaptureReady {
	c.hub.mu.Lock()
	defer c.hub.mu.Unlock()
	return c.readyAck
}

// Done is closed once the result is final.
func (c *Capture) Done() <-chan struct{} { return c.done }

// Result is the account so far, final once Done is closed.
func (c *Capture) Result() CaptureResult {
	c.hub.mu.Lock()
	defer c.hub.mu.Unlock()
	return c.result.clone()
}

func (r CaptureResult) clone() CaptureResult {
	r.Missing = append([]uint64(nil), r.Missing...)
	return r
}

// End asks the peer to finish after drain and waits for its final account.
// When ctx expires first, the take ends as incomplete with CaptureTimeout and
// End returns ctx's error with the result. A lost final batch, a drop or a
// reconnect is an incomplete result, not an error.
func (c *Capture) End(ctx context.Context, drain time.Duration) (CaptureResult, error) {
	h := c.hub
	h.mu.Lock()
	finished := c.peer.capture != c
	c.stopped = true
	h.mu.Unlock()
	if !finished {
		stop, err := json.Marshal(CaptureStop{
			Type: CaptureEndType, TakeID: c.start.TakeID, Generation: c.start.Generation,
			DrainMS: int(drain / time.Millisecond),
		})
		if err == nil {
			_, err = h.enqueue(ctx, write{data: stop, generation: c.start.Generation}, "", nil)
		}
		switch {
		case errors.Is(err, ErrNoBrain) || errors.Is(err, ErrDisconnected):
			// The connection's end has ended the take.
			<-c.done
			return c.Result(), nil
		case err != nil && ctx.Err() == nil:
			// Not sent (a full queue): the take goes on; End may be retried.
			return c.Result(), err
		}
	}
	select {
	case <-c.done:
		return c.Result(), nil
	case <-ctx.Done():
		h.mu.Lock()
		if c.peer.capture == c {
			h.finish(c, CaptureTimeout)
		}
		h.mu.Unlock()
		return c.Result(), ctx.Err()
	}
}

// endCapture runs under h.mu when p's connection ends or is replaced.
func (h *Hub) endCapture(p *peer, reason string) {
	if p.capture != nil {
		h.finish(p.capture, reason)
	}
}

// finish runs under h.mu. It delivers batches still waiting behind a gap,
// in order, and settles the result.
func (h *Hub) finish(c *Capture, reason string) {
	if c.peer.capture == c {
		c.peer.capture = nil
	}
	r := &c.result
	last := r.LastSeq
	if !r.Ended {
		last = 0
		for seq := range c.pending {
			last = max(last, seq)
		}
		last = max(last, c.next-1)
	}
	for c.next <= last {
		if b, ok := c.pending[c.next]; ok {
			h.deliver(c, b)
		} else {
			c.miss(c.next)
		}
		c.next++
	}
	// Batches beyond the peer's final sequence are refused.
	r.Rejected += uint64(len(c.pending))
	clear(c.pending)
	if reason == "" {
		switch {
		case !c.stopped:
			reason = CapturePeerEnded
		case len(r.Missing) > 0:
			reason = CaptureGap
		case r.PeerDrops > 0:
			reason = CapturePeerDrops
		case r.Events != r.PeerEvents || r.Batches != r.LastSeq:
			reason = CaptureCountDiffers
		}
	}
	r.Reason = reason
	r.Complete = reason == ""
	close(c.done)
	end := r.clone()
	h.publish(Event{Generation: c.start.Generation, End: &end})
}

func (c *Capture) miss(seq uint64) {
	if len(c.result.Missing) < maxMissing {
		c.result.Missing = append(c.result.Missing, seq)
	}
}

// deliver runs under h.mu for the next batch in sequence.
func (h *Hub) deliver(c *Capture, b MIDICapture) {
	delete(c.pending, b.Seq)
	c.result.Batches++
	for _, e := range b.Entries {
		if e.Event != nil {
			c.result.Events++
		}
	}
	h.publish(Event{Generation: c.start.Generation, Batch: &b})
}

// current returns the capture a frame of gen for take addresses, counting a
// frame for an old generation or another take as stale. Under h.mu.
func (h *Hub) current(gen, framed uint64, take string) *Capture {
	p := h.peer
	if p == nil || h.generation != gen || framed != gen || p.capture == nil || p.capture.start.TakeID != take {
		h.stale++
		if p != nil && p.capture != nil && h.generation == gen {
			p.capture.result.Rejected++
		}
		return nil
	}
	return p.capture
}

func (h *Hub) captureReady(gen uint64, ack CaptureReady) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.current(gen, ack.Generation, ack.TakeID)
	if c == nil || c.readyAck.Type != "" || ack.SessionID != c.start.SessionID {
		return
	}
	c.readyAck = ack
	c.ready <- ack
	ready := ack
	ready.TakeFrame = cloneSample(ack.TakeFrame)
	h.publish(Event{Generation: gen, Ready: &ready})
	if ack.Error != "" {
		h.finish(c, CaptureRefused)
	}
}

func (h *Hub) captureBatch(gen uint64, b MIDICapture) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.current(gen, b.Generation, b.TakeID)
	if c == nil {
		return
	}
	if c.readyAck.Type == "" || b.Seq == 0 || !b.valid() {
		c.result.Rejected++
		return
	}
	if _, seen := c.pending[b.Seq]; seen || b.Seq < c.next {
		c.result.Duplicates++
		return
	}
	c.result.PeerDrops = max(c.result.PeerDrops, b.Drops)
	c.pending[b.Seq] = b
	if len(c.pending) > reorderWindow {
		// Give up the oldest gap rather than hold the take back.
		oldest := b.Seq
		for seq := range c.pending {
			oldest = min(oldest, seq)
		}
		for ; c.next < oldest; c.next++ {
			c.miss(c.next)
		}
	}
	for {
		next, ok := c.pending[c.next]
		if !ok {
			return
		}
		h.deliver(c, next)
		c.next++
	}
}

func (h *Hub) captureEnded(gen uint64, end CaptureEnd) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.current(gen, end.Generation, end.TakeID)
	if c == nil {
		return
	}
	r := &c.result
	r.Ended = true
	r.LastSeq = end.LastSeq
	r.PeerEvents = end.Events
	r.PeerDrops = max(r.PeerDrops, end.Drops)
	r.PeerReason = end.Reason
	h.finish(c, "")
}

func (h *Hub) footswitch(gen uint64, f Footswitch) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.peer
	if p == nil || h.generation != gen || f.EventID <= p.footswitch {
		h.stale++
		return
	}
	p.footswitch = f.EventID
	h.publish(Event{Generation: gen, Footswitch: &f})
}

// valid checks the batch's shape: one kind per entry, whole MIDI messages.
func (b MIDICapture) valid() bool {
	for _, e := range b.Entries {
		kinds := 0
		if e.Context != nil {
			kinds++
		}
		if e.TransportEdge != nil {
			kinds++
		}
		if e.Event != nil {
			kinds++
			if e.Event.Input != nil && !e.Event.Input.valid() {
				return false
			}
			for _, m := range e.Event.Emitted {
				if !m.valid() {
					return false
				}
			}
		}
		if kinds != 1 {
			return false
		}
	}
	return true
}

func (m CapturedMIDI) valid() bool {
	if len(m.Bytes) == 0 || len(m.Bytes) > 3 || m.Channel < 1 || m.Channel > 16 {
		return false
	}
	for _, v := range m.Bytes {
		if v < 0 || v > 255 {
			return false
		}
	}
	return true
}

func (f Footswitch) valid() bool {
	return f.EventID > 0 && f.Channel >= 1 && f.Channel <= 16 &&
		f.Controller >= 0 && f.Controller <= 127 && f.Value >= 0 && f.Value <= 127
}

// SetPlayAlong tells the peer whether a Play Along is loaded, so it plays
// none of its scenes while one is. Send it again after every hello: the
// peer reports its state there.
func (h *Hub) SetPlayAlong(ctx context.Context, active bool) error {
	data, err := json.Marshal(PlayAlong{Type: PlayAlongType, Active: active})
	if err != nil {
		return err
	}
	p, err := h.enqueue(ctx, write{data: data}, PlayAlongFeature, nil)
	if err == nil {
		h.mu.Lock()
		if h.peer == p {
			p.hello.PlayAlong = active
		}
		h.mu.Unlock()
	}
	return err
}
