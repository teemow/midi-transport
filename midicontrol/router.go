package midicontrol

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

const (
	ProtocolVersion       = 1
	HelloType             = "hello"
	LiveRouterType        = "liveRouter"
	LiveRouterAppliedType = "liveRouterApplied"
	LiveKeysActivityType  = "liveKeysActivity"
)

// Hello is the peer's first frame. In Status its route fields reflect the
// latest successful acknowledgement, including changes made on the device.
type Hello struct {
	Type            string   `json:"type"`
	ProtocolVersion int      `json:"protocolVersion"`
	Features        []string `json:"features"`
	MIDIOutputs     []string `json:"midiOutputs"`
	MaxFrameBytes   int      `json:"maxFrameBytes"`
	EventCount      uint64   `json:"eventCount"`
	FirstNoteSample *int64   `json:"firstNoteSample,omitempty"`
	// TakeFrame identifies the latest recording block at hello. Status
	// clears it on a route change. The switch's frame is on the receipt.
	TakeFrame    *int64     `json:"takeFrame,omitempty"`
	SampleRate   float64    `json:"sampleRate"`
	Revision     uint64     `json:"revision"`
	SessionID    string     `json:"sessionId"`
	InputChannel int        `json:"inputChannel,omitempty"`
	Target       string     `json:"target"`
	Zones        []LiveZone `json:"zones"`
	// PlayAlong reports whether the peer holds back its own scenes
	// (SetPlayAlong). A peer without PlayAlongFeature reports false.
	PlayAlong bool `json:"playAlong"`
}

// Supports reports false for legacy brains, before hello, and on an
// incompatible protocol version.
func (h *Hello) Supports(feature string) bool {
	return h != nil && h.ProtocolVersion == ProtocolVersion && slices.Contains(h.Features, feature)
}

func (h *Hello) clone() *Hello {
	if h == nil {
		return nil
	}
	out := *h
	out.FirstNoteSample = cloneSample(h.FirstNoteSample)
	out.TakeFrame = cloneSample(h.TakeFrame)
	out.Features = slices.Clone(h.Features)
	out.MIDIOutputs = slices.Clone(h.MIDIOutputs)
	out.Zones = slices.Clone(h.Zones)
	return &out
}

func cloneSample(sample *int64) *int64 {
	if sample == nil {
		return nil
	}
	v := *sample
	return &v
}

// LiveKeysActivity is a throttled count of keyboard events on a live route.
type LiveKeysActivity struct {
	Type            string `json:"type"`
	SessionID       string `json:"sessionId"`
	Revision        uint64 `json:"revision"`
	EventCount      uint64 `json:"eventCount"`
	FirstNoteSample *int64 `json:"firstNoteSample,omitempty"`
}

// LiveTarget is a prepared destination on a distinct 1-based output channel.
type LiveTarget struct {
	ID      string `json:"id"`
	Channel int    `json:"channel"`
	Name    string `json:"name"`
}

// LiveZone selects an inclusive note range. Velocity is linear, soft or hard.
// Handoff is seamless or cut. A true controller flag passes that controller.
type LiveZone struct {
	Enabled    bool   `json:"enabled"`
	Low        int    `json:"low"`
	High       int    `json:"high"`
	Transpose  int    `json:"transpose"`
	Channel    int    `json:"channel"`
	Target     string `json:"target"`
	Velocity   string `json:"velocity"`
	Sustain    bool   `json:"sustain"`
	Bend       bool   `json:"bend"`
	ModWheel   bool   `json:"modWheel"`
	Expression bool   `json:"expression"`
	Handoff    string `json:"handoff"`
}

// LiveRouter selects a route on the current peer. Set Generation to the
// generation observed with the route to refuse a switch after a reconnect.
type LiveRouter struct {
	Generation       uint64       `json:"-"`
	Type             string       `json:"type"`
	RequestID        string       `json:"requestId"`
	SessionID        string       `json:"sessionId"`
	ExpectedRevision uint64       `json:"expectedRevision"`
	InputChannel     int          `json:"inputChannel"`
	Target           string       `json:"target"`
	Targets          []LiveTarget `json:"targets"`
	Zones            []LiveZone   `json:"zones"`
}

// LiveRouterApplied is a render acknowledgement. A local change has no
// RequestID. Error, when present, means the peer rejected the request.
type LiveRouterApplied struct {
	Type         string `json:"type"`
	RequestID    string `json:"requestId,omitempty"`
	SessionID    string `json:"sessionId"`
	Revision     uint64 `json:"revision"`
	Target       string `json:"target"`
	RenderSample int64  `json:"renderSample"`
	// TakeFrame is the host's transport position while recording.
	TakeFrame *int64 `json:"takeFrame,omitempty"`
	// Peer monotonic timestamps in nanoseconds. Compare only differences.
	ReceivedNS uint64      `json:"receivedNs,omitempty"`
	RenderNS   uint64      `json:"renderNs,omitempty"`
	SentNS     uint64      `json:"sentNs,omitempty"`
	Error      RouterError `json:"error,omitempty"`
	Zones      []LiveZone  `json:"zones"`
}

// Timing splits a round trip into transport (including queueing and codec
// costs), peer receipt to render, and render to the outgoing reply. Either
// endpoint may have a different clock origin. Legacy, local or inconsistent
// timestamps cannot establish the intervals.
func (a LiveRouterApplied) Timing(elapsed time.Duration) (transport, render, receipt time.Duration, ok bool) {
	if a.RequestID == "" || a.Error != "" || a.ReceivedNS == 0 ||
		a.ReceivedNS > a.RenderNS || a.RenderNS > a.SentNS ||
		elapsed < 0 || a.SentNS-a.ReceivedNS > uint64(elapsed) {
		return 0, 0, 0, false
	}
	render = time.Duration(a.RenderNS - a.ReceivedNS)
	receipt = time.Duration(a.SentNS - a.RenderNS)
	return elapsed - render - receipt, render, receipt, true
}

var (
	ErrUnavailable  = errors.New("brain feature unavailable")
	ErrDisconnected = errors.New("brain disconnected or replaced")
	ErrQueueFull    = errors.New("brain command queue full")
)

type pendingRoute struct {
	request  LiveRouter
	result   chan LiveRouterApplied
	original *pendingRoute // a timed-out request with the same ID and contents
}

// SetLiveRouter waits for a matching render acknowledgement. Give ctx a
// deadline. A timeout does not imply the brain did not apply the switch.
// The peer's explicit rejection is returned as both an acknowledgement and
// an error. RequestID defaults to a fresh ID. A caller can retry an identical
// timed-out request with the same ID while the route revision is unchanged.
func (h *Hub) SetLiveRouter(ctx context.Context, req LiveRouter) (LiveRouterApplied, error) {
	var ack LiveRouterApplied
	if req.RequestID == "" {
		req.RequestID = rand.Text()
	}
	req.Type = LiveRouterType
	if err := req.Validate(); err != nil {
		return ack, err
	}
	if req.Zones == nil {
		req.Zones = []LiveZone{}
	}
	data, err := json.Marshal(req)
	if err != nil {
		return ack, err
	}
	pending := &pendingRoute{request: req, result: make(chan LiveRouterApplied, 1)}
	p, err := h.enqueue(ctx, write{data: data, generation: req.Generation}, LiveRouterType, pending)
	if p == nil {
		return ack, err
	}
	defer func() {
		h.mu.Lock()
		if p.pending[req.RequestID] == pending {
			// A timeout can race a real render. Keep correlation in the
			// bounded pending set so a late reply still reaches the recorder.
			if ctx.Err() != nil && p.hello.Revision == req.ExpectedRevision {
				pending.result = nil
				pending.original = nil
				pending.request.Targets = slices.Clone(req.Targets)
				pending.request.Zones = slices.Clone(req.Zones)
			} else {
				delete(p.pending, req.RequestID)
			}
		}
		h.mu.Unlock()
	}()
	if err != nil {
		return ack, err
	}
	select {
	case <-ctx.Done():
		return ack, ctx.Err()
	case <-p.done:
		return ack, ErrDisconnected
	case ack = <-pending.result:
		if ack.Error != "" {
			return ack, fmt.Errorf("liveRouter rejected: %w", ack.Error)
		}
		return ack, nil
	}
}

// acknowledge delivers accepted events to the recorder before waking the
// caller. No callback or write waits under the hub mutex.
func (h *Hub) acknowledge(device string, gen uint64, ack LiveRouterApplied, cb DeviceCallbacks) {
	h.mu.Lock()
	if h.peer == nil || h.generation != gen || !h.peer.hello.Supports(LiveRouterType) {
		h.mu.Unlock()
		return
	}
	pending := h.peer.pending[ack.RequestID]
	if !h.peer.apply(&ack, pending) {
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()
	if cb.OnLiveRouterApplied != nil {
		event := ack
		event.TakeFrame = cloneSample(ack.TakeFrame)
		event.Zones = slices.Clone(ack.Zones)
		cb.OnLiveRouterApplied(device, gen, event)
	}
	if pending != nil && pending.result != nil {
		pending.result <- ack
	}
}

// apply runs under h.mu. Replies to unknown requests and stale revisions must
// never look like a local change. Only the peer can advance a revision.
func (p *peer) apply(ack *LiveRouterApplied, pending *pendingRoute) bool {
	if ack.RequestID == "" {
		if ack.Error != "" || (p.hello.SessionID != "" && ack.SessionID != p.hello.SessionID) {
			return false
		}
	} else {
		// A malformed request may have had a readable request ID only.
		if pending != nil && ack.Error == ErrInvalidRequest && ack.SessionID == "" {
			ack.SessionID = pending.request.SessionID
		}
		if pending == nil || pending.request.SessionID != ack.SessionID {
			return false
		}
		// A retry can compete with the original render or with a local
		// switch. Return the peer's rejection immediately, but retain the
		// timed-out request so a late success can still reach the recorder.
		if pending.original != nil && (ack.Error == ErrBusy || ack.Error == ErrStaleRevision) {
			p.pending[ack.RequestID] = pending.original
			return true
		}
		if ack.Error == "" && (ack.Target != pending.request.Target || ack.Revision != pending.request.ExpectedRevision+1) {
			return false
		}
	}
	if ack.Error == "" {
		if ack.Revision <= p.hello.Revision {
			return false
		}
		p.hello.EventCount = 0
		p.hello.FirstNoteSample = nil
		p.hello.TakeFrame = nil
		p.hello.Revision = ack.Revision
		p.hello.Target = ack.Target
		p.hello.SessionID = ack.SessionID
		if pending != nil {
			p.hello.InputChannel = pending.request.InputChannel
			if ack.Zones == nil {
				ack.Zones = slices.Clone(pending.request.Zones)
			}
		}
		p.hello.Zones = slices.Clone(ack.Zones)
		for id, waiting := range p.pending {
			if waiting.result == nil && waiting.request.ExpectedRevision < ack.Revision {
				delete(p.pending, id)
			}
		}
	}
	delete(p.pending, ack.RequestID)
	return true
}
