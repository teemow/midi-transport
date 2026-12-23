package midicontrol

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/coder/websocket"
)

// maxMessageBytes bounds the server's inbound memory per frame.
const maxMessageBytes = 1 << 16

// SessionSwitchType is the frame type of the brain→server session-switch
// notification: the brain's switcher row was tapped (the brain already emitted
// the Program Change into AUM locally), and the server should follow — resolve
// the program via its session-switch registry, update the current session and
// re-import.
const SessionSwitchType = "sessionSwitch"

// Callbacks are the server-side hooks the midi-control receiver dispatches for
// a single hub (Register). Every field may be nil; none of them may block (run
// real work in a goroutine).
type Callbacks struct {
	// OnConnect / OnDisconnect notify that the brain (the agent's "hands")
	// came or went, so the server can tell connected MCP clients. OnConnect
	// fires for every connection, one that replaces an older brain included;
	// OnDisconnect fires only when the hub is left without a brain, never for
	// a connection a newer one replaced.
	OnConnect    func(remote string)
	OnDisconnect func(remote string)
	// OnSessionSwitch receives the program of each inbound sessionSwitch
	// frame (the brain's switcher row was tapped).
	OnSessionSwitch func(program int)
	// Generation-aware alternatives for consumers that need to correlate
	// events with a particular connection. OnPeerDisconnect fires for
	// every ended generation, including replaced connections.
	OnPeerConnect       func(remote string, generation uint64)
	OnPeerDisconnect    func(remote string, generation uint64)
	OnPeerSessionSwitch func(generation uint64, program int)
	OnHello             func(generation uint64, hello Hello)
	OnLiveRouterApplied func(generation uint64, ack LiveRouterApplied)
	OnLiveKeysActivity  func(generation uint64, activity LiveKeysActivity)
}

// DeviceCallbacks are Callbacks that name the device whose brain the event is
// about, for a set of hubs (RegisterHubs). They follow the same rules: every
// field may be nil, none may block, and OnDisconnect fires only when the
// device is left without a brain.
type DeviceCallbacks struct {
	OnConnect           func(device, remote string)
	OnDisconnect        func(device, remote string)
	OnSessionSwitch     func(device string, program int)
	OnPeerConnect       func(device, remote string, generation uint64)
	OnPeerDisconnect    func(device, remote string, generation uint64)
	OnPeerSessionSwitch func(device string, generation uint64, program int)
	OnHello             func(device string, generation uint64, hello Hello)
	OnLiveRouterApplied func(device string, generation uint64, ack LiveRouterApplied)
	OnLiveKeysActivity  func(device string, generation uint64, activity LiveKeysActivity)
}

// perDevice adapts single-hub callbacks to the device-aware shape.
func (cb Callbacks) perDevice() DeviceCallbacks {
	var dc DeviceCallbacks
	if cb.OnConnect != nil {
		dc.OnConnect = func(_, remote string) { cb.OnConnect(remote) }
	}
	if cb.OnDisconnect != nil {
		dc.OnDisconnect = func(_, remote string) { cb.OnDisconnect(remote) }
	}
	if cb.OnSessionSwitch != nil {
		dc.OnSessionSwitch = func(_ string, program int) { cb.OnSessionSwitch(program) }
	}
	if cb.OnPeerConnect != nil {
		dc.OnPeerConnect = func(_, remote string, g uint64) { cb.OnPeerConnect(remote, g) }
	}
	if cb.OnPeerDisconnect != nil {
		dc.OnPeerDisconnect = func(_, remote string, g uint64) { cb.OnPeerDisconnect(remote, g) }
	}
	if cb.OnPeerSessionSwitch != nil {
		dc.OnPeerSessionSwitch = func(_ string, g uint64, program int) { cb.OnPeerSessionSwitch(g, program) }
	}
	if cb.OnHello != nil {
		dc.OnHello = func(_ string, g uint64, hello Hello) { cb.OnHello(g, hello) }
	}
	if cb.OnLiveRouterApplied != nil {
		dc.OnLiveRouterApplied = func(_ string, g uint64, ack LiveRouterApplied) { cb.OnLiveRouterApplied(g, ack) }
	}
	if cb.OnLiveKeysActivity != nil {
		dc.OnLiveKeysActivity = func(_ string, g uint64, a LiveKeysActivity) { cb.OnLiveKeysActivity(g, a) }
	}
	return dc
}

// Register mounts the midi-control WebSocket endpoint for a single hub on mux
// and dispatches the given callbacks. Every brain that dials in is hub's.
//
// Route:
//
//	GET /midi-control   ProbeMidiBrain control channel (server -> brain commands)
func Register(mux *http.ServeMux, hub *Hub, cb Callbacks) {
	mux.HandleFunc("/midi-control", handleControl(func(*http.Request) (string, *Hub) {
		return DefaultDevice, hub
	}, cb.perDevice()))
}

// RegisterHubs mounts the midi-control WebSocket endpoint for a set of hubs on
// mux, on the same route as Register, and dispatches the given callbacks.
// deviceOf tells which device a request comes from (for example from a header
// the server's own middleware checked); the library never guesses. A nil
// deviceOf puts every brain on the default device. The device's hub is added
// to hubs when its first brain dials in.
func RegisterHubs(mux *http.ServeMux, hubs *Hubs, deviceOf func(*http.Request) string, cb DeviceCallbacks) {
	mux.HandleFunc("/midi-control", handleControl(func(r *http.Request) (string, *Hub) {
		device := DefaultDevice
		if deviceOf != nil {
			device = deviceOf(r)
		}
		return device, hubs.Hub(device)
	}, cb))
}

// handleControl upgrades to a WebSocket, registers the connection with the
// request's hub (so MCP tools can push command frames to it), and then blocks
// reading until the brain disconnects, a newer brain for the same device
// replaces it, or the server shuts down.
func handleControl(hubOf func(*http.Request) (string, *Hub), cb DeviceCallbacks) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		device, hub := hubOf(r)

		// Clear the shared lanhttp absolute deadlines before upgrading, exactly
		// like internal/audiotap: a long-lived control channel must not be
		// dropped after the receiver's 60s Read/WriteTimeout. The loop is bound
		// by r.Context() (cancelled on disconnect / server shutdown) instead.
		rc := http.NewResponseController(w)
		_ = rc.SetReadDeadline(time.Time{})
		_ = rc.SetWriteDeadline(time.Time{})

		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			// The peer is the native iPad app (no browser Origin), so
			// cross-origin checks do not apply on this LAN-only listener.
			OriginPatterns: []string{"*"},
		})
		if err != nil {
			log.Printf("midi-control receiver: accept: %v", err)
			return
		}
		c.SetReadLimit(maxMessageBytes)

		remote := r.RemoteAddr
		peer := remote
		if device != DefaultDevice {
			peer = remote + " (device " + device + ")"
		}
		generation := hub.Connect(remote, c)
		log.Printf("midi-control connected from %s", peer)
		if cb.OnConnect != nil {
			cb.OnConnect(device, remote)
		}
		if cb.OnPeerConnect != nil {
			cb.OnPeerConnect(device, remote, generation)
		}
		var readErr error
		defer func() {
			current := hub.Disconnect(c)
			_ = c.CloseNow()
			if cb.OnPeerDisconnect != nil {
				cb.OnPeerDisconnect(device, remote, generation)
			}
			// A connection a newer brain replaced was closed by Connect: its
			// read error is expected, and the device still has a brain.
			if !current {
				log.Printf("midi-control from %s: %s", peer, CloseReasonReplaced)
				return
			}
			if readErr != nil && !errors.Is(readErr, context.Canceled) &&
				websocket.CloseStatus(readErr) == -1 {
				log.Printf("midi-control receiver: read from %s: %v", peer, readErr)
			}
			log.Printf("midi-control disconnected from %s", peer)
			if cb.OnDisconnect != nil {
				cb.OnDisconnect(device, remote)
			}
		}()

		ctx := r.Context()
		first := true
		for {
			var data []byte
			if _, data, readErr = c.Read(ctx); readErr != nil {
				return
			}
			hub.receive(device, generation, first, data, cb)
			first = false
		}
	}
}

// receive accepts hello only as the first frame. Decode outside the mutex,
// checking the generation immediately before committing each event.
func (h *Hub) receive(device string, gen uint64, first bool, data []byte, cb DeviceCallbacks) {
	var frame struct {
		Type         string `json:"type"`
		Program      *int   `json:"program"`
		RenderSample *int64 `json:"renderSample"`
	}
	if json.Unmarshal(data, &frame) != nil {
		if first {
			log.Printf("midi-control generation %d: malformed first frame, features unavailable", gen)
		}
		return
	}
	switch frame.Type {
	case HelloType:
		var hello Hello
		if !first {
			return
		}
		if json.Unmarshal(data, &hello) != nil || hello.ProtocolVersion < 1 || hello.MaxFrameBytes <= 0 || hello.SampleRate <= 0 {
			log.Printf("midi-control generation %d: invalid hello, features unavailable", gen)
			return
		}
		h.mu.Lock()
		if h.peer == nil || h.generation != gen || h.peer.hello != nil {
			h.mu.Unlock()
			return
		}
		h.peer.hello = hello.clone()
		h.mu.Unlock()
		if cb.OnHello != nil {
			cb.OnHello(device, gen, hello)
		}
	case LiveRouterAppliedType:
		var ack LiveRouterApplied
		if json.Unmarshal(data, &ack) != nil || (ack.Error == "" && (ack.SessionID == "" || frame.RenderSample == nil)) {
			return
		}
		h.acknowledge(device, gen, ack, cb)
	case LiveKeysActivityType:
		var a LiveKeysActivity
		if json.Unmarshal(data, &a) != nil || a.SessionID == "" || !h.acceptActivity(gen, a) {
			return
		}
		if cb.OnLiveKeysActivity != nil {
			cb.OnLiveKeysActivity(device, gen, a)
		}
	case AUMFileWrittenType:
		var got AUMFileWritten
		if json.Unmarshal(data, &got) == nil {
			h.fileWritten(gen, got)
		}
	case CaptureReadyType:
		var ack CaptureReady
		if json.Unmarshal(data, &ack) == nil {
			h.captureReady(gen, ack)
		}
	case MIDICaptureType:
		var batch MIDICapture
		if json.Unmarshal(data, &batch) == nil {
			h.captureBatch(gen, batch)
		}
	case CaptureEndType:
		var end CaptureEnd
		if json.Unmarshal(data, &end) == nil {
			h.captureEnded(gen, end)
		}
	case FootswitchType:
		var f Footswitch
		if json.Unmarshal(data, &f) == nil && f.valid() {
			h.footswitch(gen, f)
		}
	case SessionSwitchType:
		h.mu.Lock()
		current := h.peer != nil && h.generation == gen
		h.mu.Unlock()
		if !current || frame.Program == nil || *frame.Program < 0 || *frame.Program > 127 {
			return
		}
		if cb.OnSessionSwitch != nil {
			cb.OnSessionSwitch(device, *frame.Program)
		}
		if cb.OnPeerSessionSwitch != nil {
			cb.OnPeerSessionSwitch(device, gen, *frame.Program)
		}
	}
}

// A first note may arrive just after the event count that includes it.
// Accept that update once even if the count hasn't advanced.
func (h *Hub) acceptActivity(gen uint64, a LiveKeysActivity) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.peer == nil || h.generation != gen {
		return false
	}
	hello := h.peer.hello
	if !hello.Supports(LiveRouterType) || hello.SessionID != a.SessionID || hello.Revision != a.Revision ||
		a.EventCount < hello.EventCount {
		return false
	}
	if hello.FirstNoteSample == nil && a.FirstNoteSample != nil {
		hello.FirstNoteSample = cloneSample(a.FirstNoteSample)
	} else if a.EventCount == hello.EventCount {
		return false
	}
	hello.EventCount = a.EventCount
	return true
}
