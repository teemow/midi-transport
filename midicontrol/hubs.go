package midicontrol

import (
	"maps"
	"slices"
	"sync"
)

// DefaultDevice names the default device: the one a single-device server has,
// and the one a request belongs to when the server cannot tell its device.
const DefaultDevice = ""

// Hubs is a set of brain hubs, one per device, keyed by the device's name.
// DefaultDevice ("") names the default device. A hub exists once it was asked
// for with Hub, by the server or by a brain dialing in for its device. The zero
// value is an empty set ready to use.
type Hubs struct {
	mu   sync.Mutex
	hubs map[string]*Hub
}

// NewHubs returns an empty set of hubs.
func NewHubs() *Hubs {
	return &Hubs{}
}

// Hub returns device's hub, adding an empty one the first time the device is
// named. A server that knows its devices up front calls Hub for each, so that
// they are known (to Lookup, Devices and the auv3midi transport) before their
// brains dial in.
func (hs *Hubs) Hub(device string) *Hub {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	if h, ok := hs.hubs[device]; ok {
		return h
	}
	if hs.hubs == nil {
		hs.hubs = map[string]*Hub{}
	}
	h := NewHub()
	hs.hubs[device] = h
	return h
}

// Lookup returns device's hub without adding one; ok is false when the device
// has none.
func (hs *Hubs) Lookup(device string) (hub *Hub, ok bool) {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	hub, ok = hs.hubs[device]
	return hub, ok
}

// Devices returns the names of the devices that have a hub, whether or not
// their brain is connected, sorted (so the default device comes first).
func (hs *Hubs) Devices() []string {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	return slices.Sorted(maps.Keys(hs.hubs))
}
