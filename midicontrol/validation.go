package midicontrol

// RouterError is a wire rejection or a local protocol validation error.
// Use errors.Is to match a code, including unrecognized codes from newer peers.
type RouterError string

func (e RouterError) Error() string { return string(e) }

const (
	ErrNoRoster           RouterError = "noRoster"
	ErrWrongSession       RouterError = "wrongSession"
	ErrAmbiguousSource    RouterError = "ambiguousSource"
	ErrWrongRoster        RouterError = "wrongRoster"
	ErrTooManyZones       RouterError = "tooManyZones"
	ErrInvalidZone        RouterError = "invalidZone"
	ErrConflictingFilters RouterError = "conflictingFilters"
	ErrInvalidTarget      RouterError = "invalidTarget"
	ErrStaleRevision      RouterError = "staleRevision"
	ErrBusy               RouterError = "busy"
	ErrSessionChanged     RouterError = "sessionChanged"
	ErrNoOutput           RouterError = "noOutput"
	ErrSourceOffline      RouterError = "sourceOffline"
	ErrInvalidRequest     RouterError = "invalidRequest"
	ErrUnsupportedFeature RouterError = "unsupportedFeature"
	ErrRenderTimeout      RouterError = "renderTimeout"
)

// Validate checks the protocol constraints before enqueueing. Only the peer
// can verify that the roster, source and revision are still current.
func (req LiveRouter) Validate() error {
	if req.SessionID == "" {
		return ErrWrongSession
	}
	if req.InputChannel < 1 || req.InputChannel > 16 || req.InputChannel == 14 {
		return ErrAmbiguousSource
	}
	if len(req.Targets) == 0 || len(req.Targets) > 16 {
		return ErrWrongRoster
	}
	var targets [17]string
	seen := make(map[string]bool, len(req.Targets))
	for _, dest := range req.Targets {
		if dest.Channel < 1 || dest.Channel > 16 || dest.ID == "" || seen[dest.ID] || targets[dest.Channel] != "" {
			return ErrWrongRoster
		}
		seen[dest.ID] = true
		targets[dest.Channel] = dest.ID
	}
	if len(req.Zones) > 8 {
		return ErrTooManyZones
	}
	var active [17]*LiveZone
	primary := len(req.Zones) == 0 && req.Target == ""
	for i := range req.Zones {
		z := &req.Zones[i]
		if z.Channel < 1 || z.Channel > 16 || z.Target == "" || targets[z.Channel] != z.Target ||
			z.Low < 0 || z.High > 127 || z.Low > z.High || z.Transpose < -127 || z.Transpose > 127 ||
			(z.Velocity != "linear" && z.Velocity != "soft" && z.Velocity != "hard") ||
			(z.Handoff != "seamless" && z.Handoff != "cut") {
			return ErrInvalidZone
		}
		if !z.Enabled {
			continue
		}
		if other := active[z.Channel]; other != nil && (z.Sustain != other.Sustain ||
			z.Bend != other.Bend || z.ModWheel != other.ModWheel || z.Expression != other.Expression) {
			return ErrConflictingFilters
		}
		active[z.Channel] = z
		primary = primary || req.Target == z.Target
	}
	if !primary {
		return ErrInvalidTarget
	}
	return nil
}
