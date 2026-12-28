package midicontrol

import (
	"errors"
	"math"
	"net/http"
	"testing"

	"github.com/coder/websocket"
)

func locateHub(t *testing.T, features ...string) (*Hub, *websocket.Conn) {
	t.Helper()
	hub := NewHub()
	mux := http.NewServeMux()
	Register(mux, hub, Callbacks{})
	url, _ := controlServer(t, mux)
	c := dialBrain(t, t.Context(), url, "")
	hello := fixture[Hello](t, "hello")
	hello.Features = append(hello.Features, features...)
	writeFrame(t, c, hello)
	waitFor(t, "peer hello", func() bool { return hub.Status().Hello != nil })
	return hub, c
}

// The brain drops a locate without a time, so the top must be named too.
func TestLocateNamesItsTime(t *testing.T) {
	hub, c := locateHub(t, TypeLocate)
	for _, tc := range []struct {
		cmd  Command
		want string
	}{
		{Locate(18), `{"type":"locate","note":0,"velocity":0,"controller":0,"value":0,"program":0,"seconds":18}`},
		{Locate(0), `{"type":"locate","note":0,"velocity":0,"controller":0,"value":0,"program":0,"seconds":0}`},
		{Command{Type: "transport", Action: "start"},
			`{"type":"transport","note":0,"velocity":0,"controller":0,"value":0,"program":0,"action":"start"}`},
	} {
		if err := hub.Send(t.Context(), tc.cmd); err != nil {
			t.Fatal(err)
		}
		if _, got, err := c.Read(t.Context()); err != nil || string(got) != tc.want {
			t.Errorf("sent %s (%v), want %s", got, err, tc.want)
		}
	}
}

func TestLocateNeedsTheFeature(t *testing.T) {
	hub, _ := locateHub(t)
	if err := hub.Send(t.Context(), Locate(18)); !errors.Is(err, ErrUnavailable) || !errors.Is(err, ErrUnsupportedFeature) {
		t.Fatalf("an older brain would drop it: %v", err)
	}
}

func TestLocateRefusesWhatIsNoTime(t *testing.T) {
	hub, _ := locateHub(t, TypeLocate)
	for _, seconds := range []float64{math.NaN(), math.Inf(1)} {
		if err := hub.Send(t.Context(), Locate(seconds)); err == nil {
			t.Errorf("sent %v", seconds)
		}
	}
}
