package midicontrol

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// fileBrain is a peer that writes files, and how the test takes its requests.
func fileBrain(t *testing.T) (*Hub, *websocket.Conn, func(AUMFile) (<-chan error, AUMFile)) {
	t.Helper()
	hub := NewHub()
	mux := http.NewServeMux()
	Register(mux, hub, Callbacks{})
	url, _ := controlServer(t, mux)
	c := dialBrain(t, t.Context(), url, "")
	hello := fixture[Hello](t, "hello")
	hello.Features = append(hello.Features, AUMFileType)
	writeFrame(t, c, hello)
	waitFor(t, "peer hello", func() bool { return hub.Status().Hello.Supports(AUMFileType) })
	return hub, c, func(f AUMFile) (<-chan error, AUMFile) {
		t.Helper()
		result := make(chan error, 1)
		go func() { result <- hub.WriteAUMFile(t.Context(), f) }()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		var got AUMFile
		if err := wsjson.Read(ctx, c, &got); err != nil {
			t.Fatal(err)
		}
		return result, got
	}
}

func TestWriteAUMFile(t *testing.T) {
	hub, c, send := fileBrain(t)
	project, preset := fixture[AUMFile](t, "aumFileProject"), fixture[AUMFile](t, "aumFilePreset")
	written, changed := fixture[AUMFileWritten](t, "aumFileWritten"), fixture[AUMFileWritten](t, "aumFileChanged")

	for _, f := range []AUMFile{project, preset} {
		result, got := send(f)
		if got.RequestID == "" || got.RequestID == f.RequestID {
			t.Errorf("request ID %q", got.RequestID)
		}
		id := got.RequestID
		got.RequestID = f.RequestID
		if !reflect.DeepEqual(got, f) {
			t.Errorf("sent %+v, want %+v", got, f)
		}
		// An answer to another request wakes nobody.
		writeFrame(t, c, written)
		answer := written
		answer.RequestID, answer.Path, answer.SHA256 = id, f.Path, f.SHA256
		writeFrame(t, c, answer)
		if err := <-result; err != nil {
			t.Error(err)
		}
	}

	result, got := send(project)
	changed.RequestID = got.RequestID
	writeFrame(t, c, changed)
	var refused *AUMFileError
	if err := <-result; !errors.As(err, &refused) || refused.Code != AUMFileChanged || refused.Found != changed.Found || refused.Detail != changed.Detail {
		t.Errorf("a changed project: %v", err)
	}

	result, got = send(project)
	written.RequestID, written.SHA256 = got.RequestID, "other"
	writeFrame(t, c, written)
	if err := <-result; !errors.As(err, &refused) || refused.Code != AUMFileWriteFailed {
		t.Errorf("other bytes read back: %v", err)
	}

	result, _ = send(project)
	_ = c.Close(websocket.StatusNormalClosure, "")
	if err := <-result; !errors.Is(err, ErrDisconnected) {
		t.Errorf("a peer that left: %v", err)
	}
	waitFor(t, "disconnect", func() bool { return !hub.Connected() })
	if err := hub.WriteAUMFile(t.Context(), project); !errors.Is(err, ErrNoBrain) {
		t.Errorf("without a peer: %v", err)
	}
}

func TestWriteAUMFileUnanswered(t *testing.T) {
	hub, c, _ := fileBrain(t)
	defer func() { _ = c.CloseNow() }() // keeps the peer until the end
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := hub.WriteAUMFile(ctx, AUMFile{Path: "Songs/A.aumproj", SHA256: "a"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("no answer: %v", err)
	}
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if n := len(hub.peer.files); n != 0 {
		t.Errorf("%d requests still wait", n)
	}
}

func TestWriteAUMFileUnsupported(t *testing.T) {
	hub := NewHub()
	mux := http.NewServeMux()
	Register(mux, hub, Callbacks{})
	url, _ := controlServer(t, mux)
	liveBrain(t, hub, url, "")
	if err := hub.WriteAUMFile(t.Context(), AUMFile{Path: "Songs/A.aumproj", SHA256: "a"}); !errors.Is(err, ErrUnavailable) {
		t.Errorf("a peer that writes no files: %v", err)
	}
}
