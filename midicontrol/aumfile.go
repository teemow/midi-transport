package midicontrol

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
)

// AUMFileType is the frame that has the peer put a file into AUM's folder, and
// the feature of a peer that can.
const (
	AUMFileType        = "aumFile"
	AUMFileWrittenType = "aumFileWritten"
)

// AUMFile is a file for AUM's folder, a preset or a project, which the peer
// fetches from the server by its path.
type AUMFile struct {
	Type      string `json:"type"`
	RequestID string `json:"requestId"`
	// Path is relative to AUM's folder.
	Path string `json:"path"`
	// SHA256 is the file's, in lowercase hex.
	SHA256 string `json:"sha256"`
	// Data are a preset's bytes, for a peer without the feature aumFileFetch
	// alone: any other fetches the preset too. A project has none.
	Data []byte `json:"data,omitempty"`
	// Replaces is the SHA-256 of the project known to be there, empty for
	// none. The peer leaves any other file alone (AUMFileChanged).
	Replaces string `json:"replaces,omitempty"`
}

// AUMFileWritten answers one AUMFile. SHA256 is the file's as it was read
// back, empty with an Error.
type AUMFileWritten struct {
	Type      string           `json:"type"`
	RequestID string           `json:"requestId"`
	Path      string           `json:"path"`
	SHA256    string           `json:"sha256,omitempty"`
	Error     AUMFileErrorCode `json:"error,omitempty"`
	Detail    string           `json:"detail,omitempty"`
	Found     string           `json:"found,omitempty"`
}

// AUMFileErrorCode says why a file did not go into AUM's folder.
type AUMFileErrorCode string

const (
	AUMFileNoFolder          AUMFileErrorCode = "noFolder"
	AUMFileFolderUnavailable AUMFileErrorCode = "folderUnavailable"
	AUMFileBadPath           AUMFileErrorCode = "badPath"
	AUMFileBadData           AUMFileErrorCode = "badData"
	AUMFileFetchFailed       AUMFileErrorCode = "fetchFailed"
	AUMFileChanged           AUMFileErrorCode = "changed"
	AUMFileWriteFailed       AUMFileErrorCode = "writeFailed"
)

// AUMFileError is the peer's refusal. Detail is a sentence for people. Found,
// with AUMFileChanged, is the SHA-256 of the file there, empty for none.
type AUMFileError struct {
	Code   AUMFileErrorCode
	Detail string
	Found  string
}

func (e *AUMFileError) Error() string {
	if e.Detail == "" {
		return string(e.Code)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Detail)
}

// WriteAUMFile hands f to the peer and waits until it is in place. Give ctx a
// deadline that leaves time to fetch a project. A refusal is an *AUMFileError.
// After a context error or ErrDisconnected the file may be in place or not:
// send it again, a file that is there already is answered at once.
func (h *Hub) WriteAUMFile(ctx context.Context, f AUMFile) error {
	f.Type, f.RequestID = AUMFileType, rand.Text()
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	h.mu.Lock()
	p, generation := h.peer, h.generation
	if p == nil {
		h.mu.Unlock()
		return ErrNoBrain
	}
	answer := make(chan AUMFileWritten, 1)
	p.files[f.RequestID] = answer
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(p.files, f.RequestID)
		h.mu.Unlock()
	}()
	if _, err := h.enqueue(ctx, write{data: data, generation: generation}, AUMFileType, nil); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.done:
		return ErrDisconnected
	case got := <-answer:
		switch {
		case got.Error != "":
			return &AUMFileError{Code: got.Error, Detail: got.Detail, Found: got.Found}
		case got.SHA256 != f.SHA256:
			return &AUMFileError{Code: AUMFileWriteFailed, Detail: fmt.Sprintf("the peer read back %q", got.SHA256)}
		}
		return nil
	}
}

// fileWritten hands an answer to its request, once.
func (h *Hub) fileWritten(gen uint64, got AUMFileWritten) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.peer == nil || h.generation != gen {
		return
	}
	if answer := h.peer.files[got.RequestID]; answer != nil {
		answer <- got
		delete(h.peer.files, got.RequestID)
	}
}
