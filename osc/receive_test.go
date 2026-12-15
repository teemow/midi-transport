package osc

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/teemow/midi-transport"
)

// A peer whose replies are driven by the test. Waiting for the requests
// lets us force out-of-order replies without relying on scheduling.
type peer struct {
	*net.UDPConn
	tr *Transport
	id string
}

func newPeer(t *testing.T, opts ...Option) peer {
	t.Helper()
	pc, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	tr, err := New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	id := pc.LocalAddr().String()
	if err := tr.Connect(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Disconnect(context.Background(), id) })
	return peer{pc, tr, id}
}

func (p peer) request(t *testing.T) (string, *net.UDPAddr) {
	t.Helper()
	if err := p.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1024)
	n, src, err := p.ReadFromUDP(buf)
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := DecodePacket(buf[:n])
	if err != nil || len(msgs) != 1 || len(msgs[0].Args) != 0 {
		t.Fatalf("want one bare address, got %v (%v)", msgs, err)
	}
	return msgs[0].Addr, src
}

func (p peer) respond(t *testing.T, dst *net.UDPAddr, addr string, value any) {
	t.Helper()
	pkt, err := EncodeMessage(addr, []any{value})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.WriteToUDP(pkt, dst); err != nil {
		t.Fatal(err)
	}
}

func (p peer) query(ctx context.Context, address string) <-chan reply {
	done := make(chan reply, 1)
	go func() {
		args, err := p.tr.Query(ctx, p.id, address)
		done <- reply{args, err}
	}()
	return done
}

func TestQueryConcurrentOutOfOrder(t *testing.T) {
	p := newPeer(t)
	a := p.query(t.Context(), "/a")
	b := p.query(t.Context(), "/b")
	first, src := p.request(t)
	second, src2 := p.request(t)
	if src.AddrPort() != src2.AddrPort() || first == second || first == "/xremote" || second == "/xremote" {
		t.Fatalf("expected two queries on one socket, got %s from %s and %s from %s", first, src, second, src2)
	}
	p.respond(t, src, "/unrelated", int32(1))
	p.respond(t, src, second, second)
	p.respond(t, src, first, first)
	for addr, ch := range map[string]<-chan reply{"/a": a, "/b": b} {
		if r := <-ch; r.err != nil || len(r.args) != 1 || r.args[0] != addr {
			t.Fatalf("%s reply = %+v", addr, r)
		}
	}
}

func TestQueryWithListenersWithoutXRemote(t *testing.T) {
	p := newPeer(t, WithXRemoteInterval(time.Millisecond), WithoutXRemote())
	var listeners [2]<-chan transport.Event
	for i := range listeners {
		ch, err := p.tr.Listen(t.Context(), p.id)
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = ch
	}
	ch := p.query(t.Context(), "/value")
	addr, src := p.request(t)
	if addr != "/value" {
		t.Fatalf("unexpected request %q", addr)
	}
	p.respond(t, src, addr, float32(0.25))
	r := <-ch
	if r.err != nil || len(r.args) != 1 || r.args[0] != float32(0.25) {
		t.Fatalf("query = %+v", r)
	}
	r.args[0] = nil
	for i, events := range listeners {
		select {
		case ev := <-events:
			if ev.OSCAddr != "/value" || len(ev.OSCArgs) != 1 || ev.OSCArgs[0] != float32(0.25) {
				t.Fatalf("listener %d got %+v", i, ev)
			}
			ev.OSCArgs[0] = nil
		case <-time.After(time.Second):
			t.Fatalf("listener %d missed reply", i)
		}
	}
	if err := p.SetReadDeadline(time.Now().Add(25 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var buf [128]byte
	if n, _, err := p.ReadFromUDP(buf[:]); err == nil {
		t.Fatalf("unexpected subscription: %q", buf[:n])
	}
}

func TestQueryTimeoutAndRetry(t *testing.T) {
	p := newPeer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	if _, err := p.tr.Query(ctx, p.id, "/missing"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("missing reply: %v", err)
	}
	p.request(t)
	ch := p.query(t.Context(), "/missing")
	addr, src := p.request(t)
	p.respond(t, src, addr, int32(4))
	if r := <-ch; r.err != nil || len(r.args) != 1 || r.args[0] != int32(4) {
		t.Fatalf("retry = %+v", r)
	}
}

func TestQueryDuplicateAndDisconnect(t *testing.T) {
	p := newPeer(t)
	ch := p.query(t.Context(), "/a")
	p.request(t)
	if _, err := p.tr.Query(t.Context(), p.id, "/a"); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("duplicate query = %v", err)
	}
	if err := p.tr.Disconnect(t.Context(), p.id); err != nil {
		t.Fatal(err)
	}
	if r := <-ch; !errors.Is(r.err, net.ErrClosed) {
		t.Fatalf("disconnected query = %+v", r)
	}
}

func TestListenCancelLeavesQueryRunning(t *testing.T) {
	p := newPeer(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	listener, err := p.tr.Listen(ctx, p.id)
	if err != nil {
		t.Fatal(err)
	}
	if addr, _ := p.request(t); addr != "/xremote" {
		t.Fatalf("subscription = %q", addr)
	}
	ch := p.query(t.Context(), "/xinfo")
	addr, src := p.request(t)
	cancel()
	select {
	case _, ok := <-listener:
		if ok {
			t.Fatal("listener stayed open")
		}
	case <-time.After(time.Second):
		t.Fatal("listener did not close")
	}
	p.respond(t, src, addr, "desk")
	if r := <-ch; r.err != nil || len(r.args) != 1 || r.args[0] != "desk" {
		t.Fatalf("reply = %+v", r)
	}
}

func TestQueryWithFullListener(t *testing.T) {
	p := newPeer(t)
	ch, err := p.tr.Listen(t.Context(), p.id)
	if err != nil {
		t.Fatal(err)
	}
	_, src := p.request(t)
	// One more event than fits in Listen's buffer. The sole listener
	// must still see the whole burst when it catches up.
	for i := 0; i <= cap(ch); i++ {
		p.respond(t, src, "/burst", int32(i))
	}
	timeout := time.After(2 * time.Second)
	for i := 0; i <= cap(ch); i++ {
		select {
		case ev := <-ch:
			if len(ev.OSCArgs) != 1 || ev.OSCArgs[0] != int32(i) {
				t.Fatalf("burst %d got %+v", i, ev)
			}
		case <-timeout:
			t.Fatalf("burst stopped at %d", i)
		}
	}
	for i := 0; i <= cap(ch); i++ {
		p.respond(t, src, "/burst", int32(i))
	}
	// This time stop draining. Query must still get its reply.
	result := p.query(t.Context(), "/xinfo")
	addr, src := p.request(t)
	p.respond(t, src, addr, "desk")
	if r := <-result; r.err != nil || len(r.args) != 1 || r.args[0] != "desk" {
		t.Fatalf("reply = %+v", r)
	}
}
