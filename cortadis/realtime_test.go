package cortadis

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// frameLog collects frames from Run's handler.
type frameLog struct {
	mu     sync.Mutex
	frames []ServerFrame
	ch     chan ServerFrame
}

func newFrameLog() *frameLog { return &frameLog{ch: make(chan ServerFrame, 64)} }

func (l *frameLog) handle(_ context.Context, f ServerFrame) {
	l.mu.Lock()
	l.frames = append(l.frames, f)
	l.mu.Unlock()
	l.ch <- f
}

func (l *frameLog) wait(t *testing.T) ServerFrame {
	t.Helper()
	select {
	case f := <-l.ch:
		return f
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a server frame")
		return nil
	}
}

func fastRealtime(t *testing.T, m *mockServer) *Realtime {
	rt := testClient(t, m).Realtime()
	rt.backoffBase = 10 * time.Millisecond
	rt.backoffMax = 20 * time.Millisecond
	return rt
}

func runRealtime(t *testing.T, rt *Realtime, log *frameLog) (context.CancelFunc, chan error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rt.Run(ctx, log.handle) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Run did not return after cancel")
		}
	})
	return cancel, done
}

func TestRealtimeResumesFromLastSeqAndSkipsDuplicates(t *testing.T) {
	m := newMockServer(t)
	rt := fastRealtime(t, m)
	_ = rt.Subscribe(context.Background(), testRoom)
	log := newFrameLog()
	runRealtime(t, rt, log)

	c := m.conn(t)
	sub, ok := m.next(t).(ClientFrameSubscribe)
	if !ok || sub.Room != testRoom || sub.After != nil {
		t.Fatalf("first subscribe: %#v", sub)
	}
	now := time.Now()
	c.push(t, event(t, 41, testUser, TrustConnected, "a", now))
	c.push(t, event(t, 42, testUser, TrustConnected, "b", now))
	c.push(t, `{"op":"subscribed","room":"`+string(testRoom)+`","seq":42}`)
	c.push(t, event(t, 42, testUser, TrustConnected, "b again", now)) // duplicate: dropped
	c.push(t, `{"op":"pong"}`)                                        // internal: dropped
	for _, want := range []string{"ServerFrameEvent", "ServerFrameEvent", "ServerFrameSubscribed"} {
		if got := typeName(log.wait(t)); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	// Drop the connection; Run reconnects and resumes after 42.
	c.c.CloseNow()
	m.conn(t)
	sub, ok = m.next(t).(ClientFrameSubscribe)
	if !ok || sub.After == nil || *sub.After != 42 {
		t.Fatalf("resubscribe: %#v", sub)
	}
	select {
	case f := <-log.ch:
		t.Fatalf("duplicate reached the handler: %#v", f)
	default:
	}
}

func typeName(f ServerFrame) string {
	switch f.(type) {
	case ServerFrameEvent:
		return "ServerFrameEvent"
	case ServerFrameSubscribed:
		return "ServerFrameSubscribed"
	default:
		return "other"
	}
}

func TestRealtimeSendWaitsForSent(t *testing.T) {
	m := newMockServer(t)
	rt := fastRealtime(t, m)
	runRealtime(t, rt, newFrameLog())
	c := m.conn(t)
	<-rt.Connected()

	type result struct {
		id  MessageID
		err error
	}
	res := make(chan result, 1)
	go func() {
		id, err := rt.Send(context.Background(), testRoom, TextDraft("hi"))
		res <- result{id, err}
	}()
	send, ok := m.next(t).(ClientFrameSend)
	if !ok || send.ClientID == "" || send.Room != testRoom {
		t.Fatalf("send: %#v", send)
	}
	c.push(t, `{"op":"sent","client_id":"`+send.ClientID+`","id":"msg_9"}`)
	r := <-res
	if r.err != nil || r.id != "msg_9" {
		t.Fatalf("send result: %+v", r)
	}

	go func() {
		id, err := rt.Send(context.Background(), testRoom, TextDraft("no"))
		res <- result{id, err}
	}()
	send = m.next(t).(ClientFrameSend)
	c.push(t, `{"op":"error","code":"forbidden","message":"nope","op_ref":"send","client_id":"`+send.ClientID+`"}`)
	r = <-res
	if !IsCode(r.err, ErrorCodeForbidden) {
		t.Fatalf("want forbidden, got %v", r.err)
	}
}

func TestRealtimePingsAndReconnectsWithoutPong(t *testing.T) {
	m := newMockServer(t)
	rt := fastRealtime(t, m)
	rt.pingEvery = 30 * time.Millisecond
	rt.pongTimeout = 50 * time.Millisecond
	runRealtime(t, rt, newFrameLog())
	m.conn(t)
	// The mock answers pings, so the connection stays up across several.
	pings := 0
	for pings < 3 {
		if _, ok := (<-m.frames).(ClientFramePing); ok {
			pings++
		}
	}
	select {
	case <-m.conns:
		t.Fatal("reconnected although pongs came back")
	default:
	}

	// A server that stops answering: the client gives up on the connection.
	rt2 := fastRealtime(t, m)
	rt2.pingEvery = 20 * time.Millisecond
	rt2.pongTimeout = 30 * time.Millisecond
	silent := newSilentServer(t)
	rt2.url = silent.url
	runRealtime(t, rt2, newFrameLog())
	for i := 0; i < 2; i++ {
		select {
		case <-silent.conns:
		case <-time.After(5 * time.Second):
			t.Fatalf("connection %d never came", i+1)
		}
	}
}

func TestRealtimeStopsOn4401(t *testing.T) {
	m := newMockServer(t)
	rt := fastRealtime(t, m)
	_, done := runRealtime(t, rt, newFrameLog())
	c := m.conn(t)
	_ = c.c.Close(4401, "revoked")
	select {
	case err := <-done:
		if !errors.Is(err, ErrSocketRevoked) {
			t.Fatalf("want ErrSocketRevoked, got %v", err)
		}
		done <- err // for the cleanup
	case <-time.After(5 * time.Second):
		t.Fatal("Run kept going after 4401")
	}
}

func TestRealtimeRefusedToken(t *testing.T) {
	m := newMockServer(t)
	c, err := NewClient("cta_wrong", WithEnvironment(m.env()))
	if err != nil {
		t.Fatal(err)
	}
	err = c.Realtime().Run(context.Background(), func(context.Context, ServerFrame) {})
	if !IsCode(err, ErrorCodeUnauthenticated) {
		t.Fatalf("want unauthenticated, got %v", err)
	}
}

// silentServer accepts sockets and never answers.
type silentServer struct {
	url   string
	conns chan struct{}
}

func newSilentServer(t *testing.T) *silentServer {
	s := &silentServer{conns: make(chan struct{}, 16)}
	m := newMockServer(t)
	m.mux.HandleFunc("/silent", func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		s.conns <- struct{}{}
		for {
			if _, _, err := c.Read(r.Context()); err != nil {
				return
			}
		}
	})
	s.url = "ws" + m.srv.URL[len("http"):] + "/silent"
	return s
}
