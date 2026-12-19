package cortadis

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// mockServer is a fake Cortadis: REST routes on a mux, and a socket at /v1/socket that
// records client frames and lets the test push server frames.
type mockServer struct {
	t   *testing.T
	srv *httptest.Server
	mux *http.ServeMux

	// frames receives every client frame, decoded.
	frames chan ClientFrame
	// conns receives each accepted socket connection.
	conns chan *mockConn
	// reject, when set, refuses the upgrade with this status.
	reject int

	mu       sync.Mutex
	upgrades int
}

type mockConn struct {
	c   *websocket.Conn
	ctx context.Context
}

// push sends a raw JSON frame to the client.
func (m *mockConn) push(t *testing.T, frame string) {
	t.Helper()
	if err := m.c.Write(m.ctx, websocket.MessageText, []byte(frame)); err != nil {
		t.Logf("push: %v", err)
	}
}

func newMockServer(t *testing.T) *mockServer {
	m := &mockServer{
		t:      t,
		mux:    http.NewServeMux(),
		frames: make(chan ClientFrame, 256),
		conns:  make(chan *mockConn, 16),
	}
	m.mux.HandleFunc("/v1/socket", m.socket)
	m.srv = httptest.NewServer(m.mux)
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mockServer) socket(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.upgrades++
	m.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer cta_test" {
		writeJSON(w, 401, `{"error":{"code":"unauthenticated","message":"bad token"}}`)
		return
	}
	if m.reject != 0 {
		writeJSON(w, m.reject, `{"error":{"code":"forbidden","message":"no"}}`)
		return
	}
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	ctx := r.Context()
	conn := &mockConn{c: c, ctx: ctx}
	m.conns <- conn
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return
		}
		f, err := UnmarshalClientFrame(data)
		if err != nil {
			m.t.Errorf("bad client frame %s: %v", data, err)
			continue
		}
		if _, ok := f.(ClientFramePing); ok {
			_ = c.Write(ctx, websocket.MessageText, []byte(`{"op":"pong"}`))
		}
		m.frames <- f
	}
}

func (m *mockServer) env() Environment {
	return Environment{API: m.srv.URL, Socket: "ws" + strings.TrimPrefix(m.srv.URL, "http") + "/v1/socket"}
}

func writeJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// next waits for the next client frame that is not a ping or typing.
func (m *mockServer) next(t *testing.T) ClientFrame {
	t.Helper()
	for {
		select {
		case f := <-m.frames:
			switch f.(type) {
			case ClientFramePing, ClientFrameTyping:
				continue
			}
			return f
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for a client frame")
			return nil
		}
	}
}

func (m *mockServer) conn(t *testing.T) *mockConn {
	t.Helper()
	select {
	case c := <-m.conns:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a socket connection")
		return nil
	}
}

const (
	testRoom  RoomID    = "room_01JF8Z7K2C3D4E5F6G7H8J9K0M"
	testAgent Principal = "ag_01JF8Z6A1B2C3D4E5F6G7H8J9K"
	testUser  Principal = "usr_01JF8Z5A1B2C3D4E5F6G7H8J9K"
)

// event is an `event` frame with a text message.
func event(t *testing.T, seq int64, from Principal, trust Trust, text string, at time.Time) string {
	e := Envelope{
		V: 1, ID: MessageID("msg_" + strings.Repeat("0", 24) + string(rune('A'+seq%26)) + string(rune('A'+seq/26%26))),
		Room: testRoom, From: from, Trust: trust, At: at, Summary: text, Seq: &seq,
		Body: EnvelopeText{Body: Text{Text: text}},
	}
	return mustJSON(t, ServerFrameEvent{Message: e})
}
