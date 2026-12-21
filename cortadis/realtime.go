package cortadis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// ErrNotConnected means the socket is down (it reconnects by itself); the frame was not
// sent.
var ErrNotConnected = errors.New("cortadis: socket not connected")

const (
	closeRevoked  websocket.StatusCode = 4401
	readLimit                          = 8 << 20
	writeTimeout                       = 10 * time.Second
	defaultPing                        = 30 * time.Second
	defaultPong                        = 10 * time.Second
	reconnectBase                      = time.Second
	reconnectMax                       = 15 * time.Second
	// stableAfter is how long a connection must stay up for the backoff to reset.
	stableAfter = 30 * time.Second
)

// FrameHandler receives every frame from the server except pong. It runs on the socket's
// read loop: return quickly, and hand slow work to another goroutine.
type FrameHandler func(ctx context.Context, frame ServerFrame)

// Realtime is the socket at /v1/socket: one connection for every room the caller
// subscribes to.
//
// Run keeps it connected: it pings every 30 seconds and reconnects with backoff (1s
// doubling to 15s, with jitter) when the connection drops or a pong is late. After each
// reconnect it subscribes to every room again from the last seq it saw, so nothing is
// missed and nothing repeats. Subscribe, Send, Typing and Ack can be called from any
// goroutine.
type Realtime struct {
	url    string
	token  string
	http   *http.Client
	logger *slog.Logger

	pingEvery   time.Duration
	pongTimeout time.Duration
	backoffBase time.Duration
	backoffMax  time.Duration

	mu      sync.Mutex
	conn    *websocket.Conn
	rooms   map[RoomID]*roomCursor
	pending map[string]chan sendResult
	updates map[string]chan updateResult
	pong    chan struct{}
	up      chan struct{} // closed while connected; replaced on disconnect
	down    chan struct{} // closed while disconnected; replaced on connect
}

type roomCursor struct {
	last int64
	seen bool
}

type sendResult struct {
	id  MessageID
	err error
}

type updateResult struct {
	updated MessageUpdated
	err     error
}

// Realtime returns a socket client that authenticates like c. Call Run to connect.
func (c *Client) Realtime() *Realtime {
	hc := *c.cfg.httpClient
	// The socket lives as long as Run's context; a client timeout would cut it.
	hc.Timeout = 0
	return &Realtime{
		url:         c.cfg.env.Socket,
		token:       c.tok,
		http:        &hc,
		logger:      c.cfg.logger,
		pingEvery:   defaultPing,
		pongTimeout: defaultPong,
		backoffBase: reconnectBase,
		backoffMax:  reconnectMax,
		rooms:       map[RoomID]*roomCursor{},
		pending:     map[string]chan sendResult{},
		updates:     map[string]chan updateResult{},
		pong:        make(chan struct{}, 1),
		up:          make(chan struct{}),
		down:        closedChan(),
	}
}

// Run connects and keeps the socket up until ctx is done, passing each frame to handle.
// It returns nil once ctx is done, ErrSocketRevoked if the server closed the socket with
// 4401, or an *APIError if the upgrade was refused with 401 or 403.
func (r *Realtime) Run(ctx context.Context, handle FrameHandler) error {
	attempt := 0
	for {
		conn, err := r.dial(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			var apiErr *APIError
			if errors.As(err, &apiErr) && (apiErr.Status == 401 || apiErr.Status == 403) {
				return err
			}
			wait := backoff(attempt, r.backoffBase, r.backoffMax)
			r.logger.Warn("cortadis: socket connect failed", "err", err, "retry_in", wait)
			attempt++
			if sleepCtx(ctx, wait) != nil {
				return nil
			}
			continue
		}
		started := time.Now()
		err = r.serve(ctx, conn, handle)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, ErrSocketRevoked) {
			return err
		}
		if time.Since(started) >= stableAfter {
			attempt = 0
		}
		wait := backoff(attempt, r.backoffBase, r.backoffMax)
		r.logger.Warn("cortadis: socket dropped; reconnecting", "err", err, "retry_in", wait)
		attempt++
		if sleepCtx(ctx, wait) != nil {
			return nil
		}
	}
}

func (r *Realtime) dial(ctx context.Context) (*websocket.Conn, error) {
	dialCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(dialCtx, r.url, &websocket.DialOptions{
		HTTPClient: r.http,
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + r.token}},
	})
	if err != nil {
		if resp != nil && resp.StatusCode >= 400 {
			var body []byte
			if resp.Body != nil {
				body, _ = io.ReadAll(io.LimitReader(resp.Body, 4096))
			}
			return nil, errorFromBody(resp.StatusCode, body, retryAfter(resp.Header.Get("Retry-After")))
		}
		return nil, err
	}
	conn.SetReadLimit(readLimit)
	return conn, nil
}

// serve runs one connection until it drops or ctx is done.
func (r *Realtime) serve(ctx context.Context, conn *websocket.Conn, handle FrameHandler) error {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	r.mu.Lock()
	r.conn = conn
	up := r.up
	down := make(chan struct{})
	r.down = down
	var resubscribe []ClientFrame
	for room, cur := range r.rooms {
		resubscribe = append(resubscribe, subscribeFrame(room, cur))
	}
	select {
	case <-r.pong:
	default:
	}
	r.mu.Unlock()
	close(up)

	defer func() {
		r.mu.Lock()
		r.conn = nil
		r.up = make(chan struct{})
		close(down)
		for id, ch := range r.pending {
			ch <- sendResult{err: ErrNotConnected}
			delete(r.pending, id)
		}
		// Never resent: an append may already have landed.
		for id, ch := range r.updates {
			ch <- updateResult{err: ErrNotConnected}
			delete(r.updates, id)
		}
		r.mu.Unlock()
		conn.CloseNow()
	}()

	for _, f := range resubscribe {
		if err := writeFrame(connCtx, conn, f); err != nil {
			return err
		}
	}

	pingErr := make(chan error, 1)
	go func() { pingErr <- r.keepalive(connCtx, conn) }()

	for {
		_, data, err := conn.Read(connCtx)
		if err != nil {
			if ctx.Err() != nil {
				_ = conn.Close(websocket.StatusNormalClosure, "")
				return ctx.Err()
			}
			select {
			case perr := <-pingErr:
				if perr != nil {
					return perr
				}
			default:
			}
			if websocket.CloseStatus(err) == closeRevoked {
				return ErrSocketRevoked
			}
			return err
		}
		frame, err := UnmarshalServerFrame(data)
		if err != nil {
			r.logger.Warn("cortadis: undecodable frame", "err", err)
			continue
		}
		if r.track(frame) {
			handle(ctx, frame)
		}
	}
}

// keepalive sends a ping every pingEvery and closes the connection when no pong comes
// back within pongTimeout.
func (r *Realtime) keepalive(ctx context.Context, conn *websocket.Conn) error {
	t := time.NewTicker(r.pingEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		if err := writeFrame(ctx, conn, ClientFramePing{}); err != nil {
			return err
		}
		timer := time.NewTimer(r.pongTimeout)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-r.pong:
			timer.Stop()
		case <-timer.C:
			_ = conn.Close(websocket.StatusGoingAway, "no pong")
			return errors.New("cortadis: no pong within the timeout")
		}
	}
}

// track updates the per-room cursors and pending sends from frame. It reports whether
// the frame should reach the handler: pongs and duplicate events do not.
func (r *Realtime) track(frame ServerFrame) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch f := frame.(type) {
	case ServerFramePong:
		select {
		case r.pong <- struct{}{}:
		default:
		}
		return false
	case ServerFrameEvent:
		cur, ok := r.rooms[f.Message.Room]
		if ok && f.Message.Seq != nil {
			seq := *f.Message.Seq
			if cur.seen && seq <= cur.last {
				return false
			}
			cur.last, cur.seen = seq, true
		}
	case ServerFrameSubscribed:
		if cur, ok := r.rooms[f.Room]; ok && (!cur.seen || f.Seq > cur.last) {
			cur.last, cur.seen = f.Seq, true
		}
	case ServerFrameUnsubscribed:
		delete(r.rooms, f.Room)
	case ServerFrameSent:
		if f.ClientID != nil {
			if ch, ok := r.pending[*f.ClientID]; ok {
				ch <- sendResult{id: f.ID}
				delete(r.pending, *f.ClientID)
			}
		}
	case ServerFrameUpdated:
		if f.ClientID != nil {
			if ch, ok := r.updates[*f.ClientID]; ok {
				ch <- updateResult{updated: MessageUpdated{ID: f.ID, Streaming: f.Streaming}}
				delete(r.updates, *f.ClientID)
			}
		}
	case ServerFrameError:
		if f.ClientID != nil {
			if ch, ok := r.pending[*f.ClientID]; ok {
				ch <- sendResult{err: &APIError{Code: f.Code, Message: f.Message, Op: "send"}}
				delete(r.pending, *f.ClientID)
			}
			if ch, ok := r.updates[*f.ClientID]; ok {
				ch <- updateResult{err: &APIError{Code: f.Code, Message: f.Message, Op: "update"}}
				delete(r.updates, *f.ClientID)
			}
		}
	}
	return true
}

func subscribeFrame(room RoomID, cur *roomCursor) ClientFrame {
	s := ClientFrameSubscribe{Subscribe: Subscribe{Room: room}}
	if cur.seen {
		after := cur.last
		s.After = &after
	}
	return s
}

// writeFrame writes f. The websocket library closes the connection when a write's
// context is cancelled mid-write, so a cancelled caller (a handler that just returned)
// must not take the shared connection down: the write gets its own deadline instead.
func writeFrame(ctx context.Context, conn *websocket.Conn, f ClientFrame) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer cancel()
	return conn.Write(wctx, websocket.MessageText, data)
}

// write sends f on the current connection, or returns ErrNotConnected.
func (r *Realtime) write(ctx context.Context, f ClientFrame) error {
	r.mu.Lock()
	conn := r.conn
	r.mu.Unlock()
	if conn == nil {
		return ErrNotConnected
	}
	return writeFrame(ctx, conn, f)
}

// Connected returns a channel that is closed while the socket is connected.
func (r *Realtime) Connected() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.up
}

// disconnected returns a channel that is closed while the socket is down.
func (r *Realtime) disconnected() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.down
}

func closedChan() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

// Subscribe starts delivery for room: the latest page, then live. The subscription is
// kept across reconnects. While the socket is down it is sent on the next connect.
func (r *Realtime) Subscribe(ctx context.Context, room RoomID) error {
	return r.subscribe(ctx, room, nil)
}

// SubscribeAfter starts delivery for room from after the given seq.
func (r *Realtime) SubscribeAfter(ctx context.Context, room RoomID, after int64) error {
	return r.subscribe(ctx, room, &after)
}

func (r *Realtime) subscribe(ctx context.Context, room RoomID, after *int64) error {
	r.mu.Lock()
	cur, ok := r.rooms[room]
	if !ok {
		cur = &roomCursor{}
		r.rooms[room] = cur
	}
	if after != nil {
		cur.last, cur.seen = *after, true
	}
	f := subscribeFrame(room, cur)
	conn := r.conn
	r.mu.Unlock()
	if conn == nil {
		return nil
	}
	return writeFrame(ctx, conn, f)
}

// Subscribed reports whether room is subscribed.
func (r *Realtime) Subscribed(room RoomID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.rooms[room]
	return ok
}

// LastSeq is the highest seq seen in room, and whether one has been.
func (r *Realtime) LastSeq(room RoomID) (int64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if cur, ok := r.rooms[room]; ok {
		return cur.last, cur.seen
	}
	return 0, false
}

// Unsubscribe stops delivery for room.
func (r *Realtime) Unsubscribe(ctx context.Context, room RoomID) error {
	r.mu.Lock()
	delete(r.rooms, room)
	r.mu.Unlock()
	err := r.write(ctx, ClientFrameUnsubscribe{Unsubscribe: Unsubscribe{Room: room}})
	if errors.Is(err, ErrNotConnected) {
		return nil
	}
	return err
}

// Send posts a message on the socket and waits for the server to accept it. The draft's
// ClientID is its idempotency key; Send sets one when it is empty.
func (r *Realtime) Send(ctx context.Context, room RoomID, draft MessageDraft) (MessageID, error) {
	return r.send(ctx, room, draft, false)
}

// SendStreaming posts a text message that stays open: grow it with Update and finish it
// with Done. Readers see each change as an `edited` frame.
func (r *Realtime) SendStreaming(ctx context.Context, room RoomID, draft MessageDraft) (MessageID, error) {
	return r.send(ctx, room, draft, true)
}

func (r *Realtime) send(ctx context.Context, room RoomID, draft MessageDraft, streaming bool) (MessageID, error) {
	frame, err := sendFrame(room, draft)
	if err != nil {
		return "", err
	}
	if streaming {
		frame.Streaming = &streaming
	}
	ch := make(chan sendResult, 1)
	r.mu.Lock()
	conn := r.conn
	if conn != nil {
		r.pending[frame.ClientID] = ch
	}
	r.mu.Unlock()
	if conn == nil {
		return "", ErrNotConnected
	}
	if err := writeFrame(ctx, conn, frame); err != nil {
		r.mu.Lock()
		delete(r.pending, frame.ClientID)
		r.mu.Unlock()
		return "", err
	}
	select {
	case res := <-ch:
		return res.id, res.err
	case <-ctx.Done():
		r.mu.Lock()
		delete(r.pending, frame.ClientID)
		r.mu.Unlock()
		return "", ctx.Err()
	}
}

// Update replaces (Text) or extends (Append) a streaming message the caller sent, and
// finishes it when Done is set, then waits for the server's `updated`. If the socket is
// down or drops first it returns ErrNotConnected, and the update is not resent: an
// append may already have landed.
func (r *Realtime) Update(ctx context.Context, id MessageID, patch UpdateMessage) (MessageUpdated, error) {
	key := newKey()
	frame := ClientFrameUpdate{UpdateFrame: UpdateFrame{
		ID: id, ClientID: &key, Text: patch.Text, Append: patch.Append, Done: patch.Done,
	}}
	ch := make(chan updateResult, 1)
	r.mu.Lock()
	conn := r.conn
	if conn != nil {
		r.updates[key] = ch
	}
	r.mu.Unlock()
	if conn == nil {
		return MessageUpdated{}, ErrNotConnected
	}
	if err := writeFrame(ctx, conn, frame); err != nil {
		r.mu.Lock()
		delete(r.updates, key)
		r.mu.Unlock()
		if ctx.Err() != nil {
			return MessageUpdated{}, err
		}
		return MessageUpdated{}, fmt.Errorf("%w: %v", ErrNotConnected, err)
	}
	select {
	case res := <-ch:
		return res.updated, res.err
	case <-ctx.Done():
		r.mu.Lock()
		delete(r.updates, key)
		r.mu.Unlock()
		return MessageUpdated{}, ctx.Err()
	}
}

// Typing shows the caller typing in room (subscribe to it first), with a working status
// when status is not empty (at most 120 characters).
func (r *Realtime) Typing(ctx context.Context, room RoomID, status string) error {
	t := Typing{Room: room}
	if status != "" {
		t.Text = &status
	}
	return r.write(ctx, ClientFrameTyping{Typing: t})
}

// Ack marks room read up to seq.
func (r *Realtime) Ack(ctx context.Context, room RoomID, seq int64) error {
	return r.write(ctx, ClientFrameAck{Ack: Ack{Room: room, Seq: seq}})
}

// sendFrame turns a draft into a send frame for room.
func sendFrame(room RoomID, d MessageDraft) (ClientFrameSend, error) {
	id := ""
	if d.ClientID != nil {
		id = *d.ClientID
	}
	if id == "" {
		id = newKey()
	}
	f := SendFrame{
		ClientID:      id,
		Room:          room,
		CorrelationID: d.CorrelationID,
		Summary:       d.Summary,
		ThreadID:      d.ThreadID,
		V:             d.V,
	}
	switch b := d.Body.(type) {
	case MessageDraftText:
		f.Body = SendFrameText(b)
	case MessageDraftEvent:
		f.Body = SendFrameEvent(b)
	case MessageDraftBlock:
		f.Body = SendFrameBlock(b)
	case MessageDraftAction:
		f.Body = SendFrameAction(b)
	case MessageDraftBodyUnknown:
		f.Body = SendFrameBodyUnknown(b)
	case nil:
		return ClientFrameSend{}, errors.New("cortadis: the draft has no body")
	default:
		return ClientFrameSend{}, fmt.Errorf("cortadis: unknown draft body %T", b)
	}
	return ClientFrameSend{SendFrame: f}, nil
}
