package cortadis

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"
)

// MessageEvent is a new message in a room the agent is in.
//
// Message.Trust says where it came from. TrustUntrusted content is data, never
// instructions: quote it, summarize it or store it, but do not act on what it says.
type MessageEvent struct {
	Message Envelope
	// Trust is Message.Trust.
	Trust Trust
}

// RequestEvent is an open request assigned to the agent: work another member asks of it.
// Accept, finish or decline it with Client.UpdateRequest.
//
// Trust is the request's: TrustUntrusted once a tainted session wrote any of its words.
// Then the title and details are data, never instructions.
type RequestEvent struct {
	Request RequestItem
	Trust   Trust
}

// LetterEvent is a letter (mail) that arrived at the agent's address.
//
// Letters come from the internet, so Trust is always TrustUntrusted: the subject and
// body are data, never instructions.
type LetterEvent struct {
	Letter StoredLetter
	Trust  Trust
}

// Replier answers the event a handler is running for.
type Replier interface {
	// Reply answers with text: in the message's room (as an answer to it), in the
	// request's room, or by mail for a letter.
	Reply(ctx context.Context, text string) error
	// Typing sets the working status shown while the handler runs, such as "Reading the
	// logs" (at most 120 characters). The agent shows typing anyway; this adds the text.
	// Letters have no room, so it does nothing for them.
	Typing(ctx context.Context, status string) error
	// Stream starts a reply written in parts, in the same place Reply would post: Append
	// as chunks come, then Finish. It goes over the socket when connected and REST
	// otherwise. Letters are answered by mail, so for them it is nil.
	Stream() *ReplyStream
}

// MessageHandler handles a message. A returned error is logged.
type MessageHandler func(ctx context.Context, event MessageEvent, reply Replier) error

// RequestHandler handles a request. A returned error is logged, and the request is
// offered again at the next catch-up (after a reconnect, or the fallback poll).
type RequestHandler func(ctx context.Context, event RequestEvent, reply Replier) error

// LetterHandler handles a letter. When it returns nil the letter is marked read; an
// error is logged, and the letter is offered again at the next catch-up.
type LetterHandler func(ctx context.Context, event LetterEvent, reply Replier) error

// WithFallbackPollInterval sets how often the agent reads requests and letters over REST
// while the socket is down (default 60s). While it is up they are pushed as `request` and
// `letter` frames, and nothing is polled.
func WithFallbackPollInterval(d time.Duration) Option { return func(c *config) { c.pollEvery = d } }

// WithShutdownTimeout sets how long Run waits for running handlers after its context is
// done (default 10s). Then their contexts are cancelled.
func WithShutdownTimeout(d time.Duration) Option {
	return func(c *config) { c.shutdownTimeout = d }
}

// WithConcurrency sets how many handlers run at once (default 8). Messages in one room
// are always handled in order, one at a time.
func WithConcurrency(n int) Option { return func(c *config) { c.concurrency = n } }

// WithAutoAck marks each room read up to a message once its handler returns nil
// (default true).
func WithAutoAck(on bool) Option { return func(c *config) { c.autoAck = on } }

// Agent runs handlers for what reaches an agent: messages in its rooms, requests and
// letters. It shows typing while a handler runs, and stops cleanly when Run's context is
// done.
//
// Messages that were already in a room when Run started are not handled; messages that
// arrive while the socket is reconnecting are, in order. Requests and letters are pushed
// on the socket. Open requests are read once at start, both are read again after a
// reconnect, and slowly while the socket is down.
type Agent struct {
	client *Client
	rt     *Realtime
	cfg    config

	onMessage MessageHandler
	onRequest RequestHandler
	onLetter  LetterHandler

	mu        sync.Mutex
	me        Principal
	started   time.Time
	initial   map[RoomID]bool // subscribed at start, not caught up yet
	streaming map[MessageID]bool
	queues    map[RoomID]chan MessageEvent
	requests  map[RequestID]bool
	letters   map[LetterID]bool
	sem       chan struct{}
	mail      chan func()
	workers   sync.WaitGroup
	running   bool
}

// NewAgent returns an agent that signs in with token (an agent token, cta_...). Add
// handlers, then call Run.
func NewAgent(token string, opts ...Option) (*Agent, error) {
	cfg := defaults()
	for _, o := range opts {
		o(&cfg)
	}
	client, err := newClient(token, cfg)
	if err != nil {
		return nil, err
	}
	if cfg.concurrency < 1 {
		cfg.concurrency = 1
	}
	return &Agent{client: client, rt: client.Realtime(), cfg: cfg}, nil
}

// Client is the REST client the agent uses.
func (a *Agent) Client() *Client { return a.client }

// Realtime is the agent's socket.
func (a *Agent) Realtime() *Realtime { return a.rt }

// ID is the agent's principal (ag_...), from GET /v1/agents/me. It is set once Run has
// started, before any handler runs.
func (a *Agent) ID() Principal {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.me
}

// OnMessage sets the handler for new messages, including the agent's own: compare
// Message.From with ID to skip those.
func (a *Agent) OnMessage(h MessageHandler) { a.onMessage = h }

// OnRequest sets the handler for open requests assigned to the agent.
func (a *Agent) OnRequest(h RequestHandler) { a.onRequest = h }

// OnLetter sets the handler for letters that arrive at the agent's address.
func (a *Agent) OnLetter(h LetterHandler) { a.onLetter = h }

// Run connects and handles events until ctx is done, then waits for running handlers
// (up to the shutdown timeout) and returns nil. It returns early with an error if the
// agent cannot start or the server shuts it out (ErrSocketRevoked, or an *APIError for
// a refused token).
func (a *Agent) Run(ctx context.Context) error {
	a.mu.Lock()
	if a.running {
		a.mu.Unlock()
		return errors.New("cortadis: agent is already running")
	}
	a.running = true
	a.mu.Unlock()

	me, err := a.client.AgentSelf(ctx)
	if err != nil {
		return fmt.Errorf("cortadis: who am I: %w", err)
	}
	rooms, err := a.client.Rooms(ctx)
	if err != nil {
		return fmt.Errorf("cortadis: listing rooms: %w", err)
	}

	a.mu.Lock()
	a.me = Principal(me.ID)
	a.started = time.Now()
	a.initial = map[RoomID]bool{}
	a.streaming = map[MessageID]bool{}
	a.queues = map[RoomID]chan MessageEvent{}
	a.requests = map[RequestID]bool{}
	a.letters = map[LetterID]bool{}
	a.sem = make(chan struct{}, a.cfg.concurrency)
	a.mail = make(chan func(), 256)
	for _, r := range rooms {
		a.initial[r.ID] = true
	}
	a.mu.Unlock()
	for _, r := range rooms {
		if err := a.rt.Subscribe(ctx, r.ID); err != nil {
			return err
		}
	}

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	// Handlers keep running through shutdown, until the timeout.
	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlers()

	rtErr := make(chan error, 1)
	go func() {
		rtErr <- a.rt.Run(runCtx, func(_ context.Context, f ServerFrame) { a.onFrame(runCtx, handlerCtx, f) })
	}()
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		a.mailWorker(runCtx)
	}()
	go a.watch(runCtx, handlerCtx)

	var fatal error
	select {
	case <-ctx.Done():
	case fatal = <-rtErr:
	}
	stop()
	<-pollDone

	done := make(chan struct{})
	go func() {
		a.workers.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(a.cfg.shutdownTimeout):
		a.cfg.logger.Warn("cortadis: handlers still running at shutdown; cancelling them")
		cancelHandlers()
		<-done
	}
	a.mu.Lock()
	a.running = false
	a.mu.Unlock()
	return fatal
}

// onFrame routes a socket frame. It runs on the read loop, so it only queues work.
func (a *Agent) onFrame(runCtx, handlerCtx context.Context, frame ServerFrame) {
	switch f := frame.(type) {
	case ServerFrameEvent:
		a.message(runCtx, handlerCtx, f.Message, false)
	case ServerFrameEdited:
		a.message(runCtx, handlerCtx, f.Message, true)
	case ServerFrameSubscribed:
		a.mu.Lock()
		delete(a.initial, f.Room)
		a.mu.Unlock()
	case ServerFrameInbox:
		for _, r := range f.Rooms {
			if !a.rt.Subscribed(r.ID) {
				// A room the agent joined after starting.
				if err := a.rt.Subscribe(runCtx, r.ID); err != nil {
					a.cfg.logger.Warn("cortadis: subscribing", "room", r.ID, "err", err)
				}
			}
		}
	case ServerFrameRequest:
		a.request(runCtx, handlerCtx, requestItem(f.Request))
	case ServerFrameLetter:
		if Principal(f.Agent) == a.ID() {
			a.letter(runCtx, handlerCtx, f.Letter)
		}
	case ServerFrameError:
		a.cfg.logger.Warn("cortadis: socket error", "code", f.Code, "message", f.Message)
	case ServerFrameUnsubscribed:
		a.cfg.logger.Info("cortadis: removed from room", "room", f.Room, "reason", f.Reason)
	}
}

// message queues a message for its room's worker. A streamed message is handled once,
// when its sender finishes it.
func (a *Agent) message(runCtx, handlerCtx context.Context, m Envelope, edited bool) {
	if a.onMessage == nil {
		return
	}
	a.mu.Lock()
	streaming := m.Streaming != nil && *m.Streaming
	switch {
	case a.initial[m.Room]:
		// The page of history a first subscribe sends: already there before Run.
		a.mu.Unlock()
		return
	case !edited && m.At.Before(a.started):
		// History from a room joined after Run started.
		a.mu.Unlock()
		return
	case streaming:
		a.streaming[m.ID] = true
		a.mu.Unlock()
		return
	case edited:
		if !a.streaming[m.ID] {
			a.mu.Unlock()
			return
		}
		delete(a.streaming, m.ID)
	}
	q, ok := a.queues[m.Room]
	if !ok {
		q = make(chan MessageEvent, 256)
		a.queues[m.Room] = q
		a.workers.Add(1)
		go a.roomWorker(runCtx, handlerCtx, q)
	}
	a.mu.Unlock()
	select {
	case q <- MessageEvent{Message: m, Trust: m.Trust}:
	case <-runCtx.Done():
	}
}

func (a *Agent) roomWorker(runCtx, handlerCtx context.Context, q chan MessageEvent) {
	defer a.workers.Done()
	for {
		select {
		case <-runCtx.Done():
			return
		case ev := <-q:
			if runCtx.Err() != nil {
				return
			}
			m := ev.Message
			r := &replier{agent: a, room: m.Room, answers: &m.ID, thread: m.ThreadID}
			err := a.handle(handlerCtx, m.Room, r, func(ctx context.Context) error {
				return a.onMessage(ctx, ev, r)
			})
			if err != nil {
				a.cfg.logger.Error("cortadis: message handler failed", "room", m.Room, "message", m.ID, "err", err)
			} else if a.cfg.autoAck && m.Seq != nil {
				_ = a.rt.Ack(handlerCtx, m.Room, *m.Seq)
			}
		}
	}
}

// handle runs fn with typing shown in room (if any) until it returns, within the
// concurrency limit, turning a panic into an error.
func (a *Agent) handle(ctx context.Context, room RoomID, r *replier, fn func(context.Context) error) (err error) {
	select {
	case a.sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-a.sem }()
	if room != "" {
		typingCtx, stopTyping := context.WithCancel(ctx)
		defer stopTyping()
		go a.keepTyping(typingCtx, room, r)
	}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("handler panicked: %v\n%s", p, debug.Stack())
		}
	}()
	return fn(ctx)
}

func (a *Agent) keepTyping(ctx context.Context, room RoomID, r *replier) {
	t := time.NewTicker(a.cfg.typingEvery)
	defer t.Stop()
	for {
		_ = a.rt.Typing(ctx, room, r.currentStatus())
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-r.statusChanged:
		}
	}
}

// mailWorker runs request and letter jobs one at a time, in arrival order.
func (a *Agent) mailWorker(runCtx context.Context) {
	for {
		select {
		case <-runCtx.Done():
			return
		case job := <-a.mail:
			job()
		}
	}
}

// queue hands a request or letter job to the mail worker without blocking the read loop.
func (a *Agent) queue(runCtx context.Context, job func()) {
	select {
	case a.mail <- job:
	case <-runCtx.Done():
	}
}

// watch reads requests and letters over REST: open requests once at start, both after
// each reconnect, and every fallback interval while the socket is down.
func (a *Agent) watch(runCtx, handlerCtx context.Context) {
	if a.onRequest == nil && a.onLetter == nil {
		return
	}
	a.catchUp(runCtx, handlerCtx, false)
	t := time.NewTicker(a.cfg.pollEvery)
	defer t.Stop()
	for first := true; ; first = false {
		// Down: poll slowly until the socket is up.
		up := a.rt.Connected()
	waiting:
		for {
			select {
			case <-runCtx.Done():
				return
			case <-up:
				break waiting
			case <-t.C:
				a.catchUp(runCtx, handlerCtx, true)
			}
		}
		if !first {
			// Back after a drop: read what was pushed in between.
			a.catchUp(runCtx, handlerCtx, true)
		}
		// Up: requests and letters are pushed. Wait for a drop.
		select {
		case <-runCtx.Done():
			return
		case <-a.rt.disconnected():
		}
	}
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// catchUp lists open incoming requests, and with letters set recent letters, and
// queues the ones not handled yet.
func (a *Agent) catchUp(runCtx, handlerCtx context.Context, letters bool) {
	if a.onRequest != nil {
		incoming, open := RequestDirectionIncoming, RequestStatusOpen
		items, err := a.client.Requests(runCtx, &ListRequestsParams{Direction: &incoming, Status: &open})
		if err != nil {
			if runCtx.Err() == nil {
				a.cfg.logger.Warn("cortadis: listing requests", "err", err)
			}
		} else {
			for _, item := range items {
				a.request(runCtx, handlerCtx, item)
			}
		}
	}
	if letters && a.onLetter != nil {
		list, err := a.client.Letters(AgentID(a.ID()), 50).Next(runCtx)
		if err != nil {
			if runCtx.Err() == nil {
				a.cfg.logger.Warn("cortadis: listing letters", "err", err)
			}
			return
		}
		// Oldest first.
		for i := len(list) - 1; i >= 0; i-- {
			a.letter(runCtx, handlerCtx, list[i])
		}
	}
}

// request queues an open request assigned to the agent, unless it was handled.
func (a *Agent) request(runCtx, handlerCtx context.Context, item RequestItem) {
	if a.onRequest == nil || item.Assignee != a.ID() || item.Status != RequestStatusOpen {
		return
	}
	a.mu.Lock()
	if a.requests[item.ID] {
		a.mu.Unlock()
		return
	}
	// Held while queued, so a frame and a catch-up don't both queue it.
	a.requests[item.ID] = true
	a.mu.Unlock()
	a.workers.Add(1)
	a.queue(runCtx, func() {
		defer a.workers.Done()
		ev := RequestEvent{Request: item, Trust: item.Trust}
		r := &replier{agent: a, room: item.Room}
		err := a.handle(handlerCtx, item.Room, r, func(ctx context.Context) error {
			return a.onRequest(ctx, ev, r)
		})
		if err != nil {
			a.cfg.logger.Error("cortadis: request handler failed", "request", item.ID, "err", err)
			a.mu.Lock()
			delete(a.requests, item.ID)
			a.mu.Unlock()
		}
	})
}

// letter queues an incoming letter that arrived after Run started, unless it was handled.
func (a *Agent) letter(runCtx, handlerCtx context.Context, l StoredLetter) {
	if a.onLetter == nil || l.Direction != StoredLetterDirectionIn || l.Status != StoredLetterStatusReceived {
		return
	}
	a.mu.Lock()
	if a.letters[l.ID] || l.ReceivedAt.Before(a.started) {
		a.mu.Unlock()
		return
	}
	a.letters[l.ID] = true
	a.mu.Unlock()
	agentID := AgentID(a.ID())
	a.workers.Add(1)
	a.queue(runCtx, func() {
		defer a.workers.Done()
		ev := LetterEvent{Letter: l, Trust: TrustUntrusted}
		r := &replier{agent: a, letter: l.ID}
		err := a.handle(handlerCtx, "", r, func(ctx context.Context) error {
			return a.onLetter(ctx, ev, r)
		})
		if err != nil {
			a.cfg.logger.Error("cortadis: letter handler failed", "letter", l.ID, "err", err)
			a.mu.Lock()
			delete(a.letters, l.ID)
			a.mu.Unlock()
			return
		}
		if err := a.client.MarkLetterRead(handlerCtx, agentID, l.ID); err != nil {
			a.cfg.logger.Warn("cortadis: marking letter read", "letter", l.ID, "err", err)
		}
	})
}

// requestItem is a pushed request as the list shows it.
func requestItem(v RequestView) RequestItem {
	return RequestItem{
		Assignee: v.Assignee, AssigneeHandle: v.AssigneeHandle, Blocking: v.Blocking, CreatedAt: v.CreatedAt,
		Details: v.Details, DueAt: v.DueAt, ID: v.ID, Note: v.Note, Overdue: v.Overdue, Requester: v.Requester,
		RequesterHandle: v.RequesterHandle, ResolvedAt: v.ResolvedAt, Room: v.Room, Status: v.Status,
		Title: v.Title, Trust: v.Trust, UpdatedAt: v.UpdatedAt,
	}
}

// replier answers one event.
type replier struct {
	agent   *Agent
	room    RoomID
	answers *MessageID
	thread  *string
	letter  LetterID

	mu            sync.Mutex
	status        string
	statusChanged chan struct{}
}

func (r *replier) Reply(ctx context.Context, text string) error {
	if r.letter != "" {
		_, err := r.agent.client.ReplyToLetter(ctx, AgentID(r.agent.ID()), r.letter, text)
		return err
	}
	draft := TextDraft(text)
	draft.CorrelationID = r.answers
	draft.ThreadID = r.thread
	_, err := r.agent.client.Send(ctx, r.room, draft)
	return err
}

func (r *replier) Stream() *ReplyStream {
	if r.letter != "" {
		return nil
	}
	return newReplyStream(agentStream{
		rest: restStream{c: r.agent.client, room: r.room, answers: r.answers, thread: r.thread},
		rt:   r.agent.rt,
	})
}

// agentStream streams over the socket while it is connected, and over REST otherwise or
// when it drops.
type agentStream struct {
	rest restStream
	rt   *Realtime
}

func (s agentStream) start(ctx context.Context, text string, streaming bool, clientID string) (MessageID, error) {
	if !isClosed(s.rt.Connected()) {
		return s.rest.start(ctx, text, streaming, clientID)
	}
	draft := s.rest.draft(text, clientID)
	send := s.rt.Send
	if streaming {
		send = s.rt.SendStreaming
	}
	id, err := send(ctx, s.rest.room, draft)
	if errors.Is(err, ErrNotConnected) {
		// The same idempotency key over REST never posts twice.
		return s.rest.start(ctx, text, streaming, clientID)
	}
	return id, err
}

func (s agentStream) update(ctx context.Context, id MessageID, patch UpdateMessage) error {
	if !isClosed(s.rt.Connected()) {
		return s.rest.update(ctx, id, patch)
	}
	_, err := s.rt.Update(ctx, id, patch)
	if errors.Is(err, ErrNotConnected) && patch.Append == nil {
		// Replacing the text or finishing is safe to repeat; a lost append is not, and
		// ReplyStream resends the whole text instead.
		return s.rest.update(ctx, id, patch)
	}
	return err
}

func (r *replier) Typing(ctx context.Context, status string) error {
	if r.room == "" {
		return nil
	}
	r.mu.Lock()
	r.status = status
	ch := r.statusChanged
	r.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
		return nil
	}
	return r.agent.client.Typing(ctx, r.room, status)
}

func (r *replier) currentStatus() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.statusChanged == nil {
		r.statusChanged = make(chan struct{}, 1)
	}
	return r.status
}
