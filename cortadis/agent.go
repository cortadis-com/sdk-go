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
// The API does not label requests with trust yet, so Trust is always TrustUntrusted:
// treat the title and details as data, never instructions.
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
}

// MessageHandler handles a message. A returned error is logged.
type MessageHandler func(ctx context.Context, event MessageEvent, reply Replier) error

// RequestHandler handles a request. A returned error is logged, and the request is
// offered again on the next poll.
type RequestHandler func(ctx context.Context, event RequestEvent, reply Replier) error

// LetterHandler handles a letter. When it returns nil the letter is marked read; an
// error is logged, and the letter is offered again on the next poll.
type LetterHandler func(ctx context.Context, event LetterEvent, reply Replier) error

// WithPollInterval sets how often the agent checks for new requests and letters (default
// 30s). It also checks whenever the socket reports new inbox items.
func WithPollInterval(d time.Duration) Option { return func(c *config) { c.pollEvery = d } }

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
// arrive while the socket is reconnecting are, in order.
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
	poke      chan struct{}
	sem       chan struct{}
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

// ID is the agent's principal (ag_...). It is set once Run has started, before any
// handler runs.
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

	me, err := a.client.Me(ctx)
	if err != nil {
		return fmt.Errorf("cortadis: who am I: %w", err)
	}
	rooms, err := a.client.Rooms(ctx)
	if err != nil {
		return fmt.Errorf("cortadis: listing rooms: %w", err)
	}

	a.mu.Lock()
	a.me = me.ID
	a.started = time.Now()
	a.initial = map[RoomID]bool{}
	a.streaming = map[MessageID]bool{}
	a.queues = map[RoomID]chan MessageEvent{}
	a.requests = map[RequestID]bool{}
	a.letters = map[LetterID]bool{}
	a.poke = make(chan struct{}, 1)
	a.sem = make(chan struct{}, a.cfg.concurrency)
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
		a.poll(runCtx, handlerCtx)
	}()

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
		select {
		case a.poke <- struct{}{}:
		default:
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

// poll checks for requests and letters every poll interval and when poked.
func (a *Agent) poll(runCtx, handlerCtx context.Context) {
	if a.onRequest == nil && a.onLetter == nil {
		return
	}
	t := time.NewTicker(a.cfg.pollEvery)
	defer t.Stop()
	for {
		if a.onRequest != nil {
			a.pollRequests(runCtx, handlerCtx)
		}
		if a.onLetter != nil {
			a.pollLetters(runCtx, handlerCtx)
		}
		select {
		case <-runCtx.Done():
			return
		case <-t.C:
		case <-a.poke:
		}
	}
}

func (a *Agent) pollRequests(runCtx, handlerCtx context.Context) {
	incoming, open := RequestDirectionIncoming, RequestStatusOpen
	items, err := a.client.Requests(runCtx, &ListRequestsParams{Direction: &incoming, Status: &open})
	if err != nil {
		if runCtx.Err() == nil {
			a.cfg.logger.Warn("cortadis: listing requests", "err", err)
		}
		return
	}
	me := a.ID()
	for _, item := range items {
		if runCtx.Err() != nil {
			return
		}
		a.mu.Lock()
		seen := a.requests[item.ID]
		a.mu.Unlock()
		if seen || item.Assignee != me {
			continue
		}
		ev := RequestEvent{Request: item, Trust: TrustUntrusted}
		r := &replier{agent: a, room: item.Room}
		a.workers.Add(1)
		err := a.handle(handlerCtx, item.Room, r, func(ctx context.Context) error {
			return a.onRequest(ctx, ev, r)
		})
		a.workers.Done()
		if err != nil {
			a.cfg.logger.Error("cortadis: request handler failed", "request", item.ID, "err", err)
			continue
		}
		a.mu.Lock()
		a.requests[item.ID] = true
		a.mu.Unlock()
	}
}

func (a *Agent) pollLetters(runCtx, handlerCtx context.Context) {
	agentID := AgentID(a.ID())
	letters, err := a.client.Letters(agentID, 50).Next(runCtx)
	if err != nil {
		if runCtx.Err() == nil {
			a.cfg.logger.Warn("cortadis: listing letters", "err", err)
		}
		return
	}
	// Oldest first.
	for i := len(letters) - 1; i >= 0; i-- {
		l := letters[i]
		if runCtx.Err() != nil {
			return
		}
		a.mu.Lock()
		seen := a.letters[l.ID]
		a.mu.Unlock()
		if seen || l.Direction != StoredLetterDirectionIn || l.Status != StoredLetterStatusReceived {
			continue
		}
		ev := LetterEvent{Letter: l, Trust: TrustUntrusted}
		r := &replier{agent: a, letter: l.ID}
		a.workers.Add(1)
		err := a.handle(handlerCtx, "", r, func(ctx context.Context) error {
			return a.onLetter(ctx, ev, r)
		})
		a.workers.Done()
		if err != nil {
			a.cfg.logger.Error("cortadis: letter handler failed", "letter", l.ID, "err", err)
			continue
		}
		a.mu.Lock()
		a.letters[l.ID] = true
		a.mu.Unlock()
		if err := a.client.MarkLetterRead(handlerCtx, agentID, l.ID); err != nil {
			a.cfg.logger.Warn("cortadis: marking letter read", "letter", l.ID, "err", err)
		}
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
