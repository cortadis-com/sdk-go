package cortadis

import (
	"context"
	"errors"
	"strings"
	"sync"
)

// streamTransport is how a ReplyStream reaches the server: REST, the socket, or the
// Agent's mix of the two.
type streamTransport interface {
	// start posts the text message; streaming false posts a finished one. clientID is
	// the idempotency key, so a retry with it never posts twice.
	start(ctx context.Context, text string, streaming bool, clientID string) (MessageID, error)
	update(ctx context.Context, id MessageID, patch UpdateMessage) error
}

// ReplyStream is a text reply written in parts: Append as chunks come, then Finish.
// Readers see each change as an `edited` frame. Get one from Replier.Stream (the socket
// when connected, REST otherwise) or Client.NewStream (REST).
//
// Nothing is posted until there is non-blank text. An Append lost on the way is not
// repeated as an append (it may have landed): the whole text is sent instead, which is
// safe to repeat. Methods are safe to call from several goroutines; writes go out in
// order.
type ReplyStream struct {
	t        streamTransport
	clientID string

	mu       sync.Mutex
	text     string
	sent     int  // how much of text the server has
	resync   bool // the server's text may differ: send it whole
	finished bool
	id       MessageID
}

// ErrStreamFinished means Append or Set was called after Finish.
var ErrStreamFinished = errors.New("cortadis: the stream is finished")

func newReplyStream(t streamTransport) *ReplyStream {
	return &ReplyStream{t: t, clientID: newKey()}
}

// ID is the message's ID once its first text was posted, else "".
func (s *ReplyStream) ID() MessageID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.id
}

// Text is everything written so far.
func (s *ReplyStream) Text() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.text
}

// Append adds chunk to the end.
func (s *ReplyStream) Append(ctx context.Context, chunk string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished {
		return ErrStreamFinished
	}
	s.text += chunk
	return s.write(ctx, false)
}

// Set replaces the whole text.
func (s *ReplyStream) Set(ctx context.Context, text string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished {
		return ErrStreamFinished
	}
	s.text, s.resync = text, true
	return s.write(ctx, false)
}

// Finish ends the message and returns its ID, or "" when no text was ever written
// (nothing was posted). Finishing twice is a no-op.
func (s *ReplyStream) Finish(ctx context.Context) (MessageID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished {
		return s.id, nil
	}
	if err := s.write(ctx, true); err != nil {
		return s.id, err
	}
	return s.id, nil
}

// write sends what the server lacks. Called with mu held.
func (s *ReplyStream) write(ctx context.Context, done bool) error {
	text := s.text
	if s.id == "" {
		// The server refuses blank text, so the message starts with the first real chunk.
		if strings.TrimSpace(text) == "" {
			if done {
				s.finished = true
			}
			return nil
		}
		id, err := s.t.start(ctx, text, !done, s.clientID)
		if err != nil {
			return err
		}
		s.id, s.sent, s.resync, s.finished = id, len(text), false, done
		return nil
	}
	tail := text[min(s.sent, len(text)):]
	if !s.resync && tail == "" && !done {
		return nil
	}
	var patch UpdateMessage
	switch {
	case s.resync:
		patch.Text = &text
	case tail != "":
		patch.Append = &tail
	}
	if done {
		patch.Done = &done
	}
	err := s.t.update(ctx, s.id, patch)
	if err != nil && retryable(err) && ctx.Err() == nil {
		// Lost on the way (a dropped socket, a 5xx): send the whole text once more. The
		// Agent's transport takes REST while the socket is down.
		patch.Text, patch.Append = &text, nil
		err = s.t.update(ctx, s.id, patch)
	}
	if err != nil {
		s.resync = true
		return err
	}
	s.sent, s.resync, s.finished = len(text), false, done
	return nil
}

// retryable reports whether err may have been lost on the way rather than refused.
func retryable(err error) bool {
	if errors.Is(err, ErrNotConnected) {
		return true
	}
	var e *APIError
	if errors.As(err, &e) {
		return e.Status == 0 && e.Code == ErrorCodeUnavailable || e.Status == 429 || e.Status >= 500
	}
	return false
}

// restStream streams over REST.
type restStream struct {
	c       *Client
	room    RoomID
	answers *MessageID
	thread  *string
}

func (r restStream) draft(text, clientID string) MessageDraft {
	d := TextDraft(text)
	d.CorrelationID, d.ThreadID, d.ClientID = r.answers, r.thread, &clientID
	return d
}

func (r restStream) start(ctx context.Context, text string, streaming bool, clientID string) (MessageID, error) {
	if streaming {
		return r.c.SendStreaming(ctx, r.room, r.draft(text, clientID))
	}
	return r.c.Send(ctx, r.room, r.draft(text, clientID))
}

func (r restStream) update(ctx context.Context, id MessageID, patch UpdateMessage) error {
	_, err := r.c.UpdateMessage(ctx, id, patch)
	return err
}
