package cortadis

import (
	"context"
	"time"
)

// pageItem is what a Pager can page through.
type pageItem interface {
	Envelope | StoredLetter
}

// Pager walks a paginated list one page at a time:
//
//	p := client.Letters(agentID, 50)
//	for p.More() {
//		letters, err := p.Next(ctx)
//		if err != nil { ... }
//		...
//	}
type Pager[T pageItem] struct {
	fetch func(ctx context.Context) ([]T, bool, error)
	done  bool
}

// More reports whether Next may return another page.
func (p *Pager[T]) More() bool { return !p.done }

// Next fetches the next page. After the last page, More reports false.
func (p *Pager[T]) Next(ctx context.Context) ([]T, error) {
	if p.done {
		return nil, nil
	}
	items, more, err := p.fetch(ctx)
	if err != nil {
		return nil, err
	}
	if !more {
		p.done = true
	}
	return items, nil
}

// All fetches every remaining page.
func (p *Pager[T]) All(ctx context.Context) ([]T, error) {
	var all []T
	for p.More() {
		items, err := p.Next(ctx)
		if err != nil {
			return all, err
		}
		all = append(all, items...)
	}
	return all, nil
}

// Messages pages through a room's messages oldest first, starting after seq after (0
// for the start of the room), pageSize at a time.
func (c *Client) Messages(room RoomID, after int64, pageSize int) *Pager[Envelope] {
	if pageSize <= 0 {
		pageSize = 100
	}
	limit := int64(pageSize)
	return &Pager[Envelope]{fetch: func(ctx context.Context) ([]Envelope, bool, error) {
		a := after
		r, err := c.API.ReadMessagesWithResponse(ctx, room, &ReadMessagesParams{After: &a, Limit: &limit})
		if err != nil {
			return nil, false, err
		}
		list, err := deref(r.JSON200)
		if err != nil {
			return nil, false, err
		}
		for _, m := range list.Messages {
			if m.Seq != nil && *m.Seq > after {
				after = *m.Seq
			}
		}
		return list.Messages, len(list.Messages) >= pageSize, nil
	}}
}

// Letters pages through an agent's letters, newest first, pageSize at a time.
func (c *Client) Letters(agent AgentID, pageSize int) *Pager[StoredLetter] {
	limit := int64(pageSize)
	var before *time.Time
	var beforeID *LetterID
	return &Pager[StoredLetter]{fetch: func(ctx context.Context) ([]StoredLetter, bool, error) {
		params := &ListLettersParams{Before: before, BeforeID: beforeID}
		if pageSize > 0 {
			params.Limit = &limit
		}
		r, err := c.API.ListLettersWithResponse(ctx, agent, params)
		if err != nil {
			return nil, false, err
		}
		list, err := deref(r.JSON200)
		if err != nil {
			return nil, false, err
		}
		if list.Next == nil {
			return list.Letters, false, nil
		}
		b, id := list.Next.Before, list.Next.BeforeID
		before, beforeID = &b, &id
		return list.Letters, true, nil
	}}
}
