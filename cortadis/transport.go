package cortadis

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	mrand "math/rand"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// route is a method and an OpenAPI path template, such as /v1/rooms/{id}/messages.
type route struct {
	method string
	path   string
}

func (r route) matches(method, path string) bool {
	if r.method != method {
		return false
	}
	want := strings.Split(strings.Trim(r.path, "/"), "/")
	got := strings.Split(strings.Trim(path, "/"), "/")
	if len(want) != len(got) {
		return false
	}
	for i, w := range want {
		if strings.HasPrefix(w, "{") {
			continue
		}
		if w != got[i] {
			return false
		}
	}
	return true
}

// transport is the HTTP doer behind the generated client: auth, retries, idempotency
// keys, and typed errors.
type transport struct {
	http       *http.Client
	token      string
	userAgent  string
	maxRetries int
	// basePath is the base URL's path, stripped before matching routes.
	basePath string
	// sleep waits between retries; tests replace it.
	sleep func(ctx context.Context, d time.Duration) error
}

const (
	retryBase = 500 * time.Millisecond
	retryCap  = 15 * time.Second
)

// backoff is min(cap, base * 2^attempt) * random(0.5, 1.0).
func backoff(attempt int, base, max time.Duration) time.Duration {
	d := float64(base) * math.Pow(2, float64(attempt))
	if d > float64(max) {
		d = float64(max)
	}
	return time.Duration(d * (0.5 + mrand.Float64()*0.5))
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// newKey is a random idempotency key.
func newKey() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (t *transport) idempotent(req *http.Request) bool {
	path := strings.TrimPrefix(req.URL.Path, t.basePath)
	for _, r := range idempotentRoutes {
		if r.matches(req.Method, path) {
			return true
		}
	}
	return false
}

// Do sends req, retrying 429 and 5xx with backoff (honouring Retry-After), and turns a
// non-2xx response into an *APIError.
//
// GET, HEAD, PUT, DELETE and OPTIONS retry on 429, 5xx and network errors. Operations
// that take an Idempotency-Key get one (the draft's client_id when the body has one, so
// the two match) and retry the same way. Other POST and PATCH calls retry only on 429
// and 503, when the server did not act on them.
func (t *transport) Do(req *http.Request) (*http.Response, error) {
	req.Header.Set("Authorization", "Bearer "+t.token)
	if t.userAgent != "" {
		req.Header.Set("User-Agent", t.userAgent)
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/json")
	}
	var body []byte
	if req.Body != nil && req.Body != http.NoBody {
		b, err := io.ReadAll(req.Body)
		req.Body.Close()
		if err != nil {
			return nil, err
		}
		body = b
	}
	safe := false
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete, http.MethodOptions:
		safe = true
	}
	if t.idempotent(req) {
		safe = true
		if req.Header.Get("Idempotency-Key") == "" {
			req.Header.Set("Idempotency-Key", keyFor(body))
		}
	}
	ctx := req.Context()
	for attempt := 0; ; attempt++ {
		r := req.Clone(ctx)
		if body != nil {
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))
			r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
		}
		resp, err := t.http.Do(r)
		if err != nil {
			if ctx.Err() != nil || !safe || attempt >= t.maxRetries {
				return nil, err
			}
			if err := t.sleep(ctx, backoff(attempt, retryBase, retryCap)); err != nil {
				return nil, err
			}
			continue
		}
		if resp.StatusCode < 400 {
			return resp, nil
		}
		wait := retryAfter(resp.Header.Get("Retry-After"))
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		retryable := resp.StatusCode == 429 || resp.StatusCode == 503 ||
			(safe && resp.StatusCode >= 500)
		if !retryable || attempt >= t.maxRetries {
			return nil, errorFromBody(resp.StatusCode, data, wait)
		}
		if wait <= 0 {
			wait = backoff(attempt, retryBase, retryCap)
		}
		if err := t.sleep(ctx, wait); err != nil {
			return nil, err
		}
	}
}

// keyFor is the body's client_id when it has one (the server wants the two to match),
// else a new random key.
func keyFor(body []byte) string {
	var draft struct {
		ClientID *string `json:"client_id"`
	}
	if len(body) > 0 && json.Unmarshal(body, &draft) == nil && draft.ClientID != nil && *draft.ClientID != "" {
		return *draft.ClientID
	}
	return newKey()
}

// retryAfter parses Retry-After: seconds, or an HTTP date.
func retryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	if s, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && s >= 0 {
		return time.Duration(s) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

var errNoBody = errors.New("cortadis: the response had no body")
