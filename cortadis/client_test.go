package cortadis

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func testClient(t *testing.T, m *mockServer, opts ...Option) *Client {
	t.Helper()
	c, err := NewClient("cta_test", append([]Option{WithEnvironment(m.env())}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	// No real waiting between retries; record the waits instead.
	tr := c.API.RawAPI.(*rawClient).Client.(*transport)
	tr.sleep = func(ctx context.Context, d time.Duration) error { return ctx.Err() }
	return c
}

func TestAuthAndTypedResponse(t *testing.T) {
	m := newMockServer(t)
	m.mux.HandleFunc("GET /v1/me", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cta_test" {
			t.Errorf("auth header %q", r.Header.Get("Authorization"))
		}
		writeJSON(w, 200, `{"id":"`+string(testAgent)+`","handle":"@ada/echo","name":null,"providers":[]}`)
	})
	me, err := testClient(t, m).Me(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if me.ID != testAgent || me.Handle != "@ada/echo" {
		t.Fatalf("me: %+v", me)
	}
}

func TestTypedError(t *testing.T) {
	m := newMockServer(t)
	body, _ := os.ReadFile("testdata/error_forbidden.json")
	m.mux.HandleFunc("GET /v1/rooms", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 403, string(body))
	})
	_, err := testClient(t, m).Rooms(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("want *APIError, got %v", err)
	}
	if apiErr.Status != 403 || apiErr.Code != ErrorCodeForbidden || apiErr.Message == "" {
		t.Fatalf("error: %+v", apiErr)
	}
	if !IsCode(err, ErrorCodeForbidden) {
		t.Fatal("IsCode")
	}
}

func TestRetriesHonourRetryAfter(t *testing.T) {
	m := newMockServer(t)
	var calls atomic.Int32
	m.mux.HandleFunc("GET /v1/rooms", func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			w.Header().Set("Retry-After", "7")
			writeJSON(w, 429, `{"error":{"code":"rate_limited","message":"slow down"}}`)
		case 2:
			writeJSON(w, 502, `bad gateway`)
		default:
			writeJSON(w, 200, `{"rooms":[]}`)
		}
	})
	c := testClient(t, m)
	var waits []time.Duration
	c.API.RawAPI.(*rawClient).Client.(*transport).sleep = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}
	if _, err := c.Rooms(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 3 {
		t.Fatalf("calls: %d", calls.Load())
	}
	if len(waits) != 2 || waits[0] != 7*time.Second {
		t.Fatalf("waits: %v", waits)
	}
}

func TestRetriesGiveUp(t *testing.T) {
	m := newMockServer(t)
	var calls atomic.Int32
	m.mux.HandleFunc("GET /v1/rooms", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		writeJSON(w, 503, `{"error":{"code":"unavailable","message":"down"}}`)
	})
	_, err := testClient(t, m, WithMaxRetries(2)).Rooms(context.Background())
	if !IsCode(err, ErrorCodeUnavailable) || calls.Load() != 3 {
		t.Fatalf("err %v after %d calls", err, calls.Load())
	}
}

func TestPostWithoutIdempotencyIsNotRetriedOn500(t *testing.T) {
	m := newMockServer(t)
	var calls atomic.Int32
	m.mux.HandleFunc("POST /v1/requests/{id}", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		writeJSON(w, 500, `{"error":{"code":"internal","message":"boom"}}`)
	})
	_, err := testClient(t, m).UpdateRequest(context.Background(), "req_1", RequestStatusDone, "")
	if !IsCode(err, ErrorCodeInternal) || calls.Load() != 1 {
		t.Fatalf("err %v after %d calls", err, calls.Load())
	}
}

func TestSendUsesClientIDAsIdempotencyKeyAcrossRetries(t *testing.T) {
	m := newMockServer(t)
	var keys []string
	m.mux.HandleFunc("POST /v1/rooms/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var d MessageDraft
		if err := json.Unmarshal(body, &d); err != nil {
			t.Errorf("draft: %v", err)
		}
		if d.ClientID == nil || *d.ClientID != r.Header.Get("Idempotency-Key") {
			t.Errorf("client_id %v != key %q", d.ClientID, r.Header.Get("Idempotency-Key"))
		}
		if _, ok := d.Body.(MessageDraftText); !ok {
			t.Errorf("body %#v", d.Body)
		}
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		if len(keys) == 1 {
			writeJSON(w, 500, `{"error":{"code":"internal","message":"try again"}}`)
			return
		}
		writeJSON(w, 202, `{"id":"msg_1"}`)
	})
	id, err := testClient(t, m).SendText(context.Background(), testRoom, "hi")
	if err != nil || id != "msg_1" {
		t.Fatalf("send: %v %v", id, err)
	}
	if len(keys) != 2 || keys[0] == "" || keys[0] != keys[1] {
		t.Fatalf("keys: %v", keys)
	}
}

func TestRawAPIGetsIdempotencyKeyToo(t *testing.T) {
	m := newMockServer(t)
	got := ""
	m.mux.HandleFunc("POST /v1/agents/{id}/letters/{letter_id}/reply", func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Idempotency-Key")
		writeJSON(w, 200, `{"id":"let_2","provider_id":"p"}`)
	})
	c := testClient(t, m)
	if _, err := c.API.ReplyToLetterWithResponse(context.Background(), "ag_1", "let_1", nil, SendLetter{Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	if got == "" {
		t.Fatal("no Idempotency-Key on an operation that takes one")
	}
}

func TestLetterPager(t *testing.T) {
	m := newMockServer(t)
	m.mux.HandleFunc("GET /v1/agents/{id}/letters", func(w http.ResponseWriter, r *http.Request) {
		letter := func(id string) string {
			return `{"id":"` + id + `","sender":"a@b.c","recipient":"x@y.z","subject":"s","body":"b",` +
				`"received_at":"2026-12-17T09:00:00Z","message_id":"","in_reply_to":"","references":"",` +
				`"spf":"","dkim":"","dmarc":"","dmarc_policy":"","spam":"","virus":"","unverified":false,` +
				`"quarantined":false,"direction":"in","status":"received"}`
		}
		if r.URL.Query().Get("before_id") == "" {
			writeJSON(w, 200, `{"letters":[`+letter("let_2")+`],"next":{"before":"2026-12-17T09:00:00Z","before_id":"let_2"}}`)
			return
		}
		if r.URL.Query().Get("before_id") != "let_2" {
			t.Errorf("cursor: %s", r.URL.RawQuery)
		}
		writeJSON(w, 200, `{"letters":[`+letter("let_1")+`],"next":null}`)
	})
	all, err := testClient(t, m).Letters("ag_1", 1).All(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 || all[0].ID != "let_2" || all[1].ID != "let_1" {
		t.Fatalf("letters: %+v", all)
	}
}

func TestBackoffBounds(t *testing.T) {
	for i := 0; i < 10; i++ {
		d := backoff(i, time.Second, 15*time.Second)
		if d < 500*time.Millisecond || d > 15*time.Second {
			t.Fatalf("attempt %d: %v", i, d)
		}
	}
	if retryAfter("3") != 3*time.Second || retryAfter("") != 0 {
		t.Fatal("retryAfter")
	}
}
