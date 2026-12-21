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

func TestAgentSelf(t *testing.T) {
	m := newMockServer(t)
	m.mux.HandleFunc("GET /v1/agents/me", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, `{"id":"`+string(testAgent)+`","handle":"@ada/echo","owner":"`+string(testUser)+`","owner_handle":"@ada","scopes":["send"]}`)
	})
	me, err := testClient(t, m).AgentSelf(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if Principal(me.ID) != testAgent || me.OwnerHandle != "@ada" || len(me.Scopes) != 1 {
		t.Fatalf("self: %+v", me)
	}
}

// streamServer records PATCH /v1/messages/{id} bodies; fail makes the first one fail.
func streamServer(t *testing.T, fail int) (*mockServer, *[]UpdateMessage, *[]string) {
	m := newMockServer(t)
	var patches []UpdateMessage
	var sends []string
	m.mux.HandleFunc("POST /v1/rooms/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		sends = append(sends, r.URL.Query().Get("streaming"))
		writeJSON(w, 202, `{"id":"msg_stream"}`)
	})
	m.mux.HandleFunc("PATCH /v1/messages/{id}", func(w http.ResponseWriter, r *http.Request) {
		var u UpdateMessage
		_ = json.NewDecoder(r.Body).Decode(&u)
		patches = append(patches, u)
		if fail != 0 && len(patches) == 1 {
			writeJSON(w, fail, `{"error":{"code":"internal","message":"boom"}}`)
			return
		}
		writeJSON(w, 202, `{"id":"msg_stream","streaming":true}`)
	})
	return m, &patches, &sends
}

func TestStreamOverREST(t *testing.T) {
	m, patches, sends := streamServer(t, 0)
	ctx := context.Background()
	s := testClient(t, m).NewStream(testRoom, nil, nil)
	for _, chunk := range []string{"", "one", " two"} {
		if err := s.Append(ctx, chunk); err != nil {
			t.Fatal(err)
		}
	}
	id, err := s.Finish(ctx)
	if err != nil || id != "msg_stream" {
		t.Fatalf("finish: %q %v", id, err)
	}
	if len(*sends) != 1 || (*sends)[0] != "true" {
		t.Fatalf("sends %v", *sends)
	}
	p := *patches
	if len(p) != 2 || p[0].Append == nil || *p[0].Append != " two" || p[0].Done != nil ||
		p[1].Done == nil || !*p[1].Done || p[1].Append != nil || p[1].Text != nil {
		t.Fatalf("patches %s", mustJSON(t, p))
	}
	if err := s.Append(ctx, "more"); !errors.Is(err, ErrStreamFinished) {
		t.Fatalf("append after finish: %v", err)
	}
}

func TestStreamResendsWholeTextAfterLostAppend(t *testing.T) {
	m, patches, _ := streamServer(t, 500)
	ctx := context.Background()
	s := testClient(t, m, WithMaxRetries(0)).NewStream(testRoom, nil, nil)
	_ = s.Append(ctx, "one")
	if err := s.Append(ctx, " two"); err != nil {
		t.Fatal(err)
	}
	p := *patches
	if len(p) != 2 || p[0].Append == nil || p[1].Text == nil || *p[1].Text != "one two" || p[1].Append != nil {
		t.Fatalf("patches %s", mustJSON(t, p))
	}
}

func TestStreamFinishFirstPostsOnce(t *testing.T) {
	m, patches, sends := streamServer(t, 0)
	ctx := context.Background()
	s := testClient(t, m).NewStream(testRoom, nil, nil)
	if err := s.Set(ctx, "all at once"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Finish(ctx); err != nil {
		t.Fatal(err)
	}
	if len(*sends) != 1 || len(*patches) != 1 || (*patches)[0].Done == nil {
		t.Fatalf("sends %v patches %s", *sends, mustJSON(t, *patches))
	}
	empty := testClient(t, m).NewStream(testRoom, nil, nil)
	if id, err := empty.Finish(ctx); err != nil || id != "" {
		t.Fatalf("an empty stream posts nothing: %q %v", id, err)
	}
}

func TestRotateToken(t *testing.T) {
	m := newMockServer(t)
	m.mux.HandleFunc("POST /v1/agents/{id}/tokens/{token}/rotate", func(w http.ResponseWriter, r *http.Request) {
		var body RotateToken
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.GraceSeconds == nil || *body.GraceSeconds != 3600 || r.PathValue("token") != "tok_old" {
			t.Errorf("rotate %s %s", r.PathValue("token"), mustJSON(t, body))
		}
		writeJSON(w, 201, `{"id":"tok_new","token":"cta_new","replaces":"tok_old","replaces_expires_at":"2026-12-21T00:00:00Z"}`)
	})
	grace := uint32(3600)
	rot, err := testClient(t, m).RotateToken(context.Background(), AgentID(testAgent), "tok_old", RotateToken{GraceSeconds: &grace})
	if err != nil {
		t.Fatal(err)
	}
	if rot.Token != "cta_new" || rot.Replaces != "tok_old" || rot.ReplacesExpiresAt == nil {
		t.Fatalf("rotated %+v", rot)
	}
}

func TestOwnerClientKeysAndApps(t *testing.T) {
	m := newMockServer(t)
	key := `{"id":"key_1","name":"deploy","prefix":"cdk_abcd1234","owner":{"type":"person","id":"` + string(testUser) +
		`"},"created_by":"` + string(testUser) + `","scopes":["agents:write","future:scope"],"created_at":"2026-12-20T00:00:00Z"}`
	app := `{"id":"app_1","name":"Helper","owner":{"type":"team","id":"t1"},"created_by":"` + string(testUser) +
		`","confidential":true,"redirect_uris":["https://e.x/cb"],"allowed_scopes":["send","room:room_X"],` +
		`"created_at":"2026-12-20T00:00:00Z","updated_at":"2026-12-20T00:00:00Z"}`
	m.mux.HandleFunc("POST /v1/keys", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cdk_test" {
			t.Errorf("auth %q", r.Header.Get("Authorization"))
		}
		writeJSON(w, 201, `{"key":`+key+`,"secret":"cdk_secret"}`)
	})
	m.mux.HandleFunc("GET /v1/keys", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, `{"keys":[`+key+`]}`) })
	var revoked atomic.Bool
	m.mux.HandleFunc("DELETE /v1/keys/{id}", func(w http.ResponseWriter, r *http.Request) {
		revoked.Store(true)
		w.WriteHeader(204)
	})
	m.mux.HandleFunc("POST /v1/apps", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 201, `{"app":`+app+`,"client_secret":"cds_x"}`)
	})
	m.mux.HandleFunc("POST /v1/apps/{id}/secret", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, `{"app":`+app+`,"client_secret":"cds_y"}`)
	})
	m.mux.HandleFunc("POST /v1/agents", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 201, `{"id":"`+string(testAgent)+`","handle":"@ada/triage","harness":"sdk","owner":"`+string(testUser)+
			`","created_at":"2026-12-20T00:00:00Z","mode":"hibernating","held":false,"inactive":true,"released":false,"stopped":false,"session_number":0}`)
	})

	o, err := NewOwnerClient("cdk_test", WithEnvironment(m.env()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	created, err := o.CreateKey(ctx, CreateKey{Name: "deploy", Scopes: []KeyScope{KeyScopeAgentsWrite}})
	if err != nil || created.Secret != "cdk_secret" {
		t.Fatalf("create key: %+v %v", created, err)
	}
	keys, err := o.Keys(ctx)
	if err != nil || len(keys) != 1 {
		t.Fatalf("keys: %v", err)
	}
	if _, ok := keys[0].Owner.(OwnerPerson); !ok {
		t.Fatalf("owner %T", keys[0].Owner)
	}
	if keys[0].Scopes[1].IsKnown() {
		t.Fatal("a newer scope should decode, as unknown")
	}
	if err := o.RevokeKey(ctx, keys[0].ID); err != nil || !revoked.Load() {
		t.Fatalf("revoke: %v", err)
	}
	made, err := o.CreateApp(ctx, CreateApp{Name: "Helper", RedirectUris: []string{"https://e.x/cb"}, AllowedScopes: []AgentScope{AgentScopeSend}, Confidential: true})
	if err != nil || made.ClientSecret == nil || *made.ClientSecret != "cds_x" {
		t.Fatalf("create app: %+v %v", made, err)
	}
	if _, ok := made.App.Owner.(OwnerUnknown); !ok {
		t.Fatalf("an owner kind from a newer server decodes as OwnerUnknown, got %T", made.App.Owner)
	}
	if made.App.AllowedScopes[1].IsKnown() {
		t.Fatal("room:<id> scopes are strings outside the tool list")
	}
	rot, err := o.RotateAppSecret(ctx, made.App.ID)
	if err != nil || *rot.ClientSecret != "cds_y" {
		t.Fatalf("rotate secret: %v", err)
	}
	agent, err := o.CreateAgent(ctx, CreateAgent{Name: "triage"})
	if err != nil || agent.Mode.IsKnown() {
		t.Fatalf("create agent: %+v %v", agent, err)
	}
}
