package cortadis

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func decodeEnvelope(t *testing.T, name string) Envelope {
	t.Helper()
	var e Envelope
	if err := json.Unmarshal(fixture(t, name), &e); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return e
}

func TestEnvelopeText(t *testing.T) {
	e := decodeEnvelope(t, "envelope_text.json")
	if e.Trust != TrustUntrusted || e.Room != "room_01JF8Z7K2C3D4E5F6G7H8J9K0M" || *e.Seq != 42 {
		t.Fatalf("shared fields: %+v", e)
	}
	body, ok := e.Body.(EnvelopeText)
	if !ok || body.Body.Text != "hello" {
		t.Fatalf("body: %#v", e.Body)
	}
}

func TestEnvelopeBlockAndState(t *testing.T) {
	e := decodeEnvelope(t, "envelope_block_code.json")
	block, ok := e.Body.(EnvelopeBlock)
	if !ok {
		t.Fatalf("body: %#v", e.Body)
	}
	code, ok := block.Body.(BlockCode)
	if !ok || code.Language != "go" || code.Source != "package main" {
		t.Fatalf("block: %#v", block.Body)
	}
	state, ok := e.State.(BlockState)
	if !ok || len(state.Votes["opt_a"]) != 1 {
		t.Fatalf("state: %#v", e.State)
	}
}

func TestUnknownBlockKeepsRawJSON(t *testing.T) {
	e := decodeEnvelope(t, "envelope_unknown_block.json")
	block := e.Body.(EnvelopeBlock)
	u, ok := block.Body.(BlockUnknown)
	if !ok || u.Tag != "hologram" {
		t.Fatalf("want BlockUnknown, got %#v", block.Body)
	}
	if !bytes.Contains(u.Raw, []byte(`"frames"`)) {
		t.Fatalf("raw lost: %s", u.Raw)
	}
}

func TestUnknownTypeAndEnum(t *testing.T) {
	e := decodeEnvelope(t, "envelope_unknown_type.json")
	u, ok := e.Body.(EnvelopeBodyUnknown)
	if !ok || u.Tag != "reaction" {
		t.Fatalf("want EnvelopeBodyUnknown, got %#v", e.Body)
	}
	if e.Trust.IsKnown() || e.Trust != "sideways" {
		t.Fatalf("unknown enum value should decode as is, not known: %q", e.Trust)
	}
	if !TrustConnected.IsKnown() {
		t.Fatal("TrustConnected should be known")
	}
}

// Every fixture survives a decode, encode, decode round trip unchanged.
func TestEnvelopeRoundTrip(t *testing.T) {
	for _, name := range []string{"envelope_text.json", "envelope_block_code.json", "envelope_unknown_block.json", "envelope_unknown_type.json"} {
		e := decodeEnvelope(t, name)
		out, err := json.Marshal(e)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var want, got map[string]any
		_ = json.Unmarshal(fixture(t, name), &want)
		_ = json.Unmarshal(out, &got)
		if !reflect.DeepEqual(want, got) {
			t.Errorf("%s round trip:\nwant %v\n got %v", name, want, got)
		}
	}
}

func TestServerFrames(t *testing.T) {
	want := []string{"ServerFrameInbox", "ServerFrameSubscribed", "ServerFrameEdited", "ServerFrameState",
		"ServerFrameTyping", "ServerFrameSent", "ServerFrameUnsubscribed", "ServerFrameError", "ServerFramePong",
		"ServerFrameUpdated", "ServerFrameRequest", "ServerFrameLetter", "ServerFrameUnknown"}
	sc := bufio.NewScanner(bytes.NewReader(fixture(t, "server_frames.jsonl")))
	i := 0
	for sc.Scan() {
		f, err := UnmarshalServerFrame(sc.Bytes())
		if err != nil {
			t.Fatalf("line %d: %v", i+1, err)
		}
		if got := reflect.TypeOf(f).Name(); got != want[i] {
			t.Errorf("line %d: got %s, want %s", i+1, got, want[i])
		}
		switch f := f.(type) {
		case ServerFrameState:
			if s, ok := f.State.(ApprovalState); !ok || s.State != ApprovalDecisionApproved {
				t.Errorf("state: %#v", f.State)
			}
		case ServerFrameEdited:
			if f.Message.Streaming == nil || !*f.Message.Streaming {
				t.Errorf("edited should be streaming")
			}
		case ServerFrameError:
			if f.Code != ErrorCodeForbidden || *f.ClientID != "echo-7f3a" {
				t.Errorf("error: %#v", f)
			}
		case ServerFrameUpdated:
			if f.Streaming || f.ClientID == nil || *f.ClientID != "echo-7f3b" {
				t.Errorf("updated: %#v", f)
			}
		case ServerFrameRequest:
			if f.Request.Trust != TrustUntrusted || f.Request.Status != RequestStatusOpen {
				t.Errorf("request: %#v", f.Request)
			}
		case ServerFrameLetter:
			if f.Trust != TrustUntrusted || f.Letter.Direction != StoredLetterDirectionIn {
				t.Errorf("letter: %#v", f)
			}
		case ServerFrameUnknown:
			if f.Tag != "presence" {
				t.Errorf("unknown tag %q", f.Tag)
			}
		}
		i++
	}
	if i != len(want) {
		t.Fatalf("read %d frames", i)
	}
}

func TestClientFramesEncode(t *testing.T) {
	cases := map[string]ClientFrame{
		`{"op":"ping"}`: ClientFramePing{},
		`{"after":41,"op":"subscribe","room":"room_1"}`: subscribeFrame("room_1", &roomCursor{last: 41, seen: true}),
		`{"op":"ack","room":"room_1","seq":42}`:         ClientFrameAck{Ack: Ack{Room: "room_1", Seq: 42}},
	}
	for want, f := range cases {
		got, err := json.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	cid := "c1"
	d := TextDraft("hi")
	d.ClientID = &cid
	send, err := sendFrame("room_1", d)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(send)
	want := `{"body":{"text":"hi"},"client_id":"c1","op":"send","room":"room_1","type":"text"}`
	if string(got) != want {
		t.Errorf("send frame:\n got %s\nwant %s", got, want)
	}
	back, err := UnmarshalClientFrame(got)
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := back.(ClientFrameSend); !ok || s.Body.(SendFrameText).Body.Text != "hi" {
		t.Fatalf("decoded send: %#v", back)
	}
}
