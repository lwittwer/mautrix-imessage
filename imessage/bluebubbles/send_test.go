package bluebubbles

import (
	"bytes"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"go.mau.fi/mautrix-imessage/imessage"
)

func TestSendFile(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.on("POST /api/v1/message/attachment", reply(Message{GUID: "att-msg-1", DateCreated: 1700000000000}))
	bb, _ := f.connector()

	f.on("POST /api/v1/message/text", reply(Message{GUID: "caption-msg-1", DateCreated: 1700000000000}))
	cases := []struct {
		privateAPI bool
		caption    string
	}{{false, ""}, {true, "look at this"}, {false, "plain caption"}}
	for _, tc := range cases {
		bb.usingPrivateAPI.Store(tc.privateAPI)
		resp, err := bb.SendFile(dm, tc.caption, "vacation.png", []byte("png-bytes"), "", 0, "image/png", false)
		if err != nil || resp.ChatGUID != dm || resp.Service != "iMessage" {
			t.Fatalf("%+v: %+v, %v", tc, resp, err)
		}
	}
	sent := f.log("POST", "/api/v1/message/attachment")
	if len(sent) != len(cases) {
		t.Fatalf("expected %d uploads, got %d", len(cases), len(sent))
	}
	for i, req := range sent {
		if files := req.Form.File["attachment"]; len(files) != 1 || files[0].Filename != "vacation.png" {
			t.Errorf("upload %d: expected the real filename, got %+v", i, files)
		} else if got := readFormFile(t, files[0]); got != "png-bytes" {
			t.Errorf("upload %d: got content %q", i, got)
		}
	}
	// The caption goes in the subject, which needs the Private API.
	if subject := sent[1].Form.Value["subject"]; len(subject) != 1 || subject[0] != "look at this" {
		t.Errorf("expected the caption as subject, got %q", subject)
	}
	// AppleScript can't send a subject, so the caption follows as a separate
	// message (302589d, PR #1 review).
	if subject, ok := sent[2].Form.Value["subject"]; ok {
		t.Errorf("unexpected subject %q without the Private API", subject)
	}
	texts := f.log("POST", "/api/v1/message/text")
	if len(texts) != 1 {
		t.Fatalf("expected only the AppleScript caption as a text message, got %d", len(texts))
	}
	var caption SendTextRequest
	texts[0].decode(t, &caption)
	if caption.Message != "plain caption" || caption.ChatGUID != dm || caption.Method != "apple-script" {
		t.Errorf("unexpected caption message %+v", caption)
	}
}

func TestCreateGroup(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	handles := map[string]string{
		"+15551110002": "iMessage",
		"+15551110003": "RCS",
		"+15551110004": "RCS",
		"+15551110006": "SMS",
		"+15551111111": "SMS",
		"+15553333333": "SMS",
	}
	for addr, service := range handles {
		f.on("GET /api/v1/handle/"+addr, reply(Handle{Address: addr, Service: service}))
	}
	f.on("GET /api/v1/chat/any;-;+15551110003", reply(&Chat{GUID: "any;-;+15551110003"}))
	f.on("GET /api/v1/chat/any;-;+15551111111", reply(&Chat{GUID: "any;-;+15551111111"}))
	f.on("POST /api/v1/chat/new", func(req *bbRequest) (int, any) {
		var create CreateChatRequest
		req.decode(t, &create)
		// Upstream requires an initial message with the Private API.
		if create.Method == "private-api" && strings.TrimSpace(create.Message) == "" {
			return http.StatusBadRequest, "A message is required when using the Private API"
		}
		return http.StatusOK, Chat{GUID: create.Service + ";+;chat999", GroupID: "grp-999"}
	})
	bb, _ := f.connector()

	pair := []string{"iMessage;-;+15551111111", "iMessage;-;+15552222222"}
	if _, err := bb.CreateGroup(pair, "Hi all"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported without the Private API, got %v", err)
	}
	bb.usingPrivateAPI.Store(true)
	if _, err := bb.CreateGroup(pair, "   "); err == nil || f.count("POST", "/api/v1/chat/new") != 0 {
		t.Fatalf("expected a blank message rejected before sending, got %v", err)
	}
	grp, err := bb.CreateGroup([]string{"iMessage;-;+15551111111", "iMessage;-;alice@example.com"}, "Hello group!")
	if err != nil || grp.GUID != "iMessage;+;chat999" || grp.ThreadID != "grp-999" {
		t.Fatalf("CreateGroup: %+v, %v", grp, err)
	}
	var create CreateChatRequest
	f.log("POST", "/api/v1/chat/new")[0].decode(t, &create)
	if strings.Join(create.Addresses, ",") != "+15551111111,alice@example.com" || create.Service != "iMessage" || create.Message != "Hello group!" {
		t.Fatalf("unexpected request %+v", create)
	}

	// Resolving a handle that has a Sequoia any;-; chat remembers its
	// service, so a group with it is still created as SMS.
	for addr, want := range map[string]string{"+15551110003": "any;-;+15551110003", "+15551111111": "any;-;+15551111111"} {
		if got, err := bb.ResolveIdentifier(addr); err != nil || got != want {
			t.Fatalf("ResolveIdentifier(%s) = %q, %v", addr, got, err)
		}
	}
	cases := []struct {
		name         string
		participants []string
		want         string
	}{
		{"explicit RCS", []string{"RCS;-;+15551110001", "iMessage;-;+15551110002"}, "SMS"},
		{"resolved any;-; RCS", []string{"any;-;+15551110003", "iMessage;-;+15551110002"}, "SMS"},
		{"probed any;-; RCS", []string{"any;-;+15551110004", "iMessage;-;+15551110002"}, "SMS"},
		{"iMessage only", []string{"iMessage;-;+15551110002", "iMessage;-;alice@example.com"}, "iMessage"},
		// Once SMS is chosen, later any;-; handles aren't probed (this one isn't routed).
		{"explicit SMS", []string{"SMS;-;+15551110005", "any;-;+15551110007"}, "SMS"},
		{"probed any;-; SMS", []string{"any;-;+15551110006", "iMessage;-;+15551110002"}, "SMS"},
		{"resolved any;-; SMS", []string{"any;-;+15551111111", "iMessage;-;+15551110002"}, "SMS"},
		{"probed any;-; SMS with iMessage", []string{"any;-;+15553333333", "iMessage;-;+15551110002"}, "SMS"},
	}
	for _, tc := range cases {
		before := f.count("POST", "/api/v1/chat/new")
		if _, err := bb.CreateGroup(tc.participants, "Hello "+tc.name); err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		sent := f.log("POST", "/api/v1/chat/new")
		var req CreateChatRequest
		sent[before].decode(t, &req)
		if req.Service != tc.want {
			t.Errorf("%s: service %q, want %q", tc.name, req.Service, tc.want)
		}
	}
	if n := f.count("GET", "/api/v1/handle/+15551110007"); n != 0 {
		t.Errorf("expected no probe after SMS was chosen, got %d", n)
	}
}

// Upstream BlueBubbles accepts only the six classic reactions, so custom
// emoji tapbacks need an explicit opt-in as well as the Private API.
func TestTapbacks(t *testing.T) {
	t.Parallel()
	classic := map[string]bool{}
	for _, r := range []string{"love", "like", "dislike", "laugh", "emphasize", "question"} {
		classic[r], classic["-"+r] = true, true
	}
	f := newFakeBB(t)
	var allowCustom atomic.Bool
	f.on("POST /api/v1/message/react", func(req *bbRequest) (int, any) {
		var react SendReactionRequest
		req.decode(t, &react)
		if !allowCustom.Load() && !classic[react.Reaction] {
			return http.StatusBadRequest, "Reaction must be one of the 6 valid tapbacks"
		}
		return http.StatusOK, Message{GUID: "react-guid", DateCreated: 1700000000000, Handle: Handle{Service: "iMessage"}}
	})
	bb, fb := f.connector()
	reactions := func() (out []string) {
		for _, req := range f.log("POST", "/api/v1/message/react") {
			var react SendReactionRequest
			req.decode(t, &react)
			out = append(out, react.Reaction)
		}
		return out
	}

	bb.refreshPrivateAPI()
	if bb.Capabilities().CustomEmojiTapbacks {
		t.Fatal("expected custom emoji tapbacks off by default")
	}
	if _, err := bb.SendCustomEmojiTapback(dm, "msg-1", 0, "🔥", false); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported by default, got %v", err)
	}
	for _, remove := range []bool{false, true} {
		if _, err := bb.SendTapback(dm, "msg-1", 0, imessage.TapbackLove, remove); err != nil {
			t.Fatal(err)
		}
	}

	fb.cfg.BlueBubblesCustomEmojiReactions = true
	bb.usingPrivateAPI.Store(false)
	if bb.Capabilities().CustomEmojiTapbacks {
		t.Fatal("expected custom emoji tapbacks to need the Private API")
	}
	bb.refreshPrivateAPI()
	if !bb.Capabilities().CustomEmojiTapbacks {
		t.Fatal("expected custom emoji tapbacks once opted in with the Private API")
	}
	allowCustom.Store(true)
	// Invalid emojis fail before any request.
	for _, bad := range []string{"", "love", "hello", "-🔥", "🔥 ", " 🔥", "🔥\n", "mxc://example.com/a", strings.Repeat("🔥", 65), string([]byte{0xff})} {
		if _, err := bb.SendCustomEmojiTapback(dm, "msg-1", 0, bad, false); err == nil {
			t.Errorf("expected %q rejected", bad)
		}
	}
	for _, remove := range []bool{false, true} {
		if _, err := bb.SendCustomEmojiTapback(dm, "msg-1", 2, "👩🏽‍💻", remove); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := strings.Join(reactions(), " "), "love -love 👩🏽‍💻 -👩🏽‍💻"; got != want {
		t.Fatalf("sent reactions %q, want %q", got, want)
	}
	var last SendReactionRequest
	sent := f.log("POST", "/api/v1/message/react")
	sent[len(sent)-1].decode(t, &last)
	if last.PartIndex != 2 {
		t.Fatalf("expected part 2, got %d", last.PartIndex)
	}
}

func readFormFile(t *testing.T, header *multipart.FileHeader) string {
	t.Helper()
	file, err := header.Open()
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(file)
	if err = errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// A name with no file part is replaced with a default.
func TestSendFileDefaultName(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.on("POST /api/v1/message/attachment", reply(Message{GUID: "att-msg-1", DateCreated: 1700000000000}))
	bb, _ := f.connector()
	names := []string{"", ".", "..", "/"}
	for _, name := range names {
		if _, err := bb.SendFile(dm, "", name, []byte("data"), "", 0, "text/plain", false); err != nil {
			t.Fatalf("%q: %v", name, err)
		}
	}
	sent := f.log("POST", "/api/v1/message/attachment")
	if len(sent) != len(names) {
		t.Fatalf("expected %d uploads, got %d", len(names), len(sent))
	}
	for i, req := range sent {
		if files := req.Form.File["attachment"]; len(files) != 1 || files[0].Filename != "attachment" {
			t.Errorf("%q: got files %+v", names[i], files)
		}
		if got := req.Form.Value["name"]; len(got) != 1 || got[0] != "attachment" {
			t.Errorf("%q: got name %q", names[i], got)
		}
	}
}

// The upload buffer is sized once, so it never doubles to fit the last bytes,
// wherever the total length falls within an allocation size class.
func TestFormEncodeDoesNotRegrow(t *testing.T) {
	t.Parallel()
	const base, slack = 64 << 10, 16 << 10
	fields := map[string]string{"chatGuid": dm, "subject": strings.Repeat("caption ", 100)}
	for extra := 0; extra < 8<<10; extra += 32 {
		file := bytes.Repeat([]byte("x"), base+extra)
		buf, _, err := form{fields: fields, fileKey: "attachment", fileName: strings.Repeat("\r", 1000), file: file}.encode()
		if err != nil {
			t.Fatal(err)
		}
		if buf.Cap() > len(file)+slack {
			t.Fatalf("a %d-byte file took a %d-byte buffer", len(file), buf.Cap())
		}
	}
}
