package main

import (
	"fmt"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

func TestMatrixReactionToTapback(t *testing.T) {
	t.Parallel()
	classic := func(typ imessage.TapbackType) SentTapback { return SentTapback{Type: typ} }
	custom := func(emoji string) SentTapback { return SentTapback{Type: imessage.TapbackCustomEmoji, Emoji: emoji} }
	cases := []struct {
		name, guid, service string
		keys                []string
		want                []SentTapback
	}{{
		// Exact classic glyphs stay classic; anything else keeps its exact
		// sequence, and invalid keys are dropped.
		name: "iMessage", guid: "iMessage;+;grp",
		keys: []string{"❤️", "💙", "👍🏽", "❤️‍🔥", "mxc://example.com/img", "-🔥"},
		want: []SentTapback{classic(imessage.TapbackLove), custom("💙"), custom("👍🏽"), custom("❤️‍🔥")},
	}, {
		name: "unresolved any chat", guid: "any;+;grp",
		keys: []string{"🤣"},
		want: []SentTapback{custom("🤣")},
	}, {
		// SMS and RCS only have classic tapbacks: fold what's close and drop
		// the rest.
		name: "SMS", guid: "SMS;+;grp",
		keys: []string{"💙", "👍🏽", "🔥"},
		want: []SentTapback{classic(imessage.TapbackLove), classic(imessage.TapbackLike)},
	}, {
		name: "any chat seen as SMS", guid: "any;+;grp", service: "SMS",
		keys: []string{"🤣", "🔥"},
		want: []SentTapback{classic(imessage.TapbackLaugh)},
	}, {
		name: "RCS", guid: "RCS;+;grp",
		keys: []string{"💙", "🔥"},
		want: []SentTapback{classic(imessage.TapbackLove)},
	}, {
		name: "any chat seen as RCS", guid: "any;+;grp", service: "RCS",
		keys: []string{"👍🏽", "🔥"},
		want: []SentTapback{classic(imessage.TapbackLike)},
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			br, im, _ := newTestBridge(t)
			im.setCaps(customEmoji)
			portal := seedPortal(t, br, tc.guid, room)
			seedMessage(br, portal, "msg-1", 0, "$msg-1")
			if tc.service != "" {
				portal.noteMessageService(tc.service)
			}
			for i, key := range tc.keys {
				portal.HandleMatrixReaction(matrixReaction(id.EventID(fmt.Sprintf("$r%d", i)), room, "$msg-1", key))
			}
			var got []SentTapback
			for _, s := range sentOf[SentTapback](im) {
				if s.Chat != tc.guid || s.Target != "msg-1" || s.Remove {
					t.Fatalf("unexpected tapback %+v", s)
				}
				got = append(got, SentTapback{Type: s.Type, Emoji: s.Emoji})
			}
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("sent %v, want %v", got, tc.want)
			}
		})
	}

	// A replaced reaction is stored as the latest one.
	br, im, _ := newTestBridge(t)
	im.setCaps(customEmoji)
	portal := seedPortal(t, br, "iMessage;+;grp", room)
	seedMessage(br, portal, "msg-1", 0, "$msg-1")
	portal.HandleMatrixReaction(matrixReaction("$r1", room, "$msg-1", "❤️"))
	portal.HandleMatrixReaction(matrixReaction("$r2", room, "$msg-1", "💙"))
	if stored := br.DB.Tapback.GetByGUID(portal.GUID, "msg-1", 0, ""); stored == nil || stored.Type != imessage.TapbackCustomEmoji || stored.Emoji != "💙" || stored.MXID != "$r2" {
		t.Fatalf("unexpected stored tapback %+v", stored)
	}
}

// A send that timed out may still be delivered; its late echo is matched by
// body once, but that must not make later echoes match by body too.
func TestTimedOutSendDedupIsOneShot(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t)
	loginDoublePuppet(t, br, hs, "dp-token")
	portal := seedPortal(t, br, "iMessage;-;+15559001111", room)
	timedOut := false
	im.respond = func(s Sent) (*imessage.SendResponse, error) {
		if _, ok := s.(SentText); ok && !timedOut {
			timedOut = true
			return nil, imessage.ErrSendTimeout
		}
		return nil, nil
	}
	fromMe := func(guid, body string) *imessage.Text {
		return &imessage.Text{
			MessageHeader:  imessage.MessageHeader{GUID: guid, ChatGUID: portal.GUID, IsFromMe: true, Time: time.Now()},
			MessageContent: imessage.MessageContent{Body: body},
		}
	}
	bridged := func() int { return len(hs.events(room, "m.room.message")) }

	portal.HandleMatrixMessage(matrixText("$timed-out", room, "late message"))
	portal.HandleiMessage(fromMe("late-echo", "late message"))
	if row := br.DB.Message.GetByGUID(portal.GUID, "late-echo", 0); row == nil || row.MXID != "$timed-out" || bridged() != 0 {
		t.Fatalf("expected the late echo mapped to the timed-out event, got %+v and %d bridged", row, bridged())
	}
	// The match is used up: the same text typed again is a new message.
	portal.HandleiMessage(fromMe("typed-again", "late message"))
	if bridged() != 1 {
		t.Fatalf("expected the retyped message bridged, got %d bridged", bridged())
	}

	portal.HandleMatrixMessage(matrixText("$ok", room, "OK"))
	okRow := br.DB.Message.GetByMXID("$ok")
	if okRow == nil {
		t.Fatal("expected the successful send to be stored")
	}
	portal.HandleiMessage(fromMe(okRow.GUID, "OK"))
	if bridged() != 1 {
		t.Fatal("expected the echo of our send to be ignored by GUID")
	}
	// The same text typed in Messages is a new message.
	portal.HandleiMessage(fromMe("typed-in-messages", "OK"))
	if row := br.DB.Message.GetByGUID(portal.GUID, "typed-in-messages", 0); bridged() != 2 || row == nil || row.MXID == "$ok" {
		t.Fatalf("expected the independent message bridged, got %d bridged and %+v", bridged(), row)
	}
}

// The late echo of timed-out media is matched by what was sent, which isn't
// always the Matrix file name: directories are dropped, a missing extension is
// added, and a file over the media viewer limit becomes a text link.
func TestTimedOutMediaEchoIsMatched(t *testing.T) {
	t.Parallel()
	const large = 1000
	br, im, hs := newTestBridge(t, func(cfg *config.Config) {
		cfg.Bridge.MediaViewer.URL = "https://viewer.example.com"
		cfg.Bridge.MediaViewer.Template = "Full size: %s"
		cfg.Bridge.MediaViewer.IMMinSize = large
	})
	loginDoublePuppet(t, br, hs, "dp-token")
	portal := seedPortal(t, br, "iMessage;-;+15559001111", room)
	im.respond = func(Sent) (*imessage.SendResponse, error) { return nil, imessage.ErrSendTimeout }

	for i, tc := range []struct {
		name, body, fileName string
		size                 int
		wantFile             string // empty if a link is sent instead
	}{
		{"plain name", "cat.png", "", 1, "cat.png"},
		{"directory dropped", "AC/DC.png", "", 1, "DC.png"},
		{"extension added", "photo", "", 1, "photo.png"},
		{"caption", "look at this", "a/pic", 1, "pic.png"},
		{"media viewer link", "look at this", "huge.png", large, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evt := matrixText(id.EventID(fmt.Sprintf("$media-%d", i)), room, tc.body)
			msg := evt.Content.AsMessage()
			msg.MsgType, msg.FileName = event.MsgImage, tc.fileName
			msg.URL = hs.putMedia(minimalPNG).CUString()
			msg.Info = &event.FileInfo{Size: tc.size}
			portal.HandleMatrixMessage(evt)

			echo := &imessage.Text{MessageHeader: imessage.MessageHeader{
				GUID: fmt.Sprintf("late-echo-%d", i), ChatGUID: portal.GUID, IsFromMe: true, Time: time.Now(),
			}}
			if tc.wantFile != "" {
				sent := sentOf[SentFile](im)
				if len(sent) == 0 || sent[len(sent)-1].FileName != tc.wantFile {
					t.Fatalf("sent files %+v, want the last to be %q", sent, tc.wantFile)
				}
				echo.Attachments = []imessage.Attachment{&imessage.LocalFile{
					FileName: tc.wantFile, MimeType: "image/png", Path: writeTemp(t, tc.wantFile, minimalPNG),
				}}
			} else {
				sent := sentOf[SentText](im)
				if len(sent) != 1 {
					t.Fatalf("expected one link sent as text, got %+v", sent)
				}
				echo.Body = sent[0].Text
			}
			portal.HandleiMessage(echo)
			if row := br.DB.Message.GetByGUID(portal.GUID, echo.GUID, 0); row == nil || row.MXID != evt.ID {
				t.Errorf("expected the echo mapped to %s, got %+v", evt.ID, row)
			}
			if got := len(hs.events(room, "m.room.message")); got != 0 {
				t.Errorf("expected no duplicate message, got %d", got)
			}
		})
	}
}

// Message status events: a send reports success with an empty delivered list,
// and BlueBubbles' later "delivered" adds the recipient. Only private-API
// iMessage and RCS DMs carry the list. Encrypted rooms get statuses from the
// bridge bot; unencrypted ones from the room's ghost, since the bot isn't in
// them.
func TestDeliveryStatus(t *testing.T) {
	t.Parallel()
	const handle = "+15554440000"
	cases := []struct {
		name       string
		service    string
		privateAPI bool
		encrypted  bool
		listed     bool
	}{
		{"iMessage", "iMessage", true, false, true},
		{"iMessage encrypted", "iMessage", true, true, true},
		{"RCS", "RCS", true, false, true},
		{"SMS", "SMS", true, false, false},
		{"no private API", "iMessage", false, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			br, im, hs := newTestBridge(t, withStatusEvents)
			im.setCaps(imessage.Capabilities{Known: true, PrivateAPI: tc.privateAPI})
			portal := seedPortal(t, br, tc.service+";-;"+handle, room)
			portal.Encrypted = tc.encrypted
			ghost := br.GetPuppetByLocalID(handle).MXID
			wantSender := ghost
			if tc.encrypted {
				wantSender = hsBot
			}

			portal.HandleMatrixMessage(matrixText("$out-1", room, "hi"))
			sent := sentOf[SentText](im)
			if len(sent) != 1 {
				t.Fatalf("expected one send, got %+v", sent)
			}
			guid := br.DB.Message.GetByMXID("$out-1").GUID
			br.IMHandler.routeToPortal(portal.GUID, &imessage.SendMessageStatus{GUID: guid, ChatGUID: portal.GUID, Status: "delivered"})
			flushPortalLoop(t, portal)
			var statuses []*hsEvent
			waitUntil(t, func() bool {
				statuses = hs.events(room, "com.beeper.message_send_status")
				return len(statuses) == 2
			}, "the sent and delivered statuses")

			for i, want := range [][]any{{}, {string(ghost)}} {
				content := statuses[i].JSON()
				if statuses[i].Sender != wantSender || content["status"] != "SUCCESS" {
					t.Fatalf("status %d: sent by %s with %v, want %s", i, statuses[i].Sender, content, wantSender)
				}
				if rel, _ := content["m.relates_to"].(map[string]any); rel["event_id"] != "$out-1" {
					t.Fatalf("status %d relates to %v", i, rel)
				}
				got, listed := content["delivered_to_users"]
				if listed != tc.listed || (listed && fmt.Sprint(got) != fmt.Sprint(want)) {
					t.Fatalf("status %d: delivered_to_users = %v (present %v), want %v (present %v)", i, got, listed, want, tc.listed)
				}
			}
		})
	}
}
