package bluebubbles

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

const rcsDM = "RCS;-;+15551234567"

// rcsPhoto is a message in the shape BlueBubbles 1.9.12 sends for an RCS
// photo with two attachment rows, of which attributedBody shows at_0. shownState
// and otherState are the transfer states of at_0 and at_1.
func rcsPhoto(t *testing.T, shownState, otherState int) Message {
	t.Helper()
	return decodeMessage(t, fmt.Sprintf(`{
		"guid": "M", "text": "", "dateCreated": %d,
		"chats": [{"guid": %q}], "handle": {"address": "+15551234567", "service": "RCS"},
		"attributedBody": [{"string": "\ufffc", "runs": [{"range": [0, 1], "attributes": {
			"__kIMFileTransferGUIDAttributeName": "at_0_M", "__kIMMessagePartAttributeName": 0}}]}],
		"attachments": [
			{"guid": "at_0_M", "uti": "public.heic", "mimeType": "image/heic", "transferName": "photo.heic", "totalBytes": 10, "transferState": %d, "hideAttachment": false},
			{"guid": "at_1_M", "uti": "public.heic", "mimeType": "image/heic", "transferName": "photo.heic", "totalBytes": 10, "transferState": %d, "hideAttachment": false}
		]}`, time.Now().Add(-48*time.Hour).UnixMilli(), rcsDM, shownState, otherState))
}

// keptRows returns the GUIDs collapseRCSDuplicate keeps, with "" for the
// dropped slot.
func keptRows(raw Message) []string {
	var guids []string
	for _, att := range collapseRCSDuplicate(raw) {
		if att.duplicate {
			att.GUID = ""
		}
		guids = append(guids, att.GUID)
	}
	return guids
}

func swapRows(m *Message)  { slices.Reverse(m.Attachments) }
func resizeRow(m *Message) { m.Attachments[1].TotalBytes = 99 }

func TestCollapseRCSDuplicate(t *testing.T) {
	both := []string{"at_0_M", "at_1_M"}
	for _, tc := range []struct {
		name         string
		shown, other int
		edit         func(*Message)
		want         []string
	}{
		{"both on the Mac", 5, 5, nil, []string{"at_0_M", ""}},
		{"neither on the Mac", 0, 0, nil, []string{"at_0_M", ""}},
		{"only shown on the Mac", 5, 0, nil, []string{"at_0_M", ""}},
		{"only other on the Mac", 0, 5, nil, []string{"at_1_M", ""}},
		{"shown row listed last", 5, 5, swapRows, []string{"", "at_0_M"}},
		{"shown row listed last, only other on the Mac", 0, 5, swapRows, []string{"", "at_1_M"}},

		// The shown row is a downscaled copy of the other.
		{"sizes differ, only shown on the Mac", 5, 0, resizeRow, []string{"at_0_M", ""}},
		{"sizes differ, only other on the Mac", 0, 5, resizeRow, []string{"at_1_M", ""}},
		{"other larger, both on the Mac", 5, 5, resizeRow, []string{"at_1_M", ""}},
		{"other larger and listed first, both on the Mac", 5, 5, func(m *Message) { resizeRow(m); swapRows(m) }, []string{"", "at_1_M"}},
		{"shown larger, both on the Mac", 5, 5, func(m *Message) { m.Attachments[0].TotalBytes = 99 }, []string{"at_0_M", ""}},
		{"sizes differ, neither on the Mac", 0, 0, resizeRow, both},

		{"from me without a handle", 5, 5, func(m *Message) { m.IsFromMe, m.Handle = true, Handle{} }, []string{"at_0_M", ""}},
		{"iMessage", 5, 5, func(m *Message) { m.Handle.Service = "iMessage" }, both},
		{"SMS", 5, 5, func(m *Message) { m.Handle.Service = "SMS" }, both},
		{"iMessage from me", 5, 5, func(m *Message) { m.Handle, m.Chats[0].GUID = Handle{}, dm }, both},
		{"different names", 5, 5, func(m *Message) { m.Attachments[1].TransferName = "other.heic" }, both},
		{"no names", 5, 5, func(m *Message) { m.Attachments[0].TransferName, m.Attachments[1].TransferName = "", "" }, both},
		{"different types", 5, 5, func(m *Message) { m.Attachments[1].MimeType = "image/jpeg" }, both},
		{"hidden row", 5, 5, func(m *Message) { m.Attachments[1].HideAttachment = true }, both},
		{"both shown", 5, 0, func(m *Message) {
			m.AttributedBody[0].Runs = append(m.AttributedBody[0].Runs,
				AttributedRun{Range: []int{1, 1}, Attributes: map[string]any{fileTransferAttribute: "at_1_M"}})
		}, both},
		{"none shown", 5, 0, func(m *Message) { m.AttributedBody = nil }, both},
		{"unknown row shown", 5, 0, func(m *Message) {
			m.AttributedBody[0].Runs[0].Attributes[fileTransferAttribute] = "at_9_M"
		}, both},
		{"three rows", 5, 5, func(m *Message) {
			third := m.Attachments[1]
			third.GUID = "at_2_M"
			m.Attachments = append(m.Attachments, third)
		}, []string{"at_0_M", "at_1_M", "at_2_M"}},
		{"one row", 5, 5, func(m *Message) { m.Attachments = m.Attachments[:1] }, []string{"at_0_M"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := rcsPhoto(t, tc.shown, tc.other)
			if tc.edit != nil {
				tc.edit(&raw)
			}
			before := slices.Clone(raw.Attachments)
			if got := keptRows(raw); !slices.Equal(got, tc.want) {
				t.Errorf("kept %q, want %q", got, tc.want)
			}
			if !slices.Equal(raw.Attachments, before) {
				t.Error("the caller's attachments were changed")
			}
		})
	}
}

// rcsFake serves the files of rcsPhoto whose state is 5; others fail.
func rcsFake(t *testing.T, raw Message) (*fakeBB, *blueBubbles, *fakeBridge) {
	t.Helper()
	f := newFakeBB(t)
	for _, att := range raw.Attachments {
		if att.TransferState == transferStateFinished {
			f.addAttachment(att, []byte(att.GUID))
		}
	}
	bb, br := f.connector()
	return f, bb, br
}

// History bridges one photo, or one failure notice, and only asks BlueBubbles
// for the kept row.
func TestHistoryBridgesRCSPhotoOnce(t *testing.T) {
	for _, tc := range []struct {
		name         string
		shown, other int
		want         string // "" for a failed download
		notRequested string
	}{
		{"both on the Mac", 5, 5, "at_0_M", "at_1_M"},
		{"neither on the Mac", 0, 0, "", "at_1_M"},
		{"only shown on the Mac", 5, 0, "at_0_M", "at_1_M"},
		{"only other on the Mac", 0, 5, "at_1_M", "at_0_M"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := rcsPhoto(t, tc.shown, tc.other)
			f, bb, _ := rcsFake(t, raw)
			f.onChatMessages(rcsDM, reply([]Message{raw}))
			history, err := bb.GetMessagesWithLimit(rcsDM, 50)
			if err != nil || len(history) != 1 {
				t.Fatalf("got %d messages, %v", len(history), err)
			}
			text := history[0].(*imessage.Text)
			t.Cleanup(func() { imessage.RemoveTempFiles(text) })
			if len(text.Attachments) != 1 {
				t.Fatalf("got %d attachments, want 1", len(text.Attachments))
			}
			if tc.want == "" {
				if _, ok := text.Attachments[0].(*imessage.FailedDownload); !ok {
					t.Errorf("got %T, want a failed download", text.Attachments[0])
				}
			} else if data, err := os.ReadFile(localPath(t, text.Attachments[0])); err != nil || string(data) != tc.want {
				t.Errorf("bridged %q (%v), want %q", data, err, tc.want)
			}
			if n := f.count("", "/api/v1/attachment/"+tc.notRequested); n != 0 {
				t.Errorf("%d requests for the dropped row", n)
			}
		})
	}
}

// If the preferred copy can't be downloaded although both files are on the Mac,
// the other is bridged in its place, without waiting for iCloud. If neither can
// be, there is one failure notice.
func TestRCSPhotoFallsBackToOtherCopy(t *testing.T) {
	const shown, other = "/api/v1/attachment/at_0_M", "/api/v1/attachment/at_1_M"
	notFound := fail(http.StatusNotFound, "missing")
	for _, tc := range []struct {
		name      string
		edit      func(*Message)
		broken    []string
		want      string // "" for a failed download
		preferred string
		alternate string
	}{
		{"shown copy fails", nil, []string{shown + "/download"}, "at_1_M", shown, other},
		{"shown copy's info fails", nil, []string{shown}, "at_1_M", shown, other},
		{"shown row listed last", swapRows, []string{shown + "/download"}, "at_1_M", shown, other},
		{"larger copy fails", resizeRow, []string{other + "/download"}, "at_0_M", other, shown},
		{"both fail", nil, []string{shown + "/download", other + "/download"}, "", shown, other},
	} {
		// Recent messages wait for iCloud, but only for the preferred copy.
		for _, age := range []time.Duration{time.Hour, 48 * time.Hour} {
			t.Run(fmt.Sprintf("%s/%s", tc.name, age), func(t *testing.T) {
				raw := rcsPhoto(t, 5, 5)
				raw.DateCreated = time.Now().Add(-age).UnixMilli()
				if tc.edit != nil {
					tc.edit(&raw)
				}
				f, bb, _ := rcsFake(t, raw)
				for _, path := range tc.broken {
					f.on("GET "+path, notFound)
				}
				f.onChatMessages(rcsDM, reply([]Message{raw}))
				history, err := bb.GetMessagesWithLimit(rcsDM, 50)
				if err != nil || len(history) != 1 {
					t.Fatalf("got %d messages, %v", len(history), err)
				}
				text := history[0].(*imessage.Text)
				t.Cleanup(func() { imessage.RemoveTempFiles(text) })
				if len(text.Attachments) != 1 {
					t.Fatalf("got %d attachments, want 1", len(text.Attachments))
				}
				if tc.want == "" {
					if _, ok := text.Attachments[0].(*imessage.FailedDownload); !ok {
						t.Errorf("got %T, want a failed download", text.Attachments[0])
					}
				} else if data, err := os.ReadFile(localPath(t, text.Attachments[0])); err != nil || string(data) != tc.want {
					t.Errorf("bridged %q (%v), want %q", data, err, tc.want)
				}
				wantForce := ""
				if age > 24*time.Hour {
					wantForce = "false"
				}
				for _, req := range f.log(http.MethodGet, tc.preferred+"/download") {
					if got := req.Query.Get("force"); got != wantForce {
						t.Errorf("preferred copy requested with force=%q, want %q", got, wantForce)
					}
				}
				reqs := f.log(http.MethodGet, tc.alternate+"/download")
				if len(reqs) != 1 || reqs[0].Query.Get("force") != "false" {
					t.Errorf("want one download of the other copy with force=false, got %+v", reqs)
				}
			})
		}
	}
}

// Two photos that are both shown stay two attachments.
func TestDistinctRCSPhotosAreKept(t *testing.T) {
	raw := rcsPhoto(t, 5, 5)
	raw.AttributedBody[0].Runs = append(raw.AttributedBody[0].Runs,
		AttributedRun{Range: []int{1, 1}, Attributes: map[string]any{fileTransferAttribute: "at_1_M"}})
	_, bb, _ := rcsFake(t, raw)
	text := convert[*imessage.Text](t, bb, raw)
	defer imessage.RemoveTempFiles(text)
	if len(text.Attachments) != 2 {
		t.Fatalf("got %d attachments, want 2", len(text.Attachments))
	}
}

// An edit sees the same single attachment as the first delivery, so
// caption_in_message re-sends it with the caption, and it isn't an unsend.
func TestEditOfRCSDuplicate(t *testing.T) {
	for _, captionInMessage := range []bool{false, true} {
		t.Run(fmt.Sprintf("caption_in_message=%v", captionInMessage), func(t *testing.T) {
			raw := rcsPhoto(t, 0, 5)
			raw.Text, raw.DateEdited = "caption", time.Now().UnixMilli()
			f, bb, br := rcsFake(t, raw)
			br.captionInMessage = captionInMessage
			msg, err := bb.convertMessage(raw, asEdit)
			if err != nil {
				t.Fatal(err)
			}
			defer imessage.RemoveTempFiles(msg)
			edit, ok := msg.(*imessage.Edit)
			if !ok || len(edit.Attachments) != 1 || edit.Body != "caption" {
				t.Fatalf("got %T %+v, want an edit with one attachment", msg, msg)
			}
			_, downloaded := edit.Attachments[0].(*imessage.LocalFile)
			if downloaded != captionInMessage {
				t.Errorf("downloaded = %v, want %v", downloaded, captionInMessage)
			}
			if n := f.count("", "/api/v1/attachment/at_0_M"); n != 0 {
				t.Errorf("%d requests for the dropped row", n)
			}
		})
	}

	raw := rcsPhoto(t, 5, 5)
	raw.DateEdited = time.Now().UnixMilli()
	collapsed := raw
	collapsed.Attachments = collapseRCSDuplicate(raw)
	if n := countEffectiveAttachments(collapsed.Attachments); n != 1 {
		t.Errorf("counted %d attachments, want 1", n)
	}
	if isUnsend(raw) || isUnsend(collapsed) {
		t.Error("an edited photo without text was taken for an unsend")
	}
}

// The dropped slot is never taken for a rich link's preview image.
func TestRichLinkWithRCSDuplicate(t *testing.T) {
	raw := rcsPhoto(t, 5, 5)
	raw.BalloonBundleID = urlBalloonBundleID
	if err := json.Unmarshal([]byte(`{"URL": "https://example.com", "image": {"richLinkImageAttachmentSubstituteIndex": 1}}`), &raw.PayloadData); err != nil {
		t.Fatal(err)
	}
	_, bb, _ := rcsFake(t, raw)
	text := convert[*imessage.Text](t, bb, raw)
	defer imessage.RemoveTempFiles(text)
	if text.RichLink == nil || len(text.Attachments) != 1 {
		t.Fatalf("got rich link %v and %d attachments, want a link and 1", text.RichLink, len(text.Attachments))
	}
	if data, err := os.ReadFile(localPath(t, text.Attachments[0])); err != nil || string(data) != "at_0_M" {
		t.Errorf("bridged %q (%v), want at_0_M", data, err)
	}
}
