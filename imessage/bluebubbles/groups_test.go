package bluebubbles

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.mau.fi/mautrix-imessage/imessage"
)

const group = "iMessage;+;chat123"

func TestGroupAdmin(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.on("PUT /api/v1/chat/"+group, reply(nil))
	f.on("POST /api/v1/chat/"+group+"/*", reply(nil))
	f.on("DELETE /api/v1/chat/"+group+"/icon", reply(nil))
	bb, _ := f.connector()

	bb.usingPrivateAPI.Store(false)
	if err := bb.SetGroupName(group, "New Name"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported without the Private API, got %v", err)
	}
	bb.usingPrivateAPI.Store(true)
	for _, chat := range []string{dm, "SMS;+;chat123"} {
		if err := bb.SetGroupName(chat, "Nope"); err == nil {
			t.Errorf("expected renaming %s to fail", chat)
		}
	}

	steps := []error{
		bb.AddGroupParticipant(group, "(555) 222-3333"),
		bb.RemoveGroupParticipant(group, "iMessage;-;alice@example.com"),
		bb.SetGroupAvatar(group, "group.png", []byte("png-data")),
		bb.RemoveGroupAvatar(group),
		bb.LeaveGroup(group),
	}
	if err := errors.Join(steps...); err != nil {
		t.Fatal(err)
	}
	var added, removed ChatParticipantRequest
	f.log("POST", "/api/v1/chat/"+group+"/participant/add")[0].decode(t, &added)
	f.log("POST", "/api/v1/chat/"+group+"/participant/remove")[0].decode(t, &removed)
	if added.Address != "+5552223333" || removed.Address != "alice@example.com" {
		t.Fatalf("participants: added %+v, removed %+v", added, removed)
	}
	icon := f.log("POST", "/api/v1/chat/"+group+"/icon")
	if len(icon) != 1 || icon[0].Form.File["icon"][0].Filename != "group.png" {
		t.Fatalf("unexpected icon upload %+v", icon)
	}
	if f.count("DELETE", "/api/v1/chat/"+group+"/icon") != 1 || f.count("POST", "/api/v1/chat/"+group+"/leave") != 1 {
		t.Fatal("expected the icon removed and the group left")
	}
}

// The echo of a rename made from Matrix is dropped; other renames go through.
func TestRenameEchoSuppression(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.on("PUT /api/v1/chat/"+group, reply(nil))
	bb, _ := f.connector()
	bb.usingPrivateAPI.Store(true)
	if err := bb.SetGroupName(group, "Weekend Trip"); err != nil {
		t.Fatal(err)
	}
	var rename UpdateChatRequest
	f.log("PUT", "/api/v1/chat/"+group)[0].decode(t, &rename)
	if rename.DisplayName != "Weekend Trip" {
		t.Fatalf("unexpected rename %+v", rename)
	}
	// A rename rejected locally doesn't displace the pending echo.
	bb.usingPrivateAPI.Store(false)
	if err := bb.SetGroupName(group, "Rejected"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported, got %v", err)
	}
	renameEvent := func(guid, title string) json.RawMessage {
		return json.RawMessage(`{"guid":"` + guid + `","itemType":2,"groupTitle":"` + title + `","dateCreated":1700000000000,"chats":[{"guid":"` + group + `"}]}`)
	}
	if err := bb.handleEvent(NewMessage, renameEvent("rn-1", "Weekend Trip")); err != nil {
		t.Fatal(err)
	}
	if msg, ok := recvMessage(bb, nil); ok {
		t.Fatalf("expected the echo dropped, got %+v", msg)
	}
	if err := bb.handleEvent(NewMessage, renameEvent("rn-2", "Beach Trip")); err != nil {
		t.Fatal(err)
	}
	if msg, ok := recvMessage(bb, nil); !ok {
		t.Fatal("expected the remote rename")
	} else if r, isRename := msg.(*imessage.Rename); !isRename || r.NewName != "Beach Trip" {
		t.Fatalf("unexpected message %+v", msg)
	}
}

func TestResolveIdentifier(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.on("GET /api/v1/handle/+15551112222", reply(Handle{Address: "+15551112222", Service: "SMS"}))
	f.on("GET /api/v1/handle/+15559998888", fail(http.StatusNotFound, "Handle does not exist!"))
	f.on("GET /api/v1/handle/+15550000000", fail(http.StatusInternalServerError, "db locked"))
	// macOS Sequoia's unified chats are reused when they exist.
	f.on("GET /api/v1/handle/+15554445555", reply(Handle{Address: "+15554445555", Service: "iMessage"}))
	f.on("GET /api/v1/chat/any;-;+15554445555", reply(&Chat{GUID: "any;-;+15554445555"}))
	f.on("GET /api/v1/handle/+15553334444", reply(Handle{Address: "+15553334444", Service: "RCS"}))
	f.on("GET /api/v1/handle/+15557776666", fail(http.StatusNotFound, "Handle does not exist!"))
	bb, _ := f.connector()
	// A first contact whose service the connector has already seen (e.g. in
	// a chat listing) keeps it instead of defaulting to iMessage (00243a2,
	// PR #2 review).
	bb.services.set("+15557776666", "SMS")
	cases := map[string]string{
		"+1 (555) 111-2222": "SMS;-;+15551112222",
		"+15559998888":      "iMessage;-;+15559998888", // first contact
		"+15557776666":      "SMS;-;+15557776666",      // first contact, known service
		"+15554445555":      "any;-;+15554445555",
		"+15553334444":      "RCS;-;+15553334444",
	}
	for in, want := range cases {
		if got, err := bb.ResolveIdentifier(in); err != nil || got != want {
			t.Errorf("ResolveIdentifier(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := bb.ResolveIdentifier("+15550000000"); err == nil || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("expected the HTTP 500 to propagate, got %v", err)
	}
}

// Group sync calls GetChatInfo and then GetGroupAvatar for the same chat. The
// avatar reuses the chat just fetched and downloads the photo without the
// attachment info request (UpdateAvatar sniffs the downloaded file's MIME type) (#23).
func TestGroupAvatarReusesChatInfo(t *testing.T) {
	t.Parallel()
	photo := "group-photo-1"
	f := newFakeBB(t)
	f.on("GET /api/v1/chat/"+group, reply(Chat{GUID: group, Properties: []ChatProperties{{GroupPhotoGUID: &photo}}}))
	f.on("GET /api/v1/chat/"+dm, reply(Chat{GUID: dm}))
	f.addAttachment(Attachment{GUID: photo}, []byte("\x89PNG\r\n\x1a\nimage"))
	bb, _ := f.connector()

	for _, chat := range []string{group, dm} {
		if _, err := bb.GetChatInfo(chat); err != nil {
			t.Fatal(err)
		}
	}
	avatar, err := bb.GetGroupAvatar(group)
	if err != nil || avatar == nil {
		t.Fatalf("expected the group photo, got %+v, %v", avatar, err)
	}
	t.Cleanup(avatar.Remove)
	if data, err := os.ReadFile(avatar.Path); err != nil || string(data) != "\x89PNG\r\n\x1a\nimage" {
		t.Fatalf("unexpected avatar data %q, %v", data, err)
	}
	if avatar, err := bb.GetGroupAvatar(dm); err != nil || avatar != nil {
		t.Fatalf("expected no avatar, got %+v, %v", avatar, err)
	}
	if n := f.count("GET", "/api/v1/chat/"); n != 2 {
		t.Errorf("expected 2 chat requests, got %d", n)
	}
	if n := f.count("GET", "/api/v1/attachment/"+photo); n != 1 {
		t.Errorf("expected only the photo download, got %d attachment requests", n)
	}

	// Without a recent GetChatInfo, the avatar fetches the chat itself.
	avatar, err = bb.GetGroupAvatar(group)
	if err != nil || avatar == nil {
		t.Fatalf("expected the group photo, got %+v, %v", avatar, err)
	}
	t.Cleanup(avatar.Remove)
	if n := f.count("GET", "/api/v1/chat/"); n != 3 {
		t.Errorf("expected a fresh chat request, got %d chat requests", n)
	}
}

// Setting, removing, or receiving a group photo change drops the photo a
// GetChatInfo just before it saw, so group sync doesn't write an old photo back
// to Matrix or miss a new one.
func TestGroupAvatarChangeDropsCachedPhoto(t *testing.T) {
	t.Parallel()
	oldPhoto, newPhoto := "group-photo-old", "group-photo-new"
	chatWith := func(photo *string) bbRoute {
		return reply(Chat{GUID: group, Properties: []ChatProperties{{GroupPhotoGUID: photo}}})
	}
	for _, tc := range []struct {
		name          string
		before, after *string
		wantErr       bool
		setup         func(f *fakeBB)
		change        func(t *testing.T, bb *blueBubbles) error
	}{
		{
			name:   "set",
			before: nil,
			after:  &newPhoto,
			change: func(_ *testing.T, bb *blueBubbles) error {
				return bb.SetGroupAvatar(group, "group.png", []byte("png-data"))
			},
		},
		{
			name:    "set error still drops cache",
			before:  &oldPhoto,
			after:   &newPhoto,
			wantErr: true,
			setup: func(f *fakeBB) {
				f.on("POST /api/v1/chat/"+group+"/icon", fail(http.StatusInternalServerError, "timed out after apply"))
			},
			change: func(_ *testing.T, bb *blueBubbles) error {
				return bb.SetGroupAvatar(group, "group.png", []byte("png-data"))
			},
		},
		{
			name:   "remove",
			before: &oldPhoto,
			after:  nil,
			change: func(_ *testing.T, bb *blueBubbles) error {
				return bb.RemoveGroupAvatar(group)
			},
		},
		{
			name:   "live incoming avatar change",
			before: &oldPhoto,
			after:  &newPhoto,
			change: func(t *testing.T, bb *blueBubbles) error {
				t.Helper()
				evt := json.RawMessage(`{"guid":"av-1","itemType":3,"groupActionType":1,"dateCreated":1700000000000,"chats":[{"guid":"` + group + `"}],"attachments":[{"guid":"` + newPhoto + `","transferName":"avatar.jpg","mimeType":"image/jpeg"}]}`)
				if err := bb.handleEvent(NewMessage, evt); err != nil {
					return err
				}
				if msg, ok := recvMessage(bb, nil); ok {
					t.Cleanup(func() { imessage.RemoveTempFiles(msg) })
				}
				return nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFakeBB(t)
			f.on("GET /api/v1/chat/"+group, chatWith(tc.before))
			f.on("POST /api/v1/chat/"+group+"/icon", reply(nil))
			f.on("DELETE /api/v1/chat/"+group+"/icon", reply(nil))
			f.addAttachment(Attachment{GUID: oldPhoto}, []byte("old"))
			f.addAttachment(Attachment{GUID: newPhoto}, []byte("new"))
			if tc.setup != nil {
				tc.setup(f)
			}
			bb, _ := f.connector()
			bb.usingPrivateAPI.Store(true)

			if _, err := bb.GetChatInfo(group); err != nil {
				t.Fatal(err)
			}
			err := tc.change(t, bb)
			if tc.wantErr && err == nil {
				t.Fatal("expected change error, got nil")
			} else if !tc.wantErr && err != nil {
				t.Fatal(err)
			}
			f.on("GET /api/v1/chat/"+group, chatWith(tc.after))
			avatar, err := bb.GetGroupAvatar(group)
			if avatar != nil {
				t.Cleanup(avatar.Remove)
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.after == nil {
				if avatar != nil {
					t.Fatalf("expected no avatar after removal, got %+v", avatar)
				}
				return
			}
			if avatar == nil {
				t.Fatal("expected the new photo, got none")
			}
			if data, err := os.ReadFile(avatar.Path); err != nil || string(data) != "new" {
				t.Fatalf("expected the new photo, got %q, %v", data, err)
			}
		})
	}
}

// An in-flight GetChatInfo whose response body finishes after a concurrent
// group avatar change (set, remove, or live incoming event) must not
// repopulate the cache with the pre-change photo.
func TestGroupAvatarInFlightChatInfoDoesNotRestoreStaleCache(t *testing.T) {
	t.Parallel()
	oldPhoto, newPhoto := "group-photo-old", "group-photo-new"
	for _, tc := range []struct {
		name          string
		before, after *string
		change        func(t *testing.T, bb *blueBubbles) error
	}{
		{
			name:   "set",
			before: nil,
			after:  &newPhoto,
			change: func(_ *testing.T, bb *blueBubbles) error {
				return bb.SetGroupAvatar(group, "group.png", []byte("png-data"))
			},
		},
		{
			name:   "remove",
			before: &oldPhoto,
			after:  nil,
			change: func(_ *testing.T, bb *blueBubbles) error {
				return bb.RemoveGroupAvatar(group)
			},
		},
		{
			name:   "live incoming avatar change",
			before: &oldPhoto,
			after:  &newPhoto,
			change: func(t *testing.T, bb *blueBubbles) error {
				t.Helper()
				evt := json.RawMessage(`{"guid":"av-2","itemType":3,"groupActionType":1,"dateCreated":1700000000000,"chats":[{"guid":"` + group + `"}],"attachments":[{"guid":"` + newPhoto + `","transferName":"avatar.jpg","mimeType":"image/jpeg"}]}`)
				if err := bb.handleEvent(NewMessage, evt); err != nil {
					return err
				}
				if msg, ok := recvMessage(bb, nil); ok {
					t.Cleanup(func() { imessage.RemoveTempFiles(msg) })
				}
				return nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			headersFlushed := make(chan struct{})
			releaseBody := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseBody) }) }

			writeJSON := func(w http.ResponseWriter, v any) {
				if err := json.NewEncoder(w).Encode(v); err != nil {
					t.Errorf("encode response: %v", err)
				}
			}
			writeBytes := func(w http.ResponseWriter, b []byte) {
				if _, err := w.Write(b); err != nil {
					t.Errorf("write response: %v", err)
				}
			}

			var chatGets atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/chat/"+group:
					n := chatGets.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					photo := tc.after
					if n == 1 {
						photo = tc.before
						if flusher, ok := w.(http.Flusher); ok {
							flusher.Flush()
						}
						close(headersFlushed)
						<-releaseBody
					}
					writeJSON(w, map[string]any{
						"status": 200,
						"data":   Chat{GUID: group, Properties: []ChatProperties{{GroupPhotoGUID: photo}}},
					})
				case (r.Method == http.MethodPost || r.Method == http.MethodDelete) && r.URL.Path == "/api/v1/chat/"+group+"/icon":
					w.Header().Set("Content-Type", "application/json")
					writeBytes(w, []byte(`{"status":200}`))
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/attachment/"+newPhoto:
					w.Header().Set("Content-Type", "application/json")
					writeJSON(w, map[string]any{
						"status": 200,
						"data":   Attachment{GUID: newPhoto, TransferName: "avatar.jpg", MimeType: "image/jpeg"},
					})
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/attachment/"+newPhoto+"/download":
					writeBytes(w, []byte("new"))
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/attachment/"+oldPhoto+"/download":
					writeBytes(w, []byte("old"))
				default:
					http.NotFound(w, r)
				}
			}))
			// Register Close before release so LIFO cleanup unblocks the handler before closing srv.
			t.Cleanup(srv.Close)
			t.Cleanup(release)

			bb := New(newFakeBridge(srv.URL, "secret-pw")).(*blueBubbles)
			bb.usingPrivateAPI.Store(true)

			infoErr := make(chan error, 1)
			go func() {
				_, err := bb.GetChatInfo(group)
				infoErr <- err
			}()

			select {
			case <-headersFlushed:
			case err := <-infoErr:
				t.Fatalf("GetChatInfo finished before flushing headers: %v", err)
			}
			if err := tc.change(t, bb); err != nil {
				t.Fatal(err)
			}
			release()
			if err := <-infoErr; err != nil {
				t.Fatal(err)
			}

			avatar, err := bb.GetGroupAvatar(group)
			if avatar != nil {
				t.Cleanup(avatar.Remove)
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := chatGets.Load(); got != 2 {
				t.Fatalf("expected GetGroupAvatar to refetch the chat, got %d chat requests", got)
			}
			if tc.after == nil {
				if avatar != nil {
					t.Fatalf("expected no avatar after removal, got %+v", avatar)
				}
				return
			}
			if avatar == nil {
				t.Fatal("expected the new photo, got none")
			}
			if data, err := os.ReadFile(avatar.Path); err != nil || string(data) != "new" {
				t.Fatalf("expected the new photo, got %q, %v", data, err)
			}
		})
	}
}
