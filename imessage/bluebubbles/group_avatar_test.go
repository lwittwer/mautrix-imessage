package bluebubbles

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type groupAvatarServer struct {
	mu       sync.Mutex
	requests []string
	photos   map[string]string // chatID -> groupPhotoGuid
	download func(w http.ResponseWriter, r *http.Request)
}

func (s *groupAvatarServer) handler(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, r.URL.Path)
	s.mu.Unlock()
	switch {
	case strings.HasPrefix(r.URL.Path, "/api/v1/chat/"):
		chatID := strings.TrimPrefix(r.URL.Path, "/api/v1/chat/")
		chat := &Chat{GUID: chatID}
		if guid := s.photos[chatID]; guid != "" {
			chat.Properties = []ChatProperties{{GroupPhotoGUID: &guid}}
		}
		_ = json.NewEncoder(w).Encode(ChatResponse{Status: 200, Data: chat})
	case strings.HasSuffix(r.URL.Path, "/download"):
		if s.download != nil {
			s.download(w, r)
			return
		}
		_, _ = w.Write([]byte("\x89PNG\r\n\x1a\nimage"))
	default:
		_ = json.NewEncoder(w).Encode(AttachmentResponse{Status: 200})
	}
}

func (s *groupAvatarServer) requestPaths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requests...)
}

func newGroupAvatarTestBB(t *testing.T, s *groupAvatarServer, password string) *blueBubbles {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(s.handler))
	t.Cleanup(srv.Close)
	api, err := NewBlueBubblesConnector(newFakeBridge(srv.URL, password))
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	return api.(*blueBubbles)
}

func TestGetGroupAvatarReusesChatInfoWithoutPhoto(t *testing.T) {
	s := &groupAvatarServer{}
	bb := newGroupAvatarTestBB(t, s, "pw")
	chatID := "iMessage;+;chat1"

	if _, err := bb.GetChatInfo(chatID, ""); err != nil {
		t.Fatalf("GetChatInfo failed: %v", err)
	}
	att, err := bb.GetGroupAvatar(chatID)
	if err != nil || att != nil {
		t.Fatalf("expected (nil, nil), got (%+v, %v)", att, err)
	}
	if got := s.requestPaths(); len(got) != 1 {
		t.Fatalf("expected 1 request, got %d: %v", len(got), got)
	}
}

func TestGetGroupAvatarReusesChatInfoWithPhoto(t *testing.T) {
	s := &groupAvatarServer{photos: map[string]string{"iMessage;+;chat1": "photo-1"}}
	bb := newGroupAvatarTestBB(t, s, "pw")
	chatID := "iMessage;+;chat1"

	if _, err := bb.GetChatInfo(chatID, ""); err != nil {
		t.Fatalf("GetChatInfo failed: %v", err)
	}
	att, err := bb.GetGroupAvatar(chatID)
	if err != nil || att == nil {
		t.Fatalf("expected attachment, got (%+v, %v)", att, err)
	}
	defer os.Remove(att.PathOnDisk)

	want := []string{"/api/v1/chat/" + chatID, "/api/v1/attachment/photo-1/download"}
	if got := s.requestPaths(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("expected requests %v, got %v", want, got)
	}
	if !att.IsTemp || att.GUID != "photo-1" || att.FileName != "GroupPhotoImage" || att.MimeType != "" {
		t.Fatalf("unexpected attachment: %+v", att)
	}
	data, err := os.ReadFile(att.PathOnDisk)
	if err != nil || !strings.HasPrefix(string(data), "\x89PNG") {
		t.Fatalf("unexpected temp file contents %q (err %v)", data, err)
	}
}

func TestGetGroupAvatarCacheMissFallsBackToChatInfo(t *testing.T) {
	s := &groupAvatarServer{photos: map[string]string{"iMessage;+;chat1": "photo-1"}}
	bb := newGroupAvatarTestBB(t, s, "pw")
	chatID := "iMessage;+;chat1"

	// Standalone call: no cached entry.
	att, err := bb.GetGroupAvatar(chatID)
	if err != nil || att == nil {
		t.Fatalf("expected attachment, got (%+v, %v)", att, err)
	}
	os.Remove(att.PathOnDisk)
	want := []string{"/api/v1/chat/" + chatID, "/api/v1/attachment/photo-1/download"}
	if got := s.requestPaths(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("expected requests %v, got %v", want, got)
	}

	// Expired entry: GetChatInfo cached a stale value that must not be used.
	s.mu.Lock()
	s.requests = nil
	s.mu.Unlock()
	if _, err := bb.GetChatInfo(chatID, ""); err != nil {
		t.Fatalf("GetChatInfo failed: %v", err)
	}
	bb.groupPhotoLock.Lock()
	entry := bb.groupPhotos[chatID]
	entry.expiresAt = time.Now().Add(-time.Second)
	bb.groupPhotos[chatID] = entry
	bb.groupPhotoLock.Unlock()

	att, err = bb.GetGroupAvatar(chatID)
	if err != nil || att == nil {
		t.Fatalf("expected attachment, got (%+v, %v)", att, err)
	}
	os.Remove(att.PathOnDisk)
	want = []string{"/api/v1/chat/" + chatID, "/api/v1/chat/" + chatID, "/api/v1/attachment/photo-1/download"}
	if got := s.requestPaths(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("expected requests %v, got %v", want, got)
	}
}

func TestGetGroupAvatarDownloadErrorRedacted(t *testing.T) {
	secret := "s3cr3t+pw&123"
	s := &groupAvatarServer{
		photos: map[string]string{"iMessage;+;chat1": "photo-1"},
		download: func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("failed for " + r.URL.String()))
		},
	}
	bb := newGroupAvatarTestBB(t, s, secret)
	chatID := "iMessage;+;chat1"

	if _, err := bb.GetChatInfo(chatID, ""); err != nil {
		t.Fatalf("GetChatInfo failed: %v", err)
	}
	att, err := bb.GetGroupAvatar(chatID)
	if err == nil || att != nil {
		t.Fatalf("expected error, got (%+v, %v)", att, err)
	}
	if msg := err.Error(); strings.Contains(msg, secret) || strings.Contains(msg, url.QueryEscape(secret)) {
		t.Fatalf("error leaked BlueBubbles password: %s", msg)
	}
	if got := s.requestPaths(); len(got) != 2 {
		t.Fatalf("expected 2 requests, got %d: %v", len(got), got)
	}
}

func TestGetGroupAvatarConcurrentAccess(t *testing.T) {
	s := &groupAvatarServer{photos: map[string]string{}}
	for i := 0; i < 8; i += 2 {
		s.photos[fmt.Sprintf("iMessage;+;chat%d", i)] = fmt.Sprintf("photo-%d", i)
	}
	bb := newGroupAvatarTestBB(t, s, "pw")

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			chatID := fmt.Sprintf("iMessage;+;chat%d", i)
			if _, err := bb.GetChatInfo(chatID, ""); err != nil {
				t.Errorf("GetChatInfo(%s) failed: %v", chatID, err)
				return
			}
			att, err := bb.GetGroupAvatar(chatID)
			if err != nil {
				t.Errorf("GetGroupAvatar(%s) failed: %v", chatID, err)
				return
			}
			if (att != nil) != (i%2 == 0) {
				t.Errorf("GetGroupAvatar(%s) returned %+v", chatID, att)
			}
			if att != nil {
				os.Remove(att.PathOnDisk)
			}
		}(i)
	}
	wg.Wait()
	if got := s.requestPaths(); len(got) != 12 {
		t.Fatalf("expected 12 requests (8 chat + 4 download), got %d: %v", len(got), got)
	}
}
