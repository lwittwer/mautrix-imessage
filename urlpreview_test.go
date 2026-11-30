package main

import (
	"bytes"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"

	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

func makePreviewTestPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 10, G: 20, B: 30, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("failed to encode PNG: %v", err)
	}
	return buf.Bytes()
}

func newPreviewTestPortal(t *testing.T, encrypted bool, handler http.HandlerFunc) (*Portal, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	client, err := mautrix.NewClient(srv.URL, "@bot:example.com", "token")
	if err != nil {
		srv.Close()
		t.Fatalf("failed to create mautrix client: %v", err)
	}
	br := &IMBridge{}
	br.Bot = &appservice.IntentAPI{Client: client, UserID: "@bot:example.com"}
	portal := &Portal{
		Portal: &database.Portal{
			GUID:      "iMessage;-;+15551234567",
			Encrypted: encrypted,
		},
		bridge: br,
		log:    log.DefaultLogger,
	}
	return portal, srv
}

func TestConvertRichLinkToBeeper_UsesImageMimeTypeAndDetectsFallback(t *testing.T) {
	pngBytes := makePreviewTestPNG(t, 48, 24)
	var uploadedContentTypes []string

	portal, srv := newPreviewTestPortal(t, false, func(w http.ResponseWriter, r *http.Request) {
		uploadedContentTypes = append(uploadedContentTypes, r.Header.Get("Content-Type"))
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"content_uri": "mxc://example.com/thumb123",
		})
	})
	defer srv.Close()

	// 1. Explicit Image.MimeType must be used instead of RichLink.ItemType ("article").
	preview := portal.convertRichLinkToBeeper(&imessage.RichLink{
		OriginalURL: "https://example.com/short",
		URL:         "https://example.com/full",
		Title:       "Example Title",
		Summary:     "Summary text",
		ItemType:    "article",
		Image: &imessage.RichLinkAsset{
			MimeType: "image/jpeg",
			Size:     &imessage.RichLinkAssetSize{Width: 1200, Height: 630},
			Source:   &imessage.RichLinkAssetSource{Data: pngBytes},
		},
	})
	if preview == nil {
		t.Fatalf("expected non-nil BeeperLinkPreview")
	}
	if preview.Type != "article" {
		t.Errorf("Type = %q, want article", preview.Type)
	}
	if preview.ImageType != "image/jpeg" {
		t.Errorf("ImageType = %q, want image/jpeg (must not use ItemType)", preview.ImageType)
	}
	if preview.ImageWidth != 1200 || preview.ImageHeight != 630 {
		t.Errorf("Image dimensions = %dx%d, want 1200x630", preview.ImageWidth, preview.ImageHeight)
	}
	if preview.ImageURL != "mxc://example.com/thumb123" {
		t.Errorf("ImageURL = %q", preview.ImageURL)
	}
	if preview.ImageSize != len(pngBytes) {
		t.Errorf("ImageSize = %d, want %d", preview.ImageSize, len(pngBytes))
	}
	if len(uploadedContentTypes) != 1 || uploadedContentTypes[0] != "image/jpeg" {
		t.Errorf("uploaded Content-Type = %v, want [image/jpeg]", uploadedContentTypes)
	}

	// 2. Empty Image.MimeType must fall back to http.DetectContentType(thumbnailData),
	//    and missing Size must decode dimensions from PNG bytes.
	preview2 := portal.convertRichLinkToBeeper(&imessage.RichLink{
		OriginalURL:  "https://example.com/2",
		URL:          "https://example.com/2",
		Title:        "Detected PNG",
		Summary:      "Fallback summary",
		SelectedText: "Preferred selected text",
		ItemType:     "website",
		Image: &imessage.RichLinkAsset{
			MimeType: "",
			Source:   &imessage.RichLinkAssetSource{Data: pngBytes},
		},
	})
	if preview2.Description != "Preferred selected text" {
		t.Errorf("Description = %q, want SelectedText to take precedence", preview2.Description)
	}
	if preview2.ImageType != "image/png" {
		t.Errorf("ImageType = %q, want image/png from http.DetectContentType", preview2.ImageType)
	}
	if preview2.ImageWidth != 48 || preview2.ImageHeight != 24 {
		t.Errorf("Image dimensions = %dx%d, want 48x24 decoded from PNG", preview2.ImageWidth, preview2.ImageHeight)
	}
	if len(uploadedContentTypes) != 2 || uploadedContentTypes[1] != "image/png" {
		t.Errorf("uploaded Content-Type = %v, want second to be image/png", uploadedContentTypes)
	}
}

func TestConvertRichLinkToBeeper_NilOrEmptyThumbnailDataDoesNotPanicOrUpload(t *testing.T) {
	var uploadCalls atomic.Int32
	var remoteFetchCalls atomic.Int32

	remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteFetchCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer remoteSrv.Close()

	portal, srv := newPreviewTestPortal(t, false, func(w http.ResponseWriter, r *http.Request) {
		uploadCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	defer srv.Close()

	// Regression test: Source.Data == nil with non-empty Source.URL previously panicked on ioutil.ReadAll(req.Body).
	preview := portal.convertRichLinkToBeeper(&imessage.RichLink{
		OriginalURL: "https://example.com/no-data",
		URL:         "https://example.com/no-data",
		Title:       "No Inline Data",
		Image: &imessage.RichLinkAsset{
			MimeType: "image/jpeg",
			Source: &imessage.RichLinkAssetSource{
				URL:  remoteSrv.URL + "/thumb.jpg",
				Data: nil,
			},
		},
	})
	if preview == nil {
		t.Fatalf("expected non-nil BeeperLinkPreview")
	}
	if preview.ImageURL != "" || preview.ImageEncryption != nil || preview.ImageSize != 0 {
		t.Errorf("expected no upload metadata when Data is nil, got %+v", preview)
	}

	// Empty slice Data must also skip upload cleanly.
	previewEmpty := portal.convertRichLinkToBeeper(&imessage.RichLink{
		OriginalURL: "https://example.com/empty-data",
		URL:         "https://example.com/empty-data",
		Title:       "Empty Data",
		Image: &imessage.RichLinkAsset{
			Source: &imessage.RichLinkAssetSource{
				Data: []byte{},
			},
		},
	})
	if previewEmpty == nil || previewEmpty.ImageURL != "" || previewEmpty.ImageSize != 0 {
		t.Errorf("expected empty Data to skip upload, got %+v", previewEmpty)
	}

	if uploadCalls.Load() != 0 {
		t.Fatalf("expected 0 Matrix upload calls, got %d", uploadCalls.Load())
	}
	if remoteFetchCalls.Load() != 0 {
		t.Fatalf("expected 0 outbound HTTP fetches to remote URL, got %d", remoteFetchCalls.Load())
	}
	if portal.convertRichLinkToBeeper(nil) != nil {
		t.Fatalf("expected nil for nil RichLink")
	}
}

func TestConvertRichLinkToBeeper_EncryptedPortalAndUploadError(t *testing.T) {
	pngBytes := makePreviewTestPNG(t, 16, 16)
	origCopy := append([]byte(nil), pngBytes...)

	var shouldFail atomic.Bool
	portal, srv := newPreviewTestPortal(t, true, func(w http.ResponseWriter, r *http.Request) {
		if shouldFail.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN","error":"boom"}`))
			return
		}
		if ct := r.Header.Get("Content-Type"); ct != "application/octet-stream" {
			t.Errorf("expected encrypted upload Content-Type application/octet-stream, got %q", ct)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"content_uri": "mxc://example.com/encrypted-thumb",
		})
	})
	defer srv.Close()

	preview := portal.convertRichLinkToBeeper(&imessage.RichLink{
		OriginalURL: "https://example.com/enc",
		URL:         "https://example.com/enc",
		Title:       "Encrypted Preview",
		Image: &imessage.RichLinkAsset{
			MimeType: "image/png",
			Source:   &imessage.RichLinkAssetSource{Data: pngBytes},
		},
	})
	if preview == nil {
		t.Fatalf("expected non-nil preview")
	}
	if preview.ImageURL != "" {
		t.Errorf("expected ImageURL empty for encrypted portal, got %q", preview.ImageURL)
	}
	if preview.ImageEncryption == nil || preview.ImageEncryption.URL != "mxc://example.com/encrypted-thumb" {
		t.Errorf("expected ImageEncryption with uploaded mxc URL, got %+v", preview.ImageEncryption)
	}
	if !bytes.Equal(pngBytes, origCopy) {
		t.Errorf("expected caller's Source.Data slice not to be mutated in-place during encryption")
	}

	// Upload failure must not leave an ImageEncryption struct with an empty URL.
	shouldFail.Store(true)
	failedPreview := portal.convertRichLinkToBeeper(&imessage.RichLink{
		OriginalURL: "https://example.com/enc-fail",
		URL:         "https://example.com/enc-fail",
		Title:       "Encrypted Upload Fail",
		Image: &imessage.RichLinkAsset{
			MimeType: "image/png",
			Source:   &imessage.RichLinkAssetSource{Data: pngBytes},
		},
	})
	if failedPreview == nil {
		t.Fatalf("expected non-nil preview on upload error")
	}
	if failedPreview.ImageEncryption != nil || failedPreview.ImageURL != "" {
		t.Errorf("expected no ImageEncryption or ImageURL on upload failure, got %+v", failedPreview)
	}
}
