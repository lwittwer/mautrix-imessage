// mautrix-imessage - A Matrix-iMessage puppeting bridge.
// Copyright (C) 2021 Tulir Asokan, Sumner Evans
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package main

import (
	"bytes"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"net/http"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/attachment"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

type BeeperLinkPreview struct {
	MatchedURL   string `json:"matched_url"`
	CanonicalURL string `json:"og:url,omitempty"`
	Title        string `json:"og:title,omitempty"`
	Type         string `json:"og:type,omitempty"`
	Description  string `json:"og:description,omitempty"`

	ImageURL        id.ContentURIString      `json:"og:image,omitempty"`
	ImageEncryption *event.EncryptedFileInfo `json:"beeper:image:encryption,omitempty"`

	ImageSize   int    `json:"matrix:image:size,omitempty"`
	ImageWidth  int    `json:"og:image:width,omitempty"`
	ImageHeight int    `json:"og:image:height,omitempty"`
	ImageType   string `json:"og:image:type,omitempty"`
}

func (portal *Portal) convertRichLinkToBeeper(guid string, richLink *imessage.RichLink) (output *BeeperLinkPreview) {
	if richLink == nil {
		return
	}
	description := richLink.SelectedText
	if description == "" {
		description = richLink.Summary
	}

	output = &BeeperLinkPreview{
		MatchedURL:   richLink.OriginalURL,
		CanonicalURL: richLink.URL,
		Title:        richLink.Title,
		Type:         richLink.ItemType,
		Description:  description,
	}

	if richLink.Image != nil {
		if richLink.Image.Size != nil {
			output.ImageWidth = int(richLink.Image.Size.Width)
			output.ImageHeight = int(richLink.Image.Size.Height)
		}
		output.ImageType = richLink.Image.MimeType

		if richLink.Image.Source != nil && len(richLink.Image.Source.Data) > 0 {
			portal.attachLinkPreviewThumbnail(guid, output, richLink.Image.Source.Data)
		}
	}

	return
}

// attachLinkPreviewThumbnail fills in the thumbnail's size and type and
// uploads it (encrypted in encrypted rooms) to the preview of message guid.
// With async media the upload may still be reading thumbnailData after this
// returns, so the data must not be modified.
func (portal *Portal) attachLinkPreviewThumbnail(guid string, output *BeeperLinkPreview, thumbnailData []byte) {
	if output.ImageHeight == 0 || output.ImageWidth == 0 {
		cfg, _, err := image.DecodeConfig(bytes.NewReader(thumbnailData))
		if err == nil {
			output.ImageWidth, output.ImageHeight = cfg.Width, cfg.Height
		}
	}

	output.ImageSize = len(thumbnailData)
	if output.ImageType == "" {
		output.ImageType = http.DetectContentType(thumbnailData)
	}

	uploadData, uploadMime := thumbnailData, output.ImageType
	var encryptedFile *event.EncryptedFileInfo
	if portal.Encrypted {
		uploadData = append([]byte(nil), thumbnailData...)
		crypto := attachment.NewEncryptedFile()
		crypto.EncryptInPlace(uploadData)
		uploadMime = "application/octet-stream"
		encryptedFile = &event.EncryptedFileInfo{EncryptedFile: *crypto}
	}
	mxc, err := portal.uploadMedia(portal.bridge.Bot, mautrix.ReqUploadMedia{
		ContentBytes: uploadData,
		ContentType:  uploadMime,
	}, guid)
	switch {
	case err != nil:
		portal.log.Warnfln("Failed to reupload thumbnail for link preview in %s: %v", guid, err)
	case encryptedFile != nil:
		encryptedFile.URL = mxc.CUString()
		output.ImageEncryption = encryptedFile
	default:
		output.ImageURL = mxc.CUString()
	}
}
