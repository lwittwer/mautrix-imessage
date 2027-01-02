package bluebubbles

// Rich link previews. BlueBubbles exposes a link's metadata only as the raw
// NSKeyedArchiver plist of the message's payloadData (converted to JSON by
// bplist-parser), plus hidden .pluginPayloadAttachment files holding the
// preview images. This file unarchives just enough of that to fill
// imessage.RichLink.

import (
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/gabriel-vasile/mimetype"

	"go.mau.fi/mautrix-imessage/imessage"
)

const (
	urlBalloonBundleID = "com.apple.messages.URLBalloonProvider"
	maxInlineDataBytes = 20 * 1024 * 1024
)

var errPreviewAttachmentTooLarge = errors.New("rich link preview attachment exceeds maximum allowed size")

func matchObjectClass(m map[string]any, match func(string) bool) bool {
	if rawName, ok := getArchiveField(m, "classname"); ok {
		if name, ok := rawName.(string); ok && match(name) {
			return true
		}
	}
	rawClasses, _ := getArchiveField(m, "classes")
	switch list := rawClasses.(type) {
	case []string:
		for _, c := range list {
			if match(c) {
				return true
			}
		}
	case []any:
		for _, item := range list {
			if c, ok := item.(string); ok && match(c) {
				return true
			}
		}
	}
	return false
}

// isAppExtensionObject reports iMessage app, Digital Touch, payment and
// handwriting payloads, which aren't link previews.
func isAppExtensionObject(m map[string]any) bool {
	return matchObjectClass(m, func(name string) bool {
		for _, prefix := range []string{"MSMessage", "CKBrowser", "PKPeerPayment", "ETMessage", "HWHandwriting", "IMBalloonApp"} {
			if strings.HasPrefix(name, prefix) {
				return true
			}
		}
		return false
	})
}

func isRichLinkClassObject(m map[string]any) bool {
	return matchObjectClass(m, func(name string) bool {
		return name == "RichLink" || name == "LPLinkMetadata"
	})
}

func firstNonEmptyString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok {
			if s := strings.TrimSpace(v); s != "" {
				return s
			}
		}
	}
	return ""
}

// parseCGSize reads a CGSize as "{w, h}" or {"width": w, "height": h}.
func parseCGSize(v any) *imessage.RichLinkAssetSize {
	var w, h float64
	switch val := v.(type) {
	case string:
		s := strings.TrimSpace(val)
		if !strings.HasPrefix(s, "{") || !strings.HasSuffix(s, "}") {
			return nil
		}
		parts := strings.Split(s[1:len(s)-1], ",")
		if len(parts) != 2 {
			return nil
		}
		var errW, errH error
		w, errW = strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
		h, errH = strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
		if errW != nil || errH != nil {
			return nil
		}
	case map[string]any:
		if nested, ok := val["NS.sizeval"]; ok {
			return parseCGSize(nested)
		}
		var okW, okH bool
		if w, okW = val["width"].(float64); !okW {
			w, okW = val["Width"].(float64)
		}
		if h, okH = val["height"].(float64); !okH {
			h, okH = val["Height"].(float64)
		}
		if !okW || !okH {
			return nil
		}
	default:
		return nil
	}
	if !(w > 0 && h > 0) || math.IsInf(w, 0) || math.IsInf(h, 0) {
		return nil
	}
	return &imessage.RichLinkAssetSize{Width: w, Height: h}
}

func stripMimeParams(mime string) string {
	if idx := strings.IndexByte(mime, ';'); idx >= 0 {
		mime = mime[:idx]
	}
	return strings.ToLower(strings.TrimSpace(mime))
}

func normalizeImageMimeType(mime string) string {
	if clean := stripMimeParams(mime); strings.HasPrefix(clean, "image/") {
		return clean
	}
	return ""
}

// parseRichLinkAsset reads an image's metadata and the index of the
// attachment holding its bytes (-1 if none).
func parseRichLinkAsset(raw any) (*imessage.RichLinkAsset, int) {
	m, _ := raw.(map[string]any)
	if len(m) == 0 {
		return nil, -1
	}
	subIdx := -1
	rawIdx, ok := m["richLinkImageAttachmentSubstituteIndex"]
	if !ok {
		rawIdx = m["richLinkAttachmentSubstituteIndex"]
	}
	if idx, ok := asNonNegInt(rawIdx); ok {
		subIdx = idx
	}

	asset := &imessage.RichLinkAsset{}
	if mt := firstNonEmptyString(m, "MIMEType", "mimeType"); mt != "" {
		asset.MimeType = stripMimeParams(mt)
	} else if t := firstNonEmptyString(m, "type"); strings.Contains(t, "/") {
		asset.MimeType = stripMimeParams(t)
	}
	if props, ok := m["properties"].(map[string]any); ok {
		asset.Size = parseCGSize(props["size"])
	}
	if asset.Size == nil {
		asset.Size = parseCGSize(m["size"])
	}
	if inlineData, ok := m["data"].([]byte); ok && len(inlineData) > 0 {
		asset.Source = &imessage.RichLinkAssetSource{Data: inlineData}
	}
	if asset.MimeType == "" && asset.Size == nil && asset.Source == nil {
		return nil, subIdx
	}
	return asset, subIdx
}

func mergeRichLinkAsset(dst **imessage.RichLinkAsset, src *imessage.RichLinkAsset) {
	if src == nil {
		return
	}
	if *dst == nil {
		copied := *src
		*dst = &copied
		return
	}
	d := *dst
	if d.MimeType == "" {
		d.MimeType = src.MimeType
	}
	if d.Size == nil {
		d.Size = src.Size
	}
	if !hasAssetData(d) {
		d.Source = src.Source
	}
}

func hasAssetData(asset *imessage.RichLinkAsset) bool {
	return asset != nil && asset.Source != nil && len(asset.Source.Data) > 0
}

// parsedRichLink is a link preview plus the attachment indices of its images.
type parsedRichLink struct {
	richLink    *imessage.RichLink
	imageSubIdx int
	// iconSubIdx is the site icon's attachment, which isn't bridged.
	iconSubIdx        int
	extraImageSubIdxs []int
}

// unwrapLinkMetadata finds the LPLinkMetadata inside container objects (e.g.
// NSDictionary["richLinkMetadata"] -> RichLink -> LPLinkMetadata).
func unwrapLinkMetadata(root map[string]any) (meta map[string]any, sawRichLinkWrapper bool, ok bool) {
	meta = root
	sawRichLinkWrapper = isRichLinkClassObject(root)
	for range 4 {
		if next, isMap := meta["richLinkMetadata"].(map[string]any); isMap {
			if isAppExtensionObject(next) {
				return nil, false, false
			}
			meta, sawRichLinkWrapper = next, true
			continue
		}
		if next, isMap := meta["metadata"].(map[string]any); isMap && isRichLinkClassObject(next) {
			meta, sawRichLinkWrapper = next, true
			continue
		}
		break
	}
	return meta, sawRichLinkWrapper, !isAppExtensionObject(meta)
}

func parseRichLinkPayload(bbMessage Message) *parsedRichLink {
	bundleID, _ := bbMessage.BalloonBundleID.(string)
	bundleID = strings.TrimSpace(bundleID)
	if bundleID != "" && bundleID != urlBalloonBundleID {
		// Skip iMessage app extension / Digital Touch / sticker / payment balloons.
		return nil
	}
	root := unarchivePayloadData(bbMessage.PayloadData)
	if root == nil || isAppExtensionObject(root) {
		return nil
	}
	meta, sawRichLinkWrapper, ok := unwrapLinkMetadata(root)
	if !ok {
		return nil
	}

	rl := &imessage.RichLink{
		OriginalURL:  firstNonEmptyString(meta, "originalURL", "originalUrl"),
		URL:          firstNonEmptyString(meta, "URL", "url"),
		Title:        firstNonEmptyString(meta, "title"),
		Summary:      firstNonEmptyString(meta, "summary"),
		SelectedText: firstNonEmptyString(meta, "selectedText"),
		ItemType:     firstNonEmptyString(meta, "itemType"),
	}
	// A site name alone still makes a preview (whose attachments get consumed).
	hasSiteName := firstNonEmptyString(meta, "siteName") != ""
	parsed := &parsedRichLink{richLink: rl, imageSubIdx: -1, iconSubIdx: -1}

	parsed.collectImages(meta)
	if spec, ok := meta["specialization"].(map[string]any); ok && !isAppExtensionObject(spec) {
		hasSiteName = parsed.applySpecialization(spec) || hasSiteName
	}

	if rl.URL == "" {
		rl.URL = rl.OriginalURL
	} else if rl.OriginalURL == "" {
		rl.OriginalURL = rl.URL
	}
	if rl.URL == "" && rl.Title == "" && rl.Summary == "" && rl.SelectedText == "" && !hasSiteName {
		return nil
	}
	// Without a URL balloon or RichLink/LPLinkMetadata class, require an HTTP(S) URL
	// so unrelated non-URL payloadData blobs are not misclassified as rich links.
	if bundleID == "" && !sawRichLinkWrapper && !isValidHTTPURL(rl.URL) && !isValidHTTPURL(rl.OriginalURL) {
		return nil
	}
	return parsed
}

// collectImages reads the link image's metadata and the attachment indices of
// the image, the icon and any alternate images.
func (p *parsedRichLink) collectImages(meta map[string]any) {
	for _, key := range []string{"image", "imageMetadata"} {
		asset, idx := parseRichLinkAsset(meta[key])
		mergeRichLinkAsset(&p.richLink.Image, asset)
		if p.imageSubIdx < 0 {
			p.imageSubIdx = idx
		}
	}
	for _, key := range []string{"icon", "iconMetadata"} {
		if _, idx := parseRichLinkAsset(meta[key]); p.iconSubIdx < 0 {
			p.iconSubIdx = idx
		}
	}
	for _, listKey := range []string{"images", "alternateImages"} {
		list, _ := meta[listKey].([]any)
		for _, item := range list {
			if _, idx := parseRichLinkAsset(item); idx >= 0 {
				p.extraImageSubIdxs = append(p.extraImageSubIdxs, idx)
			}
		}
	}
}

// applySpecialization fills gaps from Apple Music, Maps, Podcasts, App Store
// and similar specialization metadata. It reports whether a site name was found.
func (p *parsedRichLink) applySpecialization(spec map[string]any) bool {
	rl := p.richLink
	if rl.Title == "" {
		rl.Title = firstNonEmptyString(spec, "title", "name", "song", "album")
	}
	if rl.Summary == "" {
		rl.Summary = firstNonEmptyString(spec, "summary", "subtitle", "caption", "artist", "address", "category")
	}
	if rl.URL == "" {
		rl.URL = firstNonEmptyString(spec, "URL", "url")
	}
	if rl.OriginalURL == "" {
		rl.OriginalURL = firstNonEmptyString(spec, "originalURL", "originalUrl")
	}
	for _, key := range []string{"artwork", "image", "thumbnail", "darkImage", "artworkMetadata", "imageMetadata", "icon", "iconMetadata"} {
		raw, exists := spec[key]
		if !exists {
			continue
		}
		asset, idx := parseRichLinkAsset(raw)
		slot := &p.iconSubIdx
		if !strings.HasPrefix(key, "icon") {
			mergeRichLinkAsset(&rl.Image, asset)
			slot = &p.imageSubIdx
		}
		if *slot < 0 {
			*slot = idx
		} else if idx >= 0 && idx != *slot {
			p.extraImageSubIdxs = append(p.extraImageSubIdxs, idx)
		}
	}
	return firstNonEmptyString(spec, "siteName", "store", "publisher") != ""
}

const pluginPayloadSuffix = ".pluginpayloadattachment"

// isListedPreviewAttachment reports whether bbAtt's listing on its message
// marks it as a preview file rather than a real attachment.
func isListedPreviewAttachment(bbAtt Attachment) bool {
	return bbAtt.HideAttachment ||
		strings.HasSuffix(strings.ToLower(bbAtt.TransferName), pluginPayloadSuffix) ||
		strings.Contains(strings.ToLower(bbAtt.UTI), "pluginpayloadattachment")
}

func detectPreviewImageMimeType(declaredMime string, data []byte) string {
	if m := normalizeImageMimeType(declaredMime); m != "" {
		return m
	}
	if len(data) == 0 {
		return ""
	}
	if detected := http.DetectContentType(data); strings.HasPrefix(detected, "image/") {
		return stripMimeParams(detected)
	}
	if m := mimetype.Detect(data); strings.HasPrefix(m.String(), "image/") {
		return stripMimeParams(m.String())
	}
	return ""
}

// readCapped reads all of r, or fails if it is longer than maxBytes.
func readCapped(r io.Reader, maxBytes int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, errPreviewAttachmentTooLarge
	}
	return data, nil
}

// previewFile is a preview attachment's contents, MIME type and image size (0
// if unknown).
type previewFile struct {
	data          []byte
	mimeType      string
	width, height int64
}

// fetchPreviewAttachment downloads attachment guid into memory. metadata is
// the attachment as listed on its message.
func (bb *blueBubbles) fetchPreviewAttachment(guid string, metadata *Attachment) (previewFile, error) {
	info, err := bb.attachmentInfo(guid, metadata)
	if err != nil {
		return previewFile{}, err
	}
	// The listing's size may be missing or stale.
	if info.TotalBytes > maxInlineDataBytes {
		return previewFile{}, errPreviewAttachmentTooLarge
	}
	body, err := bb.openAttachmentData(guid, metadata, info)
	if err != nil {
		return previewFile{}, err
	}
	defer body.Close()
	data, err := readCapped(body, maxInlineDataBytes)
	if errors.Is(err, errPreviewAttachmentTooLarge) {
		return previewFile{}, err
	} else if err != nil {
		return previewFile{}, bb.downloadFailed(guid, metadata, info, err, "Error reading rich link preview attachment")
	}
	return previewFile{data: data, mimeType: info.MimeType, width: metadata.Width, height: metadata.Height}, nil
}

// readPreviewFile reads a preview attachment that was already downloaded.
func readPreviewFile(file *imessage.LocalFile) (previewFile, error) {
	f, err := os.Open(file.Path)
	if err != nil {
		return previewFile{}, err
	}
	defer f.Close() //nolint:errcheck // closing a read-only file can't lose data
	data, err := readCapped(f, maxInlineDataBytes)
	return previewFile{data: data, mimeType: file.MimeType}, err
}

// loadPreviewImage returns the image in preview attachment bbAtt, from file if
// it was already downloaded. It returns no data unless it is a readable image.
func (bb *blueBubbles) loadPreviewImage(bbAtt *Attachment, file *imessage.LocalFile) previewFile {
	if isSkippedAttachment(*bbAtt) || bb.context().Err() != nil {
		return previewFile{}
	}
	if bbAtt.TotalBytes > maxInlineDataBytes {
		bb.log.Warn().Int64("totalBytes", bbAtt.TotalBytes).Str("attachmentGUID", bbAtt.GUID).Msg("Skipping oversized rich link preview attachment")
		return previewFile{}
	}
	var preview previewFile
	var err error
	if file == nil {
		// This logs its own failures.
		preview, err = fetchWithAlternate(bb, bbAtt, bb.fetchPreviewAttachment)
	} else if preview, err = readPreviewFile(file); err != nil {
		bb.log.Warn().Err(err).Str("attachmentGUID", bbAtt.GUID).Msg("Failed to read rich link preview attachment")
	} else {
		preview.width, preview.height = bbAtt.Width, bbAtt.Height
	}
	if err != nil {
		return previewFile{}
	}
	declaredMime := preview.mimeType
	if declaredMime == "" {
		declaredMime = bbAtt.MimeType
	}
	preview.mimeType = detectPreviewImageMimeType(declaredMime, preview.data)
	if preview.mimeType == "" {
		return previewFile{}
	}
	return preview
}

// setImageData makes preview the link's image, keeping metadata the payload gave.
func (p *parsedRichLink) setImageData(preview previewFile) {
	image := p.richLink.Image
	if image == nil {
		image = &imessage.RichLinkAsset{}
		p.richLink.Image = image
	}
	image.Source = &imessage.RichLinkAssetSource{Data: preview.data}
	if normalizeImageMimeType(image.MimeType) == "" {
		image.MimeType = preview.mimeType
	}
	if image.Size == nil && preview.width > 0 && preview.height > 0 {
		image.Size = &imessage.RichLinkAssetSize{Width: float64(preview.width), Height: float64(preview.height)}
	}
}

// convertRichLinkAttachments is convertAttachments for a rich link. Preview
// files become nil slots, so Matrix doesn't get raw .pluginPayloadAttachment
// files (and CaptionInMessage doesn't merge the link text onto a preview
// image), and a plain rich-link message has its text at part 0. They are
// downloaded one at a time, only until one gives parsed.richLink its image.
func (bb *blueBubbles) convertRichLinkAttachments(bbAttachments []Attachment, parsed *parsedRichLink, download bool) []imessage.Attachment {
	out := make([]imessage.Attachment, len(bbAttachments))
	previews := make(map[int]bool) // not consumed yet
	for i := range bbAttachments {
		if isListedPreviewAttachment(bbAttachments[i]) {
			previews[i] = true
			continue
		}
		out[i] = bb.convertAttachment(&bbAttachments[i], download)
		// The listing may lack a name that the attachment info has.
		if out[i] != nil && strings.HasSuffix(strings.ToLower(out[i].Name()), pluginPayloadSuffix) {
			previews[i] = true
		}
	}
	// consume removes preview attachment idx, first taking it as the link image
	// if use is set. A payload index never consumes an attachment that isn't a
	// preview.
	consume := func(idx int, use bool) {
		if !previews[idx] {
			return
		}
		delete(previews, idx)
		file, _ := out[idx].(*imessage.LocalFile)
		out[idx] = nil
		if file != nil {
			defer file.Remove()
		}
		if !use || !download {
			return
		}
		if preview := bb.loadPreviewImage(&bbAttachments[idx], file); len(preview.data) > 0 {
			parsed.setImageData(preview)
		}
	}

	consume(parsed.imageSubIdx, true)
	// The site icon isn't bridged, but its attachment is still a preview file.
	consume(parsed.iconSubIdx, false)
	for _, idx := range parsed.extraImageSubIdxs {
		consume(idx, !hasAssetData(parsed.richLink.Image))
	}
	for i := range bbAttachments {
		consume(i, !hasAssetData(parsed.richLink.Image))
	}
	return out
}
