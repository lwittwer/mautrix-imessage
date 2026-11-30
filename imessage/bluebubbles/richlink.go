package bluebubbles

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"

	"github.com/gabriel-vasile/mimetype"

	"go.mau.fi/mautrix-imessage/imessage"
)

const (
	urlBalloonBundleID   = "com.apple.messages.URLBalloonProvider"
	maxArchiveDepth      = 64
	maxArchiveResolveOps = 10000
	maxInlineDataBytes   = 20 * 1024 * 1024
)

var errPreviewAttachmentTooLarge = errors.New("rich link preview attachment exceeds maximum allowed size")

// textContainsURL reports whether text contains at least one valid http:// or https:// URL.
// It intentionally requires an explicit http(s):// scheme rather than matching bare domains
// to avoid false-positive ddScan requests on filenames or dotted tokens.
func textContainsURL(text string) bool {
	for i := 0; i < len(text); i++ {
		schemeLen, ok := hasHTTPSSchemeAt(text, i)
		if !ok {
			continue
		}

		// Ensure the scheme is not part of a longer scheme name (e.g. "foohttp://").
		if i > 0 && isURLSchemeChar(text[i-1]) {
			continue
		}

		end := i + schemeLen
		for end < len(text) {
			b := text[end]
			if b <= ' ' || b == '<' || b == '>' || b == '"' || b == '\'' || b == 0x7f {
				break
			}
			end++
		}

		candidate := trimTrailingURLPunctuation(text[i:end])
		if isValidHTTPURL(candidate) {
			return true
		}

		// Advance past the scheme prefix so we continue scanning any subsequent URLs.
		i += schemeLen - 1
	}
	return false
}

func hasHTTPSSchemeAt(s string, i int) (int, bool) {
	rem := s[i:]
	if len(rem) >= 8 && strings.EqualFold(rem[:8], "https://") {
		return 8, true
	}
	if len(rem) >= 7 && strings.EqualFold(rem[:7], "http://") {
		return 7, true
	}
	return 0, false
}

func isURLSchemeChar(b byte) bool {
	return (b >= 'a' && b <= 'z') ||
		(b >= 'A' && b <= 'Z') ||
		(b >= '0' && b <= '9') ||
		b == '+' || b == '-' || b == '.'
}

func trimTrailingURLPunctuation(raw string) string {
	for len(raw) > 0 {
		last := raw[len(raw)-1]
		switch last {
		case '.', ',', '!', '?', ';', ':', '\'', '"':
			raw = raw[:len(raw)-1]
		case ')':
			if strings.Count(raw, ")") > strings.Count(raw, "(") {
				raw = raw[:len(raw)-1]
				continue
			}
			return raw
		case ']':
			if strings.Count(raw, "]") > strings.Count(raw, "[") {
				raw = raw[:len(raw)-1]
				continue
			}
			return raw
		case '}':
			if strings.Count(raw, "}") > strings.Count(raw, "{") {
				raw = raw[:len(raw)-1]
				continue
			}
			return raw
		default:
			return raw
		}
	}
	return raw
}

func isValidHTTPURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return false
	}
	if u.Host == "" {
		return false
	}
	host := u.Hostname()
	if host == "" {
		return false
	}
	return isValidURLHost(host)
}

func isValidURLHost(host string) bool {
	if net.ParseIP(host) != nil {
		return true
	}
	if strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") || strings.Contains(host, "..") {
		return false
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return false
	}
	for _, label := range labels {
		if label == "" || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
			return false
		}
		for _, r := range label {
			if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '-' {
				return false
			}
		}
	}
	tld := labels[len(labels)-1]
	if strings.HasPrefix(strings.ToLower(tld), "xn--") {
		return len(tld) >= 5
	}
	letterCount := 0
	for _, r := range tld {
		if !unicode.IsLetter(r) {
			return false
		}
		letterCount++
	}
	return letterCount >= 2
}

type parsedRichLink struct {
	richLink          *imessage.RichLink
	imageSubIdx       int
	iconSubIdx        int
	extraImageSubIdxs []int
}

type nsKeyedUnarchiver struct {
	objects    []any
	visiting   map[int]bool
	resolveOps int
}

func balloonBundleIDString(raw any) string {
	if s, ok := raw.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func getArchiveField(m map[string]any, name string) (any, bool) {
	if v, ok := m["$"+name]; ok {
		return v, true
	}
	if v, ok := m[name]; ok {
		return v, true
	}
	return nil, false
}

func asNonNegInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		if n >= 0 {
			return n, true
		}
	case int32:
		if n >= 0 {
			return int(n), true
		}
	case int64:
		if n >= 0 && n <= math.MaxInt {
			return int(n), true
		}
	case uint:
		if n <= math.MaxInt {
			return int(n), true
		}
	case uint32:
		return int(n), true
	case uint64:
		if n <= math.MaxInt {
			return int(n), true
		}
	case float64:
		if !math.IsNaN(n) && !math.IsInf(n, 0) && n >= 0 && n == math.Trunc(n) && n <= float64(math.MaxInt) {
			return int(n), true
		}
	case json.Number:
		if i, err := n.Int64(); err == nil && i >= 0 && i <= math.MaxInt {
			return int(i), true
		}
	}
	return 0, false
}

func asFiniteFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		if !math.IsNaN(n) && !math.IsInf(n, 0) {
			return n, true
		}
	case float32:
		f := float64(n)
		if !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f, true
		}
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case json.Number:
		if f, err := n.Float64(); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f, true
		}
	}
	return 0, false
}

func extractUID(v any) (int, bool) {
	m, ok := v.(map[string]any)
	if !ok || len(m) != 1 {
		return 0, false
	}
	if raw, ok := m["UID"]; ok {
		return asNonNegInt(raw)
	}
	if raw, ok := m["CF$UID"]; ok {
		return asNonNegInt(raw)
	}
	if raw, ok := m["$uid"]; ok {
		return asNonNegInt(raw)
	}
	return 0, false
}

func decodeNodeBuffer(m map[string]any) ([]byte, bool) {
	if t, ok := m["type"].(string); !ok || t != "Buffer" {
		return nil, false
	}
	raw, ok := m["data"].([]any)
	if !ok || len(raw) == 0 || len(raw) > maxInlineDataBytes {
		return nil, false
	}
	out := make([]byte, len(raw))
	for i, elem := range raw {
		b, ok := asNonNegInt(elem)
		if !ok || b > 255 {
			return nil, false
		}
		out[i] = byte(b)
	}
	return out, true
}

func (u *nsKeyedUnarchiver) resolveUID(uid int, depth int) any {
	if depth > maxArchiveDepth || uid < 0 || uid >= len(u.objects) {
		return nil
	}
	if uid == 0 {
		if s, ok := u.objects[0].(string); ok && (s == "$null" || s == "null") {
			return nil
		}
	}
	if u.visiting[uid] {
		return nil
	}
	u.resolveOps++
	if u.resolveOps > maxArchiveResolveOps {
		return nil
	}

	u.visiting[uid] = true
	defer delete(u.visiting, uid)

	return u.resolveValue(u.objects[uid], depth+1)
}

func (u *nsKeyedUnarchiver) resolveValue(v any, depth int) any {
	if v == nil || depth > maxArchiveDepth {
		return nil
	}
	u.resolveOps++
	if u.resolveOps > maxArchiveResolveOps {
		return nil
	}

	if len(u.objects) > 0 {
		if uid, ok := extractUID(v); ok {
			return u.resolveUID(uid, depth)
		}
	}

	switch val := v.(type) {
	case string:
		if val == "$null" {
			return nil
		}
		return val
	case []byte:
		return val
	case []any:
		out := make([]any, 0, len(val))
		for _, item := range val {
			if u.resolveOps > maxArchiveResolveOps {
				break
			}
			out = append(out, u.resolveValue(item, depth+1))
		}
		return out
	case map[string]any:
		return u.resolveMap(val, depth)
	default:
		return val
	}
}

func (u *nsKeyedUnarchiver) resolveClassInfo(m map[string]any, depth int) (string, []string) {
	rawClass, ok := getArchiveField(m, "class")
	if !ok {
		return "", nil
	}
	var classMap map[string]any
	if uid, isUID := extractUID(rawClass); isUID && len(u.objects) > 0 {
		if depth >= maxArchiveDepth || uid < 0 || uid >= len(u.objects) || u.visiting[uid] {
			return "", nil
		}
		u.resolveOps++
		if u.resolveOps > maxArchiveResolveOps {
			return "", nil
		}
		classMap, _ = u.objects[uid].(map[string]any)
	} else {
		classMap, _ = rawClass.(map[string]any)
	}
	if classMap == nil {
		return "", nil
	}

	var className string
	if rawName, ok := getArchiveField(classMap, "classname"); ok {
		className, _ = rawName.(string)
	}
	var classes []string
	if rawClasses, ok := getArchiveField(classMap, "classes"); ok {
		if list, ok := rawClasses.([]any); ok {
			for _, item := range list {
				if s, ok := item.(string); ok && s != "" {
					classes = append(classes, s)
				}
			}
		}
	}
	return className, classes
}

func (u *nsKeyedUnarchiver) resolveMap(m map[string]any, depth int) any {
	if buf, ok := decodeNodeBuffer(m); ok {
		return buf
	}

	className, classHierarchy := u.resolveClassInfo(m, depth)

	// NSURL: NS.relative + NS.base
	if _, hasRel := m["NS.relative"]; hasRel || className == "NSURL" {
		rel, _ := u.resolveValue(m["NS.relative"], depth+1).(string)
		base, _ := u.resolveValue(m["NS.base"], depth+1).(string)
		resolved := resolveNSURL(base, rel)
		if resolved == "" {
			return nil
		}
		return resolved
	}
	if _, hasBase := m["NS.base"]; hasBase {
		base, _ := u.resolveValue(m["NS.base"], depth+1).(string)
		if base == "" {
			return nil
		}
		return base
	}

	// NSDictionary / NSMutableDictionary: NS.keys + NS.objects
	if rawKeys, hasKeys := m["NS.keys"]; hasKeys {
		if rawObjs, hasObjs := m["NS.objects"]; hasObjs {
			keys, keysOK := rawKeys.([]any)
			objs, objsOK := rawObjs.([]any)
			if keysOK && objsOK {
				limit := len(keys)
				if len(objs) < limit {
					limit = len(objs)
				}
				out := make(map[string]any, limit)
				for i := 0; i < limit; i++ {
					if u.resolveOps > maxArchiveResolveOps {
						break
					}
					k, ok := u.resolveValue(keys[i], depth+1).(string)
					if !ok || k == "" {
						continue
					}
					out[k] = u.resolveValue(objs[i], depth+1)
				}
				return out
			}
		}
	}

	// NSArray / NSMutableArray / NSSet: NS.objects without NS.keys
	if rawObjs, hasObjs := m["NS.objects"]; hasObjs {
		if objs, ok := rawObjs.([]any); ok {
			out := make([]any, 0, len(objs))
			for _, item := range objs {
				if u.resolveOps > maxArchiveResolveOps {
					break
				}
				out = append(out, u.resolveValue(item, depth+1))
			}
			return out
		}
	}

	// NSString / NSMutableString: NS.string
	if rawStr, hasStr := m["NS.string"]; hasStr {
		if s, ok := u.resolveValue(rawStr, depth+1).(string); ok {
			return s
		}
	}

	// NSData / NSMutableData: NS.data
	if rawData, hasData := m["NS.data"]; hasData {
		if resolved := u.resolveValue(rawData, depth+1); resolved != nil {
			if b, ok := resolved.([]byte); ok {
				return b
			}
		}
	}

	// NSValue wrapping CGSize: NS.sizeval
	if rawSize, hasSize := m["NS.sizeval"]; hasSize {
		return u.resolveValue(rawSize, depth+1)
	}

	out := make(map[string]any, len(m)+2)
	for k, v := range m {
		if k == "$class" || k == "class" {
			continue
		}
		if u.resolveOps > maxArchiveResolveOps {
			break
		}
		out[k] = u.resolveValue(v, depth+1)
	}
	if className != "" {
		out["$classname"] = className
	}
	if len(classHierarchy) > 0 {
		out["$classes"] = classHierarchy
	}
	return out
}

func resolveNSURL(base, rel string) string {
	base = strings.TrimSpace(base)
	rel = strings.TrimSpace(rel)
	if base == "" {
		return rel
	}
	if rel == "" {
		return base
	}
	baseURL, err := url.Parse(base)
	if err != nil {
		return rel
	}
	relURL, err := url.Parse(rel)
	if err != nil {
		return rel
	}
	return baseURL.ResolveReference(relURL).String()
}

func unarchivePayloadData(payloadData any) map[string]any {
	if payloadData == nil {
		return nil
	}

	root := payloadData
	// BlueBubbles's bplist-parser wraps the root plist object in a single-element array.
	if arr, ok := root.([]any); ok {
		if len(arr) == 0 {
			return nil
		}
		root = arr[0]
	}

	rootMap, ok := root.(map[string]any)
	if !ok || len(rootMap) == 0 {
		return nil
	}

	rawObjects, hasObjects := getArchiveField(rootMap, "objects")
	rawTop, hasTop := getArchiveField(rootMap, "top")
	if hasObjects && hasTop {
		objects, ok := rawObjects.([]any)
		if !ok || len(objects) == 0 {
			return nil
		}
		topMap, ok := rawTop.(map[string]any)
		if !ok || len(topMap) == 0 {
			return nil
		}

		var rootRef any
		if v, ok := topMap["root"]; ok {
			rootRef = v
		} else if v, ok := topMap["$0"]; ok {
			rootRef = v
		} else if v, ok := topMap["richLinkMetadata"]; ok {
			rootRef = v
		} else if len(topMap) == 1 {
			for _, v := range topMap {
				rootRef = v
			}
		} else {
			return nil
		}

		u := &nsKeyedUnarchiver{
			objects:  objects,
			visiting: make(map[int]bool),
		}

		var resolved any
		if uid, ok := extractUID(rootRef); ok {
			resolved = u.resolveUID(uid, 0)
		} else if uid, ok := asNonNegInt(rootRef); ok {
			resolved = u.resolveUID(uid, 0)
		} else {
			resolved = u.resolveValue(rootRef, 0)
		}

		m, _ := resolved.(map[string]any)
		return m
	}

	// Non-keyed / already-unarchived payload map: still normalize through depth-guarded resolver.
	u := &nsKeyedUnarchiver{
		visiting: make(map[int]bool),
	}
	resolved := u.resolveValue(rootMap, 0)
	m, _ := resolved.(map[string]any)
	return m
}

func matchObjectClass(m map[string]any, match func(string) bool) bool {
	if m == nil {
		return false
	}
	if rawName, ok := getArchiveField(m, "classname"); ok {
		if name, ok := rawName.(string); ok && match(name) {
			return true
		}
	}
	if rawClasses, ok := getArchiveField(m, "classes"); ok {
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
	}
	return false
}

func isAppExtensionObject(m map[string]any) bool {
	return matchObjectClass(m, func(name string) bool {
		return strings.HasPrefix(name, "MSMessage") ||
			strings.HasPrefix(name, "CKBrowser") ||
			strings.HasPrefix(name, "PKPeerPayment") ||
			strings.HasPrefix(name, "ETMessage") ||
			strings.HasPrefix(name, "HWHandwriting") ||
			strings.HasPrefix(name, "IMBalloonApp")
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

func parseCGSize(v any) *imessage.RichLinkAssetSize {
	if v == nil {
		return nil
	}
	switch val := v.(type) {
	case string:
		s := strings.TrimSpace(val)
		if !strings.HasPrefix(s, "{") || !strings.HasSuffix(s, "}") {
			return nil
		}
		inner := strings.TrimSpace(s[1 : len(s)-1])
		parts := strings.Split(inner, ",")
		if len(parts) != 2 {
			return nil
		}
		w, errW := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
		h, errH := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
		if errW != nil || errH != nil || math.IsNaN(w) || math.IsInf(w, 0) || math.IsNaN(h) || math.IsInf(h, 0) {
			return nil
		}
		if w <= 0 || h <= 0 {
			return nil
		}
		return &imessage.RichLinkAssetSize{Width: w, Height: h}
	case map[string]any:
		if nested, ok := val["NS.sizeval"]; ok {
			return parseCGSize(nested)
		}
		rawW, hasW := val["width"]
		if !hasW {
			rawW, hasW = val["Width"]
		}
		rawH, hasH := val["height"]
		if !hasH {
			rawH, hasH = val["Height"]
		}
		if !hasW || !hasH {
			return nil
		}
		w, okW := asFiniteFloat(rawW)
		h, okH := asFiniteFloat(rawH)
		if !okW || !okH || w <= 0 || h <= 0 {
			return nil
		}
		return &imessage.RichLinkAssetSize{Width: w, Height: h}
	}
	return nil
}

func stripMimeParams(mime string) string {
	if idx := strings.IndexByte(mime, ';'); idx >= 0 {
		mime = mime[:idx]
	}
	return strings.ToLower(strings.TrimSpace(mime))
}

func normalizeImageMimeType(mime string) string {
	clean := stripMimeParams(mime)
	if strings.HasPrefix(clean, "image/") {
		return clean
	}
	return ""
}

func parseRichLinkAsset(raw any) (*imessage.RichLinkAsset, int) {
	subIdx := -1
	m, ok := raw.(map[string]any)
	if !ok || len(m) == 0 {
		return nil, subIdx
	}

	if rawIdx, ok := m["richLinkImageAttachmentSubstituteIndex"]; ok {
		if idx, ok := asNonNegInt(rawIdx); ok {
			subIdx = idx
		}
	} else if rawIdx, ok := m["richLinkAttachmentSubstituteIndex"]; ok {
		if idx, ok := asNonNegInt(rawIdx); ok {
			subIdx = idx
		}
	}

	asset := &imessage.RichLinkAsset{}

	// MIME type
	if mt := firstNonEmptyString(m, "MIMEType", "mimeType"); mt != "" {
		asset.MimeType = stripMimeParams(mt)
	} else if t := firstNonEmptyString(m, "type"); strings.Contains(t, "/") {
		asset.MimeType = stripMimeParams(t)
	}

	// Accessibility text (direct or nested under properties)
	asset.AccessibilityText = firstNonEmptyString(m, "accessibilityText")
	if props, ok := m["properties"].(map[string]any); ok {
		if asset.AccessibilityText == "" {
			asset.AccessibilityText = firstNonEmptyString(props, "accessibilityText")
		}
		if asset.Size == nil {
			asset.Size = parseCGSize(props["size"])
		}
	}

	// Size
	if asset.Size == nil {
		asset.Size = parseCGSize(m["size"])
	}

	// OriginalURL metadata only (never populate Source with URL-only struct)
	if origURL := firstNonEmptyString(m, "originalURL", "URL", "url"); origURL != "" && isValidHTTPURL(origURL) {
		asset.OriginalURL = origURL
	}

	// Only set Source when inline raw bytes are actually present.
	if inlineData, ok := m["data"].([]byte); ok && len(inlineData) > 0 {
		asset.Source = &imessage.RichLinkAssetSource{Data: inlineData}
	}

	if asset.MimeType == "" && asset.AccessibilityText == "" && asset.OriginalURL == "" && asset.Size == nil && asset.Source == nil {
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
	if (*dst).MimeType == "" && src.MimeType != "" {
		(*dst).MimeType = src.MimeType
	}
	if (*dst).AccessibilityText == "" && src.AccessibilityText != "" {
		(*dst).AccessibilityText = src.AccessibilityText
	}
	if (*dst).OriginalURL == "" && src.OriginalURL != "" {
		(*dst).OriginalURL = src.OriginalURL
	}
	if (*dst).Size == nil && src.Size != nil {
		sz := *src.Size
		(*dst).Size = &sz
	}
	if ((*dst).Source == nil || len((*dst).Source.Data) == 0) && src.Source != nil && len(src.Source.Data) > 0 {
		(*dst).Source = &imessage.RichLinkAssetSource{Data: src.Source.Data}
	}
}

func parseRichLinkPayload(bbMessage Message) *parsedRichLink {
	bundleID := balloonBundleIDString(bbMessage.BalloonBundleID)
	if bundleID != "" && bundleID != urlBalloonBundleID {
		// Skip iMessage app extension / Digital Touch / sticker / payment balloons.
		return nil
	}

	root := unarchivePayloadData(bbMessage.PayloadData)
	if root == nil || isAppExtensionObject(root) {
		return nil
	}

	// Unwrap container objects (e.g. NSDictionary["richLinkMetadata"] -> RichLink -> LPLinkMetadata).
	meta := root
	sawRichLinkWrapper := isRichLinkClassObject(root)
	for depth := 0; depth < 4; depth++ {
		if next, ok := meta["richLinkMetadata"].(map[string]any); ok {
			if isAppExtensionObject(next) {
				return nil
			}
			sawRichLinkWrapper = true
			meta = next
			if isRichLinkClassObject(meta) {
				sawRichLinkWrapper = true
			}
			continue
		}
		if next, ok := meta["metadata"].(map[string]any); ok && isRichLinkClassObject(next) {
			sawRichLinkWrapper = true
			meta = next
			continue
		}
		break
	}
	if isAppExtensionObject(meta) {
		return nil
	}

	rl := &imessage.RichLink{
		OriginalURL:            firstNonEmptyString(meta, "originalURL", "originalUrl"),
		URL:                    firstNonEmptyString(meta, "URL", "url"),
		Title:                  firstNonEmptyString(meta, "title"),
		Summary:                firstNonEmptyString(meta, "summary"),
		SelectedText:           firstNonEmptyString(meta, "selectedText"),
		SiteName:               firstNonEmptyString(meta, "siteName"),
		RelatedURL:             firstNonEmptyString(meta, "relatedURL", "relatedUrl"),
		Creator:                firstNonEmptyString(meta, "creator"),
		CreatorFacebookProfile: firstNonEmptyString(meta, "creatorFacebookProfile"),
		CreatorTwitterUsername: firstNonEmptyString(meta, "creatorTwitterUsername"),
		ItemType:               firstNonEmptyString(meta, "itemType"),
	}

	imageSubIdx := -1
	iconSubIdx := -1
	var extraImageSubIdxs []int

	if imgAsset, idx := parseRichLinkAsset(meta["image"]); imgAsset != nil || idx >= 0 {
		mergeRichLinkAsset(&rl.Image, imgAsset)
		if idx >= 0 {
			imageSubIdx = idx
		}
	}
	if imgMeta, idx := parseRichLinkAsset(meta["imageMetadata"]); imgMeta != nil || idx >= 0 {
		mergeRichLinkAsset(&rl.Image, imgMeta)
		if imageSubIdx < 0 && idx >= 0 {
			imageSubIdx = idx
		}
	}

	if iconAsset, idx := parseRichLinkAsset(meta["icon"]); iconAsset != nil || idx >= 0 {
		mergeRichLinkAsset(&rl.Icon, iconAsset)
		if idx >= 0 {
			iconSubIdx = idx
		}
	}
	if iconMeta, idx := parseRichLinkAsset(meta["iconMetadata"]); iconMeta != nil || idx >= 0 {
		mergeRichLinkAsset(&rl.Icon, iconMeta)
		if iconSubIdx < 0 && idx >= 0 {
			iconSubIdx = idx
		}
	}

	for _, listKey := range []string{"images", "alternateImages"} {
		if rawList, ok := meta[listKey].([]any); ok {
			for _, item := range rawList {
				asset, idx := parseRichLinkAsset(item)
				if idx >= 0 {
					extraImageSubIdxs = append(extraImageSubIdxs, idx)
				}
				if asset != nil {
					rl.Images = append(rl.Images, *asset)
				}
			}
		}
	}

	// Parse specialization metadata (Apple Music, Maps, Podcasts, YouTube, App Store, etc.) as fallback.
	if spec, ok := meta["specialization"].(map[string]any); ok && !isAppExtensionObject(spec) {
		if rl.Title == "" {
			rl.Title = firstNonEmptyString(spec, "title", "name", "song", "album")
		}
		if rl.Summary == "" {
			rl.Summary = firstNonEmptyString(spec, "summary", "subtitle", "caption", "artist", "address", "category")
		}
		if rl.SiteName == "" {
			rl.SiteName = firstNonEmptyString(spec, "siteName", "store", "publisher")
		}
		if rl.Creator == "" {
			rl.Creator = firstNonEmptyString(spec, "creator", "artist", "author")
		}
		if rl.URL == "" {
			rl.URL = firstNonEmptyString(spec, "URL", "url")
		}
		if rl.OriginalURL == "" {
			rl.OriginalURL = firstNonEmptyString(spec, "originalURL", "originalUrl")
		}

		for _, imgKey := range []string{"artwork", "image", "thumbnail", "darkImage", "artworkMetadata", "imageMetadata"} {
			if rawImg, exists := spec[imgKey]; exists {
				asset, idx := parseRichLinkAsset(rawImg)
				if asset != nil {
					mergeRichLinkAsset(&rl.Image, asset)
				}
				if imageSubIdx < 0 && idx >= 0 {
					imageSubIdx = idx
				} else if idx >= 0 && idx != imageSubIdx {
					extraImageSubIdxs = append(extraImageSubIdxs, idx)
				}
			}
		}
		for _, iconKey := range []string{"icon", "iconMetadata"} {
			if rawIcon, exists := spec[iconKey]; exists {
				asset, idx := parseRichLinkAsset(rawIcon)
				if asset != nil {
					mergeRichLinkAsset(&rl.Icon, asset)
				}
				if iconSubIdx < 0 && idx >= 0 {
					iconSubIdx = idx
				} else if idx >= 0 && idx != iconSubIdx {
					extraImageSubIdxs = append(extraImageSubIdxs, idx)
				}
			}
		}
	}

	if rl.URL == "" && rl.OriginalURL != "" {
		rl.URL = rl.OriginalURL
	} else if rl.OriginalURL == "" && rl.URL != "" {
		rl.OriginalURL = rl.URL
	}

	hasMetadata := rl.URL != "" || rl.OriginalURL != "" || rl.Title != "" || rl.Summary != "" || rl.SelectedText != "" || rl.SiteName != ""
	if !hasMetadata {
		return nil
	}

	// If neither URLBalloonProvider nor RichLink/LPLinkMetadata class was present, require an HTTP(S) URL
	// so unrelated non-URL payloadData blobs are not misclassified as rich links.
	if bundleID == "" && !sawRichLinkWrapper && !isValidHTTPURL(rl.URL) && !isValidHTTPURL(rl.OriginalURL) {
		return nil
	}

	return &parsedRichLink{
		richLink:          rl,
		imageSubIdx:       imageSubIdx,
		iconSubIdx:        iconSubIdx,
		extraImageSubIdxs: extraImageSubIdxs,
	}
}

func isRichLinkPreviewAttachment(bbAtt Attachment, downloaded *imessage.Attachment) bool {
	if bbAtt.HideAttachment {
		return true
	}
	if strings.HasSuffix(strings.ToLower(bbAtt.TransferName), ".pluginpayloadattachment") {
		return true
	}
	if strings.Contains(strings.ToLower(bbAtt.UTI), "pluginpayloadattachment") {
		return true
	}
	if downloaded != nil && strings.HasSuffix(strings.ToLower(downloaded.FileName), ".pluginpayloadattachment") {
		return true
	}
	return false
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
	if m := mimetype.Detect(data); m != nil && strings.HasPrefix(m.String(), "image/") {
		return stripMimeParams(m.String())
	}
	return ""
}

func setRichLinkAssetData(asset **imessage.RichLinkAsset, data []byte, mimeType string, width, height int64) {
	if len(data) == 0 {
		return
	}
	if *asset == nil {
		*asset = &imessage.RichLinkAsset{}
	}
	(*asset).Source = &imessage.RichLinkAssetSource{Data: data}
	if mimeType != "" && normalizeImageMimeType((*asset).MimeType) == "" {
		(*asset).MimeType = mimeType
	}
	if (*asset).Size == nil && width > 0 && height > 0 {
		(*asset).Size = &imessage.RichLinkAssetSize{
			Width:  float64(width),
			Height: float64(height),
		}
	}
}

func readFileCapped(path string, maxBytes int64) ([]byte, error) {
	if strings.HasPrefix(path, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, fmt.Errorf("failed to get home directory: %w", err)
		}
		path = filepath.Join(home, path[2:])
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	if info, err := f.Stat(); err == nil && info.Size() > maxBytes {
		return nil, errPreviewAttachmentTooLarge
	}

	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, errPreviewAttachmentTooLarge
	}
	return data, nil
}

func (bb *blueBubbles) readAndDeletePreviewAttachment(bbAtt Attachment, att *imessage.Attachment) ([]byte, string) {
	if att == nil {
		return nil, ""
	}
	defer func() {
		if att.IsTemp && att.PathOnDisk != "" {
			if err := att.Delete(); err != nil && !errors.Is(err, os.ErrNotExist) {
				bb.log.Warn().Err(err).Str("path", att.PathOnDisk).Str("attachmentGUID", att.GUID).Msg("Failed to delete consumed rich link preview temp file")
			}
		}
	}()

	if att.DownloadError != "" || att.PathOnDisk == "" {
		return nil, ""
	}

	if bbAtt.TotalBytes > maxInlineDataBytes {
		bb.log.Warn().Int64("totalBytes", bbAtt.TotalBytes).Int("maxBytes", maxInlineDataBytes).Str("attachmentGUID", att.GUID).Msg("Skipping oversized rich link preview attachment")
		return nil, ""
	}

	data, err := readFileCapped(att.PathOnDisk, maxInlineDataBytes)
	if err != nil {
		if errors.Is(err, errPreviewAttachmentTooLarge) {
			bb.log.Warn().Int("maxBytes", maxInlineDataBytes).Str("path", att.PathOnDisk).Str("attachmentGUID", att.GUID).Msg("Skipping oversized rich link preview attachment")
		} else {
			bb.log.Warn().Err(err).Str("path", att.PathOnDisk).Str("attachmentGUID", att.GUID).Msg("Failed to read rich link preview attachment")
		}
		return nil, ""
	}
	if len(data) == 0 {
		return nil, ""
	}

	declaredMime := att.MimeType
	if declaredMime == "" {
		declaredMime = bbAtt.MimeType
	}
	mimeType := detectPreviewImageMimeType(declaredMime, data)
	if mimeType == "" {
		return nil, ""
	}
	return data, mimeType
}

func (bb *blueBubbles) applyRichLinkAttachments(bbMessage Message, parsed *parsedRichLink, message *imessage.Message) {
	if parsed == nil || parsed.richLink == nil {
		return
	}

	message.RichLink = parsed.richLink

	if len(bbMessage.Attachments) == 0 || len(message.Attachments) == 0 {
		return
	}

	consumed := make(map[int]bool)

	// Pass 1: apply preview attachments explicitly referenced by richLinkImageAttachmentSubstituteIndex.
	// Always require isRichLinkPreviewAttachment so a payload index can never delete a real user attachment.
	var cachedImgIdx = -1
	var cachedImgData []byte
	var cachedImgMime string

	if parsed.imageSubIdx >= 0 && parsed.imageSubIdx < len(message.Attachments) && parsed.imageSubIdx < len(bbMessage.Attachments) {
		idx := parsed.imageSubIdx
		bbAtt := bbMessage.Attachments[idx]
		if isRichLinkPreviewAttachment(bbAtt, message.Attachments[idx]) {
			data, mimeType := bb.readAndDeletePreviewAttachment(bbAtt, message.Attachments[idx])
			if len(data) > 0 {
				setRichLinkAssetData(&parsed.richLink.Image, data, mimeType, bbAtt.Width, bbAtt.Height)
				cachedImgIdx = idx
				cachedImgData = data
				cachedImgMime = mimeType
			}
			consumed[idx] = true
		}
	}

	if parsed.iconSubIdx >= 0 && parsed.iconSubIdx < len(message.Attachments) && parsed.iconSubIdx < len(bbMessage.Attachments) {
		idx := parsed.iconSubIdx
		bbAtt := bbMessage.Attachments[idx]
		if isRichLinkPreviewAttachment(bbAtt, message.Attachments[idx]) {
			if idx == cachedImgIdx && len(cachedImgData) > 0 {
				setRichLinkAssetData(&parsed.richLink.Icon, cachedImgData, cachedImgMime, bbAtt.Width, bbAtt.Height)
			} else if !consumed[idx] {
				data, mimeType := bb.readAndDeletePreviewAttachment(bbAtt, message.Attachments[idx])
				if len(data) > 0 {
					setRichLinkAssetData(&parsed.richLink.Icon, data, mimeType, bbAtt.Width, bbAtt.Height)
				}
			}
			consumed[idx] = true
		}
	}

	for _, idx := range parsed.extraImageSubIdxs {
		if idx >= 0 && idx < len(message.Attachments) && idx < len(bbMessage.Attachments) && !consumed[idx] {
			bbAtt := bbMessage.Attachments[idx]
			if !isRichLinkPreviewAttachment(bbAtt, message.Attachments[idx]) {
				continue
			}
			data, mimeType := bb.readAndDeletePreviewAttachment(bbAtt, message.Attachments[idx])
			if len(data) > 0 && (parsed.richLink.Image == nil || parsed.richLink.Image.Source == nil || len(parsed.richLink.Image.Source.Data) == 0) {
				setRichLinkAssetData(&parsed.richLink.Image, data, mimeType, bbAtt.Width, bbAtt.Height)
			}
			consumed[idx] = true
		}
	}

	// Pass 2: consume any remaining .pluginPayloadAttachment / hidden preview attachments.
	for i := 0; i < len(message.Attachments) && i < len(bbMessage.Attachments); i++ {
		if consumed[i] {
			continue
		}
		bbAtt := bbMessage.Attachments[i]
		att := message.Attachments[i]
		if !isRichLinkPreviewAttachment(bbAtt, att) {
			continue
		}

		data, mimeType := bb.readAndDeletePreviewAttachment(bbAtt, att)
		consumed[i] = true
		if len(data) == 0 {
			continue
		}

		if parsed.richLink.Image == nil || parsed.richLink.Image.Source == nil || len(parsed.richLink.Image.Source.Data) == 0 {
			setRichLinkAssetData(&parsed.richLink.Image, data, mimeType, bbAtt.Width, bbAtt.Height)
		} else if parsed.richLink.Icon == nil || parsed.richLink.Icon.Source == nil || len(parsed.richLink.Icon.Source.Data) == 0 {
			setRichLinkAssetData(&parsed.richLink.Icon, data, mimeType, bbAtt.Width, bbAtt.Height)
		}
	}

	// Pass 3: exclude consumed preview attachments from message.Attachments so Matrix does
	// not receive raw duplicate .pluginPayloadAttachment files (and CaptionInMessage does not
	// merge the URL text onto a preview image and drop com.beeper.linkpreviews).
	// Intentionally compacts remaining attachments so plain rich-link messages place the text
	// at part 0 (note: this shifts part indices relative to chat.db's raw attachment list,
	// which means edits to rich-link messages bridged before this change may miss their old part).
	if len(consumed) > 0 {
		remaining := make([]*imessage.Attachment, 0, len(message.Attachments)-len(consumed))
		for i, att := range message.Attachments {
			if !consumed[i] {
				remaining = append(remaining, att)
			}
		}
		if len(remaining) == 0 {
			message.Attachments = nil
		} else {
			message.Attachments = remaining
		}
	}
}
