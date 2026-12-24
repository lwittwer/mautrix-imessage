package bluebubbles

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"unicode/utf16"

	"go.mau.fi/mautrix-imessage/imessage"
)

// Replies sent from Apple Fitness (the Activity app) carry a breadcrumb:
// Messages shows "Brian completed a workout." above the reply. The reply's
// text ends in a marker character (U+FFFD) whose attributedBody run holds a
// template such as "$(kIMTranscriptPluginBreadcrumbTextReceiverIdentifier)
// completed a workout." under breadcrumbMarkerAttribute.
//
// Messages also stores the template as a standalone row of associated
// message type 3 pointing at the reply. That row can be linked to every chat
// with the handle (SMS, iMessage, RCS), so routing it by its first chat posts
// the raw template to the wrong portal, creating that portal if needed. It
// repeats what the reply's own breadcrumb says, so it isn't bridged.
const (
	breadcrumbMarkerAttribute = "__kIMBreadcrumbTextMarkerAttributeName"
	// breadcrumbPlaceholderPrefix starts every breadcrumb placeholder.
	breadcrumbPlaceholderPrefix   = "$(kIMTranscriptPluginBreadcrumbText"
	breadcrumbReceiverPlaceholder = "$(kIMTranscriptPluginBreadcrumbTextReceiverIdentifier)"
	// associatedTypeBreadcrumb is the associated message type of the
	// standalone breadcrumb row. Business Chat responses use it too, with
	// ordinary text, so the type alone doesn't identify a breadcrumb row.
	associatedTypeBreadcrumb = "3"
	// breadcrumbFallbackName stands in for a person without a known name or
	// address.
	breadcrumbFallbackName = "Someone"
)

// AttributedBody is one attributed string of a message's attributedBody.
type AttributedBody struct {
	String string          `json:"string"`
	Runs   []AttributedRun `json:"runs"`
}

// AttributedRun is a range of an attributed string, in UTF-16 code units
// ([location, length]), and its attributes.
type AttributedRun struct {
	Range      []int          `json:"range"`
	Attributes map[string]any `json:"attributes"`
}

// AttrBodies is a message's attributedBody. It's decoded leniently: an
// unexpected shape leaves it empty rather than failing the whole message.
type AttrBodies []AttributedBody

func (a *AttrBodies) UnmarshalJSON(data []byte) error {
	*a = nil
	trimmed := bytes.TrimSpace(data)
	switch {
	case len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")):
	case trimmed[0] == '[':
		var list []AttributedBody
		if json.Unmarshal(trimmed, &list) == nil {
			*a = list
		}
	case trimmed[0] == '{':
		var one AttributedBody
		if json.Unmarshal(trimmed, &one) == nil {
			*a = AttrBodies{one}
		}
	}
	return nil
}

// isBreadcrumbRow reports whether raw is the standalone breadcrumb row of a
// Fitness reply. Its text can be NULL in chat.db with the template only in
// attributedBody, from which BlueBubbles usually fills it in.
func isBreadcrumbRow(raw Message) bool {
	if strings.TrimSpace(string(raw.AssociatedMessageType)) != associatedTypeBreadcrumb {
		return false
	}
	text := strings.TrimSpace(raw.Text)
	if text == "" && len(raw.AttributedBody) > 0 {
		text = strings.TrimSpace(raw.AttributedBody[0].String)
	}
	// Contains, not HasPrefix: in other languages the placeholder can come
	// later (e.g. Spanish "¡$(…"). The token is internal to Messages, so
	// Business Chat rows don't carry it.
	return strings.Contains(text, breadcrumbPlaceholderPrefix)
}

// breadcrumbReplyGUID returns the GUID of the reply breadcrumb row raw
// points at.
func breadcrumbReplyGUID(raw Message) string {
	target, err := imessage.ParseTapbackTarget(raw.AssociatedMessageGUID)
	if err != nil {
		// An unprefixed target is the GUID of the whole message.
		return raw.AssociatedMessageGUID
	}
	return target.GUID
}

// breadcrumbMarker is the breadcrumb of a reply: the marker's value, and the
// UTF-16 range of the marker in the reply's text.
type breadcrumbMarker struct {
	// value is a template with breadcrumbPlaceholderPrefix, or in the older
	// shape the reply's own text.
	value string
	// start and end bound the marker in the reply's text, in UTF-16 code
	// units. end is 0 if the marker can't be located safely.
	start, end int
}

// findBreadcrumb returns the breadcrumb raw's attributedBody marks, if any.
func findBreadcrumb(raw Message) (breadcrumbMarker, bool) {
	for _, body := range raw.AttributedBody {
		for _, run := range body.Runs {
			value, _ := run.Attributes[breadcrumbMarkerAttribute].(string)
			if strings.TrimSpace(value) == "" {
				continue
			}
			marker := breadcrumbMarker{value: value}
			// Only a range over marker characters of this very text is
			// removed, so no reply text is lost if the shapes differ.
			if len(run.Range) == 2 && body.String == raw.Text {
				start, length := run.Range[0], run.Range[1]
				units := utf16.Encode([]rune(raw.Text))
				// Overflow-safe for malformed sizes.
				if start >= 0 && length > 0 && start <= len(units) && length <= len(units)-start && onlyMarkerUnits(units[start:start+length]) {
					marker.start, marker.end = start, start+length
				}
			}
			return marker, true
		}
	}
	return breadcrumbMarker{}, false
}

// onlyMarkerUnits reports whether units are all marker characters: U+FFFD as
// seen from Fitness, or the U+FFFC object replacement character.
func onlyMarkerUnits(units []uint16) bool {
	for _, u := range units {
		if u != 0xFFFD && u != 0xFFFC {
			return false
		}
	}
	return true
}

// textWithBreadcrumb returns raw's text with its breadcrumb, if it has one,
// rendered above it: the marker is removed and "Brian completed a workout."
// is put on its own line first. Text outside the marker is kept as is.
//
// In an older shape, still sent by some devices, the whole text is the
// marker, which holds the reply itself, and only the standalone row has the
// template. That row is looked up; without it the reply has no context line.
// Messages nearly always writes the row first (54 of 55 replies on one host;
// the other row came 82 ms later), so a miss on a live reply isn't retried,
// which would stall the websocket reader or need a later edit.
func (bb *blueBubbles) textWithBreadcrumb(raw Message) string {
	marker, ok := findBreadcrumb(raw)
	if !ok {
		return raw.Text
	}
	body := raw.Text
	if marker.end > 0 {
		units := utf16.Encode([]rune(body))
		body = string(utf16.Decode(append(units[:marker.start:marker.start], units[marker.end:]...)))
	}
	template := marker.value
	if !strings.Contains(template, breadcrumbPlaceholderPrefix) {
		if marker.end == 0 || strings.TrimSpace(body) != "" {
			// Not the older shape: leave the text alone.
			return raw.Text
		}
		body = marker.value
		template = bb.breadcrumbTemplateFor(raw.GUID)
	}
	context, ok := bb.renderBreadcrumb(raw, template)
	switch {
	case !ok:
		return body
	case strings.TrimSpace(body) == "":
		return context
	default:
		return context + "\n" + body
	}
}

// breadcrumbLookupStatement matches rows pointing at a reply.
const breadcrumbLookupStatement = "message.associated_message_guid IN (:guid, :partGuid, :bpGuid)"

// breadcrumbTemplateFor fetches the template of the standalone breadcrumb row
// pointing at reply guid, or "" if there is none or the lookup fails.
func (bb *blueBubbles) breadcrumbTemplateFor(guid string) string {
	if guid == "" {
		return ""
	}
	res, err := call[[]Message](bb, apiRequest{
		method: http.MethodPost,
		path:   "/api/v1/message/query",
		body: MessageQueryRequest{
			// No chatGuid: the row may be linked to other chats than the reply.
			Limit: 5,
			With:  []MessageQueryWith{},
			Sort:  MessageQuerySortDesc,
			Where: []MessageQueryWhere{
				// Every form breadcrumbReplyGUID reads, though only the bare
				// GUID has been seen.
				{Statement: breadcrumbLookupStatement, Args: map[string]any{"guid": guid, "partGuid": "p:0/" + guid, "bpGuid": "bp:" + guid}},
				{Statement: "message.associated_message_type = 3", Args: map[string]any{}},
			},
		},
		unlocked: true,
		quiet:    true,
	})
	if err != nil {
		bb.log.Debug().Err(err).Str("guid", guid).Msg("Failed to look up the Fitness breadcrumb row of a reply")
		return ""
	}
	for _, m := range res.Data {
		if isBreadcrumbRow(m) {
			return strings.TrimSpace(m.Text)
		}
	}
	return ""
}

// renderBreadcrumb fills in template's receiver placeholder, or reports false
// if it has a placeholder it doesn't know (only the receiver has been seen).
func (bb *blueBubbles) renderBreadcrumb(raw Message, template string) (string, bool) {
	// Checked before filling in the name, which may itself contain "$(".
	if strings.Contains(strings.ReplaceAll(template, breadcrumbReceiverPlaceholder, ""), "$(") {
		return "", false
	}
	out := strings.TrimSpace(strings.ReplaceAll(template, breadcrumbReceiverPlaceholder, bb.breadcrumbReceiver(raw)))
	return out, out != ""
}

// breadcrumbReceiver names the receiver of reply raw: me ("You") when they
// sent it, else the other person in raw's chat by their contact's first name,
// their address, or breadcrumbFallbackName.
func (bb *blueBubbles) breadcrumbReceiver(raw Message) string {
	if !raw.IsFromMe {
		return "You"
	}
	// The handle is always the other person.
	address := strings.TrimSpace(raw.Handle.Address)
	if address == "" && len(raw.Chats) > 0 {
		if id := imessage.ParseIdentifier(raw.Chats[0].GUID); !id.IsGroup {
			address = strings.TrimSpace(id.LocalID)
		}
	}
	if address == "" {
		return breadcrumbFallbackName
	}
	if contact := bb.matchHandleToContact(address); contact != nil {
		for _, name := range []string{contact.FirstName, contact.DisplayName, contact.Nickname, contact.LastName} {
			if name = strings.TrimSpace(name); name != "" {
				return name
			}
		}
	}
	return address
}
