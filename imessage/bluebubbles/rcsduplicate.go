package bluebubbles

import (
	"slices"

	"go.mau.fi/mautrix-imessage/imessage"
)

// fileTransferAttribute is the attributedBody attribute holding the GUID of
// the attachment shown at a run.
const fileTransferAttribute = "__kIMFileTransferGUIDAttributeName"

// referencedAttachments returns the distinct attachment GUIDs that raw's
// attributedBody shows.
func referencedAttachments(raw Message) []string {
	var guids []string
	for _, body := range raw.AttributedBody {
		for _, run := range body.Runs {
			guid, _ := run.Attributes[fileTransferAttribute].(string)
			if guid != "" && !slices.Contains(guids, guid) {
				guids = append(guids, guid)
			}
		}
	}
	return guids
}

// collapseRCSDuplicate returns raw's attachments with the duplicate of an RCS
// photo marked, so that only one copy is bridged.
//
// iCloud sync often leaves two rows for the one attachment of an RCS message,
// and attributedBody shows only one of them. Either can be the one whose file
// is on the Mac (transfer state 5), so that one is kept; otherwise the shown
// one is. The kept row takes the shown row's slot, and the other slot stays,
// so that rich-link indices still line up.
//
// If the sizes differ, the shown row is usually a downscaled copy of the
// other, so with both files on the Mac the larger one is kept. With neither
// there, the pair is left alone: which one can still be fetched is unknown.
//
// With both files on the Mac, the dropped row becomes the kept row's
// alternate, in case the kept one can't be downloaded after all.
func collapseRCSDuplicate(raw Message) []Attachment {
	service := raw.Handle.Service
	if service == "" && len(raw.Chats) > 0 {
		// Messages from me can have no handle.
		service = imessage.ParseIdentifier(raw.Chats[0].GUID).Service
	}
	if service != "RCS" || raw.ItemType != itemTypeMessage || len(raw.Attachments) != 2 {
		return raw.Attachments
	}
	a, b := raw.Attachments[0], raw.Attachments[1]
	if a.HideAttachment || b.HideAttachment || a.GUID == b.GUID ||
		a.TransferName == "" || a.TransferName != b.TransferName || a.MimeType != b.MimeType {
		return raw.Attachments
	}
	refs := referencedAttachments(raw)
	if len(refs) != 1 {
		return raw.Attachments
	}
	shown := slices.IndexFunc(raw.Attachments, func(att Attachment) bool { return att.GUID == refs[0] })
	if shown < 0 {
		return raw.Attachments
	}
	other := 1 - shown
	shownOnMac := raw.Attachments[shown].TransferState == transferStateFinished
	otherOnMac := raw.Attachments[other].TransferState == transferStateFinished
	keepOther := otherOnMac && !shownOnMac
	if shownOnMac == otherOnMac && a.TotalBytes != b.TotalBytes {
		if !shownOnMac {
			return raw.Attachments
		}
		keepOther = raw.Attachments[other].TotalBytes > raw.Attachments[shown].TotalBytes
	}
	// A copy: raw.Attachments is shared with the caller.
	out := slices.Clone(raw.Attachments)
	if keepOther {
		out[shown], out[other] = out[other], out[shown]
	}
	if shownOnMac && otherOnMac {
		alternate := out[other]
		alternate.onlyIfOnMac = true
		out[shown].alternate = &alternate
	}
	out[other].duplicate = true
	return out
}
