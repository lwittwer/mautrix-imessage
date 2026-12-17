package bluebubbles

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sahilm/fuzzy"

	"go.mau.fi/mautrix-imessage/imessage"
)

func (bb *blueBubbles) contactRefreshLoop() {
	ticker := time.NewTicker(bb.contactRefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-bb.context().Done():
			return
		case <-ticker.C:
			if err := bb.RefreshContactList(); err != nil {
				bb.log.Warn().Err(err).Msg("Failed to periodically refresh contacts from BlueBubbles")
				continue
			}
			if bb.context().Err() != nil {
				return
			}
			bb.bridge.OnContactsRefreshed()
		}
	}
}

// contactMatch reports whether contact c has address exactly, or else which of
// its phone numbers matches address by suffix (as with and without a country
// code).
func contactMatch(c Contact, address string) (exact bool, suffixNumber string) {
	if strings.Contains(address, "@") {
		trimmed := strings.TrimSpace(address)
		return slices.ContainsFunc(c.Emails, func(e Email) bool {
			return strings.EqualFold(strings.TrimSpace(e.Address), trimmed)
		}), ""
	}
	numericAddress := numericOnly(address)
	if numericAddress == "" {
		return false, ""
	}
	for _, p := range c.PhoneNumbers {
		numericPhone := numericOnly(p.Address)
		switch {
		case numericPhone == "":
		case numericPhone == numericAddress:
			return true, ""
		case suffixNumber != "":
		case len(numericPhone) >= 7 && len(numericPhone) <= 15 && strings.HasSuffix(numericAddress, numericPhone),
			// Require at least 10 digits on the incoming address for reverse suffix matching
			// so SMS short codes (e.g. 262966) don't falsely match contacts' phone numbers.
			len(numericAddress) >= 10 && len(numericAddress) <= 15 && strings.HasSuffix(numericPhone, numericAddress):
			suffixNumber = numericPhone
		}
	}
	return false, suffixNumber
}

// matchHandleToContact finds the contact for address. Exact matches beat
// suffix matches, and contacts from the Mac's database ("db") beat others.
// Ambiguous suffix matches stay unresolved, so contact order can't pick the
// wrong person's name or avatar.
func (bb *blueBubbles) matchHandleToContact(address string) *Contact {
	bb.contactsLock.RLock()
	defer bb.contactsLock.RUnlock()

	type suffixCandidate struct {
		contact       Contact
		matchedNumber string
	}
	var exactOther *Contact
	var suffixDB, suffixAPI []suffixCandidate
	for _, c := range bb.contacts {
		exact, suffixNumber := contactMatch(c, address)
		switch {
		case exact && c.SourceType == "db":
			return &c
		case exact && exactOther == nil:
			exactOther = &c
		case exact:
		case suffixNumber != "" && c.SourceType == "db":
			suffixDB = append(suffixDB, suffixCandidate{c, suffixNumber})
		case suffixNumber != "":
			suffixAPI = append(suffixAPI, suffixCandidate{c, suffixNumber})
		}
	}

	switch {
	case exactOther != nil:
		return exactOther
	case len(suffixDB) == 1:
		for _, apiCand := range suffixAPI {
			if apiCand.matchedNumber != suffixDB[0].matchedNumber {
				return nil
			}
		}
		return &suffixDB[0].contact
	case len(suffixDB) == 0 && len(suffixAPI) == 1:
		return &suffixAPI[0].contact
	}
	return nil
}

func (bb *blueBubbles) SearchContactList(input string) ([]*imessage.Contact, error) {
	bb.log.Trace().Str("input", input).Msg("SearchContactList")

	query := strings.ToLower(strings.TrimSpace(input))
	if query == "" {
		return nil, nil
	}

	bb.contactsLock.RLock()
	defer bb.contactsLock.RUnlock()

	var matchedContacts []*imessage.Contact

	for i := range bb.contacts {
		contact := bb.contacts[i]
		contactFields := []string{
			strings.ToLower(contact.FirstName + " " + contact.LastName),
			strings.ToLower(contact.DisplayName),
			strings.ToLower(contact.Nickname),
		}

		for _, phoneNumber := range contact.PhoneNumbers {
			contactFields = append(contactFields, strings.ToLower(phoneNumber.Address))
		}

		for _, email := range contact.Emails {
			contactFields = append(contactFields, strings.ToLower(email.Address))
		}

		matches := fuzzy.Find(query, contactFields)

		if len(matches) > 0 {
			imessageContact := bb.convertBBContactToiMessageContact(&contact)
			matchedContacts = append(matchedContacts, imessageContact)
		}
	}

	return matchedContacts, nil
}

func (bb *blueBubbles) GetContactInfo(identifier string) (*imessage.Contact, error) {
	bb.log.Trace().Str("identifier", identifier).Msg("GetContactInfo")

	contact := bb.matchHandleToContact(identifier)

	bb.log.Trace().Str("identifier", identifier).Bool("matched", contact != nil).Msg("GetContactInfo: lookup result")

	if contact == nil {
		// No saved contact is an ordinary result (short codes, unsaved
		// numbers), not an error. Businesses are named after their chat.
		return bb.businessContact(identifier), nil
	}
	return bb.convertBBContactToiMessageContact(contact), nil
}

// businessContact names a business after its DM chat. RCS Business Messaging
// agents (…@rbm.goog) and Apple Messages for Business (urn:biz:…) are never
// saved contacts, but their chat carries the business's name.
func (bb *blueBubbles) businessContact(identifier string) *imessage.Contact {
	var services []string
	switch lower := strings.ToLower(identifier); {
	case strings.HasSuffix(lower, "@rbm.goog"):
		services = []string{"RCS"}
	case strings.HasPrefix(lower, "urn:biz:"):
		services = []string{"iMessage", "SMS"}
	}
	for _, service := range services {
		// A missing chat is expected, so this is a quiet probe like
		// lookupExistingAnyChat.
		res, err := call[*Chat](bb, apiRequest{method: http.MethodGet, path: "/api/v1/chat/" + service + ";-;" + identifier, client: clientProbe, unlocked: true, quiet: true})
		if err == nil && res.Data != nil && res.Data.DisplayName != "" {
			return &imessage.Contact{Nickname: res.Data.DisplayName}
		}
	}
	return nil
}

func (bb *blueBubbles) GetContactList() (resp []*imessage.Contact, err error) {
	bb.log.Trace().Msg("GetContactList")

	bb.contactsLock.RLock()
	defer bb.contactsLock.RUnlock()

	resp = make([]*imessage.Contact, 0, len(bb.contacts))
	for i := range bb.contacts {
		contact := bb.contacts[i]
		imessageContact := bb.convertBBContactToiMessageContact(&contact)
		resp = append(resp, imessageContact)
	}

	return resp, nil
}

func (bb *blueBubbles) RefreshContactList() error {
	bb.log.Trace().Msg("refreshContactsList")

	bb.contactsRefreshLock.Lock()
	defer bb.contactsRefreshLock.Unlock()

	contactResponse, err := call[[]Contact](bb, apiRequest{
		method: http.MethodGet,
		path:   "/api/v1/contact",
		query:  map[string]string{"extraProperties": "avatar"},
	})
	if err != nil {
		return err
	}

	bb.contactsLock.Lock()
	defer bb.contactsLock.Unlock()
	// Intentionally retain a non-empty cache when BlueBubbles returns zero
	// contacts. This guards against transient macOS Contacts permission outages
	// at the trade-off that a legitimately emptied contact list won't replace
	// the cache until restart. Callers log the returned error.
	if len(contactResponse.Data) == 0 && len(bb.contacts) > 0 {
		return fmt.Errorf("BlueBubbles returned empty contact list, retaining %d cached contacts", len(bb.contacts))
	}
	bb.contacts = contactResponse.Data
	bb.contactsLastRefresh = time.Now()

	return nil
}

func (bb *blueBubbles) convertBBContactToiMessageContact(bbContact *Contact) *imessage.Contact {
	var convertedID string
	var imageData []byte
	var err error

	switch id := bbContact.ID.(type) {
	case string:
		// id is already a string, use it as is
		convertedID = id
	case float64:
		// id is a float, convert it to a string
		convertedID = strconv.FormatFloat(id, 'f', -1, 64)
	case nil:
		convertedID = ""
	default:
		bb.log.Error().Interface("id", id).Msg("Unknown type for contact ID")
		convertedID = ""
	}

	if bbContact.Avatar != nil && *bbContact.Avatar != "" {
		imageData, err = base64.StdEncoding.DecodeString(*bbContact.Avatar)
		if err != nil {
			bb.log.Error().Err(err).Str("DisplayName", bbContact.DisplayName).Msg("Error decoding contact avatar")
		}
	}

	return &imessage.Contact{
		FirstName: bbContact.FirstName,
		LastName:  bbContact.LastName,
		Nickname:  bbContact.DisplayName,
		Phones:    convertPhones(bbContact.PhoneNumbers),
		Emails:    convertEmails(bbContact.Emails),
		UserGUID:  convertedID,
		Avatar:    imageData,
	}
}

func convertPhones(phoneNumbers []PhoneNumber) []string {
	var phones []string
	for _, phone := range phoneNumbers {
		// Convert the phone number format as needed
		phones = append(phones, phone.Address)
	}
	return phones
}

func convertEmails(emails []Email) []string {
	var emailAddresses []string
	for _, email := range emails {
		// Convert the email address format as needed
		emailAddresses = append(emailAddresses, email.Address)
	}
	return emailAddresses
}
