package bluebubbles

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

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

// mayMatchDigits reports whether number could equal digits, or be a suffix of
// it or the reverse, by comparing them from the end. Lookups scan every contact
// and most numbers differ within a digit or two, so this skips normalising them.
func mayMatchDigits(number, digits string) bool {
	for i, j := len(number)-1, len(digits)-1; i >= 0 && j >= 0; i-- {
		switch c := number[i]; {
		case c >= utf8.RuneSelf:
			return true // possibly a non-ASCII digit: leave it to numericOnly
		case c < '0' || c > '9':
		case c != digits[j]:
			return false
		default:
			j--
		}
	}
	return true
}

// contactMatch reports whether contact c has the address exactly, or else which
// of its phone numbers matches by suffix (as with and without a country code).
// The address is either email, trimmed, or numericAddress, from numericOnly.
func contactMatch(c *Contact, email, numericAddress string) (exact bool, suffixNumber string) {
	if email != "" {
		return slices.ContainsFunc(c.Emails, func(e Email) bool {
			return strings.EqualFold(strings.TrimSpace(e.Address), email)
		}), ""
	}
	for _, p := range c.PhoneNumbers {
		if !mayMatchDigits(p.Address, numericAddress) {
			continue
		}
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
// wrong person's name or avatar. The result stays valid after a refresh, which
// replaces bb.contacts and never changes its elements; callers must not either.
func (bb *blueBubbles) matchHandleToContact(address string) *Contact {
	var email, numericAddress string
	if strings.Contains(address, "@") {
		email = strings.TrimSpace(address)
	} else if numericAddress = numericOnly(address); numericAddress == "" {
		return nil
	}

	bb.contactsLock.RLock()
	defer bb.contactsLock.RUnlock()

	type suffixCandidate struct {
		contact       *Contact
		matchedNumber string
	}
	var exactOther *Contact
	var suffixDB, suffixAPI []suffixCandidate
	for i := range bb.contacts {
		c := &bb.contacts[i]
		exact, suffixNumber := contactMatch(c, email, numericAddress)
		switch {
		case exact && c.SourceType == "db":
			return c
		case exact && exactOther == nil:
			exactOther = c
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
		return suffixDB[0].contact
	case len(suffixDB) == 0 && len(suffixAPI) == 1:
		return suffixAPI[0].contact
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

func (bb *blueBubbles) GetContactInfo(identifier string) (resp *imessage.Contact, err error) {
	bb.log.Trace().Str("identifier", identifier).Msg("GetContactInfo")

	contact := bb.matchHandleToContact(identifier)

	bb.log.Trace().Str("identifier", identifier).Bool("matched", contact != nil).Msg("GetContactInfo: lookup result")

	if contact != nil {
		resp = bb.convertBBContactToiMessageContact(contact)
		return resp, nil
	}
	err = errors.New("no contacts found for address")
	bb.log.Debug().Err(err).Str("identifier", identifier).Msg("No contacts matched address, aborting contact retrieval")
	return nil, err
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
