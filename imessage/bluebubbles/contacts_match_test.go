package bluebubbles

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// referenceMatch is the original, unoptimised matcher: it normalises every
// number of every contact. matchHandleToContact must agree with it.
func referenceMatch(contacts []Contact, address string) *Contact {
	match := func(c Contact) (exact bool, suffixNumber string) {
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
				len(numericAddress) >= 10 && len(numericAddress) <= 15 && strings.HasSuffix(numericPhone, numericAddress):
				suffixNumber = numericPhone
			}
		}
		return false, suffixNumber
	}
	type candidate struct {
		contact *Contact
		number  string
	}
	var exactOther *Contact
	var db, api []candidate
	for _, c := range contacts {
		exact, number := match(c)
		switch {
		case exact && c.SourceType == "db":
			return &c
		case exact && exactOther == nil:
			exactOther = &c
		case exact:
		case number != "" && c.SourceType == "db":
			db = append(db, candidate{&c, number})
		case number != "":
			api = append(api, candidate{&c, number})
		}
	}
	switch {
	case exactOther != nil:
		return exactOther
	case len(db) == 1 && !slices.ContainsFunc(api, func(c candidate) bool { return c.number != db[0].number }):
		return db[0].contact
	case len(db) == 0 && len(api) == 1:
		return api[0].contact
	}
	return nil
}

// Random contacts match as they did with referenceMatch. Two digits and a few
// base numbers force shared suffixes, ties, short codes and boundary lengths.
func TestMatchHandleToContactEquivalence(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(1))
	digits := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = "12"[r.Intn(2)]
		}
		return string(b)
	}
	// Case folding includes the Kelvin sign, long s and a titlecase digraph.
	emails := []string{"a@x.com", " A@X.com ", "k@x.com", "\u212a@x.com", "s@x.com", "\u017f@x.com", "\u01c4@x", "\u01c5@x", "\xff@x", "\ufffd@x", "@", ""}
	name := func(c *Contact) string {
		if c == nil {
			return "none"
		}
		return c.FirstName
	}
	matched, missed := 0, 0
	for range 20000 {
		bases := []string{digits(3 + r.Intn(17)), digits(3 + r.Intn(17))}
		number := func() string {
			s := bases[r.Intn(len(bases))]
			switch r.Intn(5) {
			case 0:
				s = s[r.Intn(len(s)):]
			case 1, 2:
				s = digits(1+r.Intn(4)) + s
			}
			switch at := r.Intn(len(s) + 1); r.Intn(8) {
			case 0:
				s = s[:at] + "\u0661" + s[at:] // Arabic-Indic digit one
			case 1:
				s = s[:at] + "\u00a0\xd9" + s[at:] // no-break space, invalid UTF-8
			case 2, 3, 4:
				s = "+" + s[:at] + " (-) " + s[at:]
			case 5:
				s = strings.Repeat("-", r.Intn(2))
			}
			return s
		}
		contacts := make([]Contact, r.Intn(6))
		for i := range contacts {
			c := &contacts[i]
			c.FirstName, c.SourceType = fmt.Sprint(i), []string{"db", "api", ""}[r.Intn(3)]
			for range r.Intn(4) {
				c.PhoneNumbers = append(c.PhoneNumbers, PhoneNumber{Address: number()})
			}
			for range r.Intn(3) {
				c.Emails = append(c.Emails, Email{Address: emails[r.Intn(len(emails))]})
			}
		}
		bb := &blueBubbles{contacts: contacts}
		for range 8 {
			handle := number()
			if r.Intn(4) == 0 {
				handle = emails[r.Intn(len(emails))]
			}
			want, got := name(referenceMatch(contacts, handle)), name(bb.matchHandleToContact(handle))
			if got != want {
				t.Fatalf("%q matched %s, want %s, in %+v", handle, got, want, contacts)
			}
			if want == "none" {
				missed++
			} else {
				matched++
			}
		}
	}
	if matched < 10000 || missed < 10000 {
		t.Fatalf("poor coverage: %d matched, %d missed", matched, missed)
	}
}

// A lookup doesn't allocate per contact. Not parallel: AllocsPerRun counts the
// whole process.
func TestMatchHandleToContactAllocs(t *testing.T) {
	contacts := make([]Contact, 1000)
	for i := range contacts {
		contacts[i].PhoneNumbers = []PhoneNumber{{Address: fmt.Sprintf("+1 (555) 201-%04d", i)}}
	}
	bb := &blueBubbles{contacts: contacts}
	for _, handle := range []string{"+15552029999", "nobody@example.com"} {
		if allocs := testing.AllocsPerRun(10, func() { bb.matchHandleToContact(handle) }); allocs > 10 {
			t.Errorf("looking up %s among %d contacts made %.0f allocations", handle, len(contacts), allocs)
		}
	}
}
