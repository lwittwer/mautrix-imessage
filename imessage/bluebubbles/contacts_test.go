package bluebubbles

import (
	"bytes"
	"encoding/base64"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestConvertContact(t *testing.T) {
	t.Parallel()
	bb, _ := newTestConnector(t)
	if c := bb.convertBBContactToiMessageContact(&Contact{FirstName: "Alice", ID: float64(42)}); c.UserGUID != "42" || len(c.Avatar) != 0 {
		t.Fatalf("contact without avatar: %+v", c)
	}
	encoded := base64.StdEncoding.EncodeToString([]byte("fake-png-bytes"))
	if c := bb.convertBBContactToiMessageContact(&Contact{FirstName: "Bob", Avatar: &encoded, ID: "bob-1"}); string(c.Avatar) != "fake-png-bytes" {
		t.Fatalf("expected the avatar decoded, got %q", c.Avatar)
	}
}

func TestMatchHandleToContact(t *testing.T) {
	t.Parallel()
	contact := func(name, source string, phones ...string) Contact {
		c := Contact{FirstName: name, SourceType: source}
		for _, p := range phones {
			if strings.Contains(p, "@") {
				c.Emails = append(c.Emails, Email{Address: p})
			} else {
				c.PhoneNumbers = append(c.PhoneNumbers, PhoneNumber{Address: p})
			}
		}
		return c
	}
	var (
		apiLocal    = contact("API", "api", "(555) 123-4567", "Alice@Example.com")
		dbIntl      = contact("DB", "db", "+1 555-123-4567")
		shortTarget = contact("ShortCode", "db", "+1 (555) 126-2966")
		dbSuffix    = contact("Suffix", "db", "555-123-4567")
		dbExact     = contact("Exact", "db", "+1 (555) 123-4567")
		apiSuffix   = contact("SuffixAPI", "api", "555-123-4567")
		apiExact    = contact("ExactAPI", "api", "+1 555-123-4567")
		ukDBSuffix  = contact("UK", "db", "+44 2125550100")
		usAPIExact  = contact("US", "api", "2125550100")
		usDBExact   = contact("USDB", "db", "212-555-0100")
		usDBSuffix  = contact("USDBSuffix", "db", "+1 2125550100")
		usAPISuffix = contact("USAPI", "api", "+1 2125550100")
		ukAPISuffix = contact("UKAPI", "api", "+44 2125550100")
	)
	cases := []struct {
		name     string
		contacts []Contact
		handle   string
		want     string // FirstName, or "" for no match
	}{
		{"db wins over api for the same number", []Contact{apiLocal, dbIntl}, "+15551234567", "DB"},
		{"exact api beats db suffix", []Contact{apiLocal, dbIntl}, "5551234567", "API"},
		{"unambiguous suffix", []Contact{shortTarget}, "5551262966", "ShortCode"},
		// SMS short codes must not match a contact whose number ends in them.
		{"short code", []Contact{shortTarget}, "262966", ""},
		{"email ignores case", []Contact{apiLocal, dbIntl}, "alice@example.com", "API"},
		{"not a phone number", []Contact{apiLocal, dbIntl}, "not-a-phone", ""},
		{"db exact after suffix", []Contact{dbSuffix, dbExact}, "+15551234567", "Exact"},
		{"db exact before suffix", []Contact{dbExact, dbSuffix}, "+15551234567", "Exact"},
		{"api exact after suffix", []Contact{apiSuffix, apiExact}, "+15551234567", "ExactAPI"},
		{"api exact before suffix", []Contact{apiExact, apiSuffix}, "+15551234567", "ExactAPI"},
		{"api exact after db suffix", []Contact{ukDBSuffix, usAPIExact}, "2125550100", "US"},
		{"api exact before db suffix", []Contact{usAPIExact, ukDBSuffix}, "2125550100", "US"},
		{"db breaks an exact tie, api first", []Contact{usAPIExact, usDBExact}, "2125550100", "USDB"},
		{"db breaks an exact tie, db first", []Contact{usDBExact, usAPIExact}, "2125550100", "USDB"},
		{"ambiguous db suffixes", []Contact{ukDBSuffix, usDBSuffix}, "2125550100", ""},
		{"ambiguous db suffixes reversed", []Contact{usDBSuffix, ukDBSuffix}, "2125550100", ""},
		{"ambiguous api suffixes", []Contact{ukAPISuffix, usAPISuffix}, "2125550100", ""},
		{"ambiguous api suffixes reversed", []Contact{usAPISuffix, ukAPISuffix}, "2125550100", ""},
		{"ambiguous mixed suffixes", []Contact{ukDBSuffix, usAPISuffix}, "2125550100", ""},
		{"ambiguous mixed suffixes reversed", []Contact{usAPISuffix, ukDBSuffix}, "2125550100", ""},
	}
	bb, _ := newTestConnector(t)
	for _, tc := range cases {
		bb.contacts = tc.contacts
		got := ""
		if c := bb.matchHandleToContact(tc.handle); c != nil {
			got = c.FirstName
		}
		if got != tc.want {
			t.Errorf("%s: matched %q, want %q", tc.name, got, tc.want)
		}
	}

	// GetContactInfo returns the matched contact, avatar and all.
	avatar := base64.StdEncoding.EncodeToString([]byte("exact"))
	exact := dbExact
	exact.LastName, exact.Avatar = "Match", &avatar
	bb.contacts = []Contact{dbSuffix, exact}
	if info, err := bb.GetContactInfo("+15551234567"); err != nil || info.Name() != "Exact Match" || string(info.Avatar) != "exact" {
		t.Errorf("GetContactInfo: %+v, %v", info, err)
	}
	bb.contacts = []Contact{apiLocal}
	if found, err := bb.SearchContactList("  alice@example.com  "); err != nil || len(found) != 1 {
		t.Errorf("SearchContactList with spaces: %d results, %v", len(found), err)
	}
}

func TestGetContactInfoTraceLogOmitsAvatar(t *testing.T) {
	t.Parallel()
	bb, _ := newTestConnector(t)
	var logs bytes.Buffer
	bb.log = zerolog.New(&logs).Level(zerolog.TraceLevel)
	avatar := base64.StdEncoding.EncodeToString([]byte("SENSITIVE_AVATAR_BYTES_BLOB"))
	bb.contacts = []Contact{{ID: "c1", FirstName: "Alice", Avatar: &avatar, PhoneNumbers: []PhoneNumber{{Address: "+15551234567"}}}}
	if _, err := bb.GetContactInfo("+15551234567"); err != nil {
		t.Fatal(err)
	}
	if info, err := bb.GetContactInfo("+15550000000"); info != nil || err != nil {
		t.Fatalf("expected no contact and no error for an unknown handle, got %+v, %v", info, err)
	}
	logged := logs.String()
	if strings.Contains(logged, avatar) || !strings.Contains(logged, `"matched":true`) || !strings.Contains(logged, `"matched":false`) {
		t.Fatalf("unexpected trace log:\n%s", logged)
	}
}

func alice(lastName string) []Contact {
	return []Contact{{ID: "c1", FirstName: "Alice", LastName: lastName, PhoneNumbers: []PhoneNumber{{Address: "+15551234567"}}}}
}

// A failed or empty refresh keeps the cached contacts, rather than wiping
// every name when BlueBubbles has an outage.
func TestRefreshContactListKeepsCacheOnFailure(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	bb, _ := f.connector()
	steps := []struct {
		name    string
		route   bbRoute
		wantErr bool
	}{
		{"empty with an empty cache", reply([]Contact{}), false},
		{"populated", reply(alice("Cached")), false},
		{"empty with a populated cache", reply([]Contact{}), true},
		{"server error", fail(http.StatusInternalServerError, "internal error"), true},
	}
	var refreshed time.Time
	for _, step := range steps {
		f.on("GET /api/v1/contact", step.route)
		if err := bb.RefreshContactList(); (err != nil) != step.wantErr {
			t.Fatalf("%s: got %v", step.name, err)
		}
		if step.name == "populated" {
			refreshed = bb.contactsLastRefresh
		}
	}
	info, err := bb.GetContactInfo("+15551234567")
	if err != nil || info.Name() != "Alice Cached" || !bb.contactsLastRefresh.Equal(refreshed) {
		t.Fatalf("expected the cache kept, got %+v, %v", info, err)
	}
}

// Refreshes run one at a time, and lookups use the cache meanwhile.
func TestRefreshContactListSerialized(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	var inFlight, peak, calls atomic.Int32
	firstStarted, releaseFirst := make(chan struct{}), make(chan struct{})
	f.on("GET /api/v1/contact", func(*bbRequest) (int, any) {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for prev := peak.Load(); cur > prev && !peak.CompareAndSwap(prev, cur); prev = peak.Load() {
		}
		if calls.Add(1) == 1 {
			close(firstStarted)
			<-releaseFirst
			return http.StatusOK, alice("V2")
		}
		return http.StatusOK, alice("V3")
	})
	bb, _ := f.connector()
	bb.contacts = alice("V1")

	errs := make(chan error, 2)
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	defer release()
	go func() { errs <- bb.RefreshContactList() }()
	waitFor(t, firstStarted, "the first refresh")
	// The refresh holds the lock through its request, so a second one waits.
	if bb.contactsRefreshLock.TryLock() {
		bb.contactsRefreshLock.Unlock()
		t.Fatal("expected the refresh lock held during the request")
	}
	go func() { errs <- bb.RefreshContactList() }()
	if info, err := bb.GetContactInfo("+15551234567"); err != nil || info.LastName != "V1" {
		t.Fatalf("lookup during a refresh: %+v, %v", info, err)
	}
	release()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	info, err := bb.GetContactInfo("+15551234567")
	if peak.Load() != 1 || calls.Load() != 2 || err != nil || info.LastName != "V3" {
		t.Fatalf("peak %d, calls %d, final %+v, %v", peak.Load(), calls.Load(), info, err)
	}
}

// The connector refreshes contacts itself only when the bridge's periodic
// sync doesn't, and tells the bridge only after a successful refresh.
func TestContactRefreshLoop(t *testing.T) {
	t.Parallel()
	start := func(t *testing.T, f *fakeBB, periodicSync bool) *fakeBridge {
		bb, fb := f.connector()
		fb.periodicSyncEnabled = periodicSync
		bb.contactRefreshInterval = time.Millisecond
		if err := bb.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(bb.Stop)
		return fb
	}
	periodic := newFakeBB(t)
	periodicBridge := start(t, periodic, true)

	failing := newFakeBB(t)
	failedTwice := make(chan struct{})
	var failures atomic.Int32
	failing.on("GET /api/v1/contact", func(*bbRequest) (int, any) {
		if failures.Add(1) == 3 { // the preload, then two ticks
			close(failedTwice)
		}
		return http.StatusInternalServerError, "upstream error"
	})
	failingBridge := start(t, failing, false)

	working := newFakeBB(t)
	start(t, working, false).waitNotified(t, "contacts")
	waitFor(t, failedTwice, "the loop to retry a failed refresh")

	// By now the periodic-sync connector has had many ticks to run a loop.
	if hits := periodic.count("GET", "/api/v1/contact"); hits != 1 {
		t.Errorf("expected only the preload with periodic sync on, got %d refreshes", hits)
	}
	for name, fb := range map[string]*fakeBridge{"periodic sync": periodicBridge, "failing": failingBridge} {
		if _, refreshes := fb.counts(); refreshes != 0 {
			t.Errorf("%s: expected no OnContactsRefreshed, got %d", name, refreshes)
		}
	}
}

// Capabilities are known after the first server info, and the bridge hears
// about each change but not about repeats.
func TestServerInfoNotifiesCapabilityChanges(t *testing.T) {
	t.Parallel()
	bb, fb := newTestConnector(t)
	if bb.Capabilities().Known {
		t.Fatal("expected capabilities unknown before any server info")
	}
	steps := []struct {
		privateAPI bool
		notify     bool
	}{{true, true}, {true, false}, {false, true}, {true, true}}
	want := 0
	for i, step := range steps {
		bb.applyServerInfo(ServerInfo{ServerVersion: "1.9.7", PrivateAPI: step.privateAPI})
		if caps := bb.Capabilities(); !caps.Known || caps.PrivateAPI != step.privateAPI {
			t.Fatalf("step %d: capabilities %+v", i, caps)
		}
		if step.notify {
			want++
			fb.waitNotified(t, "capabilities")
		}
	}
	// A notification for the repeat would have been sent before the later
	// ones were waited for.
	if changes, _ := fb.counts(); changes != want {
		t.Fatalf("expected %d capability notifications, got %d", want, changes)
	}
}

// A business handle without a saved contact is named after its DM chat;
// other handles and unnamed chats get no contact.
func TestGetContactInfoNamesBusinesses(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	const rbm = "example_brand_abc123_agent@rbm.goog"
	const biz = "urn:biz:00000000-0000-0000-0000-000000000000"
	const unnamed = "urn:biz:11111111-1111-1111-1111-111111111111"
	f.on("GET /api/v1/chat/RCS;-;"+rbm, reply(&Chat{GUID: "RCS;-;" + rbm, DisplayName: "Example Brand"}))
	// The iMessage chat is missing, so the SMS one names it.
	f.on("GET /api/v1/chat/SMS;-;"+biz, reply(&Chat{GUID: "SMS;-;" + biz, DisplayName: "Example Store"}))
	f.on("GET /api/v1/chat/iMessage;-;"+unnamed, reply(&Chat{GUID: "iMessage;-;" + unnamed}))
	bb, _ := f.connector()
	for handle, want := range map[string]string{rbm: "Example Brand", biz: "Example Store", unnamed: "", "+15550000000": ""} {
		info, err := bb.GetContactInfo(handle)
		if err != nil || info.Name() != want {
			t.Errorf("GetContactInfo(%s) = %+v, %v; want name %q", handle, info, err, want)
		}
	}

	// A saved contact wins over the chat name.
	bb.contacts = []Contact{{ID: "c1", FirstName: "Saved", Emails: []Email{{Address: rbm}}}}
	if info, err := bb.GetContactInfo(rbm); err != nil || info.Name() != "Saved" {
		t.Errorf("expected the saved contact, got %+v, %v", info, err)
	}
}
