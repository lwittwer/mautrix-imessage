package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"gopkg.in/yaml.v3"
	"maunium.net/go/maulogger/v2/maulogadapt"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
	"maunium.net/go/mautrix/sqlstatestore"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

// Sent is a sealed union of the requests the bridge made to iMessage.
//
//sumtype:decl
type Sent interface{ isSent() }

type SentText struct {
	Chat, Text, ReplyTo string
	ReplyToPart         int
}

type SentFile struct {
	Chat, Text, FileName, MimeType, ReplyTo string
	Voice                                   bool
	// Path is where the file was; Data is what it held during the send.
	Path string
	Data []byte
}

type SentTapback struct {
	Chat, Target string
	Part         int
	Type         imessage.TapbackType
	Emoji        string // set for custom emoji tapbacks
	Remove       bool
}

type SentUnsend struct {
	Chat, Target string
	Part         int
	Whole        bool
}

type SentEdit struct {
	Chat, Target, Text string
	Part               int
}

type SentRead struct{ Chat, UpTo string }

type SentTyping struct {
	Chat   string
	Typing bool
}

// SentGroupChange is a group rename, member change, avatar change or leave.
type SentGroupChange struct {
	Chat, Action, Value string
}

func (SentText) isSent()        {}
func (SentFile) isSent()        {}
func (SentTapback) isSent()     {}
func (SentUnsend) isSent()      {}
func (SentEdit) isSent()        {}
func (SentRead) isSent()        {}
func (SentTyping) isSent()      {}
func (SentGroupChange) isSent() {}

// fakeIM implements the whole imessage.API in memory. Sends succeed with
// generated GUIDs unless respond says otherwise, and are recorded in order.
type fakeIM struct {
	mu      sync.Mutex
	events  chan imessage.Event
	caps    imessage.Capabilities
	sent    []Sent
	notify  chan struct{}
	nextID  int
	calls   map[string]int
	history []imessage.Message
	chats   []imessage.ChatIdentifier
	// respond overrides the result of a send; returning a nil response and
	// nil error keeps the default.
	respond    func(Sent) (*imessage.SendResponse, error)
	chatInfo   map[string]*imessage.ChatInfo
	contacts   map[string]*imessage.Contact
	resolve    map[string]string
	refreshErr error
	historyErr error
}

var _ imessage.API = (*fakeIM)(nil)

func newFakeIM() *fakeIM {
	return &fakeIM{
		events:   make(chan imessage.Event, 100),
		caps:     imessage.Capabilities{Known: true, PrivateAPI: true},
		notify:   make(chan struct{}, 1),
		calls:    make(map[string]int),
		chatInfo: make(map[string]*imessage.ChatInfo),
		contacts: make(map[string]*imessage.Contact),
		resolve:  make(map[string]string),
	}
}

// Emit pushes an event into the stream the bridge reads.
func (f *fakeIM) Emit(evt imessage.Event) { f.events <- evt }

func (f *fakeIM) setCaps(caps imessage.Capabilities) {
	f.mu.Lock()
	f.caps = caps
	f.mu.Unlock()
}

func (f *fakeIM) setHistory(msgs ...imessage.Message) {
	f.mu.Lock()
	f.history = msgs
	f.mu.Unlock()
}

func (f *fakeIM) setContact(handle string, contact *imessage.Contact) {
	f.mu.Lock()
	f.contacts[handle] = contact
	f.mu.Unlock()
}

// Sent returns the sends recorded so far.
func (f *fakeIM) Sent() []Sent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Sent(nil), f.sent...)
}

func (f *fakeIM) callCount(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

// waitSent waits until at least n sends have been recorded.
func (f *fakeIM) waitSent(t *testing.T, n int) []Sent {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		if sent := f.Sent(); len(sent) >= n {
			return sent
		}
		select {
		case <-f.notify:
		case <-deadline:
			t.Fatalf("timed out waiting for %d iMessage sends, got %v", n, f.Sent())
		}
	}
}

func (f *fakeIM) call(method string) {
	f.mu.Lock()
	f.calls[method]++
	f.mu.Unlock()
}

func (f *fakeIM) record(s Sent, chat string) (*imessage.SendResponse, error) {
	f.mu.Lock()
	f.sent = append(f.sent, s)
	f.nextID++
	resp := &imessage.SendResponse{GUID: fmt.Sprintf("sent-%d", f.nextID), Service: "iMessage", ChatGUID: chat, Time: time.Now()}
	respond := f.respond
	f.mu.Unlock()
	select {
	case f.notify <- struct{}{}:
	default:
	}
	if respond != nil {
		if custom, err := respond(s); custom != nil || err != nil {
			return custom, err
		}
	}
	return resp, nil
}

func (f *fakeIM) recordErr(s Sent, chat string) error {
	_, err := f.record(s, chat)
	return err
}

func (f *fakeIM) Start() error                  { return nil }
func (f *fakeIM) Stop()                         {}
func (f *fakeIM) Events() <-chan imessage.Event { return f.events }
func (f *fakeIM) Health() imessage.ConnectorHealth {
	return imessage.ConnectorHealth{}
}

func (f *fakeIM) Capabilities() imessage.Capabilities {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.caps
}

func (f *fakeIM) GetMessagesSinceDate(_ string, since time.Time) ([]imessage.Message, error) {
	f.call("GetMessagesSinceDate")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.historyErr != nil {
		return nil, f.historyErr
	}
	var messages []imessage.Message
	for _, msg := range f.history {
		if msg.Header().Time.UnixMilli() >= since.UnixMilli() { // BlueBubbles' "after" is inclusive
			messages = append(messages, msg)
		}
	}
	return messages, nil
}

// GetMessagesWithLimit returns the newest messages, oldest first.
func (f *fakeIM) GetMessagesWithLimit(_ string, limit int) ([]imessage.Message, error) {
	f.call("GetMessagesWithLimit")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.historyErr != nil {
		return nil, f.historyErr
	}
	messages := slices.Clone(f.history)
	slices.SortStableFunc(messages, func(a, b imessage.Message) int { return a.Header().Time.Compare(b.Header().Time) })
	return messages[max(0, len(messages)-limit):], nil
}

// GetMessagesBefore returns the newest messages older than msg, oldest first.
func (f *fakeIM) GetMessagesBefore(_ string, msg *imessage.MessageHeader, limit int) ([]imessage.Message, error) {
	f.call("GetMessagesBefore")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.historyErr != nil {
		return nil, f.historyErr
	}
	messages := slices.DeleteFunc(slices.Clone(f.history), func(m imessage.Message) bool {
		return m.Header().GUID == msg.GUID || m.Header().Time.UnixMilli() >= msg.Time.UnixMilli()
	})
	slices.SortStableFunc(messages, func(a, b imessage.Message) int { return a.Header().Time.Compare(b.Header().Time) })
	return messages[max(0, len(messages)-limit):], nil
}

func (f *fakeIM) GetChatsWithMessagesAfter(time.Time) ([]imessage.ChatIdentifier, error) {
	f.call("GetChatsWithMessagesAfter")
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.chats, nil
}

func (f *fakeIM) GetChatInfo(chatID string) (*imessage.ChatInfo, error) {
	f.call("GetChatInfo")
	f.mu.Lock()
	defer f.mu.Unlock()
	if info, ok := f.chatInfo[chatID]; ok {
		return info, nil
	}
	return nil, fmt.Errorf("no chat %s", chatID)
}

func (f *fakeIM) GetGroupAvatar(string) (*imessage.LocalFile, error) { return nil, nil }

func (f *fakeIM) GetContactInfo(identifier string) (*imessage.Contact, error) {
	f.call("GetContactInfo")
	f.mu.Lock()
	defer f.mu.Unlock()
	if contact, ok := f.contacts[identifier]; ok {
		return contact, nil
	}
	return nil, imessage.ErrContactNotFound
}

func (f *fakeIM) GetContactList() ([]*imessage.Contact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*imessage.Contact
	for _, contact := range f.contacts {
		out = append(out, contact)
	}
	return out, nil
}

func (f *fakeIM) SearchContactList(string) ([]*imessage.Contact, error) { return nil, nil }

func (f *fakeIM) RefreshContactList() error {
	f.call("RefreshContactList")
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refreshErr
}

func (f *fakeIM) ResolveIdentifier(identifier string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if guid, ok := f.resolve[identifier]; ok {
		return guid, nil
	}
	return "iMessage;-;" + identifier, nil
}

func (f *fakeIM) CreateGroup(guids []string, _ string) (*imessage.CreateGroupResponse, error) {
	return &imessage.CreateGroupResponse{GUID: fmt.Sprintf("iMessage;+;chat%d", len(guids))}, nil
}

func (f *fakeIM) SendMessage(chat, text, replyTo string, replyToPart int) (*imessage.SendResponse, error) {
	return f.record(SentText{Chat: chat, Text: text, ReplyTo: replyTo, ReplyToPart: replyToPart}, chat)
}

func (f *fakeIM) SendFile(chat, text, filename, path, replyTo string, _ int, mimeType string, voice bool) (*imessage.SendResponse, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return f.record(SentFile{Chat: chat, Text: text, FileName: filename, MimeType: mimeType, ReplyTo: replyTo, Voice: voice, Path: path, Data: data}, chat)
}

func (f *fakeIM) SendTapback(chat, target string, part int, tapback imessage.TapbackType, remove bool) (*imessage.SendResponse, error) {
	return f.record(SentTapback{Chat: chat, Target: target, Part: part, Type: tapback, Remove: remove}, chat)
}

func (f *fakeIM) SendCustomEmojiTapback(chat, target string, part int, emoji string, remove bool) (*imessage.SendResponse, error) {
	return f.record(SentTapback{Chat: chat, Target: target, Part: part, Type: imessage.TapbackCustomEmoji, Emoji: emoji, Remove: remove}, chat)
}

func (f *fakeIM) UnsendMessage(chat, target string, part int, whole bool) (*imessage.SendResponse, error) {
	return f.record(SentUnsend{Chat: chat, Target: target, Part: part, Whole: whole}, chat)
}

func (f *fakeIM) EditMessage(chat, target, text string, part int) (*imessage.SendResponse, error) {
	return f.record(SentEdit{Chat: chat, Target: target, Text: text, Part: part}, chat)
}

func (f *fakeIM) SendReadReceipt(chat, upTo string) error {
	return f.recordErr(SentRead{Chat: chat, UpTo: upTo}, chat)
}

func (f *fakeIM) SendTypingNotification(chat string, typing bool) error {
	return f.recordErr(SentTyping{Chat: chat, Typing: typing}, chat)
}

func (f *fakeIM) SetGroupName(chat, name string) error {
	return f.recordErr(SentGroupChange{Chat: chat, Action: "name", Value: name}, chat)
}

func (f *fakeIM) AddGroupParticipant(chat, address string) error {
	return f.recordErr(SentGroupChange{Chat: chat, Action: "add", Value: address}, chat)
}

func (f *fakeIM) RemoveGroupParticipant(chat, address string) error {
	return f.recordErr(SentGroupChange{Chat: chat, Action: "remove", Value: address}, chat)
}

func (f *fakeIM) SetGroupAvatar(chat, filename string, _ []byte) error {
	return f.recordErr(SentGroupChange{Chat: chat, Action: "avatar", Value: filename}, chat)
}

func (f *fakeIM) RemoveGroupAvatar(chat string) error {
	return f.recordErr(SentGroupChange{Chat: chat, Action: "avatar", Value: ""}, chat)
}

func (f *fakeIM) LeaveGroup(chat string) error {
	return f.recordErr(SentGroupChange{Chat: chat, Action: "leave"}, chat)
}

// sentOf returns the recorded sends of type T.
func sentOf[T Sent](im *fakeIM) []T {
	var out []T
	for _, s := range im.Sent() {
		if v, ok := s.(T); ok {
			out = append(out, v)
		}
	}
	return out
}

const testUser = id.UserID("@me:example.com")

// testBridgeConfig is the bridge section every test starts from; options
// change it before the bridge is built.
const testBridgeConfig = `
user: "@me:example.com"
username_template: "imessage_{{.}}"
displayname_template: "{{.}}"
command_prefix: "!im"
`

// newTestBridge builds an initialised bridge on a fresh database, backed by
// a fake iMessage connector and a fake homeserver. Options adjust the
// configuration before anything is built.
func newTestBridge(t *testing.T, opts ...func(*config.Config)) (*IMBridge, *fakeIM, *fakeHS) {
	t.Helper()
	br, im, hs := newUnstartedTestBridge(t, opts...)
	startTestBridge(br)
	return br, im, hs
}

// newUnstartedTestBridge is newTestBridge before Start: the user isn't
// loaded and Matrix handlers wait for the ready gate.
func newUnstartedTestBridge(t *testing.T, opts ...func(*config.Config)) (*IMBridge, *fakeIM, *fakeHS) {
	t.Helper()
	hs := newFakeHS(t)
	im := newFakeIM()
	rawDB, err := dbutil.NewWithDialect(filepath.Join(t.TempDir(), "bridge.db")+"?_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawDB.Close() })
	nop := zerolog.Nop()
	db := database.New(rawDB, maulogadapt.ZeroAsMau(&nop))
	if err = db.Upgrade(); err != nil {
		t.Fatal(err)
	}
	return buildTestBridge(t, db, im, hs, opts...), im, hs
}

func startTestBridge(br *IMBridge) {
	br.ensureUser()
	br.markReady()
}

// restartBridge builds a new bridge on the same database, connector and
// homeserver, as if the process had restarted.
func restartBridge(t *testing.T, br *IMBridge, hs *fakeHS, opts ...func(*config.Config)) *IMBridge {
	t.Helper()
	im, ok := br.IM.(*fakeIM)
	if !ok {
		t.Fatalf("restartBridge needs a fakeIM, got %T", br.IM)
	}
	stopTestBridge(t, br)
	restarted := buildTestBridge(t, br.DB, im, hs, opts...)
	startTestBridge(restarted)
	return restarted
}

func buildTestBridge(t *testing.T, db *database.Database, im *fakeIM, hs *fakeHS, opts ...func(*config.Config)) *IMBridge {
	t.Helper()
	br := &IMBridge{
		portalsByMXID: make(map[id.RoomID]*Portal),
		portalsByGUID: make(map[string]*Portal),
		puppets:       make(map[string]*Puppet),
		ready:         make(chan struct{}),
		stop:          make(chan struct{}),
	}
	br.Config = &config.Config{BaseConfig: &br.Bridge.Config}
	br.Config.BaseConfig.Bridge = &br.Config.Bridge
	if err := yaml.Unmarshal([]byte(testBridgeConfig), &br.Config.Bridge); err != nil {
		t.Fatal(err)
	}
	br.Config.Homeserver.Address = hs.srv.URL
	br.Config.Homeserver.Domain = hsDomain
	for _, opt := range opts {
		opt(br.Config)
	}

	nop := zerolog.Nop()
	br.ZLog = &nop
	br.Log = maulogadapt.ZeroAsMau(&nop)
	br.DB = db
	br.IM = im

	as := appservice.Create()
	as.HomeserverDomain = hsDomain
	as.Registration = &appservice.Registration{AppToken: hsASToken, SenderLocalpart: hsBot.Localpart()}
	if err := as.SetHomeserverURL(hs.srv.URL); err != nil {
		t.Fatal(err)
	}
	stateStore := sqlstatestore.NewSQLStateStore(db.Database, dbutil.NoopLogger, true)
	if err := stateStore.Upgrade(); err != nil {
		t.Fatal(err)
	}
	as.StateStore = stateStore
	br.StateStore = stateStore
	br.AS = as
	br.Bot = as.BotIntent()
	br.SpecVersions = mautrix.RespVersions{}

	br.IMHandler = NewiMessageHandler(br)
	br.WebsocketHandler = NewWebsocketCommandHandler(br)
	t.Cleanup(func() { stopTestBridge(t, br) })
	return br
}

// stopTestBridge stops every portal loop, waiting for each to drain.
func stopTestBridge(t *testing.T, br *IMBridge) {
	t.Helper()
	br.Stop()
	br.portalsLock.Lock()
	portals := make(map[*Portal]struct{})
	for _, portal := range br.portalsByGUID {
		portals[portal] = struct{}{}
	}
	br.portalsLock.Unlock()
	for portal := range portals {
		portal.stopLoop()
		waitClosed(t, portal.loopDone, "portal loop to stop")
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func waitUntil(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// withConfig adapts a bridge config edit into a newTestBridge option.
func withBridge(edit func(*config.BridgeConfig)) func(*config.Config) {
	return func(cfg *config.Config) { edit(&cfg.Bridge) }
}

// seedPortal stores a portal for guid bridged to room and returns it loaded.
func seedPortal(t *testing.T, br *IMBridge, guid string, room id.RoomID) *Portal {
	t.Helper()
	row := br.DB.Portal.New()
	row.GUID = guid
	row.MXID = room
	row.Insert(nil)
	portal := br.GetPortalByGUIDIfExists(guid)
	if portal == nil {
		t.Fatalf("seeded portal %s didn't load", guid)
	}
	return portal
}

// seedMessage stores a bridged message part.
func seedMessage(br *IMBridge, portal *Portal, guid string, part int, mxid id.EventID) {
	row := br.DB.Message.New()
	row.PortalGUID = portal.GUID
	row.GUID = guid
	row.Part = part
	row.MXID = mxid
	row.SenderGUID = portal.GUID
	row.Timestamp = time.Now().Add(-time.Minute).UnixMilli()
	row.Insert(nil)
}

// pausePortalLoop parks the portal's loop until the returned function is
// called, so events queue up deterministically.
func pausePortalLoop(t *testing.T, portal *Portal) (resume func()) {
	t.Helper()
	paused := make(chan struct{})
	go func() {
		portal.pauseLoop(true)
		close(paused)
	}()
	select {
	case <-paused:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out pausing the portal loop")
	}
	if !loopRunning(portal) {
		portal.resumeLoop()
		t.Fatal("the portal loop exited before it could be paused")
	}
	var once sync.Once
	return func() { once.Do(portal.resumeLoop) }
}

// flushPortalLoop waits until the portal's loop is between events. The loop
// picks among ready channels at random, so this only means "everything queued
// was handled" once the caller has seen the last queued event start.
func flushPortalLoop(t *testing.T, portal *Portal) {
	t.Helper()
	pausePortalLoop(t, portal)()
}

// matrixText is a text message the user sent in room.
func matrixText(evtID id.EventID, room id.RoomID, body string) *event.Event {
	return &event.Event{
		ID: evtID, RoomID: room, Sender: testUser, Type: event.EventMessage, Timestamp: time.Now().UnixMilli(),
		Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: body}},
	}
}

func matrixReaction(evtID id.EventID, room id.RoomID, target id.EventID, key string) *event.Event {
	return &event.Event{
		ID: evtID, RoomID: room, Sender: testUser, Type: event.EventReaction,
		Content: event.Content{Parsed: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: target, Key: key}}},
	}
}

func matrixRedaction(evtID id.EventID, room id.RoomID, target id.EventID) *event.Event {
	return &event.Event{ID: evtID, RoomID: room, Sender: testUser, Type: event.EventRedaction, Redacts: target}
}

// loginDoublePuppet gives the bridge user a working double puppet token.
func loginDoublePuppet(t *testing.T, br *IMBridge, hs *fakeHS, token string) *User {
	t.Helper()
	hs.addToken(token, testUser)
	user := br.ensureUser()
	if err := user.SwitchCustomMXID(token, testUser); err != nil {
		t.Fatalf("double puppet login failed: %v", err)
	}
	return user
}

// minimalPNG is a valid 1x1 PNG.
var minimalPNG = []byte{
	0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
	0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
	0x89, 0x00, 0x00, 0x00, 0x0a, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00,
	0x05, 0x00, 0x01, 0x0d, 0x0a, 0x2d, 0xb4, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae,
	0x42, 0x60, 0x82,
}

// writeTemp writes data to a new file under t's temp dir.
func writeTemp(t *testing.T, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func fileGone(path string) bool {
	_, err := os.Stat(path)
	return os.IsNotExist(err)
}

// blockedIn reports whether a goroutine is blocked in one of the calls named
// by prefix, called directly from a function whose name ends with fn.
func blockedIn(fn string, calls ...string) bool {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	for _, g := range strings.Split(string(buf), "\n\n") {
		lines := strings.Split(g, "\n")
		// Frames are a function line and a file line; the caller is two
		// lines below the call.
		for i := 0; i+2 < len(lines); i++ {
			for _, call := range calls {
				if strings.HasPrefix(lines[i], call) && strings.Contains(lines[i+2], fn+"(") {
					return true
				}
			}
		}
	}
	return false
}
