package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"maunium.net/go/mautrix/id"
)

// fakeHS is an in-memory homeserver for the client-server, appservice, media
// and Beeper endpoints the bridge uses. It keeps real room state, so tests
// assert on what a client would see; it also logs every request and lets
// tests inject failures or block requests until released.
type fakeHS struct {
	t   *testing.T
	srv *httptest.Server

	mu       sync.Mutex
	nextID   int
	rooms    map[id.RoomID]*hsRoom
	profiles map[id.UserID]map[string]any
	media    map[string][]byte
	tokens   map[string]id.UserID // valid user access tokens
	requests []hsRequest
	rules    []*hsRule
	txns     map[string]id.EventID // events sent, by token, user and path
	// batchFaults are applied to upcoming batch send responses in order, as
	// a misbehaving homeserver might answer.
	batchFaults []batchFault
}

const (
	hsDomain  = "example.com"
	hsASToken = "as-token"
	hsBot     = id.UserID("@imessagebot:example.com")
)

type hsRoom struct {
	state  map[[2]string]json.RawMessage // (type, state key) -> content
	events []*hsEvent
}

// hsEvent is an event as the fake homeserver stored it.
type hsEvent struct {
	ID       id.EventID
	Room     id.RoomID
	Type     string
	Sender   id.UserID
	StateKey *string
	Redacts  id.EventID
	Content  json.RawMessage
}

func (e *hsEvent) JSON() map[string]any { return decodeJSON(e.Content) }

// hsRequest is one request the fake homeserver received. Fields that don't
// apply to the route are empty.
type hsRequest struct {
	Method  string
	Route   string // name of the matched route, such as "send" or "state"
	Actor   id.UserID
	Token   string
	Room    id.RoomID
	Type    string // event, state, receipt or account data type, or profile field
	Key     string // state key, target event ID, or media ID
	Body    []byte
	Status  int
	EventID id.EventID // event created by the request
}

func (r hsRequest) JSON() map[string]any { return decodeJSON(r.Body) }

func decodeJSON(raw []byte) map[string]any {
	var out map[string]any
	if len(raw) == 0 || json.Unmarshal(raw, &out) != nil {
		return nil
	}
	return out
}

// hsRule makes matching requests fail or wait. left < 0 applies it forever.
type hsRule struct {
	match   func(hsRequest) bool
	status  int
	errcode string
	left    int
	gate    chan struct{}
	entered chan struct{}
	after   func(hsRequest)
	lose    bool // handle the request, but answer with status
}

// on matches requests to route, and to the given type (event, state, account
// data or profile field) if one is given.
func on(route string, typ ...string) func(hsRequest) bool {
	return func(r hsRequest) bool {
		return r.Route == route && (len(typ) == 0 || r.Type == typ[0])
	}
}

func newFakeHS(t *testing.T) *fakeHS {
	hs := &fakeHS{
		t:        t,
		rooms:    make(map[id.RoomID]*hsRoom),
		profiles: make(map[id.UserID]map[string]any),
		media:    make(map[string][]byte),
		tokens:   make(map[string]id.UserID),
		txns:     make(map[string]id.EventID),
	}
	mux := http.NewServeMux()
	const c, rooms = "/_matrix/client/v3/", "/_matrix/client/v3/rooms/{room}/"
	for pattern, route := range map[string]string{
		"POST " + c + "login":                    "login",
		"GET " + c + "account/whoami":            "whoami",
		"POST " + c + "register":                 "register",
		"GET /_matrix/client/versions":           "versions",
		"POST " + c + "createRoom":               "createRoom",
		"POST " + c + "join/{room}":              "join",
		"POST " + rooms + "join":                 "join",
		"POST " + rooms + "invite":               "invite",
		"POST " + rooms + "kick":                 "kick",
		"POST " + rooms + "leave":                "leave",
		"GET " + rooms + "joined_members":        "joined_members",
		"GET " + rooms + "state/{type}/{key...}": "state",
		"PUT " + rooms + "state/{type}/{key...}": "state",
		"PUT " + rooms + "send/{type}/{txn}":     "send",
		"PUT " + rooms + "redact/{key}/{txn}":    "redact",
		"GET " + rooms + "event/{key}":           "event",
		"PUT " + rooms + "typing/{key}":          "typing",
		"POST " + rooms + "receipt/{type}/{key}": "receipt",
		"POST " + rooms + "read_markers":         "read_markers",
		"GET " + c + "profile/{user}":            "profile",
		"PATCH " + c + "profile/{user}":          "profile",
		"GET " + c + "profile/{user}/{type}":     "profile",
		"PUT " + c + "profile/{user}/{type}":     "profile",

		// Beeper extensions and media.
		"POST /_matrix/client/unstable/com.beeper.backfill/rooms/{room}/batch_send": "batch_send",
		"POST /_matrix/client/unstable/com.beeper.yeet/rooms/{room}/delete":         "delete_room",
		"POST /_matrix/media/v1/create":                                             "create_mxc",
		"POST /_matrix/media/v3/upload":                                             "upload",
		"PUT /_matrix/media/v3/upload/{server}/{key}":                               "upload",
		"GET /_matrix/media/v3/download/{server}/{key}":                             "download",
		"GET /_matrix/client/v1/media/download/{server}/{key}":                      "download",
	} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) { hs.serve(w, r, route) })
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("fake homeserver: unhandled %s %s", r.Method, r.URL.Path)
		hs.error(w, http.StatusNotFound, "M_UNRECOGNIZED", "unrecognized endpoint")
	})
	hs.srv = httptest.NewServer(mux)
	t.Cleanup(hs.srv.Close)
	return hs
}

func (hs *fakeHS) error(w http.ResponseWriter, status int, errcode, msg string) {
	w.Header().Set("Content-Type", "application/json")
	hs.write(w, status, hs.marshal(map[string]string{"errcode": errcode, "error": msg}))
}

// write sends a response. A client that hung up can't fail the test.
func (hs *fakeHS) write(w http.ResponseWriter, status int, body []byte) {
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		hs.t.Logf("fake homeserver: writing response: %v", err)
	}
}

func (hs *fakeHS) serve(w http.ResponseWriter, r *http.Request, route string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		hs.error(w, http.StatusBadRequest, "M_BAD_JSON", err.Error())
		return
	}
	req := hsRequest{
		Method: r.Method, Route: route, Body: body,
		Room: id.RoomID(r.PathValue("room")), Type: r.PathValue("type"), Key: r.PathValue("key"),
	}
	req.Token = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")

	hs.mu.Lock()
	authorized := hs.authenticate(&req, r)
	rule := hs.matchRule(req)
	hs.mu.Unlock()

	if rule != nil && rule.gate != nil {
		close(rule.entered)
		<-rule.gate
	}
	var status int
	var resp any
	switch {
	case !authorized:
		status, resp = http.StatusUnauthorized, hsErr("M_UNKNOWN_TOKEN", "unrecognized access token")
	case rule != nil && rule.status != 0 && !rule.lose:
		status, resp = rule.status, hsErr(rule.errcode, "injected failure")
	default:
		hs.mu.Lock()
		status, resp = hs.handle(&req, r)
		hs.mu.Unlock()
		if rule != nil && rule.lose {
			status, resp = rule.status, hsErr(rule.errcode, "injected lost response")
		}
	}
	req.Status = status
	hs.mu.Lock()
	hs.requests = append(hs.requests, req)
	hs.mu.Unlock()
	if rule != nil && rule.after != nil && status < 300 {
		rule.after(req)
	}

	raw, ok := resp.([]byte)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		raw = hs.marshal(resp)
	}
	hs.write(w, status, raw)
}

func hsErr(errcode, msg string) map[string]string {
	return map[string]string{"errcode": errcode, "error": msg}
}

// authenticate attributes the request to a user: appservice requests act as
// their user_id query parameter (or the bot), others as the token's owner.
func (hs *fakeHS) authenticate(req *hsRequest, r *http.Request) bool {
	switch {
	case req.Route == "login" || req.Route == "versions" || req.Route == "download":
		return true
	case req.Token == hsASToken:
		req.Actor = id.UserID(r.URL.Query().Get("user_id"))
		if req.Actor == "" {
			req.Actor = hsBot
		}
		return true
	default:
		req.Actor = hs.tokens[req.Token]
		return req.Actor != ""
	}
}

func (hs *fakeHS) matchRule(req hsRequest) *hsRule {
	for i, rule := range hs.rules {
		if rule.left == 0 || !rule.match(req) {
			continue
		}
		if rule.left > 0 {
			rule.left--
		}
		if rule.left == 0 {
			hs.rules = append(hs.rules[:i:i], hs.rules[i+1:]...)
		}
		return rule
	}
	return nil
}

func (hs *fakeHS) addRule(rule *hsRule) func() {
	hs.mu.Lock()
	hs.rules = append(hs.rules, rule)
	hs.mu.Unlock()
	return func() {
		hs.mu.Lock()
		defer hs.mu.Unlock()
		rule.left = 0
		for i, r := range hs.rules {
			if r == rule {
				hs.rules = append(hs.rules[:i:i], hs.rules[i+1:]...)
				return
			}
		}
	}
}

// fail makes matching requests fail with status and errcode until the
// returned function is called.
func (hs *fakeHS) fail(match func(hsRequest) bool, status int, errcode string) (unfail func()) {
	return hs.addRule(&hsRule{match: match, status: status, errcode: errcode, left: -1})
}

// failOnce makes the next matching request fail.
func (hs *fakeHS) failOnce(match func(hsRequest) bool, status int, errcode string) {
	hs.addRule(&hsRule{match: match, status: status, errcode: errcode, left: 1})
}

// loseResponse handles the next matching request, but reports a failure.
func (hs *fakeHS) loseResponse(match func(hsRequest) bool) {
	hs.addRule(&hsRule{match: match, status: http.StatusInternalServerError, errcode: "M_UNKNOWN", left: 1, lose: true})
}

// gate blocks the next matching request until release is called. entered is
// closed once the request is waiting.
func (hs *fakeHS) gate(match func(hsRequest) bool) (entered <-chan struct{}, release func()) {
	rule := &hsRule{match: match, left: 1, gate: make(chan struct{}), entered: make(chan struct{})}
	hs.addRule(rule)
	var once sync.Once
	release = func() { once.Do(func() { close(rule.gate) }) }
	hs.t.Cleanup(release)
	return rule.entered, release
}

// afterOnce runs fn after the next matching request succeeds.
func (hs *fakeHS) afterOnce(match func(hsRequest) bool, fn func(hsRequest)) {
	hs.addRule(&hsRule{match: match, left: 1, after: fn})
}

// addToken makes token a valid access token for user.
func (hs *fakeHS) addToken(token string, user id.UserID) {
	hs.mu.Lock()
	hs.tokens[token] = user
	hs.mu.Unlock()
}

func (hs *fakeHS) revokeToken(token string) {
	hs.mu.Lock()
	delete(hs.tokens, token)
	hs.mu.Unlock()
}

// log returns the requests matching all filters, in order.
func (hs *fakeHS) log(filters ...func(hsRequest) bool) []hsRequest {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	var out []hsRequest
next:
	for _, req := range hs.requests {
		for _, f := range filters {
			if !f(req) {
				continue next
			}
		}
		out = append(out, req)
	}
	return out
}

func (hs *fakeHS) count(filters ...func(hsRequest) bool) int { return len(hs.log(filters...)) }

func succeeded(r hsRequest) bool { return r.Status < 300 }

// events returns the timeline events of room with one of the given types
// (all types if none are given), in order.
func (hs *fakeHS) events(room id.RoomID, types ...string) []*hsEvent {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	var out []*hsEvent
	for _, evt := range hs.room(room).events {
		if evt.StateKey == nil && (len(types) == 0 || containsString(types, evt.Type)) {
			out = append(out, evt)
		}
	}
	return out
}

func containsString(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}

// state returns the content of a room state event, or nil if it isn't set.
func (hs *fakeHS) state(room id.RoomID, typ, key string) map[string]any {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	return decodeJSON(hs.room(room).state[[2]string{typ, key}])
}

// setState sets room state as if another client had sent it.
func (hs *fakeHS) setState(room id.RoomID, typ, key string, content any) {
	raw, err := json.Marshal(content)
	if err != nil {
		hs.t.Fatal(err)
	}
	hs.mu.Lock()
	hs.room(room).state[[2]string{typ, key}] = raw
	hs.mu.Unlock()
}

// addEvent stores an event as if another client had sent it.
func (hs *fakeHS) addEvent(room id.RoomID, sender id.UserID, typ string, content any) id.EventID {
	raw, err := json.Marshal(content)
	if err != nil {
		hs.t.Fatal(err)
	}
	hs.mu.Lock()
	defer hs.mu.Unlock()
	return hs.store(&hsEvent{Room: room, Type: typ, Sender: sender, Content: raw}).ID
}

// putMedia stores data in the media repo and returns its MXC URI.
func (hs *fakeHS) putMedia(data []byte) id.ContentURI {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	uri := id.ContentURI{Homeserver: hsDomain, FileID: hs.newID("m")}
	hs.media[uri.FileID] = data
	return uri
}

// The methods below are called with hs.mu held.

func (hs *fakeHS) newID(prefix string) string {
	hs.nextID++
	return fmt.Sprintf("%s%d", prefix, hs.nextID)
}

func (hs *fakeHS) room(roomID id.RoomID) *hsRoom {
	room, ok := hs.rooms[roomID]
	if !ok {
		room = &hsRoom{state: make(map[[2]string]json.RawMessage)}
		hs.rooms[roomID] = room
	}
	return room
}

// batchFault is how a batch send response misreports the stored events.
type batchFault int

const (
	batchShort  batchFault = iota // the last event's ID is left out
	batchNullID                   // the last event's ID is null
)

// faultNextBatch makes the next batch send store every event but answer with
// fault.
func (hs *fakeHS) faultNextBatch(fault batchFault) {
	hs.mu.Lock()
	hs.batchFaults = append(hs.batchFaults, fault)
	hs.mu.Unlock()
}

// store stores evt, assigning it an ID unless the sender chose one. Like
// hungryserv, it treats a sender-chosen ID it already has as a replay and
// returns the stored event.
func (hs *fakeHS) store(evt *hsEvent) *hsEvent {
	if evt.ID == "" {
		evt.ID = id.EventID("$" + hs.newID("ev"))
	} else if existing := hs.findEvent(evt.Room, evt.ID); existing != nil {
		return existing
	}
	room := hs.room(evt.Room)
	room.events = append(room.events, evt)
	if evt.StateKey != nil {
		room.state[[2]string{evt.Type, *evt.StateKey}] = evt.Content
	}
	return evt
}

func (hs *fakeHS) setMembership(roomID id.RoomID, sender, target id.UserID, membership string) id.EventID {
	content := decodeJSON(hs.room(roomID).state[[2]string{"m.room.member", string(target)}])
	if content == nil {
		content = make(map[string]any)
		for k, v := range hs.profiles[target] {
			content[k] = v
		}
	}
	content["membership"] = membership
	key := string(target)
	return hs.store(&hsEvent{Room: roomID, Type: "m.room.member", Sender: sender, StateKey: &key, Content: hs.marshal(content)}).ID
}

// marshal and unmarshal may run on a handler goroutine, so they report
// failures with Errorf.
func (hs *fakeHS) marshal(content any) json.RawMessage {
	raw, err := json.Marshal(content)
	if err != nil {
		hs.t.Errorf("fake homeserver: %v", err)
	}
	return raw
}

func (hs *fakeHS) unmarshal(raw []byte, into any) {
	if err := json.Unmarshal(raw, into); err != nil {
		hs.t.Errorf("fake homeserver: bad request body %s: %v", raw, err)
	}
}

func (hs *fakeHS) findEvent(roomID id.RoomID, eventID id.EventID) *hsEvent {
	for _, evt := range hs.room(roomID).events {
		if evt.ID == eventID {
			return evt
		}
	}
	return nil
}

func eventJSON(evt *hsEvent) map[string]any {
	out := map[string]any{
		"event_id": evt.ID, "room_id": evt.Room, "sender": evt.Sender, "type": evt.Type,
		"content": evt.Content, "origin_server_ts": time.Now().UnixMilli(),
	}
	if evt.StateKey != nil {
		out["state_key"] = *evt.StateKey
	}
	return out
}

func (hs *fakeHS) handle(req *hsRequest, r *http.Request) (int, any) {
	ok := func(resp any) (int, any) { return http.StatusOK, resp }
	switch req.Route {
	case "login":
		var login struct {
			Identifier struct{ User string } `json:"identifier"`
		}
		if err := json.Unmarshal(req.Body, &login); err != nil {
			return http.StatusBadRequest, hsErr("M_BAD_JSON", err.Error())
		}
		token := hs.newID("login-token-")
		req.Actor = id.UserID(login.Identifier.User)
		hs.tokens[token] = req.Actor
		return ok(map[string]any{"user_id": req.Actor, "access_token": token, "device_id": "imessage"})
	case "whoami":
		return ok(map[string]any{"user_id": req.Actor})
	case "register":
		return ok(map[string]any{"user_id": req.Actor})
	case "versions":
		return ok(map[string]any{"versions": []string{"v1.4"}})
	case "createRoom":
		return ok(hs.createRoom(req))
	case "join":
		hs.setMembership(req.Room, req.Actor, req.Actor, "join")
		return ok(map[string]any{"room_id": req.Room})
	case "leave":
		hs.setMembership(req.Room, req.Actor, req.Actor, "leave")
		return ok(map[string]any{})
	case "invite", "kick":
		target := id.UserID(fmt.Sprint(req.JSON()["user_id"]))
		membership := map[string]string{"invite": "invite", "kick": "leave"}[req.Route]
		hs.setMembership(req.Room, req.Actor, target, membership)
		return ok(map[string]any{})
	case "joined_members":
		joined := make(map[string]any)
		for key, raw := range hs.room(req.Room).state {
			if content := decodeJSON(raw); key[0] == "m.room.member" && content["membership"] == "join" {
				joined[key[1]] = map[string]any{"display_name": content["displayname"], "avatar_url": content["avatar_url"]}
			}
		}
		return ok(map[string]any{"joined": joined})
	case "state":
		if r.Method == http.MethodGet {
			raw, found := hs.room(req.Room).state[[2]string{req.Type, req.Key}]
			if !found {
				return http.StatusNotFound, hsErr("M_NOT_FOUND", "state event not found")
			}
			return http.StatusOK, []byte(raw)
		}
		key := req.Key
		evt := hs.store(&hsEvent{Room: req.Room, Type: req.Type, Sender: req.Actor, StateKey: &key, Content: req.Body})
		req.EventID = evt.ID
		return ok(map[string]any{"event_id": evt.ID})
	case "send":
		// Repeating a transaction ID returns the event it created.
		txn := req.Token + " " + string(req.Actor) + " " + r.URL.Path
		if req.EventID = hs.txns[txn]; req.EventID == "" {
			req.EventID = hs.store(&hsEvent{Room: req.Room, Type: req.Type, Sender: req.Actor, Content: req.Body}).ID
			hs.txns[txn] = req.EventID
		}
		return ok(map[string]any{"event_id": req.EventID})
	case "redact":
		evt := hs.store(&hsEvent{Room: req.Room, Type: "m.room.redaction", Sender: req.Actor, Redacts: id.EventID(req.Key), Content: req.Body})
		req.EventID = evt.ID
		return ok(map[string]any{"event_id": evt.ID})
	case "event":
		evt := hs.findEvent(req.Room, id.EventID(req.Key))
		if evt == nil {
			return http.StatusNotFound, hsErr("M_NOT_FOUND", "event not found")
		}
		return ok(eventJSON(evt))
	case "typing", "receipt", "read_markers", "delete_room":
		return ok(map[string]any{})
	case "profile":
		user := id.UserID(r.PathValue("user"))
		if r.Method == http.MethodGet && req.Type == "" {
			profile := map[string]any{}
			for k, v := range hs.profiles[user] {
				profile[k] = v
			}
			return ok(profile)
		} else if r.Method == http.MethodGet {
			return ok(map[string]any{req.Type: hs.profiles[user][req.Type]})
		}
		if hs.profiles[user] == nil {
			hs.profiles[user] = make(map[string]any)
		}
		if req.Type == "" {
			// PATCH merges the given fields (Beeper's arbitrary profile meta).
			for k, v := range req.JSON() {
				hs.profiles[user][k] = v
			}
		} else {
			hs.profiles[user][req.Type] = req.JSON()[req.Type]
		}
		return ok(map[string]any{})
	case "batch_send":
		return ok(hs.batchSend(req))
	case "create_mxc":
		req.Key = hs.newID("m")
		hs.media[req.Key] = nil
		return ok(map[string]any{"content_uri": "mxc://" + hsDomain + "/" + req.Key})
	case "upload":
		if req.Key == "" {
			req.Key = hs.newID("m")
		}
		hs.media[req.Key] = req.Body
		req.Type = r.Header.Get("Content-Type")
		return ok(map[string]any{"content_uri": "mxc://" + hsDomain + "/" + req.Key})
	case "download":
		data, found := hs.media[req.Key]
		if !found {
			return http.StatusNotFound, hsErr("M_NOT_FOUND", "media not found")
		}
		return http.StatusOK, data
	}
	return http.StatusNotFound, hsErr("M_UNRECOGNIZED", req.Route)
}

func (hs *fakeHS) createRoom(req *hsRequest) map[string]any {
	var create struct {
		Name         string            `json:"name"`
		Topic        string            `json:"topic"`
		Invite       []id.UserID       `json:"invite"`
		InitialState []json.RawMessage `json:"initial_state"`
		PowerLevels  json.RawMessage   `json:"power_level_content_override"`
	}
	hs.unmarshal(req.Body, &create)
	roomID := id.RoomID("!" + hs.newID("room") + ":" + hsDomain)
	req.Room = roomID
	put := func(typ, key string, content any) {
		hs.store(&hsEvent{Room: roomID, Type: typ, Sender: req.Actor, StateKey: &key, Content: hs.marshal(content)})
	}
	hs.setMembership(roomID, req.Actor, req.Actor, "join")
	if create.PowerLevels != nil {
		put("m.room.power_levels", "", create.PowerLevels)
	}
	for _, raw := range create.InitialState {
		var evt struct {
			Type     string          `json:"type"`
			StateKey string          `json:"state_key"`
			Content  json.RawMessage `json:"content"`
		}
		hs.unmarshal(raw, &evt)
		put(evt.Type, evt.StateKey, evt.Content)
	}
	if create.Name != "" {
		put("m.room.name", "", map[string]string{"name": create.Name})
	}
	if create.Topic != "" {
		put("m.room.topic", "", map[string]string{"topic": create.Topic})
	}
	for _, user := range create.Invite {
		hs.setMembership(roomID, req.Actor, user, "invite")
	}
	return map[string]any{"room_id": roomID}
}

func (hs *fakeHS) batchSend(req *hsRequest) map[string]any {
	var batch struct {
		Events []struct {
			ID      id.EventID      `json:"event_id"`
			Type    string          `json:"type"`
			Sender  id.UserID       `json:"sender"`
			Content json.RawMessage `json:"content"`
		} `json:"events"`
	}
	hs.unmarshal(req.Body, &batch)
	ids := make([]any, len(batch.Events))
	for i, evt := range batch.Events {
		ids[i] = hs.store(&hsEvent{ID: evt.ID, Room: req.Room, Type: evt.Type, Sender: evt.Sender, Content: evt.Content}).ID
	}
	if len(hs.batchFaults) > 0 && len(ids) > 0 {
		switch hs.batchFaults[0] {
		case batchShort:
			ids = ids[:len(ids)-1]
		case batchNullID:
			ids[len(ids)-1] = nil
		}
		hs.batchFaults = hs.batchFaults[1:]
	}
	return map[string]any{"event_ids": ids}
}
