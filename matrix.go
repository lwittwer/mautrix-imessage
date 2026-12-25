package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

// WebsocketCommandHandler serves the commands Beeper sends over the appservice
// websocket.
type WebsocketCommandHandler struct {
	bridge *IMBridge
	log    maulogger.Logger
}

// wsHandler adapts a typed request handler to an appservice websocket handler.
func wsHandler[Req any](fn func(cmd string, req Req) (any, error)) appservice.WebsocketHandler {
	return func(cmd appservice.WebsocketCommand) (bool, any) {
		var req Req
		if len(cmd.Data) > 0 {
			if err := json.Unmarshal(cmd.Data, &req); err != nil {
				return false, fmt.Errorf("failed to parse request: %w", err)
			}
		}
		resp, err := fn(cmd.Command, req)
		if err != nil {
			return false, err
		}
		return true, resp
	}
}

func NewWebsocketCommandHandler(br *IMBridge) *WebsocketCommandHandler {
	mx := &WebsocketCommandHandler{bridge: br, log: br.Log.Sub("MatrixWebsocket")}
	br.AS.PrepareWebsocket()
	br.AS.SetWebsocketCommandHandler("ping", wsHandler(mx.handlePing))
	br.AS.SetWebsocketCommandHandler("start_dm", wsHandler(mx.handleStartDM))
	br.AS.SetWebsocketCommandHandler("resolve_identifier", wsHandler(mx.handleStartDM))
	br.AS.SetWebsocketCommandHandler("list_contacts", wsHandler(mx.handleListContacts))
	br.AS.SetWebsocketCommandHandler("edit_ghost", wsHandler(mx.handleEditGhost))
	return mx
}

func (mx *WebsocketCommandHandler) handlePing(string, struct{}) (any, error) {
	if state := mx.bridge.latestState.Load(); state != nil {
		return state, nil
	}
	return &imessage.BridgeStatus{
		StateEvent: BridgeStatusConnected,
		Timestamp:  time.Now().Unix(),
		TTL:        600,
		Source:     "bridge",
	}, nil
}

func (mx *WebsocketCommandHandler) handleStartDM(cmd string, req StartDMRequest) (any, error) {
	req.ActuallyStart = cmd == "start_dm"
	return mx.StartChat(req)
}

func (mx *WebsocketCommandHandler) handleListContacts(string, struct{}) (any, error) {
	return mx.bridge.IM.GetContactList()
}

// EditGhostRequest sets or resets a ghost's profile override, addressed either
// by the ghost's user ID or by the DM room it belongs to.
type EditGhostRequest struct {
	UserID id.UserID `json:"user_id"`
	RoomID id.RoomID `json:"room_id"`
	Reset  bool      `json:"reset"`
	ProfileOverride
}

func (mx *WebsocketCommandHandler) handleEditGhost(_ string, req EditGhostRequest) (any, error) {
	puppet, err := mx.editGhostTarget(req)
	if err != nil {
		return nil, err
	}
	if req.Reset {
		err = puppet.ResetProfile()
	} else {
		err = puppet.EditProfile(req.ProfileOverride)
	}
	if err != nil {
		return nil, err
	}
	return struct{}{}, nil
}

func (mx *WebsocketCommandHandler) editGhostTarget(req EditGhostRequest) (*Puppet, error) {
	switch {
	case req.UserID != "":
		if puppet := mx.bridge.GetPuppetByMXID(req.UserID); puppet != nil {
			return puppet, nil
		}
		return nil, errors.New("user is not a bridge ghost")
	case req.RoomID != "":
		portal := mx.bridge.GetPortalByMXID(req.RoomID)
		if portal == nil {
			return nil, errors.New("unknown room ID provided")
		} else if !portal.IsPrivateChat() {
			return nil, errors.New("provided room is not a direct chat")
		} else if puppet := portal.GetDMPuppet(); puppet != nil {
			return puppet, nil
		}
		return nil, errors.New("private chat portal doesn't have a ghost")
	default:
		return nil, errors.New("neither room nor user ID were provided")
	}
}

type ProfileOverride struct {
	Displayname string `json:"displayname,omitempty"`
	PhotoURL    string `json:"photo_url,omitempty"`
}

type StartDMRequest struct {
	Identifier string `json:"identifier"`
	Force      bool   `json:"force"`
	ProfileOverride

	ActuallyStart bool `json:"-"`
}

type StartDMResponse struct {
	RoomID      id.RoomID `json:"room_id,omitempty"`
	GUID        string    `json:"guid"`
	JustCreated bool      `json:"just_created"`
}

func isNumber(number string) bool {
	for _, char := range number {
		if (char < '0' || char > '9') && char != '+' {
			return false
		}
	}
	return true
}

func (mx *WebsocketCommandHandler) StartChat(req StartDMRequest) (*StartDMResponse, error) {
	var resp StartDMResponse
	var err error

	if resp.GUID, err = mx.bridge.IM.ResolveIdentifier(req.Identifier); err != nil {
		if !req.Force || !req.ActuallyStart {
			return nil, fmt.Errorf("failed to resolve identifier: %w", err)
		}
		mx.log.Debugfln("Failed to resolve identifier %s (%v), but forcing creation anyway", req.Identifier, err)
		resp.GUID = req.Identifier
	}
	parsed := imessage.ParseIdentifier(resp.GUID)
	if (parsed.Service == "SMS" || parsed.Service == "RCS") && !isNumber(parsed.LocalID) {
		return nil, fmt.Errorf("can't start %s with non-numeric identifier", parsed.Service)
	}
	// On macOS Sequoia+, an existing DM portal may be keyed under either "any;-;<localID>"
	// or a concrete service ("iMessage;-;", "RCS;-;", "SMS;-;"). Reuse an existing room in
	// either direction and persist the GUID binding so inbound messages and outbound replies
	// both use the original room and current BlueBubbles chat.
	if req.ActuallyStart && !parsed.IsGroup && parsed.LocalID != "" {
		if reused := mx.bridge.bindExistingDMPortal(resp.GUID, ""); reused != nil {
			resp.GUID = reused.GUID
			parsed = reused.Identifier
		}
	}
	portal := mx.bridge.GetPortalByGUID(resp.GUID)
	if len(portal.MXID) > 0 || !req.ActuallyStart {
		resp.RoomID = portal.MXID
		return &resp, nil
	}
	if err = portal.CreateMatrixRoom(nil, &req.ProfileOverride); err != nil {
		return nil, fmt.Errorf("failed to create Matrix room: %w", err)
	}
	resp.JustCreated = true
	resp.RoomID = portal.MXID
	return &resp, nil
}
