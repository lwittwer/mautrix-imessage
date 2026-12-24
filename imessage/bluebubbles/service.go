package bluebubbles

import (
	"errors"
	"net/http"
	"strings"
	"sync"
)

// serviceCache remembers the service (iMessage, SMS, RCS) last seen for a
// normalized handle address or a chat GUID. On macOS Sequoia many chats use
// the "any" service in their GUID, so this is the only place the real one is
// known.
type serviceCache struct {
	mu       sync.RWMutex
	services map[string]string
}

func (c *serviceCache) set(key, service string) {
	if key == "" || service == "" || service == "any" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.services == nil {
		c.services = make(map[string]string)
	}
	c.services[key] = service
}

func (c *serviceCache) get(key string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.services[key]
}

// lookupHandleService asks BlueBubbles which service address uses.
func (bb *blueBubbles) lookupHandleService(address string) string {
	norm := normalizeParticipantAddress(address)
	if norm == "" {
		return ""
	}
	res, err := call[Handle](bb, apiRequest{method: http.MethodGet, path: "/api/v1/handle/" + norm, client: clientProbe, unlocked: true, quiet: true})
	if err != nil || res.Data.Service == "any" {
		return ""
	}
	bb.services.set(norm, res.Data.Service)
	return res.Data.Service
}

func (bb *blueBubbles) ResolveIdentifier(address string) (string, error) {
	bb.log.Trace().Str("address", address).Msg("ResolveIdentifier")

	handle := address
	if !strings.Contains(address, "@") {
		handle = "+" + numericOnly(address)
	}

	res, err := call[Handle](bb, apiRequest{method: http.MethodGet, path: "/api/v1/handle/" + handle, unlocked: true})
	var statusErr *HTTPStatusError
	switch {
	case errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusNotFound:
		// BlueBubbles only records handles in chat.db after at least one message has been
		// exchanged, so first-contact DMs return HTTP 404. Reuse any cached service first,
		// otherwise default to iMessage so starting a brand-new DM is possible.
		if cachedSvc := bb.services.get(normalizeParticipantAddress(handle)); cachedSvc != "" {
			return cachedSvc + ";-;" + handle, nil
		}
		bb.log.Debug().Str("handle", handle).Msg("Handle not found in BlueBubbles (404); assuming 'iMessage' service")
		return "iMessage;-;" + handle, nil
	case err != nil:
		return "", err
	case res.Data.Service == "" || res.Data.Address == "":
		bb.log.Warn().Int64("status", res.Status).Str("address", address).Msg("No results found for provided identifier. Assuming 'iMessage' service.")
		return "iMessage;-;" + handle, nil
	}

	bb.services.set(normalizeParticipantAddress(res.Data.Address), res.Data.Service)

	// On macOS Sequoia+, chat.db stores many DM chats under the "any;-;" prefix
	// regardless of whether the handle resolves to iMessage, SMS, or RCS.
	// Reuse an existing "any;-;" chat when present to avoid splitting portals.
	if anyGUID := bb.lookupExistingAnyChat(res.Data.Address); anyGUID != "" {
		return anyGUID, nil
	}
	return res.Data.Service + ";-;" + res.Data.Address, nil
}

// lookupExistingAnyChat probes BlueBubbles for an "any;-;<address>" chat.
func (bb *blueBubbles) lookupExistingAnyChat(address string) string {
	if address == "" {
		return ""
	}
	res, err := call[*Chat](bb, apiRequest{method: http.MethodGet, path: "/api/v1/chat/any;-;" + address, client: clientProbe, unlocked: true, quiet: true})
	if err != nil || res.Data == nil {
		return ""
	}
	return res.Data.GUID
}
