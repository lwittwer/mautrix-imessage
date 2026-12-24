// mautrix-imessage - A Matrix-iMessage puppeting bridge.
// Copyright (C) 2022 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package config

import (
	up "go.mau.fi/util/configupgrade"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
)

func DoUpgrade(helper *up.Helper) {
	bridgeconfig.Upgrader.DoUpgrade(helper)
	// The upgrader above copies this as max_conn_idle_time, which dbutil doesn't read.
	helper.Copy(up.Str|up.Null, "appservice", "database", "conn_max_idle_time")

	helper.Copy(up.Int, "revision")

	helper.Copy(up.Str|up.Null, "imessage", "bluebubbles_url")
	helper.Copy(up.Str|up.Null, "imessage", "bluebubbles_password")
	helper.Copy(up.Bool, "imessage", "bluebubbles_custom_emoji_reactions")

	helper.Copy(up.Str, "bridge", "user")
	helper.Copy(up.Str, "bridge", "username_template")
	helper.Copy(up.Str, "bridge", "displayname_template")
	helper.Copy(up.Bool, "bridge", "personal_filtering_spaces")

	helper.Copy(up.Bool, "bridge", "delivery_receipts")
	helper.Copy(up.Bool, "bridge", "message_status_events")
	helper.Copy(up.Bool, "bridge", "send_error_notices")
	helper.Copy(up.Int, "bridge", "max_handle_seconds")
	helper.Copy(up.Str|up.Null, "bridge", "login_shared_secret")
	helper.Copy(up.Str|up.Null, "bridge", "double_puppet_server_url")
	helper.Copy(up.Int, "bridge", "backfill", "initial_limit")
	helper.Copy(up.Float|up.Int, "bridge", "backfill", "initial_sync_max_age")
	helper.Copy(up.Bool, "bridge", "backfill", "enable")
	helper.Copy(up.Int, "bridge", "backfill", "unread_hours_threshold")
	helper.Copy(up.Bool, "bridge", "periodic_sync")
	helper.Copy(up.Str|up.Null, "bridge", "media_viewer", "url")
	helper.Copy(up.Str|up.Null, "bridge", "media_viewer", "homeserver")
	helper.Copy(up.Int, "bridge", "media_viewer", "sms_min_size")
	helper.Copy(up.Int, "bridge", "media_viewer", "imessage_min_size")
	helper.Copy(up.Str, "bridge", "media_viewer", "template")
	helper.Copy(up.Bool, "bridge", "convert_tiff")
	helper.Copy(up.Str, "bridge", "command_prefix")
	helper.Copy(up.Bool, "bridge", "force_uniform_dm_senders")
	helper.Copy(up.Bool, "bridge", "federate_rooms")
	helper.Copy(up.Bool, "bridge", "caption_in_message")
	helper.Copy(up.Str, "bridge", "private_chat_portal_meta")

	upgradeEncryption(helper)
}

func upgradeEncryption(helper *up.Helper) {
	helper.Copy(up.Bool, "bridge", "encryption", "allow")
	helper.Copy(up.Bool, "bridge", "encryption", "default")
	helper.Copy(up.Bool, "bridge", "encryption", "appservice")
	helper.Copy(up.Bool, "bridge", "encryption", "require")
	helper.Copy(up.Bool, "bridge", "encryption", "delete_keys", "delete_outbound_on_ack")
	helper.Copy(up.Bool, "bridge", "encryption", "delete_keys", "dont_store_outbound")
	helper.Copy(up.Bool, "bridge", "encryption", "delete_keys", "ratchet_on_decrypt")
	helper.Copy(up.Bool, "bridge", "encryption", "delete_keys", "delete_fully_used_on_decrypt")
	helper.Copy(up.Bool, "bridge", "encryption", "delete_keys", "delete_prev_on_new_session")
	helper.Copy(up.Bool, "bridge", "encryption", "delete_keys", "delete_on_device_delete")
	helper.Copy(up.Bool, "bridge", "encryption", "delete_keys", "periodically_delete_expired")
	helper.Copy(up.Str, "bridge", "encryption", "verification_levels", "receive")
	helper.Copy(up.Str, "bridge", "encryption", "verification_levels", "send")
	helper.Copy(up.Str, "bridge", "encryption", "verification_levels", "share")

	helper.Copy(up.Bool, "bridge", "encryption", "allow_key_sharing")

	helper.Copy(up.Bool, "bridge", "encryption", "rotation", "enable_custom")
	helper.Copy(up.Int, "bridge", "encryption", "rotation", "milliseconds")
	helper.Copy(up.Int, "bridge", "encryption", "rotation", "messages")
	helper.Copy(up.Bool, "bridge", "encryption", "rotation", "disable_device_change_key_rotation")
}

var SpacedBlocks = [][]string{
	{"homeserver", "software"},
	{"appservice"},
	{"appservice", "id"},
	{"appservice", "as_token"},
	{"imessage"},
	{"bridge"},
	{"bridge", "username_template"},
	{"bridge", "delivery_receipts"},
	{"bridge", "encryption"},
	{"logging"},
	{"revision"},
}
