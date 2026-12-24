-- v23 (compatible with v18+): Add indexes for message timestamp, tapback GUID and merged chat target lookups
CREATE INDEX message_portal_guid_timestamp_idx ON message (portal_guid, timestamp);
CREATE INDEX tapback_portal_guid_guid_idx ON tapback (portal_guid, guid);
CREATE INDEX merged_chat_target_guid_idx ON merged_chat (target_guid);
