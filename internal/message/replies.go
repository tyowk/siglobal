package message

// IncomingReference points at the message being replied to, using the source
// Discord IDs.
type IncomingReference struct {
	MessageID string `json:"message_id"`
	AuthorID  string `json:"author_id"`
}

// sanitizeReference returns the referenced source message ID, or "" when the
// reference is missing or malformed. A bad reply reference only loses the reply
// preview; the message itself is still forwarded.
//
// Only the source ID is stored. It is meaningful only in the source guild: the
// forwarder must look up the corresponding global message and its
// destination-specific delivery, and fall back to a quote, never reuse this ID
// in another channel.
func sanitizeReference(r *IncomingReference) string {
	if r == nil {
		return ""
	}
	if _, ok := ParseSnowflake(r.MessageID); !ok {
		return ""
	}
	return r.MessageID
}
