package libgm

import "go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"

// Google sometimes leaves the top-level conversationID empty and only fills
// someKindOfGroupID.conversationID. Seen 2026-12-01 on DM lookups (see
// ResolveIdentifier) and 2026-12-03 on every pushed/synced conversation and
// message of a new pairing: they all landed in one portal with an empty
// conversation ID ("10."), so groups never got their own room.

func fixConversationID(conv *gmproto.Conversation) {
	if conv != nil && conv.ConversationID == "" {
		conv.ConversationID = conv.GetSomeKindOfGroupID().GetConversationID()
	}
}

func fixMessageConversationID(msg *gmproto.Message) {
	if msg != nil && msg.ConversationID == "" {
		msg.ConversationID = msg.GetSomeKindOfGroupID().GetConversationID()
	}
}
