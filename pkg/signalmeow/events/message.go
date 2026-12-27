// mautrix-signal - A Matrix-signal puppeting bridge.
// Copyright (C) 2024 Tulir Asokan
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

package events

import (
	"github.com/google/uuid"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
)

type SignalEvent interface {
	isSignalEvent()
}

func (*ChatEvent) isSignalEvent()              {}
func (*DecryptionError) isSignalEvent()        {}
func (*Receipt) isSignalEvent()                {}
func (*ViewOnceOpen) isSignalEvent()           {}
func (*ReadSelf) isSignalEvent()               {}
func (*Call) isSignalEvent()                   {}
func (*ContactList) isSignalEvent()            {}
func (*ACIFound) isSignalEvent()               {}
func (*DeleteForMe) isSignalEvent()            {}
func (*MessageRequestResponse) isSignalEvent() {}
func (*QueueEmpty) isSignalEvent()             {}
func (*PrimaryDeviceSeen) isSignalEvent()      {}
func (*ChallengeChanged) isSignalEvent()       {}
func (*LoggedOut) isSignalEvent()              {}
func (*IdentityChange) isSignalEvent()         {}
func (*ProfileKeyChanged) isSignalEvent()      {}
func (*CallMessage) isSignalEvent()            {} // calls

type MessageInfo struct {
	Sender uuid.UUID
	ChatID string

	GroupRevision   uint32
	ServerTimestamp uint64
	ServerGUID      string
	ReportingToken  []byte
}

type ChatEvent struct {
	Info  MessageInfo
	Event signalpb.ChatEventContent
}

type DecryptionError struct {
	Sender    uuid.UUID
	Err       error
	Timestamp uint64
}

type Receipt struct {
	Sender  uuid.UUID
	Content *signalpb.ReceiptMessage
}

type ViewOnceOpen struct {
	*signalpb.SyncMessage_ViewOnceOpen
}

type ReadSelf struct {
	Timestamp uint64
	Messages  []*signalpb.SyncMessage_Read
}

type Call struct {
	Info      MessageInfo
	Timestamp uint64
	IsRinging bool
	Outgoing  bool
	IsVideo   bool
	// CallID is the call ID (0 for a group call), so that a call layer can tell
	// whether the notice is about a call it handles.
	CallID uint64 // calls
}

// CallMessage is every call message (offer, answer, ICE, busy, hangup or
// opaque) from a sender that is not blocked, for a call layer. It comes before
// the *Call notice event of the same message, which is unchanged.
type CallMessage struct { // calls
	Sender       uuid.UUID
	SenderDevice uint
	// Destination is the service ID the message was sent to: our ACI, or our
	// PNI for a sender that only knows our number.
	Destination libsignalgo.ServiceID
	// ServerTimestamp is the envelope's server timestamp (ms).
	ServerTimestamp uint64
	// ReceivedTimestamp is the server's X-Signal-Timestamp header (ms) of the
	// request that delivered the envelope, 0 if absent. The message's age on
	// the server is ReceivedTimestamp - ServerTimestamp, independent of our
	// clock.
	ReceivedTimestamp uint64
	Urgent            bool
	Message           *signalpb.CallMessage
}

type ContactList struct {
	Contacts []*types.Recipient
	IsFromDB bool
}

type ACIFound struct {
	PNI libsignalgo.ServiceID
	ACI libsignalgo.ServiceID
}

type DeleteForMe struct {
	Timestamp uint64
	*signalpb.SyncMessage_DeleteForMe
}

type MessageRequestResponse struct {
	Timestamp uint64
	ThreadACI uuid.UUID
	GroupID   *libsignalgo.GroupIdentifier
	Type      signalpb.SyncMessage_MessageRequestResponse_Type
	Raw       *signalpb.SyncMessage_MessageRequestResponse
}

type QueueEmpty struct{}

type PrimaryDeviceSeen struct{}

type ChallengeChanged struct{}

type LoggedOut struct{ Error error }

type IdentityChange struct {
	ServiceID libsignalgo.ServiceID
}

type ProfileKeyChanged struct {
	ACI uuid.UUID
}
