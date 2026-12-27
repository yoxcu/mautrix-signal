// mautrix-signal - A Matrix-signal puppeting bridge.
// Copyright (C) 2026 The rtc-bridge authors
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

package signalcalls

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"

	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

// Ages is how long a message waited on the server, both ways SG0 compares.
type Ages struct {
	// Header is X-Signal-Timestamp − server timestamp: the server's own clock on both
	// ends, Desktop's messageAgeSec. Valid if HasHeader.
	Header    time.Duration
	HasHeader bool
	// Clock is our clock − server timestamp: includes the delivery and our clock's skew.
	Clock time.Duration
}

// Age is the one pkg/sig judges an offer by: the header's if there is one.
func (a Ages) Age() time.Duration {
	if a.HasHeader {
		return a.Header
	}
	return a.Clock
}

// MessageAges computes both ages at now. A negative difference (clocks a few ms apart)
// counts as 0.
func MessageAges(serverTS, receivedTS uint64, now time.Time) Ages {
	server := time.UnixMilli(int64(serverTS))
	a := Ages{Clock: max(0, now.Sub(server))}
	if receivedTS != 0 {
		a.HasHeader = true
		a.Header = max(0, time.UnixMilli(int64(receivedTS)).Sub(server))
	}
	return a
}

// FromSignal turns one received CallMessage into pkg/sig's envelope and messages: one
// Message per part, ICE updates grouped per call id, each with the message's
// destinationDeviceId. identity is the sender's ACI identity key (zero if the caller
// has none, as sig-test -listen). unknown is the size of fields signalpb does not know (legacy
// or new ones), which are skipped; the caller logs it.
func FromSignal(evt *events.CallMessage, identity sig.IdentityKey, now time.Time) (env sig.Envelope, msgs []sig.Message, ages Ages, unknown int) {
	ages = MessageAges(evt.ServerTimestamp, evt.ReceivedTimestamp, now)
	env = sig.Envelope{
		From:       sig.Peer{ACI: evt.Sender.String(), Identity: identity},
		FromDevice: sig.DeviceID(evt.SenderDevice),
		ToPNI:      evt.Destination.Type == libsignalgo.ServiceIDTypePNI,
		Age:        ages.Age(),
	}
	cm := evt.Message
	if cm == nil {
		return env, nil, ages, 0
	}
	unknown = len(cm.ProtoReflect().GetUnknown())
	dest := sig.DeviceID(cm.GetDestinationDeviceId())
	if o := cm.GetOffer(); o != nil {
		msgs = append(msgs, sig.Message{Kind: sig.KindOffer, CallID: sig.CallID(o.GetId()),
			Video: o.GetType() == signalpb.CallMessage_Offer_OFFER_VIDEO_CALL, Opaque: o.GetOpaque(), Destination: dest})
	}
	if a := cm.GetAnswer(); a != nil {
		msgs = append(msgs, sig.Message{Kind: sig.KindAnswer, CallID: sig.CallID(a.GetId()), Opaque: a.GetOpaque(), Destination: dest})
	}
	for _, u := range cm.GetIceUpdate() {
		id := sig.CallID(u.GetId())
		if n := len(msgs); n > 0 && msgs[n-1].Kind == sig.KindICE && msgs[n-1].CallID == id {
			msgs[n-1].ICE = append(msgs[n-1].ICE, u.GetOpaque())
			continue
		}
		msgs = append(msgs, sig.Message{Kind: sig.KindICE, CallID: id, ICE: [][]byte{u.GetOpaque()}, Destination: dest})
	}
	if b := cm.GetBusy(); b != nil {
		msgs = append(msgs, sig.Message{Kind: sig.KindBusy, CallID: sig.CallID(b.GetId()), Destination: dest})
	}
	if h := cm.GetHangup(); h != nil {
		msgs = append(msgs, sig.Message{Kind: sig.KindHangup, CallID: sig.CallID(h.GetId()),
			Hangup: fromHangupType(h.GetType()), HangupDevice: sig.DeviceID(h.GetDeviceId()), Destination: dest})
	}
	if o := cm.GetOpaque(); o != nil {
		msgs = append(msgs, sig.Message{Kind: sig.KindOpaque, Opaque: o.GetData(),
			Immediate: o.GetUrgency() == signalpb.CallMessage_Opaque_HANDLE_IMMEDIATELY, Destination: dest})
	}
	return env, msgs, ages, unknown
}

// fromHangupType maps the type; both protos number them alike, so an unknown value is
// kept as its number (HangupType's String shows it).
func fromHangupType(t signalpb.CallMessage_Hangup_Type) sig.HangupType {
	switch t {
	case signalpb.CallMessage_Hangup_HANGUP_NORMAL:
		return sig.HangupNormal
	case signalpb.CallMessage_Hangup_HANGUP_ACCEPTED:
		return sig.HangupAccepted
	case signalpb.CallMessage_Hangup_HANGUP_DECLINED:
		return sig.HangupDeclined
	case signalpb.CallMessage_Hangup_HANGUP_BUSY:
		return sig.HangupBusy
	case signalpb.CallMessage_Hangup_HANGUP_NEED_PERMISSION:
		return sig.HangupNeedPermission
	}
	return sig.HangupType(t)
}

func toHangupType(t sig.HangupType) (signalpb.CallMessage_Hangup_Type, error) {
	switch t {
	case sig.HangupNormal:
		return signalpb.CallMessage_Hangup_HANGUP_NORMAL, nil
	case sig.HangupAccepted:
		return signalpb.CallMessage_Hangup_HANGUP_ACCEPTED, nil
	case sig.HangupDeclined:
		return signalpb.CallMessage_Hangup_HANGUP_DECLINED, nil
	case sig.HangupBusy:
		return signalpb.CallMessage_Hangup_HANGUP_BUSY, nil
	case sig.HangupNeedPermission:
		return signalpb.CallMessage_Hangup_HANGUP_NEED_PERMISSION, nil
	}
	return 0, fmt.Errorf("signalcalls: unknown hangup type %v", t)
}

var errNoKind = errors.New("signalcalls: message without a kind")

// ToSignal builds the CallMessage pkg/sig sends (Client.Send wraps it in a Content for
// signalmeow's SendMessage, which derives the urgency from it). A NORMAL hangup carries no device id, as RingRTC sends it.
func ToSignal(m sig.Message) (*signalpb.CallMessage, error) {
	id := proto.Uint64(uint64(m.CallID))
	cm := &signalpb.CallMessage{}
	switch m.Kind {
	case sig.KindOffer:
		t := signalpb.CallMessage_Offer_OFFER_AUDIO_CALL
		if m.Video {
			t = signalpb.CallMessage_Offer_OFFER_VIDEO_CALL
		}
		cm.Offer = &signalpb.CallMessage_Offer{Id: id, Type: t.Enum(), Opaque: m.Opaque}
	case sig.KindAnswer:
		cm.Answer = &signalpb.CallMessage_Answer{Id: id, Opaque: m.Opaque}
	case sig.KindICE:
		if len(m.ICE) == 0 {
			return nil, errors.New("signalcalls: ICE message without candidates")
		}
		for _, c := range m.ICE {
			cm.IceUpdate = append(cm.IceUpdate, &signalpb.CallMessage_IceUpdate{Id: id, Opaque: c})
		}
	case sig.KindBusy:
		cm.Busy = &signalpb.CallMessage_Busy{Id: id}
	case sig.KindHangup:
		t, err := toHangupType(m.Hangup)
		if err != nil {
			return nil, err
		}
		cm.Hangup = &signalpb.CallMessage_Hangup{Id: id, Type: t.Enum()}
		if m.Hangup != sig.HangupNormal {
			cm.Hangup.DeviceId = proto.Uint32(uint32(m.HangupDevice))
		}
	case sig.KindOpaque:
		cm.Opaque = &signalpb.CallMessage_Opaque{Data: m.Opaque}
		if m.Immediate {
			cm.Opaque.Urgency = signalpb.CallMessage_Opaque_HANDLE_IMMEDIATELY.Enum()
		}
	case 0:
		return nil, errNoKind
	default:
		return nil, fmt.Errorf("signalcalls: unknown message kind %v", m.Kind)
	}
	if m.Destination != 0 {
		cm.DestinationDeviceId = proto.Uint32(uint32(m.Destination))
	}
	return cm, nil
}
