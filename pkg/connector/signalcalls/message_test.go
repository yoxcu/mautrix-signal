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
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"

	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

const testACI = "1a2b3c4d-0000-4000-8000-000000000001"

var t0 = time.UnixMilli(1_762_300_000_000)

// received is cm from testACI's device 1.
func received(cm *signalpb.CallMessage) *events.CallMessage {
	return &events.CallMessage{Sender: uuid.MustParse(testACI), SenderDevice: 1, Message: cm}
}

func TestMessageAges(t *testing.T) {
	server := uint64(t0.UnixMilli())
	for _, tc := range []struct {
		name       string
		received   uint64
		now        time.Time
		want       Ages
		wantJudged time.Duration
	}{
		{"header", server + 180, t0.Add(230 * time.Millisecond),
			Ages{Header: 180 * time.Millisecond, HasHeader: true, Clock: 230 * time.Millisecond}, 180 * time.Millisecond},
		{"no header", 0, t0.Add(230 * time.Millisecond),
			Ages{Clock: 230 * time.Millisecond}, 230 * time.Millisecond},
		{"header before the server timestamp", server - 5, t0.Add(10 * time.Millisecond),
			Ages{HasHeader: true, Clock: 10 * time.Millisecond}, 0},
		{"our clock behind", server + 50, t0.Add(-time.Second),
			Ages{Header: 50 * time.Millisecond, HasHeader: true}, 50 * time.Millisecond},
		{"queued for a minute", server + 61_000, t0.Add(61_200 * time.Millisecond),
			Ages{Header: 61 * time.Second, HasHeader: true, Clock: 61_200 * time.Millisecond}, 61 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := MessageAges(server, tc.received, tc.now)
			if got != tc.want {
				t.Errorf("MessageAges = %+v, want %+v", got, tc.want)
			}
			if got.Age() != tc.wantJudged {
				t.Errorf("Age() = %v, want %v", got.Age(), tc.wantJudged)
			}
		})
	}
}

func TestFromSignalEnvelope(t *testing.T) {
	key := sig.IdentityKey{1, 2, 3}
	in := &events.CallMessage{Sender: uuid.MustParse(testACI), SenderDevice: 3,
		Destination: libsignalgo.NewPNIServiceID(uuid.New()), ServerTimestamp: uint64(t0.UnixMilli()),
		ReceivedTimestamp: uint64(t0.UnixMilli()) + 40, Message: &signalpb.CallMessage{}}
	env, msgs, ages, unknown := FromSignal(in, key, t0.Add(time.Second))
	want := sig.Envelope{From: sig.Peer{ACI: testACI, Identity: key}, FromDevice: 3, ToPNI: true, Age: 40 * time.Millisecond}
	if env != want {
		t.Errorf("envelope = %+v, want %+v", env, want)
	}
	if len(msgs) != 0 || unknown != 0 || !ages.HasHeader {
		t.Errorf("empty CallMessage: msgs %v, unknown %d, ages %+v", msgs, unknown, ages)
	}
	if _, msgs, _, _ := FromSignal(received(nil), sig.IdentityKey{}, t0); msgs != nil {
		t.Errorf("nil CallMessage gave %v", msgs)
	}
}

// Every part, both ways: what FromSignal makes of a CallMessage, and that ToSignal
// gives the same CallMessage back.
func TestRoundTrip(t *testing.T) {
	id := proto.Uint64(0x5f1e2d3c4b5a6978)
	video := signalpb.CallMessage_Offer_OFFER_VIDEO_CALL
	audio := signalpb.CallMessage_Offer_OFFER_AUDIO_CALL
	for _, tc := range []struct {
		name string
		cm   *signalpb.CallMessage
		want sig.Message
	}{
		{"voice offer", &signalpb.CallMessage{Offer: &signalpb.CallMessage_Offer{Id: id, Type: audio.Enum(), Opaque: []byte{1, 2}}},
			sig.Message{Kind: sig.KindOffer, CallID: 0x5f1e2d3c4b5a6978, Opaque: []byte{1, 2}}},
		{"video offer to device 2", &signalpb.CallMessage{
			Offer:               &signalpb.CallMessage_Offer{Id: id, Type: video.Enum(), Opaque: []byte{3}},
			DestinationDeviceId: proto.Uint32(2)},
			sig.Message{Kind: sig.KindOffer, CallID: 0x5f1e2d3c4b5a6978, Video: true, Opaque: []byte{3}, Destination: 2}},
		{"answer", &signalpb.CallMessage{Answer: &signalpb.CallMessage_Answer{Id: id, Opaque: []byte{4}}, DestinationDeviceId: proto.Uint32(1)},
			sig.Message{Kind: sig.KindAnswer, CallID: 0x5f1e2d3c4b5a6978, Opaque: []byte{4}, Destination: 1}},
		{"ice", &signalpb.CallMessage{IceUpdate: []*signalpb.CallMessage_IceUpdate{{Id: id, Opaque: []byte{5}}, {Id: id, Opaque: []byte{6}}}},
			sig.Message{Kind: sig.KindICE, CallID: 0x5f1e2d3c4b5a6978, ICE: [][]byte{{5}, {6}}}},
		{"busy", &signalpb.CallMessage{Busy: &signalpb.CallMessage_Busy{Id: id}},
			sig.Message{Kind: sig.KindBusy, CallID: 0x5f1e2d3c4b5a6978}},
		{"hangup normal", &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: id,
			Type: signalpb.CallMessage_Hangup_HANGUP_NORMAL.Enum()}},
			sig.Message{Kind: sig.KindHangup, CallID: 0x5f1e2d3c4b5a6978, Hangup: sig.HangupNormal}},
		{"hangup accepted on 1", &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: id,
			Type: signalpb.CallMessage_Hangup_HANGUP_ACCEPTED.Enum(), DeviceId: proto.Uint32(1)}},
			sig.Message{Kind: sig.KindHangup, CallID: 0x5f1e2d3c4b5a6978, Hangup: sig.HangupAccepted, HangupDevice: 1}},
		{"hangup declined", &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: id,
			Type: signalpb.CallMessage_Hangup_HANGUP_DECLINED.Enum(), DeviceId: proto.Uint32(3)}},
			sig.Message{Kind: sig.KindHangup, CallID: 0x5f1e2d3c4b5a6978, Hangup: sig.HangupDeclined, HangupDevice: 3}},
		{"hangup busy", &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: id,
			Type: signalpb.CallMessage_Hangup_HANGUP_BUSY.Enum(), DeviceId: proto.Uint32(1)}},
			sig.Message{Kind: sig.KindHangup, CallID: 0x5f1e2d3c4b5a6978, Hangup: sig.HangupBusy, HangupDevice: 1}},
		{"hangup need permission", &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: id,
			Type: signalpb.CallMessage_Hangup_HANGUP_NEED_PERMISSION.Enum(), DeviceId: proto.Uint32(0)}},
			sig.Message{Kind: sig.KindHangup, CallID: 0x5f1e2d3c4b5a6978, Hangup: sig.HangupNeedPermission}},
		{"opaque immediate", &signalpb.CallMessage{Opaque: &signalpb.CallMessage_Opaque{Data: []byte{7},
			Urgency: signalpb.CallMessage_Opaque_HANDLE_IMMEDIATELY.Enum()}},
			sig.Message{Kind: sig.KindOpaque, Opaque: []byte{7}, Immediate: true}},
		{"opaque droppable", &signalpb.CallMessage{Opaque: &signalpb.CallMessage_Opaque{Data: []byte{8}}},
			sig.Message{Kind: sig.KindOpaque, Opaque: []byte{8}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, msgs, _, unknown := FromSignal(received(tc.cm), sig.IdentityKey{}, t0)
			if len(msgs) != 1 || !reflect.DeepEqual(msgs[0], tc.want) || unknown != 0 {
				t.Fatalf("FromSignal = %+v (unknown %d), want [%+v]", msgs, unknown, tc.want)
			}
			back, err := ToSignal(msgs[0])
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(back, tc.cm) {
				t.Errorf("ToSignal = %v, want %v", back, tc.cm)
			}
		})
	}
}

func TestFromSignalSeveralParts(t *testing.T) {
	a, b := proto.Uint64(1), proto.Uint64(2)
	cm := &signalpb.CallMessage{
		Offer: &signalpb.CallMessage_Offer{Id: a},
		IceUpdate: []*signalpb.CallMessage_IceUpdate{
			{Id: a, Opaque: []byte{1}}, {Id: a, Opaque: []byte{2}}, {Id: b, Opaque: []byte{3}}, {Id: a, Opaque: []byte{4}},
		},
		Hangup:              &signalpb.CallMessage_Hangup{Id: b},
		DestinationDeviceId: proto.Uint32(2),
	}
	_, msgs, _, _ := FromSignal(received(cm), sig.IdentityKey{}, t0)
	want := []sig.Message{
		{Kind: sig.KindOffer, CallID: 1, Destination: 2},
		{Kind: sig.KindICE, CallID: 1, ICE: [][]byte{{1}, {2}}, Destination: 2},
		{Kind: sig.KindICE, CallID: 2, ICE: [][]byte{{3}}, Destination: 2},
		{Kind: sig.KindICE, CallID: 1, ICE: [][]byte{{4}}, Destination: 2},
		{Kind: sig.KindHangup, CallID: 2, Hangup: sig.HangupNormal, Destination: 2},
	}
	if !reflect.DeepEqual(msgs, want) {
		t.Errorf("FromSignal =\n%+v\nwant\n%+v", msgs, want)
	}
}

// Fields signalpb does not know (a legacy hangup, field 4; anything new) are counted
// and skipped; the known parts still come through.
func TestFromSignalUnknownFields(t *testing.T) {
	known, err := proto.Marshal(&signalpb.CallMessage{Busy: &signalpb.CallMessage_Busy{Id: proto.Uint64(9)}})
	if err != nil {
		t.Fatal(err)
	}
	raw := protowire.AppendTag(known, 4, protowire.BytesType)
	raw = protowire.AppendBytes(raw, []byte{0x08, 0x01})
	cm := &signalpb.CallMessage{}
	if err := proto.Unmarshal(raw, cm); err != nil {
		t.Fatal(err)
	}
	_, msgs, _, unknown := FromSignal(received(cm), sig.IdentityKey{}, t0)
	if unknown != 4 {
		t.Errorf("unknown = %d bytes, want 4", unknown)
	}
	if len(msgs) != 1 || msgs[0].Kind != sig.KindBusy || msgs[0].CallID != 9 {
		t.Errorf("msgs = %+v", msgs)
	}
}

func TestFromSignalUnknownHangupType(t *testing.T) {
	cm := &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: proto.Uint64(1),
		Type: signalpb.CallMessage_Hangup_Type(7).Enum()}}
	_, msgs, _, _ := FromSignal(received(cm), sig.IdentityKey{}, t0)
	if len(msgs) != 1 || msgs[0].Hangup != sig.HangupType(7) {
		t.Fatalf("msgs = %+v", msgs)
	}
	if _, err := ToSignal(msgs[0]); err == nil {
		t.Error("ToSignal sent an unknown hangup type")
	}
}

func TestToSignalErrors(t *testing.T) {
	for _, m := range []sig.Message{
		{},
		{Kind: sig.Kind(99), CallID: 1},
		{Kind: sig.KindICE, CallID: 1},
	} {
		if cm, err := ToSignal(m); err == nil {
			t.Errorf("ToSignal(%+v) = %v, want an error", m, cm)
		}
	}
}

// What -answer will send goes through signalmeow's isUrgent, which looks at the
// parts; a message carries exactly the part it names, and a broadcast has no
// destination field.
func TestToSignalShape(t *testing.T) {
	cm, err := ToSignal(sig.Message{Kind: sig.KindHangup, CallID: 5, Hangup: sig.HangupNormal, HangupDevice: 3})
	if err != nil {
		t.Fatal(err)
	}
	if cm.Hangup.DeviceId != nil {
		t.Errorf("NORMAL hangup carries device id %d", cm.Hangup.GetDeviceId())
	}
	if cm.DestinationDeviceId != nil {
		t.Error("broadcast hangup carries a destination")
	}
	if cm.Offer != nil || cm.Answer != nil || cm.Busy != nil || cm.Opaque != nil || len(cm.IceUpdate) != 0 {
		t.Errorf("hangup message carries other parts: %v", cm)
	}
}

// FuzzFromSignal: whatever CallMessage a peer sends, the adapter does not panic, and
// what it makes of a known part can be sent back.
func FuzzFromSignal(f *testing.F) {
	for _, cm := range []*signalpb.CallMessage{
		{Offer: &signalpb.CallMessage_Offer{Id: proto.Uint64(1), Opaque: []byte{1}}, DestinationDeviceId: proto.Uint32(2)},
		{Hangup: &signalpb.CallMessage_Hangup{Type: signalpb.CallMessage_Hangup_HANGUP_BUSY.Enum()}},
		{IceUpdate: []*signalpb.CallMessage_IceUpdate{{Id: proto.Uint64(1)}, {}}},
	} {
		b, err := proto.Marshal(cm)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		cm := &signalpb.CallMessage{}
		if proto.Unmarshal(b, cm) != nil {
			return
		}
		_, msgs, _, _ := FromSignal(received(cm), sig.IdentityKey{}, t0)
		for _, m := range msgs {
			if _, err := ToSignal(m); err != nil && (m.Kind != sig.KindHangup || m.Hangup <= sig.HangupNeedPermission) {
				t.Errorf("ToSignal(%+v): %v", m, err)
			}
		}
	})
}
