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

package connector

// The proof that a user without calls has upstream's bridge: one script of messages and calls in
// both directions, whose every request to the homeserver and every message to Signal must be the
// one in testdata/upstream.txt. That file is written by the unmodified upstream tree
// (UPDATE_UPSTREAM=1).

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
)

const upstreamTranscript = "testdata/upstream.txt"

// offVariant is a way to have no calls. The fork adds its own (calls_test.go); an upstream tree
// has only the first.
type offVariant struct {
	name   string
	config string
	// before runs before the login, middle after the script's first message has made the
	// portal; what the bridge sends meanwhile does not count.
	before, middle func(t *testing.T, b *testBridge)
	// answers: the bridge may answer Element's side of calls (elementSteps), so what it
	// sends there is not compared.
	answers bool
}

// elementSteps are the script's steps in which Element calls.
var elementSteps = []string{"== our call button", "== our ring", "== our hangup", "== a legacy call"}

// withoutElement is the transcript s without what was sent in the elementSteps.
func withoutElement(s string) string {
	var b strings.Builder
	skip := false
	for l := range strings.Lines(s) {
		if strings.HasPrefix(l, "== ") {
			skip = slices.Contains(elementSteps, strings.TrimSpace(l))
		}
		if !skip || strings.HasPrefix(l, "== ") {
			b.WriteString(l)
		}
	}
	return b.String()
}

var offVariants = []offVariant{{name: "default config"}}

func TestOffIsUpstream(t *testing.T) {
	for _, v := range offVariants {
		t.Run(v.name, func(t *testing.T) {
			got := offScript(t, v)
			if os.Getenv("UPDATE_UPSTREAM") != "" {
				if err := os.MkdirAll("testdata", 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(upstreamTranscript, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			golden, err := os.ReadFile(upstreamTranscript)
			if err != nil {
				t.Fatal(err)
			}
			want := string(golden)
			if v.answers {
				got, want = withoutElement(got), withoutElement(want)
			}
			if got != want {
				t.Errorf("not upstream's transcript:\n%s", diffLines(want, got))
			}
		})
	}
}

func offScript(t *testing.T, v offVariant) string {
	b := newTestBridge(t, v.config, func(b *testBridge) {
		if v.before != nil {
			v.before(t, b)
		}
	})
	do := func(name string, f func()) { t.Helper(); b.tr.do(t, name, f) }
	data := func(m *signalpb.DataMessage) *signalpb.Content {
		return &signalpb.Content{Content: &signalpb.Content_DataMessage{DataMessage: m}}
	}

	var first, second uint64
	do("a contact's first message makes the portal", func() { first = b.peer.text(t, "one") })
	room := b.portalRoom(t, aciPeer)
	if room == "" {
		t.Fatal("no portal")
	}
	if v.middle != nil {
		b.tr.settle(t)
		v.middle(t, b)
		b.tr.settle(t)
	}

	do("a text", func() { second = b.peer.text(t, "two") })
	do("an edit", func() {
		b.peer.send(t, &signalpb.Content{Content: &signalpb.Content_EditMessage{EditMessage: &signalpb.EditMessage{
			TargetSentTimestamp: &second, DataMessage: &signalpb.DataMessage{Body: new("two, edited"), Timestamp: b.peer.now()}}}})
	})
	react := func(remove bool) func() {
		return func() {
			b.peer.send(t, data(&signalpb.DataMessage{Timestamp: b.peer.now(), Reaction: &signalpb.DataMessage_Reaction{
				Emoji: new("👍"), Remove: &remove, TargetAuthorAci: new(aciPeer.String()), TargetSentTimestamp: &first}}))
		}
	}
	do("a reaction", react(false))
	do("a reaction taken back", react(true))
	do("a deletion", func() {
		b.peer.send(t, data(&signalpb.DataMessage{Timestamp: b.peer.now(),
			Delete: &signalpb.DataMessage_Delete{TargetSentTimestamp: &first}}))
	})
	typing := func(a signalpb.TypingMessage_Action) func() {
		return func() {
			b.peer.send(t, &signalpb.Content{Content: &signalpb.Content_TypingMessage{TypingMessage: &signalpb.TypingMessage{
				Timestamp: b.peer.now(), Action: &a}}})
		}
	}
	do("typing", typing(signalpb.TypingMessage_STARTED))
	do("typing stopped", typing(signalpb.TypingMessage_STOPPED))

	var mine id.EventID
	do("our text", func() { mine = b.owner(room, "m.room.message", obj{"msgtype": "m.text", "body": "three"}) })
	do("our edit", func() {
		b.owner(room, "m.room.message", obj{"msgtype": "m.text", "body": "* three, edited",
			"m.new_content": obj{"msgtype": "m.text", "body": "three, edited"}, "m.relates_to": obj{"rel_type": "m.replace", "event_id": mine}})
	})
	var reaction id.EventID
	do("our reaction", func() {
		reaction = b.owner(room, "m.reaction", obj{"m.relates_to": obj{"rel_type": "m.annotation", "event_id": mine, "key": "🎉"}})
	})
	do("our reaction taken back", func() {
		b.hs.put(room, testOwner, "m.room.redaction", nil, rawJSON(obj{"redacts": reaction}))
	})
	ephemeral := func(typ string, content any) {
		b.transaction(t, obj{"ephemeral": []any{obj{"type": typ, "room_id": room, "content": content}}})
	}
	do("our typing", func() { ephemeral("m.typing", obj{"user_ids": []id.UserID{testOwner}}) })
	do("our typing stopped", func() { ephemeral("m.typing", obj{"user_ids": []id.UserID{}}) })
	do("their receipts", func() {
		sent := b.lastSent(t)
		for _, typ := range []signalpb.ReceiptMessage_Type{signalpb.ReceiptMessage_DELIVERY, signalpb.ReceiptMessage_READ} {
			b.peer.send(t, &signalpb.Content{Content: &signalpb.Content_ReceiptMessage{ReceiptMessage: &signalpb.ReceiptMessage{
				Type: &typ, Timestamp: []uint64{sent}}}})
		}
	})
	do("our read receipt", func() {
		b.peer.text(t, "four")
		b.eventually(t, "the message", func() bool { return b.lastFrom(room, testGhost(aciPeer)) != "" })
		b.tr.settle(t)
		ephemeral("m.receipt", obj{string(b.lastFrom(room, testGhost(aciPeer))): obj{"m.read": obj{
			string(testOwner): obj{"ts": time.Now().UnixMilli()}}}})
	})
	do("our deletion", func() { b.hs.put(room, testOwner, "m.room.redaction", nil, rawJSON(obj{"redacts": mine})) })
	do("a text from our phone", func() {
		ts := b.phone.now()
		sent := &signalpb.SyncMessage_Sent{DestinationServiceId: new(aciPeer.String()), Timestamp: ts,
			Message: &signalpb.DataMessage{Body: new("five"), Timestamp: ts}}
		b.phone.send(t, &signalpb.Content{Content: &signalpb.Content_SyncMessage{SyncMessage: &signalpb.SyncMessage{
			Content: &signalpb.SyncMessage_Sent_{Sent: sent}}}})
	})

	// Calls, which upstream answers with its two notices, or not at all.
	offer := func(id uint64, video bool) *signalpb.CallMessage {
		typ := signalpb.CallMessage_Offer_OFFER_AUDIO_CALL
		if video {
			typ = signalpb.CallMessage_Offer_OFFER_VIDEO_CALL
		}
		return &signalpb.CallMessage{Offer: &signalpb.CallMessage_Offer{Id: &id, Type: &typ, Opaque: testOffer()}}
	}
	hangup := func(id uint64) *signalpb.CallMessage {
		return &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: &id, Type: signalpb.CallMessage_Hangup_HANGUP_NORMAL.Enum()}}
	}
	do("a call", func() { b.peer.call(t, offer(1001, false)) })
	do("a call's candidates", func() {
		b.peer.call(t, &signalpb.CallMessage{IceUpdate: []*signalpb.CallMessage_IceUpdate{{Id: new(uint64(1001)), Opaque: []byte{1}}}})
	})
	do("a call's end", func() { b.peer.call(t, hangup(1001)) })
	do("a video call, answered on our phone", func() {
		b.peer.call(t, offer(1002, true))
		b.phone.call(t, &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: new(uint64(1002)),
			Type: signalpb.CallMessage_Hangup_HANGUP_ACCEPTED.Enum(), DeviceId: new(uint32(1))}})
	})
	synced := func(direction signalpb.SyncMessage_CallEvent_Direction, typ signalpb.SyncMessage_CallEvent_Type) func() {
		return func() { b.phone.callEvent(t, 1005, direction, typ) }
	}
	do("a call from our phone", synced(signalpb.SyncMessage_CallEvent_OUTGOING, signalpb.SyncMessage_CallEvent_AUDIO_CALL))
	do("a video call from our phone", synced(signalpb.SyncMessage_CallEvent_OUTGOING, signalpb.SyncMessage_CallEvent_VIDEO_CALL))
	do("our phone's record of a call to us", synced(signalpb.SyncMessage_CallEvent_INCOMING, signalpb.SyncMessage_CallEvent_AUDIO_CALL))
	do("a busy contact", func() {
		b.peer.call(t, &signalpb.CallMessage{Busy: &signalpb.CallMessage_Busy{Id: new(uint64(1003))}})
	})
	do("a stranger's text", func() { b.stranger.text(t, "hi") })
	do("a stranger's call", func() { b.stranger.call(t, offer(1004, false)) })

	// Element's side of calls, which upstream ignores.
	member := "_" + string(testOwner) + "_ELEMENT_m.call"
	var joined id.EventID
	do("our call button", func() {
		joined = b.hs.put(room, testOwner, "org.matrix.msc3401.call.member", &member, rawJSON(obj{"application": "m.call", "call_id": "",
			"scope": "m.room", "device_id": "ELEMENT", "expires": 14400000, "focus_active": obj{"type": "livekit", "focus_selection": "oldest_membership"},
			"foci_preferred": []obj{{"type": "livekit", "livekit_service_url": "https://example.com", "livekit_alias": room}}}))
	})
	do("our ring", func() {
		b.owner(room, "org.matrix.msc4075.rtc.notification", obj{"notification_type": "ring", "lifetime": 30000,
			"sender_ts": time.Now().UnixMilli(), "m.mentions": obj{"room": true, "user_ids": []string{}},
			"m.relates_to": obj{"rel_type": "m.reference", "event_id": joined}})
	})
	do("our hangup", func() { b.hs.put(room, testOwner, "org.matrix.msc3401.call.member", &member, rawJSON(obj{})) })
	do("a legacy call", func() {
		b.owner(room, "m.call.invite", obj{"call_id": "legacy", "party_id": "ELEMENT", "version": "1", "lifetime": 60000,
			"offer": obj{"type": "offer", "sdp": "v=0"}})
	})
	do("a Matrix 2.0 membership", func() { b.owner(room, "org.matrix.msc4143.rtc.member", obj{"slot_id": "m.call#ROOM"}) })

	do("a new connection", func() {
		b.conn.ResetNetworkConnections()
		time.Sleep(200 * time.Millisecond)
		b.waitConnected(t)
	})
	do("a text after it", func() { b.peer.text(t, "six") })
	do("our text after it", func() { b.owner(room, "m.room.message", obj{"msgtype": "m.text", "body": "seven"}) })
	do("shutdown", func() { b.login.Client.Disconnect() })
	return b.tr.all.String()
}

// callEvent is our phone's sync message about its answered call with the contact.
func (p *signalPeer) callEvent(t testing.TB, id uint64, direction signalpb.SyncMessage_CallEvent_Direction, typ signalpb.SyncMessage_CallEvent_Type) {
	t.Helper()
	p.send(t, &signalpb.Content{Content: &signalpb.Content_SyncMessage{SyncMessage: &signalpb.SyncMessage{
		Content: &signalpb.SyncMessage_CallEvent_{CallEvent: &signalpb.SyncMessage_CallEvent{ConversationId: aciPeer[:], CallId: &id,
			Timestamp: p.now(), Type: &typ, Direction: &direction, Event: signalpb.SyncMessage_CallEvent_ACCEPTED.Enum()}}}}})
}

// testOffer is an offer that rtc-bridge's parser takes; upstream does not look at it.
var testOffer = func() []byte { return must(proto.Marshal(&signalpb.CallMessage{})) }

// lastFrom is user's newest message in room.
func (b *testBridge) lastFrom(room id.RoomID, user id.UserID) (last id.EventID) {
	for _, e := range b.hs.events(room, "m.room.message") {
		if e.Sender == user {
			last = e.ID
		}
	}
	return
}

// lastSent is the timestamp of the last text the peer got.
func (b *testBridge) lastSent(t *testing.T) (ts uint64) {
	t.Helper()
	b.peer.mu.Lock()
	defer b.peer.mu.Unlock()
	for _, evt := range b.peer.events {
		if m := chatText(evt); m != nil {
			ts = m.GetTimestamp()
		}
	}
	if ts == 0 {
		t.Error("the peer got no text")
	}
	return
}

// chatText is evt's text message, or nil.
func chatText(evt events.SignalEvent) *signalpb.DataMessage {
	if c, ok := evt.(*events.ChatEvent); ok {
		if m, ok := c.Event.(*signalpb.DataMessage); ok && m.Body != nil {
			return m
		}
	}
	return nil
}

// diffLines are the lines want and got do not share, with their steps.
func diffLines(want, got string) string {
	parse := func(s string) (steps []string, lines map[string][]string) {
		lines = map[string][]string{}
		for l := range strings.Lines(s) {
			if strings.HasPrefix(l, "== ") {
				steps = append(steps, l)
			} else {
				step := steps[len(steps)-1]
				lines[step] = append(lines[step], l)
			}
		}
		return
	}
	steps, wants := parse(want)
	_, gots := parse(got)
	var b strings.Builder
	for _, step := range steps {
		w, g := wants[step], gots[step]
		if slices.Equal(w, g) {
			continue
		}
		b.WriteString(step)
		for _, l := range w {
			if !slices.Contains(g, l) {
				b.WriteString("- " + l)
			}
		}
		for _, l := range g {
			if !slices.Contains(w, l) {
				b.WriteString("+ " + l)
			}
		}
		fmt.Fprintf(&b, "  (%d lines, want %d)\n", len(g), len(w))
	}
	return b.String()
}
