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

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	up "go.mau.fi/util/configupgrade"
	"go.mau.fi/util/ptr"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/portal"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

const (
	callsEnabled = "calls: {enabled: true}"
	settingKey   = database.Key("signal_rtc_calls_setting:" + string(testOwner))

	memberType = "org.matrix.msc3401.call.member"
	ringType   = "org.matrix.msc4075.rtc.notification"
)

func init() {
	testOffer = newOffer
	offVariants = append(offVariants,
		offVariant{name: "calls enabled, off", config: callsEnabled, answers: true, before: stored("off")},
		offVariant{name: "calls enabled, unknown setting", config: callsEnabled, answers: true, before: stored("loud")},
		offVariant{name: "calls enabled, unreadable setting", config: callsEnabled, answers: true, before: func(t *testing.T, b *testBridge) {
			if _, err := b.db.Exec(context.Background(), "ALTER TABLE kv_store RENAME TO kv_gone"); err != nil {
				t.Fatal(err)
			}
		}},
		// The script goes on while the call's late-answer window is open.
		offVariant{name: "calls used, off again", config: callsEnabled, answers: true, before: stored("off"), middle: func(t *testing.T, b *testBridge) {
			b.relays()
			b.calls(t, "video")
			b.contact(t, aciPeer, func(r *types.Recipient) { r.Whitelisted = ptr.Ptr(true) })
			room := b.portalRoom(t, aciPeer)
			b.peer.call(t, offerMsg(77))
			b.eventually(t, "the ghost's membership", func() bool { return len(b.hs.events(room, memberType)) > 0 })
			b.peer.call(t, hangupMsg(77, signalpb.CallMessage_Hangup_HANGUP_NORMAL))
			b.eventually(t, "the end notice", func() bool { return len(b.notices(room)) > 0 })
			b.calls(t, "off")
		}})
}

// stored is an offVariant's before: v is the owner's setting in the bridge's DB.
func stored(v string) func(*testing.T, *testBridge) {
	return func(_ *testing.T, b *testBridge) { b.DB.KV.Set(context.Background(), settingKey, v) }
}

// With calls off, Element's button is answered as on WhatsApp: the bot's notice, the ring declined
// for the contact, and nobody joins or goes to Signal (TestOffIsUpstream has the rest).
func TestCallsOffButton(t *testing.T) {
	b := newTestBridge(t, callsEnabled, (*testBridge).relays, func(b *testBridge) { stored("off")(t, b) })
	room := b.portalWith(t, b.peer)
	lines := b.tr.do(t, "the button", func() {
		b.button(room)
		b.eventually(t, "the notice", func() bool { return len(b.notices(room)) > 0 })
	})
	if n := b.notices(room); len(n) != 1 || !strings.HasPrefix(n[0], "Signal calls are off for you.") {
		t.Errorf("notices %q", n)
	}
	for _, l := range lines {
		if strings.Contains(l, "CallMessage") || strings.Contains(l, memberType) {
			t.Errorf("sent %s", l)
		}
	}
	if b.client().calls.Connected() {
		t.Error("the login has calls")
	}
}

// newOffer is a real endpoint's offer.
func newOffer() []byte {
	got := make(chan []byte, 1)
	ep := must(sig.NewEndpoint(sig.Config{Device: 1, Log: zerolog.Nop(), Send: func(_ context.Context, _ sig.Peer, m sig.Message) error {
		if m.Kind == sig.KindOffer {
			got <- m.Opaque
		}
		return nil
	}}))
	defer ep.Close()
	must(ep.Dial(context.Background(), sig.Peer{ACI: aciOurs.String()}, false, nil))
	return <-got
}

func offerMsg(id uint64) *signalpb.CallMessage {
	return &signalpb.CallMessage{Offer: &signalpb.CallMessage_Offer{Id: &id, Opaque: newOffer(),
		Type: signalpb.CallMessage_Offer_OFFER_AUDIO_CALL.Enum()}}
}

func hangupMsg(id uint64, typ signalpb.CallMessage_Hangup_Type) *signalpb.CallMessage {
	return &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: &id, Type: &typ}}
}

// relays gives the bridge a TURN server, and a LiveKit without media: a call rings no longer than
// until that fails, which is all these tests need.
func (b *testBridge) relays() {
	b.hs.mu.Lock()
	b.hs.sfu = func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no LiveKit here", 500) }
	b.hs.mu.Unlock()
	b.signal.mu.Lock()
	defer b.signal.mu.Unlock()
	b.signal.relays = func() (uint32, string) {
		return 200, `{"relays":[{"username":"u","password":"p","ttl":86400,"urls":["turn:127.0.0.1:9"]}]}`
	}
}

// callsOn waits until the login has calls, which they are without a command.
func (b *testBridge) callsOn(t testing.TB) {
	t.Helper()
	b.eventually(t, "calls", b.client().calls.Connected)
}

// calls is the owner's command `calls`, and waits for the login to follow it.
func (b *testBridge) calls(t testing.TB, setting string) {
	t.Helper()
	b.conn.calls.Command(context.Background(), testOwner, []string{setting})
	b.eventually(t, "calls "+setting, func() bool { return b.client().calls.Connected() == (setting != "off") })
}

// notices are the texts of the room's m.notice events, upstream's "Call ended" not included.
func (b *testBridge) notices(room id.RoomID) (texts []string) {
	for _, e := range b.hs.events(room, "m.room.message") {
		m := message(e)
		if m.MsgType == event.MsgNotice && m.Body != "Call ended" {
			texts = append(texts, m.Body)
		}
	}
	return
}

// upstreamNotices counts upstream's "Incoming call" and "Call ended" in the room.
func (b *testBridge) upstreamNotices(room id.RoomID) (incoming, ended int) {
	for _, e := range b.hs.events(room, "m.room.message") {
		switch message(e).Body {
		case "Incoming call":
			incoming++
		case "Call ended":
			ended++
		}
	}
	return
}

func message(e *event.Event) (m event.MessageEventContent) {
	must(0, json.Unmarshal(e.Content.VeryRaw, &m))
	return
}

// portalWith makes the DM portal with p by a text from them, whom Signal's storage says is
// accepted.
func (b *testBridge) portalWith(t testing.TB, p *signalPeer) id.RoomID {
	t.Helper()
	p.text(t, "hello")
	b.eventually(t, "the portal", func() bool { return b.portalRoom(t, p.aci) != "" })
	b.tr.settle(t)
	b.contact(t, p.aci, func(r *types.Recipient) { r.Whitelisted = ptr.Ptr(true) })
	return b.portalRoom(t, p.aci)
}

// button is Element's call button: the owner's membership and ring.
func (b *testBridge) button(room id.RoomID) {
	member := "_" + string(testOwner) + "_ELEMENT_m.call"
	joined := b.hs.put(room, testOwner, memberType, &member, rawJSON(obj{"application": "m.call", "call_id": "",
		"scope": "m.room", "device_id": "ELEMENT", "expires": 14400000, "created_ts": time.Now().UnixMilli(),
		"focus_active":   obj{"type": "livekit", "focus_selection": "oldest_membership"},
		"foci_preferred": []obj{{"type": "livekit", "livekit_service_url": b.hs.srv.URL, "livekit_alias": room}}}))
	b.owner(room, ringType, obj{"notification_type": "ring", "lifetime": 30000, "sender_ts": time.Now().UnixMilli(),
		"m.mentions": obj{"room": true, "user_ids": []string{}}, "m.relates_to": obj{"rel_type": "m.reference", "event_id": joined}})
}

func (b *testBridge) leave(room id.RoomID) {
	b.hs.put(room, testOwner, memberType, new("_"+string(testOwner)+"_ELEMENT_m.call"), rawJSON(obj{}))
}

// upstreamExampleConfig is mautrix-signal's own example config, as a config written before
// the fork has it.
var upstreamExampleConfig = strings.TrimSuffix(ExampleConfig, callsExampleConfig)

// The network section goes through the fork's upgrader the way mxmain does it. An old config
// gets the block with calls disabled.
func TestCallsConfigUpgrade(t *testing.T) {
	if upstreamExampleConfig == ExampleConfig {
		t.Fatal("ExampleConfig does not end with the calls block")
	}
	indent := func(s string) string {
		return "network:\n    " + strings.ReplaceAll(strings.TrimSuffix(s, "\n"), "\n", "\n    ") + "\n"
	}
	_, _, upgrader := (&SignalConnector{}).GetConfig()
	full := up.MergeUpgraders(indent(ExampleConfig), &up.ProxyUpgrader{Target: upgrader, Prefix: []string{"network"}})
	mine := strings.Replace(upstreamExampleConfig, "device_name: mautrix-signal", "device_name: mine", 1)
	if mine == upstreamExampleConfig {
		t.Fatal("the example config's device_name changed; fix the test")
	}
	defaults := portal.Config{RingRecipientWorkaround: true, RingRecipientPulse: portal.DefaultRingRecipientPulse}
	set := defaults
	set.Enabled, set.RingRecipientPulse = true, 3*time.Second
	for _, tc := range []struct {
		name, old string
		want      portal.Config
	}{
		{"before the fork", mine, defaults},
		{"set", mine + "calls:\n    enabled: true\n    ring_recipient_pulse: 3s\n", set},
	} {
		out, err := up.DoBytes([]byte(indent(tc.old)), full)
		if err != nil {
			t.Fatal(err)
		}
		var got struct {
			Network SignalConfig `yaml:"network"`
		}
		if err := yaml.Unmarshal(out, &got); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if !reflect.DeepEqual(got.Network.Calls, tc.want) || got.Network.DeviceName != "mine" {
			t.Errorf("%s: calls = %+v (device_name %q), want %+v\n%s", tc.name, got.Network.Calls, got.Network.DeviceName, tc.want, out)
		}
	}
}

// handlers counts the handlers registered on ep (its map is unexported).
func handlers(ep *appservice.EventProcessor) (n int) {
	m := reflect.ValueOf(ep).Elem().FieldByName("handlers")
	for _, k := range m.MapKeys() {
		n += m.MapIndex(k).Len()
	}
	return n
}

// Disabled, the bridge has no hub, no session, no Matrix handlers and no commands of ours,
// and one line in the log says so. With asynchronous transactions there are no calls either.
func TestInitCalls(t *testing.T) {
	help := func(b *testBridge) string {
		return commands.FormatHelp(&commands.Event{Bridge: b.Bridge, Processor: b.Commands.(*commands.Processor),
			User: must(b.GetUserByMXID(context.Background(), testOwner)), RoomID: "!mgmt:example.com"})
	}
	off := newTestBridge(t, "")
	n := handlers(off.mx.EventProcessor)
	if off.conn.calls != nil || off.client().calls != nil || strings.Contains(help(off), "Calls") {
		t.Error("disabled, there is a hub, a session or a command")
	}
	if !strings.Contains(off.log.String(), `"message":"calls disabled (config)"`) || strings.Contains(off.log.String(), `"component":"calls"`) {
		t.Error("disabled, the log does not say so, or has more")
	}
	off.mx.Config.AppService.AsyncTransactions = true
	off.conn.Config.Calls.Enabled = true
	off.conn.initCalls()
	if off.conn.calls != nil || handlers(off.mx.EventProcessor) != n {
		t.Error("asynchronous transactions, and there is a hub")
	}
	off.stop()

	on := newTestBridge(t, callsEnabled)
	if got, want := handlers(on.mx.EventProcessor), n+len(on.conn.calls.EventTypes()); on.client().calls == nil || got != want {
		t.Errorf("enabled: session %v, %d Matrix handlers, want %d", on.client().calls, got, want)
	}
	const section = "#### Calls\n" +
		"**call** - Call this chat on Signal as a voice call: you get a voice ring here; answer it and Signal rings the contact. " +
		"For a video call to a contact, use the video call button.\n" +
		"**calls** [off/voice/video] - Show or change how your Signal calls are bridged: off, voice or video (the default).\n\n"
	if h := help(on); !strings.Contains(h, section) {
		t.Errorf("the help lacks our section:\n%s", h)
	}
}

// The commands, as the owner types them, with the setting in the bridge's DB.
func TestCallsCommands(t *testing.T) {
	b := newTestBridge(t, callsEnabled, (*testBridge).relays)
	room := b.portalWith(t, b.peer)
	say := func(body string) string {
		t.Helper()
		before := len(b.notices(room))
		b.owner(room, "m.room.message", obj{"msgtype": "m.text", "body": body})
		b.eventually(t, "the reply to "+body, func() bool { return len(b.notices(room)) > before })
		return b.notices(room)[before]
	}
	if got := say("!signal calls"); !strings.HasPrefix(got, "Your Signal calls: **video**.") {
		t.Errorf("%q", got)
	}
	if got := say("!signal calls voice"); !strings.HasPrefix(got, "Your Signal calls: **voice**, from the next call on.") {
		t.Errorf("%q", got)
	}
	if v, err := b.DB.KV.GetWithError(t.Context(), settingKey); v != "voice" || err != nil {
		t.Errorf("stored %q, %v", v, err)
	}
	b.eventually(t, "the login to follow", b.client().calls.Connected)
	if got := say("!signal call video"); !strings.Contains(got, "!signal call") {
		t.Errorf("%q", got)
	}
	// The ring goes out without a reply.
	b.owner(room, "m.room.message", obj{"msgtype": "m.text", "body": "!signal call"})
	b.eventually(t, "the ghost's membership", func() bool { return len(b.hs.events(room, memberType)) > 0 })
	if m := b.hs.events(room, memberType)[0]; m.Sender != testGhost(aciPeer) || !strings.Contains(*m.StateKey, "SIGVOICE") {
		t.Errorf("the membership is %s's, %s", m.Sender, *m.StateKey)
	}
}

// An offer the hub takes: the ghost joins the call, and neither the offer nor the end posts
// upstream's notice. Texts go both ways meanwhile.
func TestIncomingBridged(t *testing.T) {
	b := newTestBridge(t, callsEnabled, (*testBridge).relays)
	room := b.portalWith(t, b.peer)
	b.callsOn(t)
	b.peer.call(t, offerMsg(5))
	b.eventually(t, "the ghost's membership", func() bool { return len(b.hs.events(room, memberType)) > 0 })
	if m := b.hs.events(room, memberType)[0]; m.Sender != testGhost(aciPeer) {
		t.Errorf("the membership is %s's", m.Sender)
	}
	b.peer.text(t, "during")
	b.owner(room, "m.room.message", obj{"msgtype": "m.text", "body": "also during"})
	b.peer.call(t, hangupMsg(5, signalpb.CallMessage_Hangup_HANGUP_NORMAL))
	b.tr.settle(t)
	if in, out := b.upstreamNotices(room); in+out != 0 {
		t.Errorf("upstream's notices: %d, %d", in, out)
	}
	b.eventually(t, "our text", func() bool { return b.peer.hasText("also during") })
	b.checkLog(t)
}

// A call event from our phone posts upstream's notice, but not for a call the hub bridges.
func TestCallEventBridged(t *testing.T) {
	b := newTestBridge(t, callsEnabled, (*testBridge).relays)
	room := b.portalWith(t, b.peer)
	b.callsOn(t)
	running(t, b, 5)
	started := func(id uint64) (n int) {
		t.Helper()
		b.phone.callEvent(t, id, signalpb.SyncMessage_CallEvent_OUTGOING, signalpb.SyncMessage_CallEvent_AUDIO_CALL)
		b.tr.settle(t)
		for _, e := range b.hs.events(room, "m.room.message") {
			if message(e).Body == "Started a call" {
				n++
			}
		}
		return
	}
	if n := started(5); n != 0 {
		t.Errorf("a bridged call: %d notices", n)
	}
	if n := started(6); n != 1 {
		t.Errorf("our phone's own call: %d notices, want 1", n)
	}
}

func (p *signalPeer) hasText(body string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.ContainsFunc(p.events, func(e events.SignalEvent) bool { return chatText(e).GetBody() == body })
}

// checkLog fails if a line of ours names an account.
func (b *testBridge) checkLog(t testing.TB) {
	t.Helper()
	n := 0
	for line := range strings.Lines(b.log.String()) {
		if !strings.Contains(line, `"component":"calls"`) {
			continue
		}
		n++
		for _, aci := range []uuid.UUID{aciOurs, aciPeer, aciStranger} {
			if strings.Contains(line, aci.String()) {
				t.Errorf("the log names an account: %s", line)
			}
		}
		if strings.Contains(line, "+1000") || strings.Contains(line, "hello") {
			t.Errorf("the log has a number or a text: %s", line)
		}
	}
	if n == 0 {
		t.Error("no line of ours in the log")
	}
}

// The offers the hub does not take: upstream's notices appear, and nothing goes to Signal.
func TestIncomingLeftAlone(t *testing.T) {
	b := newTestBridge(t, callsEnabled)
	b.portalWith(t, b.peer)
	id := uint64(100)
	expect := func(name string, p *signalPeer) {
		t.Helper()
		id++
		var in, out int
		if room := b.portalRoom(t, p.aci); room != "" {
			in, out = b.upstreamNotices(room)
		}
		lines := b.tr.do(t, name, func() {
			p.call(t, offerMsg(id))
			p.call(t, hangupMsg(id, signalpb.CallMessage_Hangup_HANGUP_NORMAL))
		})
		room := b.portalRoom(t, p.aci)
		if in2, out2 := b.upstreamNotices(room); in2 != in+1 || out2 != out+1 {
			t.Errorf("%s: %d and %d of upstream's notices, want one each", name, in2-in, out2-out)
		}
		for _, l := range lines {
			if strings.Contains(l, "CallMessage") || strings.Contains(l, memberType) {
				t.Errorf("%s: sent %s", name, l)
			}
		}
	}
	expect("no relays", b.peer)
	b.conn.calls.Command(t.Context(), testOwner, []string{"off"})
	time.Sleep(time.Second) // else the hub tells the session of the newest setting only
	b.relays()
	b.calls(t, "video")

	b.stranger.sessionWith(t, b)
	// Nothing says that the user accepted them, and nothing says that they did not.
	expect("no portal", b.stranger)
	expect("the portal is of upstream's notice", b.stranger)
	b.stranger.text(t, "hello")
	expect("they wrote", b.stranger)
	room := b.portalRoom(t, aciStranger)
	inbound := func() error {
		_, err := callResolver{s: b.conn, mc: b.mx}.Inbound(t.Context(), b.loginKey(), aciStranger.String())
		return err
	}
	if err := inbound(); !errors.Is(err, portal.ErrNoPortal) {
		t.Errorf("before our answer: %v", err)
	}
	b.owner(room, "m.room.message", obj{"msgtype": "m.text", "body": "who is this?"})
	b.eventually(t, "our answer", func() bool { return b.stranger.hasText("who is this?") })
	b.eventually(t, "that they can ring", func() bool { return inbound() == nil })

	b.contact(t, aciStranger, func(r *types.Recipient) { r.Whitelisted = ptr.Ptr(false) })
	expect("a message request", b.stranger)
	b.contact(t, aciStranger, func(r *types.Recipient) { r.Whitelisted = ptr.Ptr(true) })

	b.calls(t, "off")
	expect("off", b.peer)
	b.checkLog(t)
}

func (b *testBridge) loginKey() portal.LoginKey { return portal.LoginKey(b.login.ID) }

// contact changes what the bridge knows of a contact.
func (b *testBridge) contact(t testing.TB, aci uuid.UUID, change func(*types.Recipient)) {
	t.Helper()
	must(b.client().Client.Store.RecipientStore.LoadAndUpdateRecipient(context.Background(), aci, uuid.Nil,
		func(r *types.Recipient) (bool, error) { change(r); return true, nil }))
}

// sessionWith gives p a session with the bridge's device, without making a portal.
func (p *signalPeer) sessionWith(t testing.TB, b *testBridge) {
	t.Helper()
	at := p.now()
	p.send(t, &signalpb.Content{Content: &signalpb.Content_TypingMessage{TypingMessage: &signalpb.TypingMessage{Timestamp: at,
		Action: signalpb.TypingMessage_STOPPED.Enum()}}})
	b.tr.settle(t)
	if b.portalRoom(t, p.aci) != "" {
		t.Fatal("a portal by typing")
	}
}

// The portals a call can be in, both ways.
func TestCallResolver(t *testing.T) {
	b := newTestBridge(t, callsEnabled)
	room := b.portalWith(t, b.peer)
	ctx, r := t.Context(), callResolver{s: b.conn, mc: b.mx}
	want := &portal.Room{ID: room, Ghost: testGhost(aciPeer), Owner: testOwner, Peer: aciPeer.String()}
	if got, err := r.Inbound(ctx, b.loginKey(), aciPeer.String()); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Inbound = %+v, %v", got, err)
	}
	if got, key, err := r.Outbound(ctx, room, testOwner); err != nil || key != b.loginKey() || !reflect.DeepEqual(got, want) {
		t.Errorf("Outbound = %+v, %q, %v", got, key, err)
	}
	if got, err := r.Inbound(ctx, b.loginKey(), aciStranger.String()); got != nil || !errors.Is(err, portal.ErrNoPortal) {
		t.Errorf("no portal: %+v, %v", got, err)
	}
	if ok, err := b.client().Client.Store.RecipientStore.LoadAllContacts(ctx); err != nil {
		t.Fatal(err)
	} else if slices.ContainsFunc(ok, func(r *types.Recipient) bool { return r.ACI == aciStranger }) {
		t.Error("looking up a stranger made them a contact")
	}
	for _, bad := range []string{"", "nobody"} {
		if _, err := r.Inbound(ctx, b.loginKey(), bad); err == nil {
			t.Errorf("peer %q: no error", bad)
		}
	}
	if _, err := r.Inbound(ctx, "nobody", aciPeer.String()); err == nil || errors.Is(err, portal.ErrNoPortal) {
		t.Errorf("unknown login: %v", err)
	}
	if _, err := r.Member(ctx, b.loginKey(), room, aciPeer.String()); !errors.Is(err, bridge.ErrNoGhost) {
		t.Errorf("Member: %v", err)
	}

	add := func(room id.RoomID, pid networkid.PortalID, receiver networkid.UserLoginID, typ database.RoomType, other networkid.UserID) {
		t.Helper()
		if err := b.DB.Portal.Insert(ctx, &database.Portal{PortalKey: networkid.PortalKey{ID: pid, Receiver: receiver}, MXID: room,
			RoomType: typ, OtherUserID: other, Metadata: &signalid.PortalMetadata{}}); err != nil {
			t.Fatal(err)
		}
	}
	pni := libsignalgo.NewPNIServiceID(uuid.New())
	add("!self:example.com", signalid.MakeDMPortalID(libsignalgo.NewACIServiceID(aciOurs)), b.login.ID, database.RoomTypeDM, signalid.MakeUserID(aciOurs))
	add("!pni:example.com", signalid.MakeDMPortalID(pni), b.login.ID, database.RoomTypeDM, signalid.MakeUserID(pni.UUID))
	add("!group:example.com", signalid.MakeGroupPortalID("Z3JvdXBncm91cGdyb3VwZ3JvdXBncm91cGdyb3VwMTI="), "", database.RoomTypeDefault, "")
	// With split_portals a group's portal has a receiver, too.
	add("!split:example.com", signalid.MakeGroupPortalID("Z3JvdXBncm91cGdyb3VwZ3JvdXBncm91cGdyb3VwMTI="), b.login.ID, database.RoomTypeDefault, "")
	add("!foreign:example.com", signalid.MakeDMPortalID(libsignalgo.NewACIServiceID(aciStranger)), "not-loaded", database.RoomTypeDM, signalid.MakeUserID(aciStranger))
	for _, room := range []id.RoomID{"!self:example.com", "!pni:example.com", "!group:example.com", "!split:example.com", "!foreign:example.com", "!other:example.com"} {
		if got, key, err := r.Outbound(ctx, room, testOwner); got != nil || key != "" || err != nil {
			t.Errorf("%s: %+v, %q, %v", room, got, key, err)
		}
	}
	if got, err := r.Inbound(ctx, b.loginKey(), aciOurs.String()); got != nil || !errors.Is(err, portal.ErrNoPortal) {
		t.Errorf("Note to Self: %+v, %v", got, err)
	}
	if got := b.conn.callLabel(ctx, uuid.New()); got != "your contact" {
		t.Errorf("a contact without a ghost is %q", got)
	}
}

// In a push-only run neither a login nor a Matrix event reaches the hub.
func TestBackground(t *testing.T) {
	b := newTestBridge(t, callsEnabled, (*testBridge).relays)
	room := b.portalWith(t, b.peer)
	b.callsOn(t)
	b.Background = true
	defer func() { b.Background = false }()
	login := &bridgev2.UserLogin{UserLogin: b.login.UserLogin, Bridge: b.Bridge, Log: zerolog.Nop()}
	if err := b.conn.LoadUserLogin(t.Context(), login); err != nil {
		t.Fatal(err)
	}
	if login.Client.(*SignalClient).calls != nil {
		t.Error("a session in a push-only run")
	}
	b.button(room)
	b.tr.settle(t)
	if strings.Contains(b.log.String(), "outbound trigger") {
		t.Error("a Matrix event reached the hub in a push-only run")
	}
}

// running bridges an incoming call that goes on until something ends it, and returns its login's
// client. LiveKit does not answer: with relays' failing one the call would end by itself.
func running(t *testing.T, b *testBridge, id uint64) *SignalClient {
	t.Helper()
	b.hs.mu.Lock()
	b.hs.sfu = func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	b.hs.mu.Unlock()
	b.peer.call(t, offerMsg(id))
	b.eventually(t, "the call", func() bool { return b.client().calls.Bridged(id) })
	return b.client()
}

func (b *testBridge) ended(t testing.TB, room id.RoomID, notices int) {
	t.Helper()
	b.eventually(t, "the call's end", func() bool { return len(b.notices(room)) > notices })
}

// A logout ends the call first: its hangup is sent before the device is unlinked.
func TestLogoutEndsCall(t *testing.T) {
	b := newTestBridge(t, callsEnabled, (*testBridge).relays)
	b.portalWith(t, b.peer)
	b.callsOn(t)
	c := running(t, b, 5)
	c.LogoutRemote(b.login.Log.WithContext(t.Context()))
	if c.calls.Connected() || !strings.Contains(b.log.String(), "calls detached") {
		t.Error("the session is still attached")
	}
	log := b.log.String()
	if d, u := strings.Index(log, "calls detached"), strings.Index(log, `"/v1/devices/2"`); u >= 0 && u < d {
		t.Error("unlinked before the calls were detached")
	}
}

// Logged out by Signal: the session is closed before the keys are cleared, and on the path of
// signalmeow's key check, which clears them and closes the sockets first, the call ends too.
func TestLoggedOutEndsCall(t *testing.T) {
	for _, keysFirst := range []bool{false, true} {
		b := newTestBridge(t, callsEnabled, (*testBridge).relays)
		room := b.portalWith(t, b.peer)
		b.callsOn(t)
		c := running(t, b, 5)
		n := len(b.notices(room))
		start := time.Now()
		if keysFirst {
			if err := c.Client.ClearKeysAndDisconnect(t.Context()); err != nil {
				t.Log(err)
			}
			c.handleSignalEvent(&events.LoggedOut{Error: errors.New("test")})
		} else {
			b.signal.mu.Lock()
			b.signal.devices[bridgeDevice].refuse = 403
			b.signal.mu.Unlock()
			c.Client.ForceReconnect()
		}
		b.ended(t, room, n)
		b.eventually(t, "the logged-out state", func() bool { return !c.Client.IsLoggedIn() })
		if c.calls.Connected() {
			t.Error("the session is still attached")
		}
		if d := time.Since(start); d > 8*time.Second {
			t.Errorf("keys first %v: took %s", keysFirst, d)
		}
		b.stop()
	}
}

// Ending a call at a shutdown leaves the client time for its own part of the 5 s bridgev2
// allows, also when Signal does not answer any more (upstream then waits up to 5 s for its
// websocket's close by itself).
func TestShutdownInCall(t *testing.T) {
	b := newTestBridge(t, callsEnabled, (*testBridge).relays)
	b.portalWith(t, b.peer)
	b.callsOn(t)
	running(t, b, 5)
	b.signal.mu.Lock() // the server answers nothing from here on
	start := time.Now()
	b.client().calls.Close()
	d := time.Since(start)
	b.signal.mu.Unlock()
	if d > 4500*time.Millisecond {
		t.Errorf("Close took %s", d)
	}
}

// A login's next generation, from a login again or bridgev2's reconnect after an unknown error,
// ends the running call and bridges the next.
func TestNextGeneration(t *testing.T) {
	for name, renew := range map[string]func(t *testing.T, b *testBridge){
		"login again": func(t *testing.T, b *testBridge) {
			user := must(b.GetUserByMXID(t.Context(), testOwner))
			b.login = must(user.NewLogin(t.Context(), &database.UserLogin{ID: b.login.ID, RemoteName: "ours"}, nil))
			b.login.Client.Connect(b.login.Log.WithContext(context.Background()))
		},
		"reconnect": func(t *testing.T, b *testBridge) {
			// bridgev2's unknownErrorReconnect, without its wait of at least a minute.
			b.login.Disconnect()
			if err := b.conn.LoadUserLogin(b.login.Log.WithContext(context.Background()), b.login); err != nil {
				t.Fatal(err)
			}
			b.login.Client.Connect(b.login.Log.WithContext(context.Background()))
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := newTestBridge(t, callsEnabled, (*testBridge).relays)
			room := b.portalWith(t, b.peer)
			b.callsOn(t)
			old := running(t, b, 5)
			n := len(b.notices(room))
			renew(t, b)
			b.ended(t, room, n)
			if b.client() == old {
				t.Fatal("the same client")
			}
			if old.calls.Connected() {
				t.Error("the old session is still attached")
			}
			b.eventually(t, "the new session", b.client().calls.Connected)
			b.tr.settle(t)
			members := len(b.hs.events(room, memberType))
			running(t, b, 6)
			b.eventually(t, "the ghost's membership", func() bool { return len(b.hs.events(room, memberType)) > members })
			if in, _ := b.upstreamNotices(room); in != 0 {
				t.Errorf("%d upstream notices", in)
			}
		})
	}
}

// With calls disabled every hook does nothing.
func TestNilHooks(t *testing.T) {
	var s *callSession
	s.SetConnected(true)
	s.Handle(&events.CallMessage{Message: &signalpb.CallMessage{}})
	s.Close()
	if s.Bridged(1) {
		t.Error("a nil session claims a call")
	}
}

func TestKVAdapter(t *testing.T) {
	b := newTestBridge(t, "")
	kv, ctx := kvAdapter{b.DB.KV}, t.Context()
	expect := func(want string) {
		t.Helper()
		if v, err := kv.Get(ctx, "signal_rtc_calls:x"); v != want || err != nil {
			t.Errorf("%q, %v; want %q", v, err, want)
		}
	}
	expect("")
	must(0, kv.Set(ctx, "signal_rtc_calls:x", "[]"))
	expect("[]")
	must(0, kv.Delete(ctx, "signal_rtc_calls:x"))
	expect("")
	if _, err := b.db.Exec(ctx, "ALTER TABLE kv_store RENAME TO kv_gone"); err != nil {
		t.Fatal(err)
	}
	if _, err := kv.Get(ctx, "signal_rtc_calls:x"); err == nil {
		t.Error("a failing DB is an empty one")
	}
}
