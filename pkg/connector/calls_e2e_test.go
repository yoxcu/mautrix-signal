//go:build e2e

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

// Whole calls through the bridge of calls_harness_test.go: a contact's real Signal endpoint on a
// real signalmeow client, a TURN server in the process, and a LiveKit server of the test's own
// (LIVEKIT_SERVER, else the one of the local test bed). You are only a call membership here: what
// Element hears and sees is pkg/portal's end-to-end tests' subject.

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/livekit/protocol/auth"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/turn/v5"
	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-signal/pkg/connector/signalcalls"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

func init() {
	// The other half of "calls used, off again": a call that was answered and connected.
	offVariants = append(offVariants, offVariant{name: "a whole call, off again", config: callsEnabled, answers: true,
		before: stored("off"), middle: func(t *testing.T, b *testBridge) {
			b.media(t)
			b.calls(t, "video")
			b.contact(t, aciPeer, func(r *types.Recipient) { r.Whitelisted = ptr.Ptr(true) })
			c := b.answered(t, b.portalRoom(t, aciPeer), b.peer.app(t), true)
			c.Hangup("done")
			b.eventually(t, "the end notice", func() bool { return len(b.notices(b.portalRoom(t, aciPeer))) > 0 })
			b.leave(b.portalRoom(t, aciPeer))
			b.calls(t, "off")
		}})
}

const (
	lkKey    = "key"
	lkSecret = "a secret of at least thirty-two characters"
)

// leave ends the owner's membership, as Element does.
func (b *testBridge) leave(room id.RoomID) {
	b.hs.put(room, testOwner, memberType, new("_"+string(testOwner)+"_ELEMENT_m.call"), rawJSON(obj{}))
}

// media gives the bridge a LiveKit server and a TURN server.
func (b *testBridge) media(t testing.TB) {
	t.Helper()
	bin := os.Getenv("LIVEKIT_SERVER")
	if bin == "" {
		bin = os.ExpandEnv("$HOME/.cache/m0-local/bin/livekit-server")
	}
	if _, err := os.Stat(bin); err != nil {
		t.Skipf("no livekit-server: %v", err)
	}
	port := func() int {
		l := must(net.Listen("tcp4", "127.0.0.1:0"))
		defer l.Close()
		return l.Addr().(*net.TCPAddr).Port
	}
	http1, tcp, udp := port(), port(), port()
	dir := t.TempDir()
	conf := fmt.Sprintf("port: %d\nbind_addresses: [\"127.0.0.1\"]\nkeys: {%s: %s}\nlogging: {level: warn}\n"+
		"rtc: {tcp_port: %d, udp_port: %d, use_external_ip: false}\n", http1, lkKey, lkSecret, tcp, udp)
	must(0, os.WriteFile(filepath.Join(dir, "livekit.yaml"), []byte(conf), 0o600))
	cmd := exec.Command(bin, "--config", filepath.Join(dir, "livekit.yaml"))
	must(0, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	b.eventually(t, "LiveKit", func() bool {
		c, err := net.Dial("tcp4", fmt.Sprintf("127.0.0.1:%d", http1))
		if err == nil {
			_ = c.Close()
		}
		return err == nil
	})

	b.signal.turn(t)
	b.hs.mu.Lock()
	b.hs.sfu = func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Room   string `json:"room"`
			Device string `json:"device_id"`
			Token  struct {
				User string `json:"access_token"`
			} `json:"openid_token"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		jwt, err := auth.NewAccessToken(lkKey, lkSecret).SetIdentity(req.Token.User + ":" + req.Device).
			SetVideoGrant(&auth.VideoGrant{RoomJoin: true, Room: req.Room}).SetValidFor(time.Hour).ToJWT()
		if err != nil {
			t.Error(err)
		}
		_ = json.NewEncoder(w).Encode(obj{"url": fmt.Sprintf("ws://127.0.0.1:%d", http1), "jwt": jwt})
	}
	b.hs.mu.Unlock()
}

// lossyConn is the TURN server's socket; while down, nothing gets through.
type lossyConn struct {
	net.PacketConn
	down atomic.Bool
}

func (c *lossyConn) ReadFrom(p []byte) (n int, from net.Addr, err error) {
	for n, from, err = c.PacketConn.ReadFrom(p); err == nil && c.down.Load(); n, from, err = c.PacketConn.ReadFrom(p) {
	}
	return
}

func (c *lossyConn) WriteTo(p []byte, to net.Addr) (int, error) {
	if c.down.Load() {
		return len(p), nil
	}
	return c.PacketConn.WriteTo(p, to)
}

// turn starts a TURN server and makes it Signal's relays.
func (s *fakeSignal) turn(t testing.TB) *lossyConn {
	t.Helper()
	pc := &lossyConn{PacketConn: must(net.ListenPacket("udp4", "127.0.0.1:0"))}
	relay := must(turn.NewServer(turn.ServerConfig{Realm: "test", AuthHandler: func(ra *turn.RequestAttributes) (string, []byte, bool) {
		return ra.Username, turn.GenerateAuthKey(ra.Username, "test", "p"), true
	}, PacketConnConfigs: []turn.PacketConnConfig{{PacketConn: pc,
		RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{RelayAddress: hostIP(t), Address: "0.0.0.0"}}}}))
	t.Cleanup(func() { _ = relay.Close() })
	s.mu.Lock()
	defer s.mu.Unlock()
	s.relays = func() (uint32, string) {
		return 200, fmt.Sprintf(`{"relays":[{"username":"u","password":"p","ttl":86400,"urls":["turn:%s"]}]}`, pc.LocalAddr())
	}
	return pc
}

// hostIP is an address of this host other than loopback, which ICE leaves out.
func hostIP(t testing.TB) net.IP {
	for _, a := range must(net.InterfaceAddrs()) {
		if n, ok := a.(*net.IPNet); ok && !n.IP.IsLoopback() && n.IP.To4() != nil {
			return n.IP
		}
	}
	t.Skip("no network interface")
	return nil
}

// signalCaller is a contact's Signal app: its calls go through its signalmeow client.
type signalCaller struct {
	*sig.Endpoint
	incoming chan *sig.Call
}

// app is the peer's call half.
func (p *signalPeer) app(t testing.TB) *signalCaller {
	t.Helper()
	client := signalcalls.NewClient(p.Client, zerolog.Nop())
	ep := must(sig.NewEndpoint(sig.Config{Device: sig.DeviceID(p.Store.DeviceID), Identity: must(client.OwnIdentity()),
		Send: client.Send, Video: true, Log: zerolog.Nop()}))
	t.Cleanup(ep.Close)
	c := &signalCaller{Endpoint: ep, incoming: make(chan *sig.Call, 10)}
	ep.OnIncoming(func(call *sig.Call) { c.incoming <- call })
	p.mu.Lock()
	p.on = func(evt events.SignalEvent) {
		if m, ok := evt.(*events.CallMessage); ok {
			identity, _ := client.Identity(context.Background(), m.Sender)
			env, msgs, _, _ := signalcalls.FromSignal(m, identity, time.Now())
			ep.Receive(env, msgs...)
		}
	}
	p.mu.Unlock()
	return c
}

func (c *signalCaller) next(t testing.TB) *sig.Call {
	t.Helper()
	select {
	case call := <-c.incoming:
		return call
	case <-time.After(20 * time.Second):
		t.Fatal("no call reached the contact")
		return nil
	}
}

func await(t testing.TB, what string, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for " + what)
	}
}

func talk(c *sig.Call) {
	c.Play(media.NewClip(media.Tones(0.3, media.Tone{Hz: 440, Dur: time.Second}), true))
}

// hears waits for sound from the other side.
func hears(t testing.TB, b *testBridge, c *sig.Call) {
	t.Helper()
	b.eventually(t, "packets from the bridge", func() bool { return c.Stats().Rx.In > 0 })
}

// answered is a call from the contact that rings in room and that you answer.
func (b *testBridge) answered(t testing.TB, room id.RoomID, from *signalCaller, video bool) *sig.Call {
	t.Helper()
	before := len(b.hs.events(room, ringType))
	c := must(from.Dial(context.Background(), sig.Peer{ACI: aciOurs.String()}, video, nil))
	talk(c)
	b.eventually(t, "the ring", func() bool { return len(b.hs.events(room, ringType)) > before })
	b.button(room)
	await(t, "the answer", c.Accepted())
	hears(t, b, c)
	return c
}

// join puts you into the call's LiveKit room; hangUp leaves it, and the call, on purpose.
func (b *testBridge) join(t testing.TB, room id.RoomID) (hangUp func()) {
	t.Helper()
	body, _ := json.Marshal(obj{"room": room, "device_id": "ELEMENT", "openid_token": obj{"access_token": testOwner}})
	resp := must(http.Post(b.hs.srv.URL+"/sfu/get", "application/json", strings.NewReader(string(body))))
	defer resp.Body.Close()
	var focus struct{ URL, JWT string }
	must(0, json.NewDecoder(resp.Body).Decode(&focus))
	lk := must(lksdk.ConnectToRoomWithToken(focus.URL, focus.JWT, &lksdk.RoomCallback{}))
	return func() { lk.Disconnect(); b.leave(room) }
}

func (b *testBridge) noUpstreamNotices(t testing.TB, room id.RoomID) {
	t.Helper()
	b.tr.settle(t)
	if in, out := b.upstreamNotices(room); in+out != 0 {
		t.Errorf("upstream's notices: %d, %d", in, out)
	}
}

func TestE2EIncoming(t *testing.T) {
	b := newTestBridge(t, callsEnabled, func(b *testBridge) { b.media(t) })
	room := b.portalWith(t, b.peer)
	b.callsOn(t)
	c := b.answered(t, room, b.peer.app(t), true)
	if ring := b.hs.events(room, ringType)[0]; ring.Sender != testGhost(aciPeer) || !strings.Contains(string(ring.Content.VeryRaw), string(testOwner)) {
		t.Errorf("%s rings: %s", ring.Sender, ring.Content.VeryRaw)
	}
	// Texts go both ways while call messages do, to and from the same contact.
	for i := range 10 {
		b.peer.text(t, fmt.Sprintf("theirs %d", i))
		b.owner(room, "m.room.message", obj{"msgtype": "m.text", "body": fmt.Sprintf("ours %d", i)})
		if err := c.SetCamera(i%2 == 0); err != nil {
			t.Error(err)
		}
	}
	b.eventually(t, "our texts", func() bool { return b.peer.hasText("ours 9") })
	b.eventually(t, "their texts", func() bool {
		return slices.Contains(b.bodies(room, testGhost(aciPeer)), "theirs 9")
	})
	b.eventually(t, "the call list's sync", func() bool { return strings.Contains(b.tr.sent(), `"CallEvent":`) })
	c.Hangup("done")
	b.eventually(t, "the end notice", func() bool { return len(b.notices(room)) > 0 })
	b.noUpstreamNotices(t, room)
	b.checkLog(t)
}

// sent is everything the bridge sent since the last step began.
func (tr *transcript) sent() string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return strings.Join(tr.step, "\n")
}

func (b *testBridge) bodies(room id.RoomID, user id.UserID) (bodies []string) {
	for _, e := range b.hs.events(room, "m.room.message") {
		if e.Sender == user {
			bodies = append(bodies, message(e).Body)
		}
	}
	return
}

func TestE2EOutgoing(t *testing.T) {
	b := newTestBridge(t, callsEnabled, func(b *testBridge) { b.media(t) })
	room := b.portalWith(t, b.peer)
	b.callsOn(t)
	contact := b.peer.app(t)

	t.Run("answered", func(t *testing.T) {
		b.phone.mu.Lock()
		b.phone.events = nil
		b.phone.mu.Unlock()
		b.button(room)
		c := contact.next(t)
		must(0, c.Proceed())
		talk(c)
		await(t, "the connection", c.Connected())
		must(0, c.Accept())
		hears(t, b, c)
		// A leave with nothing said to LiveKit is a lost connection: the call is held (D75).
		b.leave(room)
		time.Sleep(3 * time.Second)
		b.button(room)
		hangUp := b.join(t, room)
		time.Sleep(time.Second)
		select {
		case <-c.Ended():
			t.Fatal("the call was not held")
		default:
		}
		hangUp()
		await(t, "the hangup", c.Ended())
		b.noUpstreamNotices(t, room)
		b.phone.mu.Lock()
		defer b.phone.mu.Unlock()
		for _, e := range b.phone.events {
			if m, ok := e.(*events.CallMessage); ok && m.Sender == aciOurs {
				t.Errorf("our phone got a call message: %v", m.Message)
			}
		}
	})
	t.Run("declined", func(t *testing.T) {
		b.tr.settle(t)
		time.Sleep(2 * time.Second) // the ghost has left
		before := len(b.notices(room))
		b.button(room)
		c := contact.next(t)
		must(0, c.Proceed())
		await(t, "the connection", c.Connected())
		c.Hangup("declined")
		b.eventually(t, "the notice", func() bool { return len(b.notices(room)) > before })
		if got := b.notices(room)[before]; !strings.Contains(got, "declined") {
			t.Errorf("%q", got)
		}
		b.noUpstreamNotices(t, room)
		b.leave(room)
	})
	b.checkLog(t)
}

// Calls to a contact that Signal would not put through are refused before anything is sent,
// with the reason in the room.
func TestE2EOutgoingRefused(t *testing.T) {
	b := newTestBridge(t, callsEnabled, func(b *testBridge) { b.media(t) })
	room := b.portalWith(t, b.peer)
	b.callsOn(t)
	for _, tc := range []struct {
		change func(*types.Recipient)
		want   string
	}{
		{func(r *types.Recipient) { r.Whitelisted = ptr.Ptr(false) }, "accept the message request first"},
		{func(r *types.Recipient) { r.Whitelisted, r.Blocked = nil, true }, "this contact is blocked"},
	} {
		b.contact(t, aciPeer, tc.change)
		before := len(b.notices(room))
		b.peer.mu.Lock()
		b.peer.events = nil
		b.peer.mu.Unlock()
		b.button(room)
		b.eventually(t, "the refusal", func() bool { return len(b.notices(room)) > before })
		if got := b.notices(room)[before]; !strings.Contains(got, tc.want) {
			t.Errorf("%q, want %q", got, tc.want)
		}
		b.leave(room)
		b.tr.settle(t)
		b.peer.mu.Lock()
		for _, e := range b.peer.events {
			if _, ok := e.(*events.CallMessage); ok {
				t.Errorf("%s: the contact got a call message", tc.want)
			}
		}
		b.peer.mu.Unlock()
		// The next button is a new call, not a late answer.
		time.Sleep(time.Second)
	}
}

// Logged out, or gone from Signal, in a connected call.
func TestE2ELoggedOut(t *testing.T) {
	b := newTestBridge(t, callsEnabled, func(b *testBridge) { b.media(t) })
	room := b.portalWith(t, b.peer)
	b.callsOn(t)
	c := b.answered(t, room, b.peer.app(t), false)
	n := len(b.notices(room))
	if err := b.client().Client.ClearKeysAndDisconnect(t.Context()); err != nil {
		t.Log(err)
	}
	b.client().handleSignalEvent(&events.LoggedOut{Error: http.ErrServerClosed})
	b.ended(t, room, n)
	await(t, "the end over the media connection", c.Ended()) // signalling is gone
}

// Two logins on one bridge call each other. The callee has calls off, so their bridge is
// upstream's, though the bridge knows the call from the caller's side.
func TestE2ETwoLogins(t *testing.T) {
	b := newTestBridge(t, callsEnabled, func(b *testBridge) { b.media(t) })
	const alice = id.UserID("@alice:example.com")
	b.DB.KV.Set(t.Context(), database.Key("signal_rtc_calls_setting:"+string(alice)), "off")
	b.Config.Permissions[string(alice)] = &bridgeconfig.PermissionLevelUser
	b.signal.account(t, b.conn.Store, aciStranger, 2, b.stranger.Store.ACIIdentityKeyPair)
	user := must(b.GetUserByMXID(t.Context(), alice))
	theirs := must(user.NewLogin(t.Context(), &database.UserLogin{ID: signalid.MakeUserLoginID(aciStranger), RemoteName: "alice"}, nil))
	theirs.Client.Connect(theirs.Log.WithContext(context.Background()))
	callee := theirs.Client.(*SignalClient)
	b.eventually(t, "alice's connection", func() bool { return callee.Client.IsConnected() })

	room := b.portalWith(t, b.stranger) // ours with alice
	b.callsOn(t)
	b.button(room)
	var calleeRoom id.RoomID
	in := func() (int, int) {
		p := must(b.GetExistingPortalByKey(context.Background(), callee.makeDMPortalKey(libsignalgo.NewACIServiceID(aciOurs))))
		if p == nil || p.MXID == "" {
			return 0, 0
		}
		calleeRoom = p.MXID
		return b.upstreamNotices(p.MXID)
	}
	b.eventually(t, "alice's notice", func() bool { n, _ := in(); return n == 1 })
	b.leave(room)
	b.eventually(t, "alice's end notice", func() bool { _, n := in(); return n == 1 })
	if len(b.hs.events(calleeRoom, memberType)) != 0 {
		t.Error("a call membership in the room of a user with calls off")
	}
	b.noUpstreamNotices(t, room)

	// With their own calls on, both have one.
	b.conn.calls.Command(t.Context(), alice, []string{"voice"})
	b.eventually(t, "alice's calls", callee.calls.Connected)
	contact, stranger := b.peer.app(t), b.stranger.app(t)
	ours := b.portalWith(t, b.peer)
	b.answered(t, ours, contact, false)
	b.peer.text(t, "still here")
	c := must(stranger.Dial(context.Background(), sig.Peer{ACI: aciOurs.String()}, false, nil))
	defer c.Hangup("done")
	b.eventually(t, "upstream's notice: we are in another call", func() bool { n, _ := b.upstreamNotices(room); return n == 1 })
	b.peer.to = aciStranger
	b.peer.text(t, "hello alice")
	theirRoom := func() id.RoomID {
		p := must(b.GetExistingPortalByKey(context.Background(), callee.makeDMPortalKey(libsignalgo.NewACIServiceID(aciPeer))))
		if p == nil {
			return ""
		}
		return p.MXID
	}
	b.eventually(t, "alice's portal", func() bool { return theirRoom() != "" })
	b.tr.settle(t)
	must(callee.Client.Store.RecipientStore.LoadAndUpdateRecipient(t.Context(), aciPeer, uuid.Nil,
		func(r *types.Recipient) (bool, error) { r.Whitelisted = ptr.Ptr(true); return true, nil })) // or they could not ring (SD88)
	d := must(contact.Dial(context.Background(), sig.Peer{ACI: aciStranger.String()}, false, nil))
	defer d.Hangup("done")
	b.eventually(t, "alice's own call at the same time", func() bool { return len(b.hs.events(theirRoom(), ringType)) > 0 })
}
