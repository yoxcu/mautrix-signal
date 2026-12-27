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
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/portal"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg"
)

var (
	ourACI  = uuid.MustParse("0a0a0a0a-0000-4000-8000-00000000000a")
	peerACI = uuid.MustParse("0b0b0b0b-0000-4000-8000-00000000000b")
)

const (
	owner   = id.UserID("@you:example.com")
	loginA  = portal.LoginKey("login-a")
	ourDev  = 2
	peerDev = 1
)

func ident(b byte) (k sig.IdentityKey) { k[0] = b; return }

// fakeClient is a signalClient. Its zero value works; the fields change what it answers.
type fakeClient struct {
	send     func(ctx context.Context, to sig.Peer, m sig.Message) error
	identity func() (sig.IdentityKey, error)
	contact  types.Recipient
	relayErr error

	mu       sync.Mutex
	sent     []sig.Message
	fetched  []time.Time
	contacts int
	answered []Answered
}

func (f *fakeClient) Send(ctx context.Context, to sig.Peer, m sig.Message) error {
	f.mu.Lock()
	f.sent = append(f.sent, m)
	send := f.send
	f.mu.Unlock()
	if send != nil {
		return send(ctx, to, m)
	}
	return nil
}

// onSend makes f do what a Send does from now on.
func (f *fakeClient) onSend(send func(ctx context.Context, to sig.Peer, m sig.Message) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.send = send
}

func (f *fakeClient) Relays(context.Context) ([]sig.ICEServer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fetched = append(f.fetched, time.Now())
	if f.relayErr != nil {
		return nil, f.relayErr
	}
	return []sig.ICEServer{{URLs: []string{"turn:192.0.2.1"}, Username: "u", Credential: "p"}}, nil
}

func (f *fakeClient) Identity(context.Context, uuid.UUID) (sig.IdentityKey, error) {
	if f.identity != nil {
		return f.identity()
	}
	return ident(0x0b), nil
}

func (f *fakeClient) Contact(context.Context, uuid.UUID) (*types.Recipient, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.contacts++
	c := f.contact
	return &c, nil
}

func (f *fakeClient) SyncAnswered(_ context.Context, call Answered) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answered = append(f.answered, call)
	return nil
}

func (f *fakeClient) sends() int   { f.mu.Lock(); defer f.mu.Unlock(); return len(f.sent) }
func (f *fakeClient) fetches() int { f.mu.Lock(); defer f.mu.Unlock(); return len(f.fetched) }
func (f *fakeClient) syncs() []Answered {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.answered)
}

// env is a hub whose homeserver refuses everything, so an admitted call fails right after its
// admission, which is all these tests need.
type env struct {
	hub  *portal.Hub
	kv   *memKV
	logs *syncBuf
	log  zerolog.Logger
	// inbound is Resolver.Inbound, by default the peer's portal.
	inbound func(ctx context.Context) (*portal.Room, error)
}

type memKV struct {
	mu sync.Mutex
	m  map[string]string
}

func (k *memKV) Get(_ context.Context, key string) (string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.m[key], nil
}
func (k *memKV) Set(_ context.Context, key, v string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.m[key] = v
	return nil
}
func (k *memKV) Delete(_ context.Context, key string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.m, key)
	return nil
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

type refusingHS struct{}

func (refusingHS) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 403, Header: http.Header{"Content-Type": {"application/json"}}, Request: r,
		Body: io.NopCloser(strings.NewReader(`{"errcode":"M_FORBIDDEN","error":"no"}`))}, nil
}

type resolver struct{ e *env }

func (r resolver) Inbound(ctx context.Context, _ portal.LoginKey, _ string) (*portal.Room, error) {
	return r.e.inbound(ctx)
}
func (r resolver) Outbound(context.Context, id.RoomID, id.UserID) (*portal.Room, portal.LoginKey, error) {
	return nil, "", nil
}
func (r resolver) Member(context.Context, portal.LoginKey, id.RoomID, string) (id.UserID, error) {
	return "", bridge.ErrNoGhost
}

func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{kv: &memKV{m: map[string]string{}}, logs: &syncBuf{}}
	e.log = zerolog.New(e.logs) // not the test's: pion logs after a test's end
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(e.logs.String())
		}
	})
	e.inbound = func(context.Context) (*portal.Room, error) {
		return &portal.Room{ID: "!dm:example.com", Ghost: "@signal_x:example.com", Owner: owner, Peer: peerACI.String()}, nil
	}
	e.hub = portal.New(Network, portal.Config{Enabled: true}, portal.Deps{
		NewClient: func(user id.UserID) *mautrix.Client {
			cli, _ := mautrix.NewClient("https://hs.invalid", user, "token")
			cli.Client = &http.Client{Transport: refusingHS{}}
			return cli
		},
		Bot: "@bot:example.com", Resolver: resolver{e}, KV: e.kv, CommandPrefix: "!signal",
	}, e.log)
	return e
}

func (e *env) attach(t *testing.T, c signalClient) *Session {
	t.Helper()
	s := attach(e.hub, c, ourDev, ident(0x0a), Options{Login: loginA, Owner: owner,
		Label: func(context.Context, uuid.UUID) string { return "Peer" }}, e.log)
	t.Cleanup(s.Close)
	return s
}

func (e *env) calls(setting string) { e.hub.Command(context.Background(), owner, []string{setting}) }

// callMsg is cm from the peer, just sent.
func callMsg(cm *signalpb.CallMessage) *events.CallMessage {
	return &events.CallMessage{Sender: peerACI, SenderDevice: peerDev, Destination: libsignalgo.NewACIServiceID(ourACI),
		ServerTimestamp: uint64(time.Now().UnixMilli()), Message: cm}
}

// offerFrom is an offer the endpoint can parse: a real endpoint's.
func offerOpaque(t *testing.T) []byte {
	t.Helper()
	got := make(chan []byte, 1)
	ep, err := sig.NewEndpoint(sig.Config{Device: peerDev, Identity: ident(0x0b), Log: zerolog.Nop(),
		Send: func(_ context.Context, _ sig.Peer, m sig.Message) error {
			if m.Kind == sig.KindOffer {
				got <- m.Opaque
			}
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	if _, err := ep.Dial(context.Background(), sig.Peer{ACI: ourACI.String()}, false, nil); err != nil {
		t.Fatal(err)
	}
	return <-got
}

func offer(id uint64, opaque []byte) *signalpb.CallMessage {
	return &signalpb.CallMessage{Offer: &signalpb.CallMessage_Offer{Id: &id, Opaque: opaque}}
}

func hangup(id uint64, typ signalpb.CallMessage_Hangup_Type) *signalpb.CallMessage {
	return &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: &id, Type: typ.Enum()}}
}

func TestNilSession(t *testing.T) {
	var s *Session
	s.SetConnected(true)
	s.Handle(callMsg(offer(1, nil)))
	if s.Bridged(1) {
		t.Error("a nil session bridges")
	}
	s.Close()
	if s, err := Attach(nil, nil, Options{}); s != nil || err != nil {
		t.Errorf("Attach without a hub: %v %v", s, err)
	}
}

// While a user's calls are off, nothing is fetched from Signal or sent to it, and no offer
// is looked at. The relays are fetched once connected, then every 6 h; off stops that.
func TestCallsOn(t *testing.T) {
	opaque := offerOpaque(t)
	synctest.Test(t, func(t *testing.T) {
		e, c := newEnv(t), &fakeClient{}
		e.calls("off")
		looked, n := 0, uint64(0)
		e.inbound = func(context.Context) (*portal.Room, error) { looked++; return nil, portal.ErrNoPortal }
		s := e.attach(t, c)
		s.SetConnected(true)
		expect := func(when string, fetches, lookups int, connected bool) {
			t.Helper()
			synctest.Wait()
			n++
			s.Handle(callMsg(offer(n, opaque)))
			if c.fetches() != fetches || looked != lookups || s.Connected() != connected || c.sends() != 0 {
				t.Fatalf("%s: %d relay fetches, %d offers looked at, connected %v, %d sends; want %d, %d, %v, 0",
					when, c.fetches(), looked, s.Connected(), c.sends(), fetches, lookups, connected)
			}
		}
		time.Sleep(24 * time.Hour)
		expect("off since before", 0, 0, false)
		if s.ep != nil {
			t.Error("an endpoint before calls were turned on")
		}
		e.calls("off")
		expect("off", 0, 0, false)
		s.SetConnected(false)
		e.calls("voice")
		expect("on, not connected", 0, 0, false)
		s.SetConnected(true)
		expect("on, connected", 1, 1, true)
		e.calls("video")
		expect("voice to video", 1, 2, true)
		time.Sleep(6 * time.Hour)
		expect("6 h later", 2, 3, true)
		s.SetConnected(false)
		expect("disconnected", 2, 4, false)
		s.SetConnected(true)
		e.calls("off")
		expect("off again", 2, 4, false)
		time.Sleep(24 * time.Hour)
		expect("off for a day", 2, 4, false)
		// The relays of the day before have expired: none until there are new ones.
		c.mu.Lock()
		c.relayErr = errors.New("rate limited")
		c.mu.Unlock()
		e.calls("video")
		expect("on again, no relays yet", 3, 4, false)
		c.mu.Lock()
		c.relayErr = nil
		c.mu.Unlock()
		time.Sleep(time.Minute)
		expect("on again", 4, 5, true)
	})
}

// Calls are on for users who never chose (SD73), each login of the bridge by itself: the relays are
// fetched once it is connected, without a command, and its offers are looked at. A stored "off"
// counts from the start.
func TestCallsOnByDefault(t *testing.T) {
	opaque := offerOpaque(t)
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		const third = id.UserID("@third:example.com")
		e.hub.Command(t.Context(), third, []string{"off"})
		looked := 0
		e.inbound = func(context.Context) (*portal.Room, error) { looked++; return nil, portal.ErrNoPortal }
		for i, l := range []struct {
			login portal.LoginKey
			owner id.UserID
			on    bool
		}{{loginA, owner, true}, {"login-b", "@other:example.com", true}, {"login-c", third, false}} {
			c := &fakeClient{}
			s := attach(e.hub, c, ourDev, ident(0x0a), Options{Login: l.login, Owner: l.owner,
				Label: func(context.Context, uuid.UUID) string { return "Peer" }}, e.log)
			defer s.Close()
			synctest.Wait()
			if c.fetches() != 0 {
				t.Errorf("%s: relays fetched before the connection", l.login)
			}
			s.SetConnected(true)
			synctest.Wait()
			before := looked
			s.Handle(callMsg(offer(uint64(i+1), opaque)))
			if s.Connected() != l.on || (c.fetches() == 1) != l.on || (looked > before) != l.on || c.sends() != 0 {
				t.Errorf("%s: connected %v, %d relay fetches, %d offers looked at, %d sends; want calls %v",
					l.login, s.Connected(), c.fetches(), looked-before, c.sends(), l.on)
			}
		}
	})
}

// Without relays no offer is looked at and no call placed; the fetch is tried again.
func TestNoRelays(t *testing.T) {
	opaque := offerOpaque(t)
	synctest.Test(t, func(t *testing.T) {
		e, c := newEnv(t), &fakeClient{relayErr: errors.New("rate limited")}
		s := e.attach(t, c)
		s.SetConnected(true)
		synctest.Wait()
		s.Handle(callMsg(offer(1, opaque)))
		if s.Connected() || s.Bridged(1) || c.sends() != 0 {
			t.Error("calls without relays")
		}
		if _, err := s.Dial(t.Context(), peerACI.String(), false, func(string) {}, e.log); !errors.Is(err, errNoRelays) {
			t.Errorf("Dial: %v", err)
		}
		c.mu.Lock()
		c.relayErr = nil
		c.mu.Unlock()
		time.Sleep(time.Minute)
		synctest.Wait()
		if !s.Connected() {
			t.Error("the fetch was not tried again")
		}
	})
}

// A slow decision holds up Handle for at most flushTimeout, and the hub does not take the
// call after its own shorter deadline: the notice and the call never both come.
func TestSlowDecision(t *testing.T) {
	opaque := offerOpaque(t)
	for _, tc := range []struct {
		name  string
		block func(ctx context.Context) error
		takes time.Duration // each Handle
	}{
		{"the lookup heeds its deadline", func(ctx context.Context) error { <-ctx.Done(); return nil }, decideTimeout},
		{"the lookup is late", func(context.Context) error { time.Sleep(decideTimeout + time.Millisecond); return nil }, decideTimeout + time.Millisecond},
		{"the lookup hangs", func(context.Context) error { time.Sleep(time.Minute); return nil }, flushTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, c := newEnv(t), &fakeClient{}
				room, _ := e.inbound(t.Context())
				e.inbound = func(ctx context.Context) (*portal.Room, error) { return room, tc.block(ctx) }
				s := e.attach(t, c)
				s.SetConnected(true)
				synctest.Wait()
				// signalmeow hands over one message at a time: a text behind three offers.
				start := time.Now()
				for i := range uint64(3) {
					s.Handle(callMsg(offer(i+1, opaque)))
				}
				if d := time.Since(start); d != 3*tc.takes {
					t.Errorf("three offers held up the next message for %s, want %s", d, 3*tc.takes)
				}
				time.Sleep(10 * time.Minute)
				synctest.Wait()
				for i := range uint64(3) {
					if s.Bridged(i + 1) {
						t.Errorf("offer %d was taken after all", i+1)
					}
				}
				if c.sends() != 0 {
					t.Errorf("%d messages sent", c.sends())
				}
			})
		})
	}
}

// A bridged offer: Bridged knows when Handle returns, also for the hangup, and the leg
// proceeds. The hub's Matrix side fails here, so the call is dropped silently.
func TestBridgedOffer(t *testing.T) {
	e, c := newEnv(t), &fakeClient{}
	s := e.attach(t, c)
	s.SetConnected(true)
	waitFor(t, "the relays", s.Connected)
	s.Handle(callMsg(offer(7, offerOpaque(t))))
	if !s.Bridged(7) || s.Bridged(8) {
		t.Fatal("Bridged does not know the call")
	}
	s.Handle(callMsg(hangup(7, signalpb.CallMessage_Hangup_HANGUP_NORMAL)))
	if !s.Bridged(7) {
		t.Fatal("Bridged forgot the call at its hangup")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, m := range c.sent {
		if m.Kind == sig.KindBusy || m.Kind == sig.KindHangup {
			t.Errorf("sent %s", m.Kind)
		}
	}
	s.mu.Lock()
	cfg := s.cfg
	s.mu.Unlock()
	if !cfg.RelayOnly || !cfg.Video {
		t.Error("the endpoint is not relay-only, or without video")
	}
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timed out waiting for " + what)
		}
	}
}

// A panic while a call message is handled, here or in the hub, costs that message only.
func TestHandlePanic(t *testing.T) {
	opaque := offerOpaque(t)
	synctest.Test(t, func(t *testing.T) {
		e, c := newEnv(t), &fakeClient{}
		s := e.attach(t, c)
		s.SetConnected(true)
		synctest.Wait()
		c.identity = func() (sig.IdentityKey, error) { panic("secret " + peerACI.String()) }
		s.Handle(callMsg(offer(1, opaque)))
		c.identity = nil
		e.inbound = func(context.Context) (*portal.Room, error) { panic("secret " + peerACI.String()) }
		s.Handle(callMsg(offer(2, opaque)))
		looked := false
		e.inbound = func(context.Context) (*portal.Room, error) { looked = true; return nil, portal.ErrNoPortal }
		s.Handle(callMsg(offer(3, opaque)))
		if !looked || s.Bridged(1) || s.Bridged(2) {
			t.Error("calls do not go on after a panic")
		}
		if l := e.logs.String(); strings.Count(l, "panic in call code") != 2 || strings.Contains(l, "secret") {
			t.Errorf("log:\n%s", l)
		}
	})
}

// A panic on a goroutine of the glue's costs one call or one request, not the bridge (SD82).
func TestGluePanic(t *testing.T) {
	opaque, e, labels := offerOpaque(t), newEnv(t), make(chan struct{}, 2)
	s := attach(e.hub, &fakeClient{}, ourDev, ident(0x0a), Options{Login: loginA, Owner: owner,
		Label: func(context.Context, uuid.UUID) string { labels <- struct{}{}; panic("secret " + peerACI.String()) }}, e.log)
	s.SetConnected(true)
	waitFor(t, "the relays", s.Connected)
	for id := range uint64(2) { // the second one finds the login free
		s.Handle(callMsg(offer(id+1, opaque)))
		select {
		case <-labels:
		case <-time.After(5 * time.Second):
			t.Fatalf("call %d did not get as far as the label", id+1)
		}
		s.Handle(callMsg(hangup(id+1, signalpb.CallMessage_Hangup_HANGUP_NORMAL)))
		waitFor(t, "the call to be over", func() bool { return strings.Count(e.logs.String(), "panic in call code") == int(id+1) })
		time.Sleep(50 * time.Millisecond) // the rest of the recovery
	}
	s.syncAnswered(nil, false)
	start := time.Now()
	s.Close()
	if d := time.Since(start); d > portal.DetachTimeout { // the endpoint alone may take closeTimeout
		t.Errorf("Close took %v: the hub waits for a call that is gone", d)
	}
	if strings.Contains(e.logs.String(), "secret") {
		t.Error("the log has the panic's value")
	}
	if _, err := (&Client{}).Relays(t.Context()); !errors.Is(err, guard.ErrPanic) {
		t.Errorf("Relays: %v", err)
	}
}

// Dial's refusals, before anything is sent.
func TestDialRefused(t *testing.T) {
	e, c := newEnv(t), &fakeClient{}
	s := e.attach(t, c)
	s.SetConnected(true)
	waitFor(t, "the relays", s.Connected)
	no := false
	for _, tc := range []struct {
		contact types.Recipient
		want    string
	}{
		{types.Recipient{Blocked: true}, "this contact is blocked"},
		{types.Recipient{NeedsPNISignature: true}, "accept the message request first"},
		{types.Recipient{Whitelisted: &no}, "accept the message request first"},
	} {
		c.contact = tc.contact
		leg, err := s.Dial(t.Context(), peerACI.String(), true, func(string) { t.Error("offering") }, e.log)
		if leg != nil || err == nil || err.Error() != tc.want {
			t.Errorf("%v, %v; want %q", leg, err, tc.want)
		}
	}
	if c.sends() != 0 {
		t.Errorf("%d messages sent", c.sends())
	}
}

// An outgoing call's ID is told before the offer goes out: the callee may end the call
// before Dial returns. A failed send names nobody.
func TestDialOffering(t *testing.T) {
	e, c := newEnv(t), &fakeClient{}
	s := e.attach(t, c)
	s.SetConnected(true)
	waitFor(t, "the relays", s.Connected)
	var told string
	c.onSend(func(_ context.Context, _ sig.Peer, m sig.Message) error {
		if m.Kind == sig.KindOffer {
			if told != m.CallID.String() {
				t.Errorf("the offer of %s goes out, told %q", m.CallID, told)
			}
			s.Handle(callMsg(hangup(uint64(m.CallID), signalpb.CallMessage_Hangup_HANGUP_NEED_PERMISSION)))
		}
		return nil
	})
	leg, err := s.Dial(t.Context(), peerACI.String(), false, func(id string) { told = id }, e.log)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-leg.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the hangup did not end the call")
	}
	if out := leg.(*sigleg.Outbound); !out.Refused() {
		t.Error("not refused")
	}

	c.onSend(func(context.Context, sig.Peer, sig.Message) error {
		return errors.New("no session with " + peerACI.String())
	})
	_, err = s.Dial(t.Context(), peerACI.String(), false, func(string) {}, e.log)
	if err == nil || strings.Contains(err.Error(), peerACI.String()) || !strings.Contains(err.Error(), "0b0b0b0b") {
		t.Errorf("Dial: %v", err)
	}
	if len(c.syncs()) != 0 {
		t.Errorf("call list told of %+v", c.syncs())
	}
}

// peerNet wires s, whose calls are still off, to a real endpoint of the peer, over host candidates.
func peerNet(t *testing.T, s *Session, c *fakeClient, incoming func(*sig.Call)) *sig.Endpoint {
	t.Helper()
	s.cfg.RelayOnly = false // no TURN server here
	peer, err := sig.NewEndpoint(sig.Config{Device: peerDev, Identity: ident(0x0b), Video: true, Log: zerolog.Nop(),
		Send: func(_ context.Context, _ sig.Peer, m sig.Message) error {
			cm, err := ToSignal(m)
			if err == nil {
				go s.Handle(callMsg(cm))
			}
			return err
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	peer.OnIncoming(incoming)
	c.onSend(func(_ context.Context, _ sig.Peer, m sig.Message) error {
		peer.Receive(sig.Envelope{From: sig.Peer{ACI: ourACI.String(), Identity: ident(0x0a)}, FromDevice: ourDev}, m)
		return nil
	})
	return peer
}

// Our own devices learn of an answered call, in either direction, and of no other.
func TestSyncAnswered(t *testing.T) {
	e, c := newEnv(t), &fakeClient{}
	e.calls("off")
	s := e.attach(t, c)
	accept := true
	peer := peerNet(t, s, c, func(call *sig.Call) {
		go func() {
			_ = call.Proceed()
			if !accept {
				call.Hangup("declined")
				return
			}
			call.Play(media.NewClip(make([]float32, 16000), true))
			_ = call.Accept()
		}()
	})
	s.SetConnected(true)
	e.calls("video")
	waitFor(t, "the relays", s.Connected)

	// Outgoing.
	var told string
	leg, err := s.Dial(t.Context(), peerACI.String(), true, func(id string) { told = id }, e.log)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the sync", func() bool { return len(c.syncs()) == 1 })
	if a := c.syncs()[0]; a.ID.String() != told || a.Peer != peerACI.String() || !a.Video || !a.Outgoing || time.Since(a.At) > time.Minute {
		t.Errorf("told %+v", a)
	}
	leg.Hangup("done")

	accept = false
	if leg, err = s.Dial(t.Context(), peerACI.String(), false, func(string) {}, e.log); err != nil {
		t.Fatal(err)
	}
	<-leg.Done()

	// Incoming, with the leg the hub would get.
	got := make(chan *sig.Call, 1)
	s.ep.OnIncoming(func(call *sig.Call) { got <- call })
	call, err := peer.Dial(t.Context(), sig.Peer{ACI: ourACI.String()}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	in := s.leg(<-got, e.log)
	if err := in.Answer(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the sync", func() bool { return len(c.syncs()) == 2 })
	if a := c.syncs()[1]; a.ID != call.ID() || a.Peer != peerACI.String() || a.Video || a.Outgoing {
		t.Errorf("told %+v", a)
	}
}

// Close is done in time though a send is stuck, and what it leaves behind does not
// disturb the login's next generation.
func TestCloseStuck(t *testing.T) {
	e, c := newEnv(t), &fakeClient{}
	stuck := make(chan struct{})
	defer close(stuck)
	s := e.attach(t, c)
	s.SetConnected(true)
	waitFor(t, "the relays", s.Connected)
	leg, err := s.Dial(t.Context(), peerACI.String(), false, func(string) {}, e.log)
	if err != nil {
		t.Fatal(err)
	}
	c.onSend(func(context.Context, sig.Peer, sig.Message) error { <-stuck; return nil })
	start := time.Now()
	s.Close()
	if d := time.Since(start); d > closeTimeout+500*time.Millisecond {
		t.Errorf("Close took %s", d)
	}
	select {
	case <-leg.Done():
	default:
		t.Error("the call goes on")
	}
	s.Close() // again: a no-op

	c2 := &fakeClient{}
	s2 := e.attach(t, c2)
	s2.SetConnected(true)
	waitFor(t, "the next generation's relays", s2.Connected)
	s2.Handle(callMsg(offer(9, offerOpaque(t))))
	if !s2.Bridged(9) {
		t.Error("the next generation does not bridge")
	}
	s.Handle(callMsg(offer(10, offerOpaque(t))))
	if s.Bridged(10) {
		t.Error("the closed session bridges")
	}
}

// The adapter in the client's calls: the relays, and what the call list is told.
func TestRelaySummary(t *testing.T) {
	got := relaySummary([]sig.ICEServer{{URLs: []string{"turn:a", "turns:b"}}, {URLs: []string{"turn:c", "odd"}}})
	if want := "2 group(s): turn 2, turns 1, ? 1"; got != want {
		t.Errorf("%q, want %q", got, want)
	}
}
