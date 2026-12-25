package portal

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/matrix/rtc"
)

// everything sends what may reach a hub from roomA and the network: a call button with its
// ring, a legacy invite, a Matrix 2.0 membership, an incoming call. It leaves the button's
// call again.
func (e *env) everything(t *testing.T, callID string) {
	t.Helper()
	m := e.ownerJoins(roomA)
	e.h.OnEvent(t.Context(), notification(roomA, owner, m.ID))
	e.h.OnEvent(t.Context(), &event.Event{Type: event.CallInvite, Sender: owner, RoomID: roomA, ID: "$inv",
		Content: event.Content{Raw: map[string]any{"call_id": "legacy1", "version": "1"}}})
	e.h.OnEvent(t.Context(), &event.Event{Type: event.Type{Type: StickyMemberType, Class: event.MessageEventType},
		Sender: owner, RoomID: roomA, ID: "$sticky"})
	e.incoming(e.l, callID, peerA, true)
	time.Sleep(2 * time.Minute) // everything the hub would send is out
	e.ownerLeaves(roomA)
	synctest.Wait()
	if e.h.Bridged(loginA, callID) || !e.idle(roomA) || e.sess.dials.Load() != 0 {
		t.Error("a call was bridged or dialled")
	}
}

func (e *env) requestCount() int { return len(e.hs.requests(func(hsReq) bool { return true })) }

// An OptIn network's user who has not turned calls on, or whose setting cannot be read, is
// left alone: not one request to the homeserver, whatever happens in their portals (SD73).
func TestOptInSilent(t *testing.T) {
	for name, setup := range map[string]func(e *env){
		"never chosen": func(*env) {},
		"off":          func(e *env) { e.kv.set(sigNet.settingKey(owner), "off") },
		"unreadable":   func(e *env) { e.kv.err = errors.New("db down") },
		"unknown":      func(e *env) { e.kv.set(sigNet.settingKey(owner), "loud") },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newEnvOn(t, sigNet, Config{RingRecipientWorkaround: true})
				setup(e)
				before := len(e.kv.m)
				e.attach()
				e.everything(t, "CALL1")
				if reqs := e.hs.requests(func(hsReq) bool { return true }); len(reqs) != 0 {
					t.Errorf("%d requests, the first %s %s as %s", len(reqs), reqs[0].Method, reqs[0].Path, reqs[0].User)
				}
				if len(e.kv.m) != before {
					t.Errorf("the bridge DB holds %v", e.kv.m)
				}
			})
		})
	}
}

// Off again is as silent as never on, also while the last call's late-answer window is open
// (a WhatsApp user gets the bot's notice there). On, the hub works as any.
func TestOptInOffAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnvOn(t, sigNet, Config{})
		e.attach()
		if got, want := e.h.Command(t.Context(), owner, []string{"video"}), "Your Signal calls: **video**, from the next call on. "+
			settingTexts[settingVideo]; got != want {
			t.Errorf("calls video: %q, want %q", got, want)
		}
		leg := e.incoming(e.l, "CALL1", peerA, true)
		if !e.h.Bridged(loginA, "CALL1") {
			t.Fatal("not bridged with calls on")
		}
		e.ghostJoined(t)
		waitFor(t, "the ring", func() bool { return len(e.hs.sent(roomA, rtc.NotificationType)) == 1 })
		leg.end("hung up by the peer")
		e.waitCallOver(roomA)
		e.h.mu.Lock()
		late := time.Until(e.h.late[roomA])
		e.h.mu.Unlock()
		if late <= 0 {
			t.Fatal("no late-answer window")
		}
		e.h.Command(t.Context(), owner, []string{"off"})
		before := e.requestCount()
		e.everything(t, "CALL2")
		if n := e.requestCount() - before; n != 0 {
			t.Errorf("%d requests after calls were turned off", n)
		}

		// A command is answered though: it is the user asking.
		if got, want := e.call(roomA, owner), sigNet.noticeCallsOff("!wa").text; got != want {
			t.Errorf("call with calls off: %q, want %q", got, want)
		}

		e.h.Command(t.Context(), owner, []string{"voice"})
		e.sess.disconnected.Store(true)
		e.ownerJoins(roomA)
		waitFor(t, "the bot's notice", func() bool {
			return slices.Contains(e.hs.notices(roomA, bot), sigNet.noticeNotConnected().text)
		})
	})
}

// switched is a Switched fake session.
type switched struct {
	*fakeSession
	mu   sync.Mutex
	l    *Login
	told []bool
}

func (s *switched) SetCallsOn(l *Login, on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.l, s.told = l, append(s.told, on)
}

func (s *switched) check(t *testing.T, when string, l *Login, want ...bool) {
	t.Helper()
	synctest.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Equal(s.told, want) || (len(want) > 0 && s.l != l) {
		t.Errorf("%s: told %v (its own login: %v), want %v", when, s.told, s.l == l, want)
	}
}

// A Switched session learns its owner's setting after Attach, without Attach waiting for
// the bridge DB, again on every `calls` of its owner, whichever login that names, and
// nothing after Detach. An unreadable setting is read again.
func TestSwitched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnvOn(t, sigNet, Config{})
		ctx := t.Context()
		a, b, other := &switched{fakeSession: newFakeSession()}, &switched{fakeSession: newFakeSession()},
			&switched{fakeSession: newFakeSession()}
		e.kv.onRead = func(string) { time.Sleep(3 * time.Second) }
		start := time.Now()
		la, lb := e.h.Attach("a", loginA, owner, a), e.h.Attach("b", "loginB", owner, b)
		lo := e.h.Attach("other", "loginC", carol, other)
		if d := time.Since(start); d != 0 {
			t.Errorf("Attach waited %v", d)
		}
		time.Sleep(10 * time.Second)
		e.kv.change(func() { e.kv.onRead = nil })
		a.check(t, "attached", la, false)
		b.check(t, "attached", lb, false)
		other.check(t, "attached", lo, false)

		e.h.Command(ctx, owner, []string{"voice"})
		a.check(t, "voice", la, false, true)
		b.check(t, "voice", lb, false, true)
		other.check(t, "another user's command", lo, false)
		e.h.Command(ctx, owner, nil) // shows it
		e.h.Command(ctx, owner, []string{"nonsense"})
		a.check(t, "no change", la, false, true)

		e.h.Detach("a")
		e.h.Command(ctx, owner, []string{"off"})
		a.check(t, "detached", la, false, true)
		b.check(t, "off", lb, false, true, false)

		e.kv.change(func() { e.kv.err = errors.New("db down") })
		again := &switched{fakeSession: newFakeSession()}
		e.h.Command(ctx, carol, []string{"video"}) // not stored
		l2 := e.h.Attach("a2", loginA, owner, again)
		again.check(t, "unreadable", l2)
		time.Sleep(settingRetry - time.Second)
		e.kv.change(func() { e.kv.err = nil })
		again.check(t, "before the retry", l2)
		time.Sleep(2 * time.Second)
		again.check(t, "readable again", l2, false)
		other.check(t, "a failed command", lo, false)
		for _, key := range []string{"b", "a2", "other"} {
			e.h.Detach(key)
		}
	})
}

// A change that comes while an older read of the setting is under way is the last thing the
// session is told.
func TestSwitchedNewestLast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnvOn(t, sigNet, Config{})
		slow := true
		e.kv.onRead = func(key string) {
			e.kv.mu.Lock()
			wait := slow && key == sigNet.settingKey(owner) // not the sweep's read
			slow = slow && !wait
			e.kv.mu.Unlock()
			if wait {
				time.Sleep(5 * time.Second)
			}
		}
		s := &switched{fakeSession: newFakeSession()}
		l := e.h.Attach("a", loginA, owner, s)
		synctest.Wait() // the old read is under way: it has "off"
		e.h.Command(t.Context(), owner, []string{"video"})
		time.Sleep(10 * time.Second)
		synctest.Wait()
		s.mu.Lock()
		defer s.mu.Unlock()
		if len(s.told) != 2 || !s.told[1] || s.l != l {
			t.Errorf("told %v, want two and on as the last", s.told)
		}
		e.h.Detach("a")
	})
}

// Bridged covers the whole call and RecordMaxAge after it (SD74): the contact hanging up a
// call longer than that gets no notice either.
func TestBridgedLongCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, Config{})
		e.attach()
		leg := e.incoming(e.l, "CALL1", peerA, false)
		e.ghostJoined(t)
		waitFor(t, "the ring", func() bool { return len(e.hs.sent(roomA, rtc.NotificationType)) == 1 })
		e.ownerJoins(roomA)
		time.Sleep(20 * time.Minute)
		if !e.inCall(roomA) {
			t.Fatal("the call ended by itself")
		}
		if !e.h.Bridged(loginA, "CALL1") {
			t.Error("forgotten during the call")
		}
		leg.end("hung up by the peer")
		e.waitCallOver(roomA)
		time.Sleep(RecordMaxAge - time.Second)
		if !e.h.Bridged(loginA, "CALL1") {
			t.Error("forgotten right after the call")
		}
		time.Sleep(2 * time.Second)
		if e.h.Bridged(loginA, "CALL1") {
			t.Error("never forgotten")
		}
	})
}

// An outgoing call counts from before its offer is sent, also if its Dial then fails: the
// far side's hangup may come before Dial returns. It counts for its own login only: the
// callee may be another login of this bridge, with calls off and its own notices.
func TestBridgedOutgoing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, Config{})
		e.attach()
		e.h.Attach("b", "loginB", carol, newFakeSession())
		defer e.h.Detach("b")
		var before, during, callee bool
		e.sess.offering = func(offering func(string)) {
			before = e.h.Bridged(loginA, "OUT1")
			offering("OUT1")
			during, callee = e.h.Bridged(loginA, "OUT1"), e.h.Bridged("loginB", "OUT1")
		}
		e.sess.dialErr = errors.New("context deadline exceeded")
		e.ownerJoins(roomA)
		e.ghostJoined(t)
		e.waitCallOver(roomA)
		if before || !during || callee {
			t.Errorf("Bridged before the offer %v, from it on %v, for the callee's login %v", before, during, callee)
		}
		if !e.h.Bridged(loginA, "OUT1") {
			t.Error("forgotten after the failed Dial")
		}
		time.Sleep(RecordMaxAge + time.Second)
		if e.h.Bridged(loginA, "OUT1") {
			t.Error("never forgotten")
		}
	})
}

// Offer's ctx bounds the whole decision, the portal's lookup and the setting's read
// together: once it is done nothing is bridged any more.
func TestOfferDeadline(t *testing.T) {
	for _, tc := range []struct {
		name         string
		lookup, read time.Duration
		bridged      bool
	}{
		{"fast", 500 * time.Millisecond, 500 * time.Millisecond, true},
		{"slow lookup", 3 * time.Second, 0, false},
		{"slow together", 1500 * time.Millisecond, 1500 * time.Millisecond, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newEnvOn(t, sigNet, Config{})
				e.kv.set(sigNet.settingKey(owner), "video")
				e.attach()
				e.res.inbound = func() { time.Sleep(tc.lookup) }
				e.kv.change(func() { e.kv.onRead = func(string) { time.Sleep(tc.read) } })
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				leg := newFakeLeg()
				e.h.Offer(ctx, e.l, Offer{CallID: "CALL1", Peer: peerA, At: time.Now(),
					NewLeg: func(zerolog.Logger) bridge.InboundLeg { return leg }})
				if got := e.h.Bridged(loginA, "CALL1"); got != tc.bridged || e.inCall(roomA) != tc.bridged {
					t.Fatalf("bridged %v, in a call %v", got, e.inCall(roomA))
				}
				if !tc.bridged {
					if ok, _ := e.l.gate.Admit(); !ok {
						t.Error("the gate was left closed")
					}
					return
				}
				cancel() // the decision's, not the call's
				e.ghostJoined(t)
				leg.end("hung up by the peer")
				e.waitCallOver(roomA)
			})
		})
	}
}

// A DM portal's power levels are written only if you or the ghost may not send a call
// membership (SD75): mautrix-signal gives both 50, which its rooms ask for.
func TestDMPowerLevelsOnlyIfNeeded(t *testing.T) {
	for _, tc := range []struct {
		name  string
		users map[string]any
		want  int
	}{
		{"both at 50", map[string]any{string(owner): 50.0, string(ghostA): 50.0}, 0},
		{"you at 0", map[string]any{string(ghostA): 50.0}, 1},
		{"the ghost at 0", map[string]any{string(owner): 50.0}, 1},
		{"both at 0", map[string]any{}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, Config{})
			tc.users[string(bot)] = 9001.0
			e.hs.mu.Lock()
			e.hs.setState(roomA, "m.room.power_levels", "", bot, map[string]any{"users": tc.users, "state_default": 50.0})
			e.hs.mu.Unlock()
			room := e.res.rooms[roomA]
			for range 2 { // the second time nothing is left to do
				if err := e.h.ensurePowerLevels(t.Context(), room, e.h.log); err != nil {
					t.Fatal(err)
				}
			}
			if n := len(e.hs.stateSent(id.RoomID(roomA), "m.room.power_levels")); n != tc.want {
				t.Errorf("power levels sent %d times, want %d", n, tc.want)
			}
		})
	}
}
