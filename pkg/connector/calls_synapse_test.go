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
package connector

// The bridge as a server runs it: a process of its own, started from a config file, against a real
// Synapse, lk-jwt and LiveKit. The tests see it only from outside: as the Matrix user (bob), who
// texts, sends commands and calls with lk-test, and as the Signal contacts (fakeSignal, real
// signalmeow clients and pkg/sig endpoints, a TURN server). It is killed, stopped and started again.
// Nothing leaves the machine: see TestBridgeProcess.
//
// ~/.cache/m0-local/tests/sg5/e2e.sh runs it and sets the environment:
//
//	WA_RTC_E2E_HS               the homeserver's base URL
//	WA_RTC_E2E_AS_REGISTRATION  the appservice registration Synapse has (ghosts @whatsapp_…)
//	WA_RTC_E2E_HUMAN_TOKEN, WA_RTC_E2E_HUMAN_PASSWORD   bob's
//	WA_RTC_E2E_LKTEST           the rtc-bridge binary (lk-test)
//	WA_RTC_E2E_WORKDIR          for the bridge's config, database and log, and the recordings
//	SG5_LONG=1                  also a call of 16 minutes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"

	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/portal"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

// The tones: the contact's, bob's.
const (
	contactHz = 440
	bobHz     = 660
)

// TestBridgeProcess is the bridge's process, not a test: cmd/mautrix-signal's main, with Signal's
// HTTP client replaced before the first login starts, as upstream's Start sets the real one. Its
// resolver knows only /etc/hosts, so that no other host could be reached either.
func TestBridgeProcess(t *testing.T) {
	signalURL := os.Getenv("SG5_SIGNAL")
	if signalURL == "" {
		t.Skip("TestSynapse starts it")
	}
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("no DNS in this test")
	}}
	m := mxmain.BridgeMain{Name: "mautrix-signal", Version: "26.10", SemCalVer: true, Connector: &SignalConnector{},
		ConfigPath: os.Getenv("SG5_CONFIG"), SaveConfig: true}
	m.InitVersion("unknown", "unknown", "unknown")
	m.LoadConfig() // PreInit would take the test's flags for the bridge's
	m.Init()
	ctx := m.Log.WithContext(context.Background())
	must(0, m.Bridge.StartConnectors(ctx))
	fake := (&fakeSignal{srv: &httptest.Server{URL: signalURL}}).client()
	web.SignalHTTPClient, web.SignalUploadHTTPClient = fake, fake
	must(0, m.Bridge.StartLogins(ctx))
	m.Bridge.PostStart(ctx)
	code := m.WaitForInterrupt()
	m.Stop()
	os.Exit(code)
}

// world is everything around the bridge's process.
type world struct {
	hs, dir, lktest, password string
	bob                       *mautrix.Client
	bot                       id.UserID
	signal                    *fakeSignal
	turn                      *lossyConn
	db                        *database.Database // the bridge's own, read here
	login                     networkid.UserLoginID

	peer, stranger, phone *signalPeer   // two contacts, and our own phone
	contact, other, own   *signalCaller // their call halves

	proc   *exec.Cmd
	exited chan struct{}
	mu     sync.Mutex
	relays int // relay requests answered
}

func newWorld(t *testing.T) *world {
	env := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			t.Skipf("%s is not set: run ~/.cache/m0-local/tests/sg5/e2e.sh", k)
		}
		return v
	}
	w := &world{hs: env("WA_RTC_E2E_HS"), dir: env("WA_RTC_E2E_WORKDIR"), lktest: env("WA_RTC_E2E_LKTEST"),
		password: env("WA_RTC_E2E_HUMAN_PASSWORD"), login: signalid.MakeUserLoginID(aciOurs)}
	reg := must(appservice.LoadRegistration(env("WA_RTC_E2E_AS_REGISTRATION")))
	w.bob = must(mautrix.NewClient(w.hs, "", env("WA_RTC_E2E_HUMAN_TOKEN")))
	who, err := w.bob.Whoami(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	w.bob.UserID = who.UserID
	w.bob.DefaultHTTPRetries = 3 // Apache closes idle connections
	w.bot = id.NewUserID(reg.SenderLocalpart, who.UserID.Homeserver())

	w.signal = newFakeSignal(t, &transcript{})
	w.turn = w.signal.turn(t)
	relays := w.signal.relays
	w.signal.relays = func() (uint32, string) {
		w.mu.Lock()
		w.relays++
		w.mu.Unlock()
		return relays()
	}
	client := w.signal.client()
	web.SignalHTTPClient, web.SignalUploadHTTPClient = client, client

	t.Cleanup(func() { // whichever process runs then
		if w.proc != nil {
			_ = w.proc.Process.Kill()
			<-w.exited
		}
	})
	w.config(reg)
	// The login, as if it had been linked before: straight into the bridge's database.
	raw := must(dbutil.NewFromConfig("megabridge/mautrix-signal", dbutil.Config{PoolConfig: dbutil.PoolConfig{Type: "sqlite3-fk-wal",
		URI: w.dbURI(), MaxOpenConns: 5, MaxIdleConns: 1}}, dbutil.ZeroLogger(zerolog.Nop())))
	t.Cleanup(func() { _ = raw.Close() })
	conn := &SignalConnector{}
	w.db = database.New("", conn.GetDBMetaTypes(), raw)
	must(0, w.db.Upgrade(t.Context()))
	st := store.NewStore(raw, dbutil.ZeroLogger(zerolog.Nop()))
	must(0, st.Upgrade(t.Context()))
	must(0, w.db.User.Insert(t.Context(), &database.User{MXID: w.bob.UserID}))
	must(0, w.db.UserLogin.Insert(t.Context(), &database.UserLogin{UserMXID: w.bob.UserID, ID: w.login, RemoteName: "ours",
		Metadata: &signalid.UserLoginMetadata{}}))

	ours := must(libsignalgo.GenerateIdentityKeyPair())
	w.phone = w.signal.peer(t, aciOurs, 1, ours)
	w.peer = w.signal.peer(t, aciPeer, 1, must(libsignalgo.GenerateIdentityKeyPair()))
	w.stranger = w.signal.peer(t, aciStranger, 1, must(libsignalgo.GenerateIdentityKeyPair()))
	w.signal.account(t, st, aciOurs, 2, ours)
	w.contact, w.other, w.own = w.peer.app(t), w.stranger.app(t), w.phone.app(t)
	return w
}

func (w *world) dbURI() string {
	return "file:" + filepath.Join(w.dir, "bridge.db") + "?_txlock=immediate"
}

func (w *world) path(name string) string { return filepath.Join(w.dir, name) }

// config writes the settings a user fills in. The bridge adds the rest from its example at its
// first start, so calls are what the example says: off.
func (w *world) config(reg *appservice.Registration) {
	listen := must(url.Parse(reg.URL))
	must(0, os.WriteFile(w.path("config.yaml"), must(yaml.Marshal(obj{
		"homeserver": obj{"address": w.hs, "domain": w.bob.UserID.Homeserver()},
		"appservice": obj{"address": reg.URL, "hostname": listen.Hostname(), "port": must(net.LookupPort("tcp", listen.Port())),
			"id": reg.ID, "bot": obj{"username": reg.SenderLocalpart}, "username_template": "whatsapp_{{.}}",
			"as_token": reg.AppToken, "hs_token": reg.ServerToken},
		"bridge":   obj{"permissions": obj{string(w.bob.UserID): "user"}},
		"database": obj{"type": "sqlite3-fk-wal", "uri": w.dbURI()},
		"logging":  obj{"min_level": "debug", "writers": []obj{{"type": "stdout", "format": "json"}}},
	})), 0o600))
}

func (w *world) edit(t *testing.T, f func(config obj)) {
	t.Helper()
	var c obj
	must(0, yaml.Unmarshal(must(os.ReadFile(w.path("config.yaml"))), &c))
	f(c)
	must(0, os.WriteFile(w.path("config.yaml"), must(yaml.Marshal(c)), 0o600))
}

// start starts the bridge and waits until it is connected, with calls on also until it has relays.
func (w *world) start(t *testing.T, calls bool) {
	t.Helper()
	if w.proc != nil && w.proc.ProcessState == nil {
		t.Fatal("the bridge still runs: with -run, name the step that stops it too")
	}
	logged, relays := len(w.log()), w.relayRequests()
	f := must(os.OpenFile(w.path("bridge.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600))
	defer f.Close()
	cmd, exited := exec.Command(os.Args[0], "-test.run", "^TestBridgeProcess$", "-test.timeout", "0"), make(chan struct{})
	cmd.Env = append(os.Environ(), "SG5_SIGNAL="+w.signal.srv.URL, "SG5_CONFIG="+w.path("config.yaml"))
	cmd.Stdout, cmd.Stderr = f, f
	must(0, cmd.Start())
	go func() { _ = cmd.Wait(); close(exited) }()
	w.proc, w.exited = cmd, exited
	waitUntil(t, "the bridge's start", 30*time.Second, func() bool {
		select {
		case <-exited:
			t.Fatalf("the bridge exited: %v (%s)", cmd.ProcessState, w.path("bridge.log"))
		default:
		}
		return strings.Contains(w.log()[logged:], "Bridge started") && strings.Contains(w.log()[logged:], "CONNECTED")
	})
	if calls {
		w.waitRelays(t, relays)
	}
}

func (w *world) relayRequests() int { w.mu.Lock(); defer w.mu.Unlock(); return w.relays }

func (w *world) waitRelays(t *testing.T, before int) {
	t.Helper()
	waitUntil(t, "the relays", 20*time.Second, func() bool { return w.relayRequests() > before })
	time.Sleep(500 * time.Millisecond)
}

// stop ends the bridge's process with s and says how long it took.
func (w *world) stop(t *testing.T, s syscall.Signal) time.Duration {
	t.Helper()
	at := time.Now()
	must(0, w.proc.Process.Signal(s))
	select {
	case <-w.exited:
	case <-time.After(20 * time.Second):
		t.Fatalf("the bridge does not end on %v", s)
	}
	return time.Since(at)
}

func (w *world) log() string {
	raw, _ := os.ReadFile(w.path("bridge.log"))
	return string(raw)
}

func waitUntil(t testing.TB, what string, timeout time.Duration, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(timeout); !ok(); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// pause lets bob's rc_message (0.5/s, burst 30) recover, and the ghost leave.
func pause() { time.Sleep(3 * time.Second) }

// room is a DM portal as bob sees it.
type room struct {
	w     *world
	id    id.RoomID
	ghost id.UserID
}

// portal makes the portal with p, by a text from them, joins it and answers: without that they
// could not ring.
func (w *world) portal(t *testing.T, p *signalPeer) *room {
	t.Helper()
	p.text(t, "hello")
	r := w.room(t, p)
	r.say(t, "hello yourself")
	waitUntil(t, "our answer", 20*time.Second, func() bool { return p.hasText("hello yourself") })
	return r
}

// room joins the portal with p once there is one.
func (w *world) room(t *testing.T, p *signalPeer) *room {
	t.Helper()
	r := &room{w: w}
	key := networkid.PortalKey{ID: signalid.MakeDMPortalID(libsignalgo.NewACIServiceID(p.aci)), Receiver: w.login}
	waitUntil(t, "the portal", 20*time.Second, func() bool {
		if row, err := w.db.Portal.GetByKey(context.Background(), key); err == nil && row != nil {
			r.id = row.MXID
		}
		return r.id != ""
	})
	waitUntil(t, "the invite to the portal", 10*time.Second, func() bool {
		_, err := w.bob.JoinRoomByID(t.Context(), r.id)
		return err == nil
	})
	r.ghost = id.NewUserID("whatsapp_"+p.aci.String(), w.bob.UserID.Homeserver())
	return r
}

// events are the room's events since at, oldest first.
func (r *room) events(t *testing.T, at time.Time) (out []*event.Event) {
	t.Helper()
	for from := ""; ; {
		resp, err := r.w.bob.Messages(t.Context(), r.id, from, "", mautrix.DirectionBackward, nil, 100)
		if err != nil {
			t.Fatal(err)
		}
		older := false
		for _, e := range resp.Chunk {
			if e.Timestamp >= at.UnixMilli() {
				out = append(out, e)
			} else {
				older = true
			}
		}
		if from = resp.End; older || len(resp.Chunk) == 0 || from == "" {
			slices.Reverse(out)
			return
		}
	}
}

func body(e *event.Event) string { s, _ := e.Content.Raw["body"].(string); return s }

// notices are the bridge's notices since at, upstream's included, of which one is an ordinary text.
func (r *room) notices(t *testing.T, at time.Time) (texts []string) {
	t.Helper()
	for _, e := range r.events(t, at) {
		if e.Type.Type == "m.room.message" && e.Sender != r.w.bob.UserID &&
			(e.Content.Raw["msgtype"] == "m.notice" || body(e) == "Incoming call") {
			texts = append(texts, body(e))
		}
	}
	return
}

// expect waits for the notices since at, each with its text in it, in any order, and no other.
func (r *room) expect(t *testing.T, at time.Time, timeout time.Duration, want ...string) {
	t.Helper()
	var got []string
	for end := time.Now().Add(timeout); ; time.Sleep(200 * time.Millisecond) {
		if got = r.notices(t, at); len(got) >= len(want) || time.Now().After(end) {
			break
		}
	}
	time.Sleep(500 * time.Millisecond) // one too many
	got = r.notices(t, at)
	left := slices.Clone(got)
	for _, text := range want {
		if i := slices.IndexFunc(left, func(s string) bool { return strings.Contains(s, text) }); i >= 0 {
			left = slices.Delete(left, i, i+1)
		} else {
			t.Errorf("no notice with %q among %q", text, got)
		}
	}
	if len(left) > 0 {
		t.Errorf("notices %q, more than %q", got, want)
	}
}

func (r *room) say(t *testing.T, text string) {
	t.Helper()
	if _, err := r.w.bob.SendText(t.Context(), r.id, text); err != nil {
		t.Fatal(err)
	}
}

// command sends the bridge a command and waits for its reply, "" for none.
func (r *room) command(t *testing.T, text, reply string) {
	t.Helper()
	at := time.Now()
	r.say(t, "!signal "+text)
	if reply != "" {
		r.expect(t, at, 10*time.Second, reply)
	}
}

// calls sets bob's call setting.
func (r *room) calls(t *testing.T, setting string) {
	t.Helper()
	r.command(t, "calls "+setting, "Your Signal calls: **"+setting+"**")
}

func (r *room) state(t *testing.T, typ, key string) (content obj) {
	t.Helper()
	err := r.w.bob.StateEvent(t.Context(), r.id, event.Type{Type: typ, Class: event.StateEventType}, key, &content)
	if err != nil && !errors.Is(err, mautrix.MNotFound) {
		t.Fatal(err)
	}
	return
}

// inCall reports whether user's membership of the bridge's is in the call.
func (r *room) inCall(t *testing.T, user id.UserID, device id.DeviceID) bool {
	t.Helper()
	return len(r.state(t, memberType, rtc.StateKey(user, device, "11"))) > 0 ||
		len(r.state(t, memberType, rtc.StateKey(user, device, "10"))) > 0
}

func (r *room) ghostIn(t *testing.T) bool { t.Helper(); return r.inCall(t, r.ghost, "SIGVOICE") }

func (r *room) waitGone(t *testing.T, timeout time.Duration) {
	t.Helper()
	waitUntil(t, "the ghost to leave the call", timeout, func() bool { return !r.ghostIn(t) })
}

// ring waits for the ghost's ring since at.
func (r *room) ring(t *testing.T, at time.Time) (ring *event.Event) {
	t.Helper()
	waitUntil(t, "the ring", 20*time.Second, func() bool {
		rings := r.rings(t, at)
		if len(rings) > 0 {
			ring = rings[0]
		}
		return ring != nil
	})
	return
}

// rings are the bridge's rings since at.
func (r *room) rings(t *testing.T, at time.Time) []*event.Event {
	t.Helper()
	return slices.DeleteFunc(r.events(t, at), func(e *event.Event) bool {
		return e.Type.Type != ringType || e.Sender == r.w.bob.UserID
	})
}

// quiet checks that the bridge put nothing of a call into the room since at.
func (r *room) quiet(t *testing.T, at time.Time) {
	t.Helper()
	for _, e := range r.events(t, at) {
		if e.Sender != r.w.bob.UserID && e.Type.Type != "m.room.message" {
			t.Errorf("%s of %s", e.Type.Type, e.Sender)
		}
	}
}

// element is a client of bob's in the room's call, without sound.
type element struct {
	r    *room
	key  string
	lk   *lksdk.Room
	left sync.Once
}

const elementDevice = id.DeviceID("ELEMENT")

// sfu is the LiveKit server and token for a device of bob's.
func (r *room) sfu(t *testing.T, device id.DeviceID) (service string, sfu rtc.SFU) {
	t.Helper()
	cli := must(mautrix.NewClient(r.w.hs, r.w.bob.UserID, r.w.bob.AccessToken))
	cli.DeviceID = device
	service, err := rtc.ServiceURL(t.Context(), cli)
	if err != nil {
		t.Fatal(err)
	}
	if sfu, err = rtc.GetSFU(t.Context(), &http.Client{}, cli, service, r.id); err != nil {
		t.Fatal(err)
	}
	return
}

// join is Element's call button, or its answer to a ring: membership and ring, then LiveKit.
func (r *room) join(t *testing.T, intent rtc.Intent) *element {
	t.Helper()
	service, sfu := r.sfu(t, elementDevice)
	e := &element{r: r, key: rtc.StateKey(r.w.bob.UserID, elementDevice, "11")}
	member, err := r.w.bob.SendStateEvent(t.Context(), r.id, rtc.CallMemberEventType, e.key,
		rtc.MemberContent(r.w.bob.UserID, elementDevice, service, r.id, intent))
	if err != nil {
		t.Fatal(err)
	}
	if e.lk, err = lksdk.ConnectToRoomWithToken(sfu.URL, sfu.JWT, &lksdk.RoomCallback{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.hangUp(t) })
	_, err = r.w.bob.SendMessageEvent(t.Context(), r.id, rtc.NotificationEventType,
		rtc.NotificationContent(member.EventID, nil, 30*time.Second, time.Now(), intent))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// hangUp leaves the call on purpose.
func (e *element) hangUp(t *testing.T) {
	t.Helper()
	e.left.Do(func() {
		e.lk.Disconnect()
		if _, err := e.r.w.bob.SendStateEvent(context.Background(), e.r.id, rtc.CallMemberEventType, e.key, obj{}); err != nil {
			t.Error(err)
		}
	})
}

// lkTest is lk-test as bob in the room: it calls or answers, says bobHz and records the ghost.
type lkTest struct {
	*exec.Cmd
	dir  string
	done chan struct{}
}

func (r *room) lkTest(t *testing.T, name string, dur time.Duration, args ...string) *lkTest {
	t.Helper()
	dir := r.w.path(name)
	must(0, os.RemoveAll(dir))
	must(0, os.MkdirAll(dir, 0o755))
	log := must(os.Create(filepath.Join(dir, "lk-test.log")))
	args = append([]string{"lk-test", "-session", r.w.path("bob-session.json"), "-hs", r.w.hs, "-user", string(r.w.bob.UserID),
		"-device", "LKHUMAN", "-tone", fmt.Sprint(bobHz), "-max-duration", dur.String(), "-record-dir", dir}, args...)
	l := &lkTest{Cmd: exec.Command(r.w.lktest, append(args, string(r.id))...), dir: dir, done: make(chan struct{})}
	l.Env = append(os.Environ(), "WA_RTC_PASSWORD="+r.w.password, "NO_COLOR=1")
	l.Stdout, l.Stderr = log, log
	must(0, l.Start())
	go func() { _ = l.Wait(); _ = log.Close(); close(l.done) }()
	t.Cleanup(func() { _ = l.Process.Kill(); <-l.done })
	return l
}

// hangUp ends lk-test as Ctrl+C does, and waits.
func (l *lkTest) hangUp(t *testing.T) {
	t.Helper()
	_ = l.Process.Signal(os.Interrupt)
	select {
	case <-l.done:
	case <-time.After(20 * time.Second):
		t.Fatal("lk-test does not end")
	}
}

// heard is what lk-test recorded of the ghost.
func (l *lkTest) heard(t *testing.T) []float32 {
	t.Helper()
	files := must(filepath.Glob(filepath.Join(l.dir, "rx-*.wav")))
	if len(files) != 1 {
		t.Fatalf("recordings %q, want the ghost's", files)
	}
	return must(media.ReadWAVFile(files[0]))
}

// recorder keeps what a contact hears.
type recorder struct {
	mu  sync.Mutex
	pcm []float32
}

func (r *recorder) WritePCM(p []float32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pcm = append(r.pcm, p...)
}

func (r *recorder) heard() []float32 { r.mu.Lock(); defer r.mu.Unlock(); return slices.Clone(r.pcm) }

func record(c *sig.Call) *recorder {
	ctx, cancel := context.WithCancel(context.Background())
	go func() { <-c.Ended(); cancel() }()
	r := &recorder{}
	go media.Pump(ctx, media.RealClock{}, media.FrameSamples, c.AudioOut(), r)
	return r
}

// level is the amplitude of hz in x.
func level(x []float32, hz int) float64 {
	c := 2 * math.Cos(2*math.Pi*float64(hz)/media.SampleRate)
	var s1, s2 float64
	for _, v := range x {
		s1, s2 = float64(v)+c*s1-s2, s1
	}
	return 2 * math.Sqrt(s1*s1+s2*s2-c*s1*s2) / float64(len(x))
}

// checkTone checks that every whole second of x between skip and its last one has hz and not other.
func checkTone(t *testing.T, who string, x []float32, skip time.Duration, hz, other int) {
	t.Helper()
	x = x[min(media.Samples(skip), len(x)):]
	n := len(x)/media.SampleRate - 1
	bad := 0
	for i := range max(n, 0) {
		sec := x[i*media.SampleRate:][:media.SampleRate]
		if a := level(sec, hz); a < 0.1 || level(sec, other) > a/10 {
			bad++
		}
	}
	t.Logf("%s: %d of %d s are a clean %d Hz", who, n-bad, n, hz)
	if n < 3 || bad > 0 {
		t.Errorf("%s: want at least 3 s, all clean", who)
	}
}

// dial calls our account.
func (c *signalCaller) dial(t *testing.T, video bool) *sig.Call {
	t.Helper()
	call := must(c.Dial(context.Background(), sig.Peer{ACI: aciOurs.String()}, video, nil))
	talk(call)
	t.Cleanup(func() { call.Hangup("test over") })
	return call
}

// pickUp takes the next call to c.
func (c *signalCaller) pickUp(t *testing.T, after time.Duration) *sig.Call {
	t.Helper()
	call := c.next(t)
	must(0, call.Proceed())
	talk(call)
	await(t, "the connection", call.Connected())
	time.Sleep(after)
	must(0, call.Accept())
	await(t, "the accept", call.Accepted())
	return call
}

func (c *signalCaller) idle(t *testing.T) {
	t.Helper()
	select {
	case call := <-c.incoming:
		t.Errorf("a call reached the contact: %v", call.Info())
	default:
	}
}

func ended(t *testing.T, c *sig.Call, within time.Duration, want sig.EndKind) {
	t.Helper()
	at := time.Now()
	select {
	case <-c.Ended():
	case <-time.After(within):
		t.Fatalf("the contact's call has not ended after %v", within)
	}
	t.Logf("the contact's call ended after %.1f s: %v", time.Since(at).Seconds(), c.End())
	if c.End().Kind != want {
		t.Errorf("the contact's call ended as %v, want %v", c.End(), want)
	}
}

// goesOn checks that c goes on, with sound from the bridge.
func goesOn(t *testing.T, c *sig.Call, what string) {
	t.Helper()
	c.Stats()
	time.Sleep(2 * time.Second)
	select {
	case <-c.Ended():
		t.Fatalf("%s: the call ended: %v", what, c.End())
	default:
	}
	if c.Stats().Rx.In == 0 {
		t.Errorf("%s: no sound from the bridge for 2 s", what)
	}
}

// clip makes a VP8 clip and gives its file and frames; each picture differs from another clip's.
func (w *world) clip(t *testing.T, name, source string, seconds int) (string, [][]byte) {
	t.Helper()
	path := w.path(name + ".ivf")
	out, err := exec.Command("ffmpeg", "-nostdin", "-loglevel", "error", "-y", "-f", "lavfi", "-i", source+"=size=320x180:rate=15",
		"-t", fmt.Sprint(seconds), "-c:v", "libvpx", "-deadline", "realtime", "-cpu-used", "8", "-b:v", "300k", "-g", "15",
		"-auto-alt-ref", "0", path).CombinedOutput()
	if err != nil {
		t.Fatalf("ffmpeg: %v %s", err, out)
	}
	return path, frames(t, path)
}

func frames(t *testing.T, path string) (out [][]byte) {
	t.Helper()
	clip, err := media.ParseIVF(must(os.ReadFile(path)))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range clip.Frames {
		out = append(out, f.Data)
	}
	return
}

// among counts got's frames that are in want.
func among(got, want [][]byte) (n int) {
	set := map[string]bool{}
	for _, f := range want {
		set[string(f)] = true
	}
	for _, f := range got {
		if set[string(f)] {
			n++
		}
	}
	return
}

// film is a contact's camera: it plays clip, and keeps what comes back.
type film struct {
	mu     sync.Mutex
	got    [][]byte
	camera []bool
}

func (f *film) frames() [][]byte { f.mu.Lock(); defer f.mu.Unlock(); return slices.Clone(f.got) }

func (f *film) on(c *sig.Call) {
	c.SetVideo(sig.VideoHandler{
		Frame:  func(v media.VideoFrame) { f.mu.Lock(); defer f.mu.Unlock(); f.got = append(f.got, bytes.Clone(v.AU)) },
		Camera: func(on bool) { f.mu.Lock(); defer f.mu.Unlock(); f.camera = append(f.camera, on) },
	})
}

func (f *film) shoot(t *testing.T, c *sig.Call, clip [][]byte) {
	must(0, c.SetCamera(true))
	go func() {
		tick := time.NewTicker(time.Second / 15)
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-c.Ended():
				return
			case <-tick.C:
				_ = c.SendVideo(media.VideoFrame{Codec: media.VP8, AU: clip[i%len(clip)], RTPTime: uint32(i * 6000), At: time.Now()})
			}
		}
	}()
}

// callLines are the bridge's own call lines since the log had n bytes.
func (w *world) callLines(n int) (lines []obj) {
	for l := range strings.Lines(w.log()[n:]) {
		var m obj
		if json.Unmarshal([]byte(l), &m) == nil && m["component"] == "calls" {
			lines = append(lines, m)
		}
	}
	return
}

func (w *world) waitLine(t *testing.T, n int, message string, timeout time.Duration) {
	t.Helper()
	waitUntil(t, fmt.Sprintf("the log line %q", message), timeout, func() bool {
		return slices.ContainsFunc(w.callLines(n), func(l obj) bool {
			s, _ := l["message"].(string)
			return strings.Contains(s, message)
		})
	})
}

var address = regexp.MustCompile(`[0-9.]+:[0-9]+`)

// checkOutside reads the bridge's whole log: no crash, no host outside, every line through its
// logger, and no ID, number or text in a line of the call code.
func (w *world) checkOutside(t *testing.T) {
	log := w.log()
	n := 0
	warnings := map[string]int{}
	for l := range strings.Lines(log) {
		if strings.HasPrefix(l, "panic:") || strings.Contains(l, `"level":"fatal"`) {
			t.Errorf("the bridge crashed: %s", l)
		}
		if strings.Contains(l, "no DNS in this test") {
			t.Errorf("the bridge looked for a host outside: %s", l)
		}
		if !strings.HasPrefix(l, "{") {
			t.Errorf("a line past the bridge's logger: %s", l)
			continue
		}
		if !strings.Contains(l, `"component":"calls"`) {
			continue
		}
		n++
		for _, secret := range []string{aciOurs.String(), aciPeer.String(), aciStranger.String(), "+1000", "hello", "their text", "our text"} {
			if strings.Contains(l, secret) {
				t.Errorf("a line of ours has %q: %s", secret, l)
			}
		}
		var m obj
		if json.Unmarshal([]byte(l), &m) == nil && (m["level"] == "warn" || m["level"] == "error") {
			warnings[address.ReplaceAllString(fmt.Sprint(m["level"], ": ", m["message"], " ", m["error"]), "<address>")]++
		}
	}
	t.Logf("%d call lines; warnings: %s", n, must(json.MarshalIndent(warnings, "", " ")))
	if n == 0 {
		t.Error("no line of ours in the log")
	}
}

// TestSynapse runs in order on one bridge database, as the runbook docs/sg5.md does: calls
// disabled, then enabled, which is on without a command, and off again at the end.
func TestSynapse(t *testing.T) {
	w := newWorld(t)
	w.start(t, false)
	r := w.portal(t, w.peer)
	step := func(name string, f func(t *testing.T, w *world, r *room)) {
		t.Helper()
		if !t.Run(name, func(t *testing.T) { f(t, w, r) }) && w.proc.ProcessState != nil {
			t.Fatal("the bridge is gone")
		}
		pause()
	}
	step("calls disabled", testDisabled)
	w.edit(t, func(c obj) { c["network"].(obj)["calls"].(obj)["enabled"] = true })
	w.start(t, true)
	step("calls enabled, on without a command", testOnByDefault)

	step("incoming voice call", testIncomingVoice)
	step("incoming video call, both cameras", testIncomingVideo)
	step("the call button", testButton)
	step("the call button for video", testVideoButton)
	step("the call command", testCallCommand)
	step("declined in Element", testDeclined)
	step("declined by the contact", testDeclinedByContact)
	step("answered on the phone", testAnsweredOnPhone)
	step("texts during a call", testTexts)
	step("a stranger", testStranger)
	step("a second contact", testSecondContact)
	step("both call each other", testGlare)
	step("a network loss at Signal", testRelayLoss)
	step("the Signal connection drops in a call", testSignalReconnect)
	step("Element's connection lost and back", testHold)
	step("setting voice", testVoiceOnly)
	step("nobody answers in Element", testUnansweredIncoming)
	step("the contact does not answer", testUnansweredOutgoing)
	step("the bridge killed in a call", testKilled)
	step("the bridge stopped in a call", testStopped)
	if os.Getenv("SG5_LONG") != "" {
		step("a call of 16 minutes", testLong)
	}
	step("calls off again", testOffAgain)
	t.Run("the log", func(t *testing.T) { w.checkOutside(t) })
}

// upstream's notices for a call that is not bridged.
var upstreamPair = []string{"Incoming call", "Call ended"}

// leftAlone makes a call each way that is not bridged: upstream's notices for the incoming one,
// and only the notices button for Element's.
func leftAlone(t *testing.T, w *world, r *room, button ...string) {
	t.Helper()
	at := time.Now()
	c := w.contact.dial(t, false)
	r.expect(t, at, 10*time.Second, upstreamPair[0])
	c.Hangup("done")
	r.expect(t, at, 10*time.Second, upstreamPair...)
	r.quiet(t, at)
	at = time.Now()
	e := r.join(t, rtc.IntentAudio)
	time.Sleep(5 * time.Second)
	e.hangUp(t)
	r.expect(t, at, time.Second, button...)
	if len(button) == 0 {
		r.quiet(t, at)
	}
	if r.ghostIn(t) {
		t.Error("the ghost is in the call")
	}
	w.contact.idle(t)
}

func testDisabled(t *testing.T, w *world, r *room) {
	r.command(t, "calls video", "Unknown command")
	leftAlone(t, w, r)
	if lines := w.callLines(0); len(lines) > 0 || !strings.Contains(w.log(), "calls disabled (config)") {
		t.Errorf("call lines %v", lines)
	}
	t.Logf("SIGTERM to exit: %v", w.stop(t, syscall.SIGTERM).Round(time.Millisecond))
}

// The start has waited for the relays. Without a call the rooms get nothing.
func testOnByDefault(t *testing.T, w *world, r *room) {
	at := time.Now().Add(-10 * time.Second)
	r.command(t, "calls", "Your Signal calls: **video**")
	r.quiet(t, at)
}

func testIncomingVoice(t *testing.T, w *world, r *room) {
	at := time.Now()
	c := w.contact.dial(t, false)
	ring := r.ring(t, at)
	t.Logf("rang after %v", time.Since(at).Round(time.Millisecond))
	mentions, _ := ring.Content.Raw["m.mentions"].(map[string]any)
	if ring.Sender != r.ghost || fmt.Sprint(mentions["user_ids"]) != fmt.Sprint([]any{w.bob.UserID}) || ring.Content.Raw["m.call.intent"] != "audio" {
		t.Errorf("ring of %s: %v", ring.Sender, ring.Content.Raw)
	}
	l := r.lkTest(t, "incoming", 5*time.Minute)
	await(t, "the answer", c.Accepted())
	heard := record(c)
	time.Sleep(12 * time.Second)
	l.hangUp(t)
	ended(t, c, 10*time.Second, sig.EndRemote)
	r.expect(t, at, 10*time.Second, "ended after")
	r.waitGone(t, 10*time.Second)
	checkTone(t, "the contact hears", heard.heard(), 2*time.Second, bobHz, contactHz)
	checkTone(t, "bob hears", l.heard(t), 2*time.Second, contactHz, bobHz)
}

func testIncomingVideo(t *testing.T, w *world, r *room) {
	_, theirs := w.clip(t, "theirs", "testsrc", 10)
	oursFile, ours := w.clip(t, "ours", "testsrc2", 30)
	at := time.Now()
	c := w.contact.dial(t, true)
	var camera film
	camera.on(c)
	if ring := r.ring(t, at); ring.Content.Raw["m.call.intent"] != "video" {
		t.Errorf("the ring: %v", ring.Content.Raw)
	}
	l := r.lkTest(t, "video", 5*time.Minute, "-camera", "-camera-ivf", w.path("bob-sees.ivf"))
	await(t, "the answer", c.Accepted())
	heard := record(c)
	camera.shoot(t, c, theirs)
	time.Sleep(4 * time.Second) // lk-test takes the first camera, so theirs comes before bob's
	_, sfu := r.sfu(t, "ELEMENTCAMERA")
	lk, err := lksdk.ConnectToRoomWithToken(sfu.URL, sfu.JWT, &lksdk.RoomCallback{})
	if err != nil {
		t.Fatal(err)
	}
	defer lk.Disconnect()
	track := must(lksdk.NewLocalFileTrack(oursFile, lksdk.ReaderTrackWithFrameDuration(time.Second/15)))
	must(lk.LocalParticipant.PublishTrack(track, &lksdk.TrackPublicationOptions{Name: "camera",
		Source: livekit.TrackSource_CAMERA, VideoWidth: 320, VideoHeight: 180}))
	time.Sleep(10 * time.Second)
	got := camera.frames()
	l.hangUp(t)
	lk.Disconnect()
	ended(t, c, 10*time.Second, sig.EndRemote)
	r.expect(t, at, 10*time.Second, "ended after")
	r.waitGone(t, 10*time.Second)
	seen := frames(t, w.path("bob-sees.ivf"))
	t.Logf("bob saw %d frames, %d of them the contact's; the contact saw %d, %d of them bob's; camera %v",
		len(seen), among(seen, theirs), len(got), among(got, ours), camera.camera)
	if len(seen) < 130 || among(seen, theirs) < len(seen)*95/100 {
		t.Error("bob does not see the contact's camera")
	}
	if len(got) < 100 || among(got, ours) < len(got)*95/100 {
		t.Error("the contact does not see bob's camera")
	}
	checkTone(t, "the contact hears", heard.heard(), 2*time.Second, bobHz, contactHz)
	checkTone(t, "bob hears", l.heard(t), 2*time.Second, contactHz, bobHz)
}

func testButton(t *testing.T, w *world, r *room) {
	at := time.Now()
	l := r.lkTest(t, "button", 5*time.Minute)
	c := w.contact.next(t)
	if c.Video() {
		t.Error("a video call")
	}
	must(0, c.Proceed())
	talk(c)
	await(t, "the connection", c.Connected())
	time.Sleep(6 * time.Second) // bob hears the ringback
	must(0, c.Accept())
	await(t, "the accept", c.Accepted())
	accepted, heard := time.Now(), record(c)
	waitUntil(t, "the bot's pulse", 10*time.Second, func() bool { return r.inCall(t, w.bot, "SIGBOT") })
	waitUntil(t, "the pulse's end", 10*time.Second, func() bool { return !r.inCall(t, w.bot, "SIGBOT") })
	time.Sleep(10 * time.Second)
	over := time.Now()
	l.hangUp(t)
	ended(t, c, 10*time.Second, sig.EndRemote)
	r.expect(t, at, 10*time.Second, "ended after")
	r.waitGone(t, 10*time.Second)
	if n := len(r.rings(t, at)); n != 0 {
		t.Errorf("the ghost rang %d times for bob's own call", n)
	}
	checkTone(t, "the contact hears", heard.heard(), 2*time.Second, bobHz, contactHz)
	pcm := l.heard(t)
	tail := media.Samples(over.Sub(accepted)) // lk-test's recording ends at over
	if len(pcm) <= tail {
		t.Fatalf("a recording of %d samples, %d since the accept", len(pcm), tail)
	}
	checkTone(t, "bob hears after the accept", pcm[len(pcm)-tail:], 2*time.Second, contactHz, 425)
	before, ringback := pcm[:len(pcm)-tail-media.SampleRate], 0
	for i := 0; i+3200 <= len(before); i += 3200 {
		if level(before[i:][:3200], 425) > 0.1 {
			ringback++
		}
	}
	t.Logf("bob heard %.1f s of ringback before", float64(ringback)/5)
	if ringback < 3 {
		t.Error("no ringback")
	}
}

func testVideoButton(t *testing.T, w *world, r *room) {
	at := time.Now()
	e := r.join(t, rtc.IntentVideo)
	c := w.contact.pickUp(t, 0)
	if !c.Video() {
		t.Error("a voice call")
	}
	goesOn(t, c, "after the answer")
	c.Hangup("done")
	r.expect(t, at, 10*time.Second, "ended after")
	r.waitGone(t, 10*time.Second)
	e.hangUp(t)
}

func testCallCommand(t *testing.T, w *world, r *room) {
	at := time.Now()
	r.command(t, "call", "")
	r.ring(t, at)
	time.Sleep(2 * time.Second)
	w.contact.idle(t) // nobody is called before bob answers
	e := r.join(t, rtc.IntentAudio)
	c := w.contact.pickUp(t, time.Second)
	goesOn(t, c, "after the answer")
	e.hangUp(t)
	ended(t, c, 10*time.Second, sig.EndRemote)
	r.expect(t, at, 10*time.Second, "ended after")
	r.waitGone(t, 10*time.Second)
	// Declined, nobody is called at all.
	pause()
	at = time.Now()
	r.command(t, "call", "")
	must(0, rtc.Decline(t.Context(), w.bob, r.id, r.ring(t, at).ID))
	r.expect(t, at, 10*time.Second, "cancelled")
	w.contact.idle(t)
}

func testDeclined(t *testing.T, w *world, r *room) {
	at := time.Now()
	c := w.contact.dial(t, false)
	must(0, rtc.Decline(t.Context(), w.bob, r.id, r.ring(t, at).ID))
	ended(t, c, 10*time.Second, sig.EndDeclined)
	r.expect(t, at, 10*time.Second, "Declined Signal call from")
	r.waitGone(t, 10*time.Second)
	time.Sleep(portal.LateAnswerWindow)
}

func testDeclinedByContact(t *testing.T, w *world, r *room) {
	at := time.Now()
	e := r.join(t, rtc.IntentAudio)
	c := w.contact.next(t)
	must(0, c.Proceed())
	await(t, "the connection", c.Connected())
	c.Hangup("declined")
	r.expect(t, at, 10*time.Second, "declined the Signal call")
	r.waitGone(t, 10*time.Second)
	waitUntil(t, "the bot's decline of bob's ring", 5*time.Second, func() bool {
		return slices.ContainsFunc(r.events(t, at), func(e *event.Event) bool {
			return e.Sender == w.bot && rtc.DeclinedNotification(e) != ""
		})
	})
	e.hangUp(t)
}

func testAnsweredOnPhone(t *testing.T, w *world, r *room) {
	w.onPhone()
	at := time.Now()
	c := w.contact.dial(t, false)
	r.ring(t, at)
	w.own.pickUp(t, 0)
	await(t, "the answer", c.Accepted())
	r.expect(t, at, 10*time.Second, "answered on another device")
	r.waitGone(t, 10*time.Second)
	goesOn(t, c, "with the phone")
	c.Hangup("done")
	time.Sleep(time.Second)
	r.expect(t, at, time.Second, "answered on another device") // and no "Call ended"
}

// onPhone drops the calls that reached our own phone too: it rang along.
func (w *world) onPhone() {
	for {
		select {
		case <-w.own.incoming:
		default:
			return
		}
	}
}

func testTexts(t *testing.T, w *world, r *room) {
	c := w.contact.dial(t, true)
	at := time.Now()
	r.ring(t, at.Add(-5*time.Second))
	e := r.join(t, rtc.IntentVideo)
	await(t, "the answer", c.Accepted())
	for i := range 8 {
		w.peer.text(t, fmt.Sprintf("their text %d", i))
		r.say(t, fmt.Sprintf("our text %d", i))
		must(0, c.SetCamera(i%2 == 0))
	}
	waitUntil(t, "their texts", 20*time.Second, func() bool {
		n := 0
		for _, e := range r.events(t, at) {
			if e.Sender == r.ghost && strings.HasPrefix(body(e), "their text") {
				n++
			}
		}
		return n == 8
	})
	waitUntil(t, "our texts", 20*time.Second, func() bool { return w.peer.hasText("our text 7") })
	goesOn(t, c, "after the texts")
	e.hangUp(t)
	ended(t, c, 10*time.Second, sig.EndRemote)
	r.waitGone(t, 10*time.Second)
}

// A stranger does not ring, not even once upstream's notice of their first call has made the
// portal, and their client gets no answer to the offer. Once bob has written to them they ring.
func testStranger(t *testing.T, w *world, _ *room) {
	at := time.Now()
	call := func() {
		t.Helper()
		c := w.other.dial(t, false)
		select {
		case <-c.Connected():
			t.Error("a stranger's offer was answered")
		case <-time.After(5 * time.Second):
		}
		c.Hangup("done")
	}
	call()
	r := w.room(t, w.stranger)
	time.Sleep(2 * time.Second) // the new room's own events
	second := time.Now()
	call()
	r.expect(t, at, 10*time.Second, append(upstreamPair, upstreamPair...)...)
	r.quiet(t, second)
	w.portal(t, w.stranger)
	time.Sleep(2 * time.Second)
	at = time.Now()
	c := w.other.dial(t, false)
	r.ring(t, at)
	await(t, "the answer that a stranger does not get", c.Connected())
	c.Hangup("done")
	r.waitGone(t, 10*time.Second)
	time.Sleep(portal.LateAnswerWindow) // else bob's next join there is an answer that came too late
}

func testSecondContact(t *testing.T, w *world, r *room) {
	other := w.portal(t, w.stranger)
	time.Sleep(2 * time.Second) // the new room's own events
	at := time.Now()
	e := r.join(t, rtc.IntentAudio)
	c := w.contact.pickUp(t, 0)
	// Their call is left to the phone, with upstream's notices.
	d := w.other.dial(t, false)
	other.expect(t, at, 10*time.Second, upstreamPair[0])
	d.Hangup("done")
	other.expect(t, at, 10*time.Second, upstreamPair...)
	other.quiet(t, at)
	// Bob's call to them is refused.
	at2 := time.Now()
	e2 := other.join(t, rtc.IntentAudio)
	other.expect(t, at2, 10*time.Second, "Another Signal call is active")
	e2.hangUp(t)
	w.other.idle(t)
	goesOn(t, c, "meanwhile")
	e.hangUp(t)
	ended(t, c, 10*time.Second, sig.EndRemote)
	r.expect(t, at, 10*time.Second, "ended after")
}

// testGlare: both call at the same moment. Three outcomes are right: their call came first and
// Element's button answered it; ours won RingRTC's tie-break; theirs won while Element was
// already calling, which is not bridged (docs/sg5.md, "Known limits") and rings on the phone.
func testGlare(t *testing.T, w *world, r *room) {
	outcomes := map[string]int{}
	for i := range 8 {
		w.onPhone()
		at := time.Now()
		joined := make(chan *element, 1)
		go func() { joined <- r.join(t, rtc.IntentAudio) }()
		time.Sleep(time.Duration(100+i*40) * time.Millisecond) // bob's own call goes out at about 200 ms
		c := w.contact.dial(t, false)
		e := <-joined
		outcome := "theirs won, not bridged"
		var in *sig.Call
		select {
		case in = <-w.contact.incoming:
			must(0, in.Proceed())
			talk(in)
			select {
			case <-in.Connected():
				must(0, in.Accept())
				await(t, "the accept", in.Accepted())
				goesOn(t, in, "our call")
				outcome = "ours won"
			case <-in.Ended():
			case <-time.After(20 * time.Second):
				t.Error("our call neither connects nor ends")
			}
			in.Hangup("done")
		case <-c.Accepted():
			goesOn(t, c, "their call")
			outcome = "theirs, answered with the button"
		case <-time.After(5 * time.Second):
		}
		if outcome == "theirs won, not bridged" {
			select {
			case <-c.Ended():
				t.Errorf("no call is left: %v", c.End())
			case <-w.own.incoming: // the phone rings
			case <-time.After(time.Second):
				t.Error("the phone does not ring")
			}
		}
		e.hangUp(t)
		c.Hangup("done")
		r.waitGone(t, 20*time.Second)
		time.Sleep(time.Second)
		outcomes[fmt.Sprintf("%s, notices %q", outcome, r.notices(t, at))]++
		time.Sleep(portal.LateAnswerWindow)
	}
	for o, n := range outcomes {
		t.Logf("%d x %s", n, o)
	}
}

func testRelayLoss(t *testing.T, w *world, r *room) {
	at := time.Now()
	e := r.join(t, rtc.IntentAudio)
	c := w.contact.pickUp(t, 0)
	goesOn(t, c, "before")
	w.turn.down.Store(true)
	time.Sleep(10 * time.Second)
	w.turn.down.Store(false)
	time.Sleep(3 * time.Second)
	goesOn(t, c, "after 10 s without a network")
	r.expect(t, at, 0)
	lost := time.Now()
	w.turn.down.Store(true)
	defer w.turn.down.Store(false)
	r.expect(t, at, 45*time.Second, "ended after")
	t.Logf("the bridge ended it %.0f s after the loss", time.Since(lost).Seconds())
	r.waitGone(t, 10*time.Second)
	e.hangUp(t)
}

func testSignalReconnect(t *testing.T, w *world, r *room) {
	at := time.Now()
	c := w.contact.dial(t, false)
	r.ring(t, at)
	e := r.join(t, rtc.IntentAudio)
	await(t, "the answer", c.Accepted())
	n := len(w.log())
	w.signal.mu.Lock()
	w.signal.devices[bridgeDevice].drop()
	w.signal.mu.Unlock()
	goesOn(t, c, "without Signal's connection")
	waitUntil(t, "the new connection", 30*time.Second, func() bool { return strings.Contains(w.log()[n:], "CONNECTED") })
	w.peer.text(t, "still here")
	waitUntil(t, "a text after it", 20*time.Second, func() bool {
		return slices.ContainsFunc(r.events(t, at), func(e *event.Event) bool { return body(e) == "still here" })
	})
	goesOn(t, c, "after it")
	c.Hangup("done")
	r.expect(t, at, 10*time.Second, "ended after")
	r.waitGone(t, 10*time.Second)
	e.hangUp(t)
}

func testHold(t *testing.T, w *world, r *room) {
	at, n := time.Now(), len(w.log())
	l := r.lkTest(t, "hold", 5*time.Minute)
	c := w.contact.pickUp(t, 0)
	goesOn(t, c, "before")
	lost := time.Now()
	must(0, l.Process.Kill())
	w.waitLine(t, n, "holding the Signal call", 40*time.Second)
	t.Logf("held %.1f s after the loss", time.Since(lost).Seconds())
	time.Sleep(10 * time.Second)
	l = r.lkTest(t, "hold-back", 5*time.Minute) // back by itself
	w.waitLine(t, n, "resuming the Signal call", 20*time.Second)
	heard := record(c)
	time.Sleep(6 * time.Second)
	checkTone(t, "the contact hears after the hold", heard.heard(), time.Second, bobHz, contactHz)

	lost = time.Now()
	must(0, l.Process.Kill())
	ended(t, c, 90*time.Second, sig.EndRemote)
	t.Logf("ended %.1f s after the loss", time.Since(lost).Seconds())
	r.expect(t, at, 10*time.Second, "ended after")
	r.waitGone(t, 10*time.Second)
	over := time.Now()
	e := r.join(t, rtc.IntentAudio) // too late: this must not ring the contact
	r.expect(t, over, 10*time.Second, "has already ended")
	e.hangUp(t)
	time.Sleep(time.Second)
	w.contact.idle(t)
	time.Sleep(time.Until(over.Add(portal.LateRejoinWindow + time.Second)))
}

func testVoiceOnly(t *testing.T, w *world, r *room) {
	r.calls(t, "voice")
	defer r.calls(t, "video")
	_, theirs := w.clip(t, "theirs", "testsrc", 10)
	at := time.Now()
	c := w.contact.dial(t, true)
	if ring := r.ring(t, at); ring.Content.Raw["m.call.intent"] != "audio" {
		t.Errorf("the ring: %v", ring.Content.Raw)
	}
	l := r.lkTest(t, "voice", 5*time.Minute, "-camera", "-camera-ivf", w.path("voice.ivf"))
	await(t, "the answer", c.Accepted())
	var camera film
	camera.on(c)
	camera.shoot(t, c, theirs)
	goesOn(t, c, "voice")
	time.Sleep(4 * time.Second)
	l.hangUp(t)
	ended(t, c, 10*time.Second, sig.EndRemote)
	if raw, _ := os.ReadFile(w.path("voice.ivf")); len(raw) > 32 {
		t.Error("bob got pictures")
	}
	r.expect(t, at, 10*time.Second, "ended after")
	r.waitGone(t, 10*time.Second)
}

func testUnansweredIncoming(t *testing.T, w *world, r *room) {
	at := time.Now()
	c := w.contact.dial(t, false)
	r.ring(t, at)
	ended(t, c, 80*time.Second, sig.EndTimeout)
	r.expect(t, at, 10*time.Second, "Missed Signal call from")
	r.waitGone(t, 10*time.Second)
	late := time.Now()
	e := r.join(t, rtc.IntentAudio)
	r.expect(t, late, 10*time.Second, "has already ended")
	e.hangUp(t)
	w.contact.idle(t)
	time.Sleep(portal.LateAnswerWindow)
}

func testUnansweredOutgoing(t *testing.T, w *world, r *room) {
	at := time.Now()
	e := r.join(t, rtc.IntentAudio)
	c := w.contact.next(t)
	must(0, c.Proceed())
	r.expect(t, at, 80*time.Second, "did not answer on Signal")
	t.Logf("given up after %.0f s", time.Since(at).Seconds())
	r.waitGone(t, 10*time.Second)
	e.hangUp(t)
}

func testKilled(t *testing.T, w *world, r *room) {
	at := time.Now()
	c := w.contact.dial(t, false)
	r.ring(t, at)
	e := r.join(t, rtc.IntentAudio)
	await(t, "the answer", c.Accepted())
	killed := time.Now()
	w.stop(t, syscall.SIGKILL)
	r.waitGone(t, 40*time.Second)
	t.Logf("not started again: the ghost left %.0f s after the kill", time.Since(killed).Seconds())
	ended(t, c, 40*time.Second, sig.EndICEFailed)
	t.Logf("the contact's call ended %.0f s after the kill", time.Since(killed).Seconds())
	e.hangUp(t)
	w.start(t, true)

	// Killed and started again at once: the start clears the membership.
	pause()
	at = time.Now()
	c = w.contact.dial(t, false)
	r.ring(t, at)
	killed = time.Now()
	w.stop(t, syscall.SIGKILL)
	if !r.ghostIn(t) {
		t.Error("the ghost left with the process")
	}
	n := len(w.log())
	w.start(t, true)
	w.waitLine(t, n, "cleared a call membership left over from the last run", 10*time.Second)
	r.waitGone(t, time.Second)
	t.Logf("started again: the ghost left %.0f s after the kill", time.Since(killed).Seconds())
	c.Hangup("done")

	pause()
	w.onPhone()
	at = time.Now()
	e = r.join(t, rtc.IntentAudio)
	c = w.contact.pickUp(t, 0)
	goesOn(t, c, "after the restart")
	e.hangUp(t)
	ended(t, c, 10*time.Second, sig.EndRemote)
	r.expect(t, at, 10*time.Second, "ended after")
}

func testStopped(t *testing.T, w *world, r *room) {
	at := time.Now()
	c := w.contact.dial(t, false)
	r.ring(t, at)
	e := r.join(t, rtc.IntentAudio)
	await(t, "the answer", c.Accepted())
	d := w.stop(t, syscall.SIGTERM)
	t.Logf("SIGTERM to exit: %v", d.Round(time.Millisecond))
	if d > 8*time.Second {
		t.Error("that is long")
	}
	ended(t, c, 2*time.Second, sig.EndRemote)
	r.expect(t, at, time.Second, "ended after")
	r.waitGone(t, time.Second)
	e.hangUp(t)
	w.start(t, true)
}

func testLong(t *testing.T, w *world, r *room) {
	at := time.Now()
	c := w.contact.dial(t, false)
	r.ring(t, at)
	l := r.lkTest(t, "long", 30*time.Minute)
	await(t, "the answer", c.Accepted())
	time.Sleep(16 * time.Minute) // longer than portal.RecordMaxAge
	goesOn(t, c, "after 16 minutes")
	c.Hangup("done")
	r.expect(t, at, 10*time.Second, "ended after 16:")
	time.Sleep(2 * time.Second)
	r.expect(t, at, time.Second, "ended after 16:") // no "Call ended" of upstream's
	l.hangUp(t)
	r.waitGone(t, 10*time.Second)
}

func testOffAgain(t *testing.T, w *world, r *room) {
	r.calls(t, "off")
	leftAlone(t, w, r, "Signal calls are off for you.")
}
