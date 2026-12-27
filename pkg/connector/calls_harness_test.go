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

// A whole bridge in the test process: the real SignalConnector on the real bridgev2 and Matrix
// connector with its default config and SQLite, against a fake homeserver (fakeHS), and real
// signalmeow clients as its contacts and as the account's own phone, against a fake Signal
// server (fakeSignal). Nothing leaves the process: Signal's HTTP client dials only fakeSignal.
//
// This file and calls_off_test.go use only what upstream has too, so that the same script runs
// in an unmodified upstream tree.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"text/template"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	_ "go.mau.fi/util/dbutil/litestream"
	"go.mau.fi/util/ffmpeg"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
)

// The room capabilities depend on whether the host has ffmpeg, and are built once, at the first
// connector's Init. The tests always claim to have it, so that the transcripts are the same on
// every host; nothing in them converts media.
func init() { ffmpeg.SetPath("ffmpeg") }

const (
	testOwner = id.UserID("@owner:example.com")
	testBot   = id.UserID("@signalbot:example.com")
)

// The accounts of the tests: ours (the phone is device 1, the bridge device 2), a contact, a
// stranger.
var (
	aciOurs     = uuid.MustParse("0a0a0a0a-0000-4000-8000-00000000000a")
	aciPeer     = uuid.MustParse("0b0b0b0b-0000-4000-8000-00000000000b")
	aciStranger = uuid.MustParse("0c0c0c0c-0000-4000-8000-00000000000c")
)

func testGhost(aci uuid.UUID) id.UserID { return id.UserID("@signal_" + aci.String() + ":example.com") }

// transcript is what the bridge sent, to the homeserver and to Signal, one line each,
// normalised: no times, transaction IDs or keys.
type transcript struct {
	mu   sync.Mutex
	step []string // the lines of the current step
	all  strings.Builder
	last time.Time
	busy int // messages to the bridge it has not acknowledged
}

var (
	reTime  = regexp.MustCompile(`\b1[6-9]\d{11}\b`)
	reTxn   = regexp.MustCompile(`/mautrix-go_\d+_\d+|/\d+_[A-Za-z0-9_-]+$`)
	reBytes = regexp.MustCompile(`"(padding)":"[^"]*"`)
)

func (tr *transcript) add(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	line = reBytes.ReplaceAllString(reTime.ReplaceAllString(line, "TIME"), `"$1":"RANDOM"`)
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.step, tr.last = append(tr.step, line), time.Now()
}

func (tr *transcript) pending(n int) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.busy, tr.last = tr.busy+n, time.Now()
}

// settle waits until the bridge has been quiet for a while.
func (tr *transcript) settle(t testing.TB) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		tr.mu.Lock()
		quiet := tr.busy == 0 && time.Since(tr.last) > 400*time.Millisecond
		tr.mu.Unlock()
		if quiet {
			return
		} else if time.Now().After(end) {
			t.Fatal("the bridge does not come to rest")
		}
	}
}

// do runs f as the step name and files what the bridge sent meanwhile, sorted: within a step
// the bridge's goroutines race.
func (tr *transcript) do(t testing.TB, name string, f func()) (lines []string) {
	t.Helper()
	tr.settle(t)
	tr.mu.Lock()
	tr.step = nil
	tr.last = time.Now()
	tr.mu.Unlock()
	f()
	tr.settle(t)
	tr.mu.Lock()
	defer tr.mu.Unlock()
	lines = slices.Clone(tr.step)
	slices.Sort(lines)
	fmt.Fprintf(&tr.all, "== %s\n", name)
	for _, l := range lines {
		tr.all.WriteString(l + "\n")
	}
	return lines
}

// fakeHS is a homeserver with the one appservice and no rules: it stores state and takes
// everything, and gives every event to the appservice, as Synapse does.
type fakeHS struct {
	t   testing.TB
	tr  *transcript
	sfu http.HandlerFunc // lk-jwt's /sfu/get; nil: no LiveKit is announced

	mu      sync.Mutex
	state   map[id.RoomID]map[string]*event.Event
	sent    []*event.Event
	delayed map[string]func()
	srv     *httptest.Server
	queue   chan *event.Event
	fail    func(r *http.Request) bool // requests it refuses
}

func newFakeHS(t testing.TB, tr *transcript) *fakeHS {
	hs := &fakeHS{t: t, tr: tr, state: map[id.RoomID]map[string]*event.Event{}, delayed: map[string]func(){},
		queue: make(chan *event.Event, 1000)}
	hs.srv = httptest.NewServer(hs)
	t.Cleanup(hs.srv.Close)
	return hs
}

// sortedJSON is a request body with its object keys in order, as mautrix encodes maps in any
// order and the IDs follow from the content; one that is not JSON stays as it is.
func sortedJSON(body []byte) []byte {
	var v any
	if json.Unmarshal(body, &v) != nil {
		return body
	}
	return rawJSON(v)
}

func hashID(parts ...any) string {
	sum := sha256.Sum256([]byte(reTime.ReplaceAllString(fmt.Sprint(parts...), "TIME")))
	return hex.EncodeToString(sum[:6])
}

// put stores an event, as the homeserver would, and pushes it to the appservice. Its ID
// follows from its content, so that it is the same in every run.
func (hs *fakeHS) put(room id.RoomID, sender id.UserID, typ string, key *string, content json.RawMessage) id.EventID {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	return hs.putLocked(room, sender, typ, key, content)
}

func (hs *fakeHS) putLocked(room id.RoomID, sender id.UserID, typ string, key *string, content json.RawMessage) id.EventID {
	k := "-"
	if key != nil {
		k = "=" + *key
	}
	n := 0
	eventID := func() id.EventID { return id.EventID("$" + hashID(room, sender, typ, k, string(content), n)) }
	for ; slices.ContainsFunc(hs.sent, func(e *event.Event) bool { return e.ID == eventID() }); n++ {
	}
	evt := &event.Event{ID: eventID(), RoomID: room, Sender: sender, StateKey: key, Timestamp: time.Now().UnixMilli(),
		Type: event.Type{Type: typ, Class: event.MessageEventType}, Content: event.Content{VeryRaw: content}}
	if key != nil {
		evt.Type.Class = event.StateEventType
		if hs.state[room] == nil {
			hs.state[room] = map[string]*event.Event{}
		}
		hs.state[room][typ+"|"+*key] = evt
	}
	hs.sent = append(hs.sent, evt)
	hs.queue <- evt
	return evt.ID
}

// events are the events of type typ in room, oldest first.
func (hs *fakeHS) events(room id.RoomID, typ string) (found []*event.Event) {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	for _, e := range hs.sent {
		if e.RoomID == room && e.Type.Type == typ {
			found = append(found, e)
		}
	}
	return
}

func (hs *fakeHS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	if r.URL.Path == "/sfu/get" {
		r.Body = io.NopCloser(bytes.NewReader(body))
		hs.sfu(w, r)
		return
	}
	body = sortedJSON(body)
	user := id.UserID(r.URL.Query().Get("user_id"))
	if user == "" {
		user = testBot
	}
	path := reTxn.ReplaceAllString(strings.TrimPrefix(r.URL.EscapedPath(), "/_matrix/client"), "/TXN")
	query := r.URL.Query()
	for _, k := range []string{"user_id", "device_id", "org.matrix.msc3202.device_id"} {
		query.Del(k)
	}
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	if r.Method != http.MethodGet {
		hs.tr.add("matrix %s %s as %s %s", r.Method, path, user, body)
	}
	w.Header().Set("Content-Type", "application/json")
	status, resp := 200, any(map[string]any{})
	if hs.fail != nil && hs.fail(r) {
		status, resp = 403, map[string]any{"errcode": "M_FORBIDDEN", "error": "refused by the test"}
	} else if v := hs.answer(r, user, body); v != nil {
		resp = v
	} else if r.Method == http.MethodGet {
		status, resp = 404, map[string]any{"errcode": "M_NOT_FOUND", "error": "not found"}
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

func (hs *fakeHS) answer(r *http.Request, user id.UserID, body []byte) any {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	p := strings.Split(strings.TrimPrefix(r.URL.EscapedPath(), "/_matrix/client/"), "/")
	for i := range p {
		p[i], _ = url.PathUnescape(p[i])
	}
	at := func(i int) string {
		if 0 <= i && i < len(p) {
			return p[i]
		}
		return ""
	}
	joined := func(room id.RoomID, by, who id.UserID, membership string) {
		if e := hs.state[room]["m.room.member|"+string(who)]; e != nil && strings.Contains(string(e.Content.VeryRaw), `"join"`) {
			return
		}
		hs.putLocked(room, by, "m.room.member", new(string(who)), json.RawMessage(`{"membership":"`+membership+`"}`))
	}
	switch {
	case at(0) == "versions":
		return map[string]any{"versions": []string{"v1.11", "v1.12"}, "unstable_features": map[string]bool{
			"org.matrix.msc4140": true, "org.matrix.msc4143": true}}
	case at(2) == "whoami":
		return map[string]any{"user_id": user}
	case at(1) == "capabilities":
		return map[string]any{"capabilities": map[string]any{
			"m.room_versions": map[string]any{"default": "11", "available": map[string]any{"11": "stable"}}}}
	case at(len(p)-1) == "transports" && hs.sfu != nil:
		return map[string]any{"rtc_transports": []any{map[string]any{"type": "livekit", "livekit_service_url": hs.srv.URL}}}
	case at(len(p)-1) == "request_token":
		return map[string]any{"access_token": "openid", "token_type": "Bearer", "matrix_server_name": "example.com", "expires_in": 3600}
	case at(1) == "createRoom":
		var req struct {
			Name         string         `json:"name"`
			Invite       []id.UserID    `json:"invite"`
			AutoJoin     []id.UserID    `json:"com.beeper.auto_join_invites"`
			Power        map[string]any `json:"power_level_content_override"`
			InitialState []struct {
				Type     string          `json:"type"`
				StateKey string          `json:"state_key"`
				Content  json.RawMessage `json:"content"`
			} `json:"initial_state"`
		}
		_ = json.Unmarshal(body, &req)
		room := id.RoomID("!" + hashID(string(body)) + ":example.com")
		hs.putLocked(room, user, "m.room.create", new(""), json.RawMessage(`{"room_version":"11"}`))
		joined(room, user, user, "join")
		power, _ := json.Marshal(req.Power)
		hs.putLocked(room, user, "m.room.power_levels", new(""), power)
		for _, s := range req.InitialState {
			hs.putLocked(room, user, s.Type, &s.StateKey, s.Content)
		}
		for _, u := range req.Invite {
			joined(room, u, u, "join") // everyone accepts at once
		}
		return map[string]any{"room_id": room}
	case at(1) == "join":
		joined(id.RoomID(at(2)), user, user, "join")
		return map[string]any{"room_id": at(2)}
	case strings.HasSuffix(at(len(p)-3), "delayed_event"): // PUT .../rooms/{room}/delayed_event/{type}/{txn}
		var req struct {
			StateKey string          `json:"state_key"`
			Content  json.RawMessage `json:"content"`
		}
		_ = json.Unmarshal(body, &req)
		room, typ, delay := id.RoomID(at(3)), at(5), "delay"+strconv.Itoa(len(hs.delayed))
		hs.delayed[delay] = func() { hs.putLocked(room, user, typ, &req.StateKey, req.Content) }
		return map[string]any{"delay_id": delay}
	case at(2) == "delayed_events":
		if fire := hs.delayed[at(3)]; at(4) == "send" && fire != nil {
			fire()
			hs.delayed[at(3)] = nil
		}
		return map[string]any{}
	case at(1) == "rooms":
		room := id.RoomID(at(2))
		switch at(3) {
		case "join":
			joined(room, user, user, "join")
			return map[string]any{"room_id": room}
		case "invite":
			var req struct {
				UserID id.UserID `json:"user_id"`
			}
			_ = json.Unmarshal(body, &req)
			joined(room, req.UserID, req.UserID, "join")
		case "joined_members":
			members := map[string]any{}
			for k, e := range hs.state[room] {
				if who, ok := strings.CutPrefix(k, "m.room.member|"); ok && strings.Contains(string(e.Content.VeryRaw), `"join"`) {
					members[who] = map[string]any{}
				}
			}
			return map[string]any{"joined": members}
		case "members":
			chunk := []*event.Event{}
			for k, e := range hs.state[room] {
				if strings.HasPrefix(k, "m.room.member|") {
					chunk = append(chunk, e)
				}
			}
			return map[string]any{"chunk": chunk}
		case "redact":
			return map[string]any{"event_id": hs.putLocked(room, user, "m.room.redaction", nil,
				json.RawMessage(`{"redacts":"`+at(4)+`"}`))}
		case "send":
			return map[string]any{"event_id": hs.putLocked(room, user, at(4), nil, body)}
		case "state":
			key := at(5)
			switch {
			case r.Method == http.MethodPut && at(4) == "m.room.member" && strings.Contains(string(body), `"invite"`):
				who := id.UserID(key)
				joined(room, who, who, "join") // everyone accepts at once
				return map[string]any{"event_id": hs.state[room]["m.room.member|"+key].ID}
			case r.Method == http.MethodPut:
				return map[string]any{"event_id": hs.putLocked(room, user, at(4), &key, body)}
			case at(4) == "":
				all := []*event.Event{}
				for _, e := range hs.state[room] {
					all = append(all, e)
				}
				return all
			default:
				if e := hs.state[room][at(4)+"|"+key]; e != nil {
					return e.Content.VeryRaw
				}
				return nil
			}
		}
	}
	if r.Method != http.MethodGet {
		return map[string]any{}
	}
	return nil
}

// fakeSignal is Signal's server: it hands messages between the devices of its accounts.
type fakeSignal struct {
	t   testing.TB
	tr  *transcript
	srv *httptest.Server
	// relays answers GET /v2/calling/relays.
	relays func() (status uint32, body string)

	mu      sync.Mutex
	devices map[string]*signalDevice // by "aci.device"
	nextID  uint64
}

type signalDevice struct {
	data *store.DeviceData
	keys map[string]any // its entry in GET /v2/keys
	out  chan *signalpb.WebSocketRequestMessage
	// refuse is the HTTP status its websocket is refused with; drop closes the open one.
	refuse int
	drop   context.CancelFunc
}

func deviceName(aci uuid.UUID, device int) string { return fmt.Sprintf("%s.%d", aci, device) }

var bridgeDevice = deviceName(aciOurs, 2)

func newFakeSignal(t testing.TB, tr *transcript) *fakeSignal {
	s := &fakeSignal{t: t, tr: tr, devices: map[string]*signalDevice{},
		relays: func() (uint32, string) { return 200, `{"relays":[]}` }}
	s.srv = httptest.NewServer(http.HandlerFunc(s.websocket))
	t.Cleanup(s.srv.Close)
	return s
}

// client is an HTTP client for which every host is s.
func (s *fakeSignal) client() *http.Client {
	return &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		r = r.Clone(r.Context())
		r.URL.Scheme, r.URL.Host = "http", strings.TrimPrefix(s.srv.URL, "http://")
		return plainTransport.RoundTrip(r)
	})}
}

var plainTransport = &http.Transport{DialContext: (&net.Dialer{}).DialContext}

type roundTripper func(r *http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func (s *fakeSignal) websocket(w http.ResponseWriter, r *http.Request) {
	user, _, _ := r.BasicAuth()
	s.mu.Lock()
	dev := s.devices[user]
	s.mu.Unlock()
	if r.URL.Path != web.WebsocketPath {
		if user == bridgeDevice {
			s.tr.add("signal http %s %s", r.Method, r.URL.Path)
		}
		http.Error(w, "not here", http.StatusNotFound)
		return
	} else if dev != nil && dev.refuse != 0 {
		http.Error(w, "refused", dev.refuse)
		return
	}
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	if user == bridgeDevice {
		s.tr.add("signal ws connected")
	}
	ws.SetReadLimit(1 << 20)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer ws.CloseNow()
	if dev != nil {
		s.mu.Lock()
		dev.drop = cancel
		s.mu.Unlock()
		go func() {
			for {
				select {
				case req := <-dev.out:
					typ := signalpb.WebSocketMessage_REQUEST
					if err := writeProto(ctx, ws, &signalpb.WebSocketMessage{Type: &typ, Request: req}); err != nil {
						return
					}
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	for {
		_, raw, err := ws.Read(ctx)
		if err != nil {
			return
		}
		var msg signalpb.WebSocketMessage
		if err = proto.Unmarshal(raw, &msg); err != nil {
			s.t.Errorf("a websocket message does not parse: %v", err)
			return
		}
		if req := msg.GetRequest(); req != nil {
			status, body := s.handle(user, dev, req)
			typ := signalpb.WebSocketMessage_RESPONSE
			_ = writeProto(ctx, ws, &signalpb.WebSocketMessage{Type: &typ, Response: &signalpb.WebSocketResponseMessage{
				Id: req.Id, Status: &status, Body: []byte(body), Message: new("")}})
		} else if user == bridgeDevice {
			s.tr.pending(-1)
		}
	}
}

func writeProto(ctx context.Context, ws *websocket.Conn, msg proto.Message) error {
	raw, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	return ws.Write(ctx, websocket.MessageBinary, raw)
}

func (s *fakeSignal) handle(user string, dev *signalDevice, req *signalpb.WebSocketRequestMessage) (uint32, string) {
	path := req.GetPath()
	dest, isMessage := strings.CutPrefix(path, "/v1/messages/")
	var msg struct {
		Online, Urgent bool
		Timestamp      uint64
		Messages       []struct {
			Type                int
			DestinationDeviceID int
			Content             string
		}
	}
	if isMessage {
		_ = json.Unmarshal(req.Body, &msg)
	}
	if user == bridgeDevice {
		detail := ""
		if isMessage {
			var devices []int
			for _, m := range msg.Messages {
				devices = append(devices, m.DestinationDeviceID)
			}
			detail = fmt.Sprintf(" devices %v online %v urgent %v", devices, msg.Online, msg.Urgent)
		}
		s.tr.add("signal ws %s %s%s", req.GetVerb(), path, detail)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case isMessage:
		dest, err := libsignalgo.ServiceIDFromString(dest)
		if err != nil {
			return 400, ""
		}
		if user == bridgeDevice { // the peers of these tests need not name every device
			var missing []int
			for i := 1; i <= 2; i++ {
				if d := s.devices[deviceName(dest.UUID, i)]; d != nil && d != dev && !strings.Contains(string(req.Body), fmt.Sprintf(`"destinationDeviceId":%d`, i)) {
					missing = append(missing, i)
				}
			}
			if missing != nil {
				body, _ := json.Marshal(map[string]any{"missingDevices": missing, "extraDevices": []int{}})
				return 409, string(body)
			}
		}
		for _, m := range msg.Messages {
			to := s.devices[deviceName(dest.UUID, m.DestinationDeviceID)]
			if to == nil {
				return 410, fmt.Sprintf(`{"staleDevices":[%d]}`, m.DestinationDeviceID)
			}
			content, _ := base64.StdEncoding.DecodeString(m.Content)
			now := uint64(time.Now().UnixMilli())
			raw, _ := proto.Marshal(&signalpb.Envelope{Type: signalpb.Envelope_Type(m.Type).Enum(),
				SourceServiceId: new(dev.data.ACI.String()), SourceDeviceId: new(uint32(dev.data.DeviceID)),
				DestinationServiceId: new(dest.String()), ClientTimestamp: &msg.Timestamp, ServerTimestamp: &now,
				ServerGuid: new(uuid.NewString()), Content: content, Urgent: &msg.Urgent})
			if to.data.ACI == aciOurs && to.data.DeviceID == 2 {
				s.tr.pending(1)
			}
			s.nextID++
			to.out <- &signalpb.WebSocketRequestMessage{Id: new(s.nextID), Verb: new("PUT"), Path: new("/api/v1/message"),
				Body: raw, Headers: []string{fmt.Sprintf("X-Signal-Timestamp: %d", now)}}
		}
		return 200, `{"needsSync":false}`
	case strings.HasPrefix(path, "/v2/keys?"):
		return 200, `{"count":100,"pqCount":100}`
	case strings.HasPrefix(path, "/v2/keys/"):
		aci := strings.Split(strings.TrimPrefix(path, "/v2/keys/"), "/")[0]
		var devices []any
		var identity string
		for i := 1; i <= 2; i++ {
			if d := s.devices[aci+"."+strconv.Itoa(i)]; d != nil && d != dev {
				devices = append(devices, d.keys)
				identity = b64(must(d.data.ACIIdentityKeyPair.GetPublicKey().Serialize()))
			}
		}
		if devices == nil {
			return 404, ""
		}
		body, _ := json.Marshal(map[string]any{"identityKey": identity, "devices": devices})
		return 200, string(body)
	case path == "/v2/calling/relays":
		return s.relays()
	case req.GetVerb() == "GET":
		return 404, ""
	}
	return 200, "{}"
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// account adds a device to the server and to st, as provisioning would.
func (s *fakeSignal) account(t testing.TB, st *store.Container, aci uuid.UUID, device int, identity *libsignalgo.IdentityKeyPair) *store.Device {
	t.Helper()
	ctx := t.Context()
	data := &store.DeviceData{ACI: aci, DeviceID: device, ACIIdentityKeyPair: identity, ACIRegistrationID: 100 + device,
		Number: "+10000000000", Password: "password"}
	if err := st.PutDevice(ctx, data); err != nil {
		t.Fatal(err)
	}
	dev := must(st.DeviceByACI(ctx, aci))
	signed := signalmeow.GenerateSignedPreKey(1, identity)
	kyber := signalmeow.GenerateKyberPreKeys(1, 1, identity)[0]
	must(dev.IdentityKeyStore.SaveIdentityKey(ctx, dev.ACIServiceID(), identity.GetIdentityKey()))
	if err := dev.ACIPreKeyStore.StoreSignedPreKey(ctx, 1, signed); err != nil {
		t.Fatal(err)
	}
	if err := dev.ACIPreKeyStore.StoreLastResortKyberPreKey(ctx, 1, kyber); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.devices[deviceName(aci, device)] = &signalDevice{data: data, out: make(chan *signalpb.WebSocketRequestMessage, 1000),
		keys: map[string]any{"deviceId": device, "registrationId": data.ACIRegistrationID,
			"signedPreKey": must(signalmeow.SignedPreKeyToJSON(signed)), "pqPreKey": must(signalmeow.KyberPreKeyToJSON(kyber))}}
	return dev
}

// signalPeer is a real signalmeow client on the other side.
type signalPeer struct {
	*signalmeow.Client
	aci uuid.UUID
	to  uuid.UUID // whom it writes to
	ts  uint64    // the last message's

	mu     sync.Mutex
	events []events.SignalEvent
	on     func(events.SignalEvent)
}

func newDB(t testing.TB, name string, log zerolog.Logger) *dbutil.Database {
	t.Helper()
	db, err := dbutil.NewFromConfig(name, dbutil.Config{PoolConfig: dbutil.PoolConfig{Type: "sqlite3-fk-wal",
		URI: "file:" + filepath.Join(t.TempDir(), name+".db") + "?_txlock=immediate", MaxOpenConns: 5, MaxIdleConns: 1}},
		dbutil.ZeroLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func (s *fakeSignal) peer(t testing.TB, aci uuid.UUID, device int, identity *libsignalgo.IdentityKeyPair) *signalPeer {
	t.Helper()
	log := zerolog.Nop()
	st := store.NewStore(newDB(t, "peer", log), dbutil.ZeroLogger(log))
	if err := st.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	p := &signalPeer{aci: aci, to: aciOurs}
	p.Client = signalmeow.NewClient(s.account(t, st, aci, device, identity), log, func(evt events.SignalEvent) bool {
		p.mu.Lock()
		p.events = append(p.events, evt)
		on := p.on
		p.mu.Unlock()
		if on != nil {
			on(evt)
		}
		return true
	})
	ch, err := p.StartReceiveLoops(log.WithContext(context.Background()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.StopReceiveLoops() })
	for st := range ch {
		if st.Event == signalmeow.SignalConnectionEventConnected {
			break
		}
	}
	go func() {
		for range ch {
		}
	}()
	return p
}

// send sends content to p.to.
func (p *signalPeer) send(t testing.TB, content *signalpb.Content) {
	t.Helper()
	res := p.SendMessage(context.Background(), libsignalgo.NewACIServiceID(p.to), content)
	if !res.WasSuccessful {
		t.Errorf("the peer's message was not sent: %v", res.Error)
	}
}

// now is a new message's timestamp.
func (p *signalPeer) now() *uint64 {
	p.ts = max(p.ts+1, uint64(time.Now().UnixMilli()))
	return new(p.ts)
}

func (p *signalPeer) text(t testing.TB, body string) (ts uint64) {
	t.Helper()
	at := p.now()
	p.send(t, &signalpb.Content{Content: &signalpb.Content_DataMessage{DataMessage: &signalpb.DataMessage{Body: &body, Timestamp: at}}})
	return *at
}

// call sends the bridge's device a call message. Upstream's SendMessage takes none, so this
// encrypts it itself, with the session an earlier message has made.
func (p *signalPeer) call(t testing.TB, msg *signalpb.CallMessage) {
	t.Helper()
	ctx, to := context.Background(), libsignalgo.NewACIServiceID(p.to)
	plain := must(proto.Marshal(&signalpb.Content{Content: &signalpb.Content_CallMessage{CallMessage: msg}}))
	plain = append(plain, 0x80)
	encrypted, err := libsignalgo.Encrypt(ctx, plain, must(to.Address(2)), must(p.Store.ACIServiceID().Address(uint(p.Store.DeviceID))),
		p.Store.ACISessionStore, p.Store.ACIIdentityStore)
	if err != nil {
		t.Errorf("a call message: %v", err)
		return
	}
	typ := signalpb.Envelope_DOUBLE_RATCHET
	if must(encrypted.MessageType()) == libsignalgo.CiphertextMessageTypePreKey {
		typ = signalpb.Envelope_PREKEY_MESSAGE
	}
	resp, err := p.AuthedWS.SendRequest(ctx, http.MethodPut, "/v1/messages/"+to.String(), rawJSON(obj{
		"timestamp": p.now(), "urgent": msg.Offer != nil,
		"messages": []obj{{"type": int(typ), "destinationDeviceId": 2, "content": b64(must(encrypted.Serialize()))}}}), nil)
	if err != nil || resp.GetStatus() != 200 {
		t.Errorf("a call message: %v %d", err, resp.GetStatus())
	}
}

// lockedBuf is a log.
type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
	on func(line []byte)
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.on != nil {
		l.on(p)
	}
	return l.b.Write(p)
}

func (l *lockedBuf) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

// testBridge is the bridge with our account logged in, its homeserver and its contacts.
type testBridge struct {
	*bridgev2.Bridge
	conn   *SignalConnector
	mx     *matrix.Connector
	db     *dbutil.Database
	hs     *fakeHS
	signal *fakeSignal
	tr     *transcript
	log    *lockedBuf
	login  *bridgev2.UserLogin

	phone, peer, stranger *signalPeer
	txn                   int
	stopped               sync.Once
}

func (b *testBridge) stop() { b.stopped.Do(b.Stop) }

// newTestBridge starts the bridge with its default config, and extra appended to the network
// section's, and logs our account in. before runs once the bridge and the accounts are there,
// and before the login is.
func newTestBridge(t testing.TB, extra string, before ...func(*testBridge)) *testBridge {
	t.Helper()
	b := &testBridge{tr: &transcript{}, log: &lockedBuf{}, conn: &SignalConnector{}}
	b.hs, b.signal = newFakeHS(t, b.tr), newFakeSignal(t, b.tr)
	b.log.on = func(line []byte) { // what signalmeow encrypts
		if !bytes.Contains(line, []byte(`"raw_content"`)) {
			return
		}
		var l struct {
			Recipient string          `json:"recipient"`
			Content   json.RawMessage `json:"raw_content"`
		}
		if json.Unmarshal(line, &l) == nil && l.Content != nil {
			b.tr.add("signal send %s %s", l.Recipient, l.Content)
		}
	}
	log := zerolog.New(b.log).Level(zerolog.TraceLevel).With().Timestamp().Logger()
	t.Cleanup(func() {
		if path := os.Getenv("BRIDGE_LOG"); path != "" {
			_ = os.WriteFile(path, []byte(b.log.String()), 0o600)
		}
	})

	var text strings.Builder
	tpl := template.Must(template.New("").Delims("$<<", ">>").Parse(mxmain.MatrixExampleConfigBase))
	if err := tpl.Execute(&text, b.conn.GetName()); err != nil {
		t.Fatal(err)
	}
	var cfg bridgeconfig.Config
	if err := yaml.Unmarshal([]byte(text.String()), &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Homeserver.Address, cfg.Homeserver.Domain, cfg.Homeserver.RetryLimit = b.hs.srv.URL, "example.com", 0
	cfg.AppService.NoServer, cfg.AppService.ASToken, cfg.AppService.HSToken = true, "as_token", "hs_token"
	cfg.DoublePuppet = bridgeconfig.DoublePuppetConfig{}
	cfg.Bridge.Permissions = bridgeconfig.PermissionConfig{string(testOwner): &bridgeconfig.PermissionLevelAdmin}
	example, network, _ := b.conn.GetConfig()
	if err := yaml.Unmarshal([]byte(example), network); err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal([]byte(extra), network); err != nil {
		t.Fatal(err)
	}

	b.db = newDB(t, "bridge", log)
	b.mx = matrix.NewConnector(&cfg)
	b.Bridge = bridgev2.NewBridge("", b.db, log, &cfg.Bridge, b.mx, b.conn, commands.NewProcessor)
	go b.pump(t)
	if err := b.Start(log.WithContext(context.Background())); err != nil {
		t.Fatal(err)
	}
	web.SignalHTTPClient, web.SignalUploadHTTPClient = b.signal.client(), b.signal.client()
	t.Cleanup(b.stop)

	ours := must(libsignalgo.GenerateIdentityKeyPair())
	b.phone = b.signal.peer(t, aciOurs, 1, ours)
	b.peer = b.signal.peer(t, aciPeer, 1, must(libsignalgo.GenerateIdentityKeyPair()))
	b.stranger = b.signal.peer(t, aciStranger, 1, must(libsignalgo.GenerateIdentityKeyPair()))
	b.signal.account(t, b.conn.Store, aciOurs, 2, ours)

	for _, f := range before {
		f(b)
	}
	user := must(b.GetUserByMXID(t.Context(), testOwner))
	b.login = must(user.NewLogin(t.Context(), &database.UserLogin{ID: signalid.MakeUserLoginID(aciOurs), RemoteName: "ours"}, nil))
	b.tr.do(t, "login", func() {
		b.login.Client.Connect(b.login.Log.WithContext(context.Background()))
		b.waitConnected(t)
	})
	return b
}

func (b *testBridge) client() *SignalClient { return b.login.Client.(*SignalClient) }

func (b *testBridge) waitConnected(t testing.TB) {
	t.Helper()
	b.eventually(t, "the connection to Signal", func() bool {
		return b.client().Client.LastConnectionStatus().Event == signalmeow.SignalConnectionEventConnected
	})
}

func (b *testBridge) eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// pump pushes the homeserver's events to the bridge in order, as Synapse's transactions.
func (b *testBridge) pump(t testing.TB) {
	for {
		select {
		case evt := <-b.hs.queue:
			b.transaction(t, map[string]any{"events": []any{evt}})
		case <-t.Context().Done():
			return
		}
	}
}

func (b *testBridge) transaction(t testing.TB, txn map[string]any) {
	body, err := json.Marshal(txn)
	if err != nil {
		t.Error(err)
		return
	}
	b.hs.mu.Lock()
	b.txn++
	n := b.txn
	b.hs.mu.Unlock()
	r := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/_matrix/app/v1/transactions/%d", n), bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer hs_token")
	w := httptest.NewRecorder()
	b.mx.AS.Router.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Errorf("the bridge refused a transaction: %d %s", w.Code, w.Body)
	}
}

func rawJSON(v any) json.RawMessage { return must(json.Marshal(v)) }

type obj = map[string]any

// owner sends an event as the bridge's user.
func (b *testBridge) owner(room id.RoomID, typ string, content any) id.EventID {
	return b.hs.put(room, testOwner, typ, nil, rawJSON(content))
}

// portalRoom is the DM portal with aci, or "".
func (b *testBridge) portalRoom(t testing.TB, aci uuid.UUID) id.RoomID {
	t.Helper()
	p, err := b.GetExistingPortalByKey(context.Background(), b.client().makeDMPortalKey(libsignalgo.NewACIServiceID(aci)))
	if err != nil {
		t.Fatal(err)
	} else if p == nil {
		return ""
	}
	return p.MXID
}
