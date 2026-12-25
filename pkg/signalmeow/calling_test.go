// mautrix-signal - A Matrix-signal puppeting bridge.
// Copyright (C) 2026 The wa-rtc-bridge authors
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

package signalmeow

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mau.fi/util/dbutil"
	_ "go.mau.fi/util/dbutil/litestream" // the sqlite3-fk-wal driver
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/store"
)

func TestParseReceivedTimestamp(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headers []string
		want    uint64
	}{
		{"absent", nil, 0},
		{"other headers only", []string{"content-type:application/x-protobuf"}, 0},
		{"lower case", []string{"content-type:application/x-protobuf", "x-signal-timestamp:1762300000123"}, 1762300000123},
		{"mixed case and spaces", []string{"X-Signal-Timestamp: 1762300000123 "}, 1762300000123},
		{"not a number", []string{"x-signal-timestamp:soon"}, 0},
		{"negative", []string{"x-signal-timestamp:-5"}, 0},
		{"no colon", []string{"x-signal-timestamp"}, 0},
		{"prefix of another name", []string{"x-signal-timestamp-ms:5"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, parseReceivedTimestamp(tc.headers))
		})
	}
}

func TestIsUrgentCallMessage(t *testing.T) {
	callID := uint64(1)
	immediate := signalpb.CallMessage_Opaque_HANDLE_IMMEDIATELY
	droppable := signalpb.CallMessage_Opaque_DROPPABLE
	for _, tc := range []struct {
		name string
		msg  *signalpb.CallMessage
		want bool
	}{
		{"offer", &signalpb.CallMessage{Offer: &signalpb.CallMessage_Offer{Id: &callID}}, true},
		{"answer", &signalpb.CallMessage{Answer: &signalpb.CallMessage_Answer{Id: &callID}}, false},
		{"ice", &signalpb.CallMessage{IceUpdate: []*signalpb.CallMessage_IceUpdate{{Id: &callID}}}, false},
		{"busy", &signalpb.CallMessage{Busy: &signalpb.CallMessage_Busy{Id: &callID}}, false},
		{"hangup", &signalpb.CallMessage{Hangup: &signalpb.CallMessage_Hangup{Id: &callID}}, false},
		{"opaque immediate", &signalpb.CallMessage{Opaque: &signalpb.CallMessage_Opaque{Urgency: &immediate}}, true},
		{"opaque droppable", &signalpb.CallMessage{Opaque: &signalpb.CallMessage_Opaque{Urgency: &droppable}}, false},
		{"opaque without urgency", &signalpb.CallMessage{Opaque: &signalpb.CallMessage_Opaque{}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := &signalpb.Content{Content: &signalpb.Content_CallMessage{CallMessage: tc.msg}}
			assert.Equal(t, tc.want, isUrgent(content))
		})
	}
}

func TestCallingRelayJSON(t *testing.T) {
	// The shape of Signal-Server's GetCallingRelaysResponse (TurnToken records),
	// as Signal Desktop reads it; made-up values.
	const body = `{"relays":[{"username":"u1","password":"p1","ttl":86400,
		"urls":["turn:turn.example.org","turn:turn.example.org:80?transport=tcp","turns:turn.example.org:443?transport=tcp"],
		"urlsWithIps":["turn:192.0.2.1","turns:192.0.2.1:443?transport=tcp"],
		"hostname":"turn.example.org"},
		{"username":"u2","password":"p2","ttl":3600,"urls":["turn:turn2.example.org"],"urlsWithIps":[]}]}`
	var resp callingRelaysResponse // GetCallingRelays's own body type
	require.NoError(t, json.Unmarshal([]byte(body), &resp))
	require.Len(t, resp.Relays, 2)
	assert.Equal(t, CallingRelay{
		Username:    "u1",
		Password:    "p1",
		TTL:         86400,
		URLs:        []string{"turn:turn.example.org", "turn:turn.example.org:80?transport=tcp", "turns:turn.example.org:443?transport=tcp"},
		URLsWithIPs: []string{"turn:192.0.2.1", "turns:192.0.2.1:443?transport=tcp"},
		Hostname:    "turn.example.org",
	}, resp.Relays[0])
	assert.Equal(t, "", resp.Relays[1].Hostname)
	assert.Equal(t, int64(3600), resp.Relays[1].TTL)
}

func TestNoticeCallID(t *testing.T) {
	offer := &signalpb.CallMessage_Offer{Id: proto.Uint64(1)}
	hangup := &signalpb.CallMessage_Hangup{Id: proto.Uint64(2)}
	assert.Equal(t, uint64(1), noticeCallID(&signalpb.CallMessage{Offer: offer}))
	assert.Equal(t, uint64(2), noticeCallID(&signalpb.CallMessage{Hangup: hangup}))
	assert.Equal(t, uint64(1), noticeCallID(&signalpb.CallMessage{Offer: offer, Hangup: hangup}))
}

// TestCallMessagesAreNotCached: a retry request finds a text that was sent, but never a
// call message. Nothing is sent here: the client is not connected.
func TestCallMessagesAreNotCached(t *testing.T) {
	ctx := context.Background()
	db, err := dbutil.NewWithDialect(":memory:", "sqlite3-fk-wal")
	require.NoError(t, err)
	db.RawDB.SetMaxOpenConns(1)
	defer db.Close()
	container := store.NewStore(db, dbutil.NoopLogger)
	require.NoError(t, container.Upgrade(ctx))
	identity, err := libsignalgo.GenerateIdentityKeyPair()
	require.NoError(t, err)
	data := &store.DeviceData{ACIIdentityKeyPair: identity, PNIIdentityKeyPair: identity, ACI: uuid.New(), PNI: uuid.New(), DeviceID: 2}
	require.NoError(t, container.PutDevice(ctx, data))
	device, err := container.DeviceByACI(ctx, data.ACI)
	require.NoError(t, err)
	cli := NewClient(device, zerolog.Nop(), nil)
	peer := libsignalgo.NewACIServiceID(uuid.New())
	cached := func(content *signalpb.Content) bool {
		before := cli.sendCache.Size()
		require.False(t, cli.SendMessage(ctx, peer, content).WasSuccessful)
		return cli.sendCache.Size() > before
	}
	assert.True(t, cached(WrapDataMessage(&signalpb.DataMessage{Timestamp: proto.Uint64(currentMessageTimestamp()), Body: proto.String("hi")})))
	assert.False(t, cached(&signalpb.Content{Content: &signalpb.Content_CallMessage{CallMessage: &signalpb.CallMessage{
		Offer: &signalpb.CallMessage_Offer{Id: proto.Uint64(1)}}}}))
}
