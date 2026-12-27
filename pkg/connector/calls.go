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

// The glue between mautrix-signal and rtc-bridge's call layer (pkg/portal; Signal's half
// is signalcalls), which bridges 1:1 Signal voice and video calls into the DM portals.
// Everything here is reached from the one-line hooks tagged "rtc-bridge" in the upstream
// files. With network.calls.enabled false the hub and every login's session are nil and the
// hooks do nothing. With it true, calls are on for every user until they send `calls off`; then
// their messages and incoming calls are upstream's again. Either way a room gets nothing of ours
// until there is a call.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"

	"github.com/google/uuid"
	up "go.mau.fi/util/configupgrade"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-signal/pkg/connector/signalcalls"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/portal"
)

// The hooked upstream files name these, so they need no import line.
type (
	callHub     = portal.Hub
	callConfig  = portal.Config
	callSession = signalcalls.Session
)

// callsExampleConfig is the calls block of the network section. portal.Config's
// hold_pause_media and group_calls do nothing for Signal, so it leaves them out.
const callsExampleConfig = `
# Bridge 1:1 Signal voice and video calls to Element Call (MatrixRTC) in DM portals. Needs unencrypted portals,
# Synapse with MSC4140 (max_event_delay_duration) and MSC4143 rtc/transports, and a LiveKit + lk-jwt focus.
# Media always goes through Signal's relays, so contacts do not see this server's address.
# false = upstream behaviour.
calls:
    # true turns calls on for every user. Each one can change it with the commands "calls off", "calls voice" and "calls video".
    enabled: false
` + portal.ExampleRingRecipient

func init() {
	// The upgrader keeps only the keys present in the base config, which is this.
	ExampleConfig += callsExampleConfig
}

func upgradeCallsConfig(h up.Helper) {
	portal.UpgradeConfig(h)
}

// initCalls makes the call hub at the end of Init, after Matrix.Init and before Start:
// the Matrix event handlers must be registered before the appservice starts (the
// EventProcessor's handler map has no lock), and so must the calls commands (the command
// processor's map has none either). Bridge.Background is not known yet here (RunOnce sets
// it after Init), so attachCalls and onCallEvent check it.
func (s *SignalConnector) initCalls() {
	if !s.Config.Calls.Enabled {
		s.Bridge.Log.Info().Msg("calls disabled (config)")
		return
	}
	mc, ok := s.Bridge.Matrix.(*matrix.Connector)
	switch {
	case !ok:
		s.Bridge.Log.Error().Type("matrix_connector", s.Bridge.Matrix).
			Msg("calls disabled: the Matrix connector is not the appservice one")
		return
	case mc.Config.AppService.AsyncTransactions:
		// Handlers would run in parallel goroutines and lose the event order the
		// outgoing-call trigger depends on.
		s.Bridge.Log.Error().Msg("calls disabled: appservice.async_transactions is true")
		return
	}
	s.calls = portal.New(signalcalls.Network, s.Config.Calls, portal.Deps{
		NewClient:     mc.AS.NewMautrixClient,
		Bot:           mc.Bot.UserID,
		Resolver:      callResolver{s: s, mc: mc},
		KV:            kvAdapter{s.Bridge.DB.KV},
		HTTP:          &http.Client{},
		CommandPrefix: s.Bridge.Config.CommandPrefix,
	}, s.Bridge.Log.With().Str("component", "calls").Logger())
	for _, t := range s.calls.EventTypes() {
		mc.EventProcessor.On(t, s.onCallEvent)
	}
	// Only with calls enabled: off is upstream, which has no such commands.
	s.Bridge.Commands.(*commands.Processor).AddHandlers(cmdCalls, cmdCall)
	s.Bridge.Log.Info().Msg("calls enabled")
}

// HelpSectionCalls is the calls commands' help section, after upstream's "Group invites".
var HelpSectionCalls = commands.HelpSection{Name: "Calls", Order: 26}

// cmdCalls shows or changes the sender's call setting (off, voice or video, per Matrix
// account, from the next call on); the hub has the texts and the store.
var cmdCalls = &commands.FullHandler{
	Func: func(ce *commands.Event) {
		ce.Reply(ce.Bridge.Network.(*SignalConnector).calls.Command(ce.Ctx, ce.User.MXID, ce.Args))
	},
	Name: portal.CommandName,
	Help: commands.HelpMeta{
		Section:     HelpSectionCalls,
		Description: signalcalls.Network.CommandHelp(),
		Args:        portal.CommandArgs,
	},
	RequiresLogin: true,
}

// cmdCall calls the portal's contact as a voice call: the contact's ghost rings the room,
// and the owner's answer dials. No Requires flag: the hub's one lookup decides who may and
// where, with its own texts, also outside portals. The hub replies nothing when the ring
// went out.
var cmdCall = &commands.FullHandler{
	Func: func(ce *commands.Event) {
		if reply := ce.Bridge.Network.(*SignalConnector).calls.CallCommand(ce.Ctx, ce.RoomID, ce.User.MXID,
			ce.Args); reply != "" {
			ce.Reply(reply)
		}
	},
	Name: portal.CallCommandName,
	Help: commands.HelpMeta{
		Section:     HelpSectionCalls,
		Description: signalcalls.Network.CallCommandHelp(),
	},
}

// onCallEvent is the hub's Matrix event handler; inert in push-only runs (RunOnce).
func (s *SignalConnector) onCallEvent(ctx context.Context, evt *event.Event) {
	if !s.Bridge.Background {
		s.calls.OnEvent(ctx, evt)
	}
}

// attachCalls attaches the call layer to a login's new Signal client, from LoadUserLogin,
// so before it connects. Not without a device (a login that is logged out), nor in
// push-only runs.
func (s *SignalConnector) attachCalls(sc *SignalClient) {
	if s.calls == nil || s.Bridge.Background || sc.Client == nil {
		return
	}
	login := portal.LoginKey(sc.UserLogin.ID)
	var err error
	sc.calls, err = signalcalls.Attach(s.calls, sc.Client, signalcalls.Options{
		Login: login, Owner: sc.UserLogin.UserMXID, Label: s.callLabel,
	})
	if err != nil {
		// Not UserLogin.Log: its login_id is the account's ID.
		s.Bridge.Log.Err(logid.MaskError(err)).Str("component", "calls").Str("login", logid.Hash(string(login))).
			Msg("Failed to attach the call layer; this login bridges messages only")
	}
}

// callLabel is the contact's name in the call notices: its ghost's.
func (s *SignalConnector) callLabel(ctx context.Context, aci uuid.UUID) string {
	ghost, err := s.Bridge.GetExistingGhostByID(ctx, signalid.MakeUserID(aci))
	if err != nil || ghost == nil || ghost.Name == "" {
		return "your contact"
	}
	return ghost.Name
}

// callResolver finds the DM portals for the hub, from bridgev2's caches (and its DB on a
// cache miss).
type callResolver struct {
	s  *SignalConnector
	mc *matrix.Connector
}

var _ portal.Resolver = callResolver{}

// Inbound finds the portal of the login's chat with an offer's caller. A chat the user has
// not accepted counts as none. (Outbound finds it: there the user acts first.)
func (r callResolver) Inbound(ctx context.Context, login portal.LoginKey, peer string) (*portal.Room, error) {
	aci, err := uuid.Parse(peer)
	if err != nil {
		return nil, logid.MaskError(err)
	}
	ul := r.s.Bridge.GetCachedUserLoginByID(networkid.UserLoginID(login))
	if ul == nil {
		return nil, errors.New("the login is not loaded")
	}
	sc := ul.Client.(*SignalClient)
	p, err := r.s.Bridge.GetExistingPortalByKey(ctx, sc.makeDMPortalKey(libsignalgo.NewACIServiceID(aci)))
	if err != nil {
		return nil, logid.MaskError(err)
	}
	room, err := r.room(p, ul)
	if err != nil {
		return nil, err
	} else if room == nil {
		return nil, portal.ErrNoPortal
	}
	contact, err := sc.Client.Store.RecipientStore.LoadAndUpdateRecipient(ctx, aci, uuid.Nil, nil)
	if err != nil {
		return nil, logid.MaskError(err)
	}
	if ok, err := r.accepted(ctx, sc, p, contact); err != nil {
		return nil, logid.MaskError(err)
	} else if !ok {
		return nil, fmt.Errorf("a chat not accepted yet: %w", portal.ErrNoPortal)
	}
	return room, nil
}

// accepted reports whether the user is known to have accepted the DM p with contact: Signal's
// storage says so, or p holds a message of theirs. Unknown is no: the call would be answered
// while it rings, which shows a stranger that the account is online, and upstream's notice of
// a stranger's first call makes the portal for a second one.
func (r callResolver) accepted(ctx context.Context, sc *SignalClient, p *bridgev2.Portal, contact *types.Recipient) (ok bool, err error) {
	if contact.ProbablyMessageRequest() {
		return false, nil
	} else if ptr.Val(contact.Whitelisted) {
		return true, nil
	}
	err = r.s.Bridge.DB.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM message WHERE bridge_id=$1 AND room_id=$2 AND room_receiver=$3 AND sender_id=$4)`,
		r.s.Bridge.ID, p.ID, p.Receiver, signalid.MakeUserID(sc.Client.Store.ACI)).Scan(&ok)
	return
}

// Outbound finds the DM portal with the Matrix room ID roomID and its login, or nil: any
// other room, a group portal (group calls are not bridged), or a portal whose login is not
// loaded.
func (r callResolver) Outbound(ctx context.Context, roomID id.RoomID, _ id.UserID) (*portal.Room, portal.LoginKey, error) {
	p, err := r.s.Bridge.GetPortalByMXID(ctx, roomID)
	if err != nil || p == nil || p.Receiver == "" {
		return nil, "", logid.MaskError(err)
	}
	ul := r.s.Bridge.GetCachedUserLoginByID(p.Receiver)
	if ul == nil {
		return nil, "", nil
	}
	room, err := r.room(p, ul)
	if err != nil || room == nil {
		return nil, "", err
	}
	return room, portal.LoginKey(ul.ID), nil
}

// Member implements portal.Resolver, for a group call's people: Signal's are not bridged.
func (callResolver) Member(context.Context, portal.LoginKey, id.RoomID, string) (id.UserID, error) {
	return "", bridge.ErrNoGhost
}

// room is p as a callable DM portal of ul, or nil: no portal, no Matrix room, not a DM, the
// Note to Self, or a contact known only by phone number (a PNI), who has no ghost.
func (r callResolver) room(p *bridgev2.Portal, ul *bridgev2.UserLogin) (*portal.Room, error) {
	if p == nil || p.MXID == "" || p.RoomType != database.RoomTypeDM {
		return nil, nil
	}
	peer, _, err := signalid.ParsePortalID(p.ID)
	if err != nil {
		return nil, logid.MaskError(err)
	}
	if peer.Type != libsignalgo.ServiceIDTypeACI || signalid.MakeUserLoginID(peer.UUID) == ul.ID {
		return nil, nil
	}
	return &portal.Room{ID: p.MXID, Ghost: r.mc.FormatGhostMXID(signalid.MakeUserID(peer.UUID)), Owner: ul.UserMXID, Peer: peer.UUID.String()}, nil
}

// kvAdapter is bridgev2's kv_store as the hub's KV.
type kvAdapter struct{ kv *database.KVQuery }

var _ portal.KV = kvAdapter{}

func (k kvAdapter) Get(ctx context.Context, key string) (string, error) {
	value, err := k.kv.GetWithError(ctx, database.Key(key))
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return value, err
}

func (k kvAdapter) Set(ctx context.Context, key, value string) error {
	return k.kv.SetWithError(ctx, database.Key(key), value)
}

func (k kvAdapter) Delete(ctx context.Context, key string) error {
	return k.kv.DeleteWithError(ctx, database.Key(key))
}
