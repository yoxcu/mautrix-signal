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

// Package signalcalls is Signal's half of rtc-bridge's call hub (pkg/portal), as
// pkg/waportal there is WhatsApp's: it runs a pkg/sig endpoint on a login's signalmeow
// client and maps signalmeow's call messages to pkg/sig's and back. It lives in this fork
// because rtc-bridge must not depend on signalmeow. It knows nothing of bridgev2.
package signalcalls

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/portal"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg"
)

// Network is Signal as the hub sees it.
var Network = portal.Network{
	Network:     sigleg.Network,
	GhostDevice: "SIGVOICE",
	BotDevice:   "SIGBOT",
	KVPrefix:    "signal_rtc_calls",
}

// How long an offer holds up the login's other messages: signalmeow handles one at a time,
// and the bridge's own notice for the offer must know whether the hub took the call.
const (
	decideTimeout = 4 * time.Second // Hub.Offer's, for the whole decision
	flushTimeout  = 5 * time.Second // Handle's: longer, so it sees the decision
)

// closeTimeout is how long Close waits for the endpoint after Hub.Detach (at most
// portal.DetachTimeout): together less than the 5 s bridgev2 gives a client's Disconnect.
const closeTimeout = time.Second

// syncTimeout bounds the call list's sync message.
const syncTimeout = 15 * time.Second

// The refusals of Dial, as the notice in the room shows them.
var (
	errBlocked  = errors.New("this contact is blocked")
	errRequest  = errors.New("accept the message request first")
	errNoRelays = errors.New("no relays from Signal yet, try again in a minute")
)

// signalClient is what Session uses of a Client; the tests fake it.
type signalClient interface {
	Send(ctx context.Context, to sig.Peer, m sig.Message) error
	Relays(ctx context.Context) ([]sig.ICEServer, error)
	Identity(ctx context.Context, aci uuid.UUID) (sig.IdentityKey, error)
	Contact(ctx context.Context, aci uuid.UUID) (*types.Recipient, error)
	SyncAnswered(ctx context.Context, call Answered) error
}

var _ signalClient = (*Client)(nil)

// Answered is an answered call, for SyncAnswered.
type Answered struct {
	ID       sig.CallID
	Peer     string // the other side's ACI
	Video    bool
	Outgoing bool
	At       time.Time // when it was offered
}

// Options are Attach's.
type Options struct {
	Login portal.LoginKey
	Owner id.UserID // the login's Matrix user
	// Label names a contact in the room's notices.
	Label func(ctx context.Context, aci uuid.UUID) string
}

// Session is one generation of a login's calls, from its new signalmeow client until
// Close. All media goes through Signal's relays (RelayOnly), so a contact never learns this
// server's address, and without relays no call is bridged. Every method does nothing on a
// nil Session, which is what a login has while calls are disabled.
type Session struct {
	hub    *portal.Hub
	opt    Options
	client signalClient
	cfg    sig.Config // the endpoint's
	log    zerolog.Logger
	ctx    context.Context // ends at Close
	cancel context.CancelFunc

	connected atomic.Bool
	wake      chan struct{} // connected became true; holds one

	mu        sync.Mutex
	ep        *sig.Endpoint      // nil until calls are first switched on
	off       context.CancelFunc // ends the relay refresh; nil while calls are off
	refreshed chan struct{}      // closes when the last refresh has ended
}

var _ portal.Switched = (*Session)(nil)

// Attach attaches the call layer to a login's new signalmeow client, which must not be
// connected yet. Calls are on unless the owner turned them off (SetCallsOn); while they are
// off nothing goes to Signal and nothing is received. Nil on a nil hub.
func Attach(h *portal.Hub, cli *signalmeow.Client, o Options) (*Session, error) {
	if h == nil {
		return nil, nil
	}
	log := h.LoginLog(o.Login)
	client := NewClient(cli, log)
	identity, err := client.OwnIdentity()
	if err != nil {
		return nil, err
	}
	return attach(h, client, sig.DeviceID(cli.Store.DeviceID), identity, o, log), nil
}

func attach(h *portal.Hub, client signalClient, device sig.DeviceID, identity sig.IdentityKey, o Options, log zerolog.Logger) *Session {
	s := &Session{hub: h, opt: o, client: client, log: log, wake: make(chan struct{}, 1),
		cfg: sig.Config{Device: device, Identity: identity, Send: client.Send, RelayOnly: true, Video: true, Log: log}}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	h.Attach(s, o.Login, o.Owner, s)
	return s
}

// SetConnected is told whether the client is connected to Signal.
func (s *Session) SetConnected(connected bool) {
	if s == nil {
		return
	}
	s.connected.Store(connected)
	if connected {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
}

// SetCallsOn implements portal.Switched. The first time calls are on it starts the endpoint.
// While they are on the relays are fetched, as soon as the client is connected, and kept
// fresh. Off, new offers are not looked at (Handle) and a running call goes on.
func (s *Session) SetCallsOn(l *portal.Login, on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case on == (s.off != nil):
		return
	case !on:
		s.off()
		s.off = nil
		return
	case s.ep == nil:
		ep, err := sig.NewEndpoint(s.cfg)
		if err != nil { // cannot happen: cfg is complete
			s.log.Err(err).Msg("cannot start the call endpoint")
			return
		}
		ep.OnIncoming(func(c *sig.Call) { s.offered(l, c) })
		s.ep = ep
	}
	var ctx context.Context
	ctx, s.off = context.WithCancel(s.ctx)
	before, done := s.refreshed, make(chan struct{})
	s.refreshed = done
	go func() {
		defer close(done)
		defer guard.Recover(s.log, nil)
		if before != nil {
			<-before // it clears the relays
		}
		s.refresh(ctx, s.ep)
	}()
}

// refresh keeps ep's relays fresh from the first connection until ctx ends, and then
// clears them: their credentials expire.
func (s *Session) refresh(ctx context.Context, ep *sig.Endpoint) {
	for !s.connected.Load() {
		select {
		case <-s.wake:
		case <-ctx.Done():
			return
		}
	}
	done, err := ep.RefreshServers(ctx, sig.RelayRefresh, s.client.Relays)
	if err != nil && ctx.Err() == nil {
		s.log.Warn().Err(logid.MaskError(err)).Msg("no TURN relays yet: calls are not bridged until there are; trying again")
	}
	<-done
	ep.SetICEServers(nil)
}

// endpoint is the endpoint and whether it takes new calls: they are switched on and there
// are relays.
func (s *Session) endpoint() (ep *sig.Endpoint, open bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ep, s.off != nil && s.ep.HasICEServers()
}

// Handle takes a received call message. For an offer it returns once the hub has decided,
// so that Bridged knows before the bridge's own notice for it, and after at most
// flushTimeout. An offer that comes while calls are off or without relays goes no further:
// nothing answers it, and the notice appears as without calls.
func (s *Session) Handle(evt *events.CallMessage) {
	if s == nil {
		return
	}
	// The message is acknowledged only after this returns: a panic would come back with it
	// at every start of the bridge.
	defer guard.Recover(s.log, nil)
	ep, open := s.endpoint()
	if ep == nil {
		return
	}
	peer := logid.ShortID(evt.Sender.String())
	log := s.log.With().Str("peer", peer).Uint("device", evt.SenderDevice).Logger()
	offer := evt.Message.GetOffer() != nil
	if offer && !open {
		log.Info().Stringer("call", sig.CallID(evt.Message.GetOffer().GetId())).
			Msg("offer not looked at: calls are off or there are no relays")
		return
	}
	var identity sig.IdentityKey
	if offer || evt.Message.GetAnswer() != nil {
		// The key derivation needs the sender's identity key: no key, no call.
		var err error
		if identity, err = s.client.Identity(s.ctx, evt.Sender); err != nil {
			log.Warn().Err(logid.MaskError(err)).Bool("offer", offer).Msg("call message dropped: no identity key for its sender")
			return
		}
	}
	env, msgs, _, _ := FromSignal(evt, identity, time.Now())
	if len(msgs) == 0 {
		return
	}
	ep.Receive(env, msgs...)
	if offer {
		ctx, cancel := context.WithTimeout(s.ctx, flushTimeout)
		defer cancel()
		if err := ep.Flush(ctx); err != nil {
			log.Warn().Err(err).Msg("an offer is still being decided: the bridge may post its own notice for it")
		}
	}
}

// offered is the endpoint's OnIncoming: the hub decides. A call it does not take is left
// alone: nothing is sent, and it ends with the caller's ring.
func (s *Session) offered(l *portal.Login, c *sig.Call) {
	ctx, cancel := context.WithTimeout(s.ctx, decideTimeout)
	defer cancel()
	info := c.Info()
	at := info.Offered.Add(-info.OfferAge)
	s.hub.Offer(ctx, l, portal.Offer{CallID: c.ID().String(), Peer: c.Peer().ACI, Video: c.Video(), At: at,
		NewLeg: func(log zerolog.Logger) bridge.InboundLeg { return s.leg(c, log) }})
}

// leg is the admitted incoming call c as the core's leg.
func (s *Session) leg(c *sig.Call, log zerolog.Logger) *sigleg.Leg {
	go s.syncAnswered(c, false)
	return sigleg.New(s.ctx, c, log)
}

// Bridged reports whether the hub bridges or bridged this login's call id, so that the
// bridge posts no notice of its own for it.
func (s *Session) Bridged(id uint64) bool {
	return s != nil && s.hub.Bridged(s.opt.Login, sig.CallID(id).String())
}

// Connected implements portal.Session. Without relays no call can be placed.
func (s *Session) Connected() bool {
	_, open := s.endpoint()
	return open && s.connected.Load()
}

// Dial implements portal.Session.
func (s *Session) Dial(ctx context.Context, peer string, video bool, offering func(callID string), log zerolog.Logger) (
	bridge.OutboundLeg, error) {
	aci, err := uuid.Parse(peer)
	if err != nil {
		return nil, logid.MaskError(err)
	}
	contact, err := s.client.Contact(ctx, aci)
	switch {
	case err != nil:
		return nil, logid.MaskError(err)
	case contact.Blocked:
		return nil, errBlocked
	case contact.ProbablyMessageRequest():
		return nil, errRequest
	}
	ep, open := s.endpoint()
	if !open { // lost since the hub asked Connected
		return nil, errNoRelays
	}
	c, err := ep.Dial(ctx, sig.Peer{ACI: peer}, video, func(id sig.CallID) { offering(id.String()) })
	if err != nil {
		return nil, logid.MaskError(err)
	}
	go s.syncAnswered(c, true)
	return sigleg.NewOutbound(c, log), nil
}

// syncAnswered waits for c's end or answer and tells our own devices of an answer.
func (s *Session) syncAnswered(c *sig.Call, outgoing bool) {
	defer guard.Recover(s.log, nil)
	select {
	case <-c.Accepted():
	case <-c.Ended():
		select {
		case <-c.Accepted(): // both: it was answered
		default:
			return
		}
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), syncTimeout)
	defer cancel()
	err := s.client.SyncAnswered(ctx, Answered{ID: c.ID(), Peer: c.Peer().ACI, Video: c.Video(), Outgoing: outgoing, At: c.Info().Offered})
	if err != nil {
		s.log.Warn().Err(logid.MaskError(err)).Stringer("call", c.ID()).Msg("telling our own devices of the answer failed")
	}
}

// Label implements portal.Session.
func (s *Session) Label(ctx context.Context, peer string) string {
	aci, err := uuid.Parse(peer)
	if err != nil {
		return logid.Mask(peer)
	}
	return s.opt.Label(ctx, aci)
}

// LogPeer implements portal.Session.
func (s *Session) LogPeer(_ context.Context, peer string) string { return logid.ShortID(peer) }

// Close ends the session's calls and detaches it, before the client disconnects: the hangup
// goes out through it. It takes at most portal.DetachTimeout + closeTimeout; a send that is
// stuck then is left behind. Later calls do nothing.
func (s *Session) Close() {
	if s == nil {
		return
	}
	s.cancel()
	s.hub.Detach(s)
	s.mu.Lock()
	ep := s.ep
	s.mu.Unlock()
	if ep == nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer guard.Recover(s.log, nil)
		ep.Close()
	}()
	select {
	case <-done:
	case <-time.After(closeTimeout):
		s.log.Warn().Msg("closing the call endpoint takes long: going on without it")
	}
}
