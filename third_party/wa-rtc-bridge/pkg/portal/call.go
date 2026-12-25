package portal

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/guard"
	"wa-rtc-bridge/pkg/logid"
	"wa-rtc-bridge/pkg/matrix/rtc"
)

// Offer is an incoming call as the network's code hands it to Hub.Offer.
type Offer struct {
	CallID string
	Peer   string // the caller, as Resolver.Inbound and Session take it
	Video  bool   // a video call (m6-plan D12: rings as one unless the owner's setting limits it, D21)
	At     time.Time
	// NewLeg wires the call; it runs once, before anything answers, and only for a call
	// that is bridged. If it panics the call is not bridged, and the panic goes on to Offer's
	// caller, who ends the call.
	NewLeg func(log zerolog.Logger) bridge.InboundLeg
}

// Offer decides an incoming call of l synchronously, so before the bridge's own handler
// posts its notice for the same event: a bridged call is recorded for Bridged before this
// returns. Not bridged: no DM portal, the owner's call setting off (or unreadable), a
// refusing gate (busy, the startup sweep), a detached login, or ctx done. It reads the bridge
// DB: ctx bounds the whole decision, and once it is done the call is not bridged any more,
// so a caller that waits a little longer than ctx has the final answer. Not for a nil Hub:
// it has no Login.
func (h *Hub) Offer(ctx context.Context, l *Login, o Offer) {
	log := h.log.With().Str("direction", "inbound").Str("call_id", o.CallID).
		Str("peer_jid", l.sess.LogPeer(l.ctx, o.Peer)).Logger()
	if l.ctx.Err() != nil { // saves the lookup; the check under h.mu below decides
		log.Info().Msg("offer on a detached login: not bridged")
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(l.ctx, cancel)()
	rctx, rcancel := context.WithTimeout(ctx, requestTimeout)
	room, err := h.d.Resolver.Inbound(rctx, l.login, o.Peer)
	rcancel()
	switch {
	case err != nil && !errors.Is(err, ErrNoPortal):
		log.Warn().Err(err).Msg("looking up the portal failed: not bridged")
		return
	case room == nil:
		log.Info().Msg("no DM portal for the caller: not bridged")
		return
	}
	log = log.With().Stringer("room_id", room.ID).Logger()
	// Not the lookup's rctx: that one is cancelled (setting bounds its own read).
	s, err := h.setting(ctx, room.Owner)
	if err != nil {
		log.Warn().Err(err).Msg("reading the call setting failed: not bridged")
		return
	}
	h.mu.Lock()
	why := ""
	if h.logins[l.key] != l {
		// Detached during the lookup: Detach removes the generation under h.mu before it
		// waits for l.wg, so a call admitted here would escape that wait.
		why = "the login was detached"
	} else if ctx.Err() != nil {
		why = "the decision took too long"
	} else if s == settingOff {
		// Before markBridged: Bridged stays false, so the bridge posts its own notice.
		why = "calls are off for this account"
	} else if l.sweeping {
		why = "cleaning up after a restart"
	} else if ok, w := l.gate.Admit(); !ok {
		why = w
	} else if rs := h.rooms[room.ID]; rs != nil && rs.call != nil {
		l.gate.Release()
		why = "the portal has a call"
	}
	if why != "" {
		h.mu.Unlock()
		log.Info().Str("why", why).Msg("not bridged; it keeps ringing on the phones")
		return
	}
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	h.room(room.ID).call = c
	h.markBridged(l.login, c, o.CallID)
	l.wg.Add(1)
	h.mu.Unlock()
	log.Info().Time("offered_at", o.At).Bool("video", o.Video).Stringer("setting", s).
		Msg("incoming call: bridging it into the portal")
	var leg bridge.InboundLeg
	defer func() {
		if leg != nil {
			return
		}
		h.mu.Lock()
		delete(h.bridged, *c.bridged)
		c.bridged = nil
		h.mu.Unlock()
		h.callOver(l, *room, c, nil, time.Time{})
		l.wg.Done()
	}()
	leg = o.NewLeg(log)
	go h.runInbound(l, *room, o.Peer, c, leg, s.limit(bridge.IncomingVideo(o.Video)), log)
}

// runInbound runs an admitted incoming call as the ghost. A panic outside the core, which
// guards its own run, frees the login and the room; the far side is left to ring on.
func (h *Hub) runInbound(l *login, room Room, peer string, c *activeCall, leg bridge.InboundLeg, video bridge.VideoMode,
	log zerolog.Logger) {
	defer guard.Recover(log, nil)
	defer l.wg.Done()
	pr := &portalRoom{h: h, l: l, room: room, log: log}
	var out bridge.Outcome
	defer func() { h.callOver(l, room, c, nil, h.belongsUntil(out)) }()
	defer pr.unmarkCall()
	out = bridge.RunInbound(l.ctx, leg, pr, c.events, h.callOptions(l.sess.Label(l.ctx, peer), video, log))
}

// callOptions are the core's options of a call in either direction.
func (h *Hub) callOptions(peer string, video bridge.VideoMode, log zerolog.Logger) bridge.CallOptions {
	return bridge.CallOptions{Network: h.net.Network, Peer: peer, NoStartNotice: true, RingTimeout: h.t.ring, Hold: h.t.hold,
		NoHoldPause: !h.cfg.HoldPauseMedia, Video: video, Log: log}
}

// belongsUntil is until when a new membership of yours may still belong to the call that
// ended with out, and must not start another. Your connection was lost when it ended:
// your client may rejoin by itself, for LateRejoinWindow (D75). Its ring (an incoming
// call's, or `!wa call`'s, m7-plan D42) went out and nobody joined: your client may still
// send its answer, for LateAnswerWindow after the call ended or the ring expired,
// whichever came first. Zero otherwise, also for a call that never rang.
func (h *Hub) belongsUntil(out bridge.Outcome) time.Time {
	now := time.Now()
	if !out.Lost.IsZero() {
		return now.Add(h.t.lateRejoin)
	}
	if out.Rang.IsZero() || !out.FirstJoin.IsZero() {
		return time.Time{}
	}
	if expired := out.Rang.Add(h.t.ring); expired.Before(now) {
		now = expired
	}
	return now.Add(h.t.lateAnswer)
}

// outboundRefusal is why an outgoing call in room on l (nil: the login is not attached),
// with the owner's call setting s (settingErr: unreadable), is refused: callRefusal's
// reasons, or its gate is closed. None (a zero kind) means the gate admitted the call.
// h.mu must be held. The trigger and `!wa call` share it (D42); each checks first that
// the room has no call.
func (h *Hub) outboundRefusal(room id.RoomID, l *login, s callSetting, settingErr error) notice {
	if n := h.callRefusal(room, l, s, settingErr); n.kind != "" {
		return n
	}
	if ok, _ := l.gate.Admit(); !ok {
		return h.net.noticeBusy()
	}
	return notice{}
}

// callRefusal is outboundRefusal without the gate: a late answer or rejoin to the last call
// (condition 4), the setting could not be read or is off, the login is not connected or
// sweeps. h.mu must be held. `!wa call` in a group portal checks it before it asks
// the network for the roster (m8-plan D51), and outboundRefusal again at the admission.
func (h *Hub) callRefusal(room id.RoomID, l *login, s callSetting, settingErr error) notice {
	switch {
	case time.Now().Before(h.late[room]):
		return h.net.noticeCallEnded()
	case settingErr != nil:
		return h.net.noticeSettingUnreadable()
	case s == settingOff:
		return h.net.noticeCallsOff(h.d.CommandPrefix)
	case l == nil || !l.sess.Connected():
		return h.net.noticeNotConnected()
	case l.sweeping:
		return h.net.noticeSweeping()
	}
	return notice{}
}

// trigger starts an outgoing call for a trigger membership (conditions 1-4 hold, see
// onCallMember) with the owner's call setting s, or refuses it with the bot's notice
// (outboundRefusal; settingErr: the setting could not be read). Either way it opens the
// room's pending decline, before the next event: Element Call sends its ring
// notification right after the membership.
func (h *Hub) trigger(ctx context.Context, evt *event.Event, room Room, login LoginKey, s callSetting,
	settingErr error) {
	log := h.log.With().Str("direction", "outbound").Str("start", "membership").Stringer("room_id", room.ID).
		Stringer("trigger", evt.ID).Logger()
	h.mu.Lock()
	rs := h.room(room.ID)
	if rs.call != nil {
		h.mu.Unlock()
		return
	}
	l := h.current[login]
	refusal := h.outboundRefusal(room.ID, l, s, settingErr)
	if rs.pending != nil {
		h.endPending(rs.pending)
		rs = h.room(room.ID)
	}
	p := &pending{room: room.ID, trigger: evt.ID, owner: room.Owner}
	rs.pending = p
	if refusal.kind != "" {
		h.mu.Unlock()
		if l != nil {
			log = log.With().Str("peer_jid", l.sess.LogPeer(ctx, room.Peer)).Logger()
		}
		log.Info().Str("why", refusal.kind).Msg("outbound trigger refused: declining for the bot and the ghost")
		ident, _ := h.identity(room)
		h.requestDecline(ctx, p, false, h.d.Bot, ident)
		go h.botNotice(context.WithoutCancel(ctx), room.ID, refusal, log)
		return
	}
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	rs.call = c
	l.wg.Add(1)
	h.mu.Unlock()
	log = log.With().Str("peer_jid", l.sess.LogPeer(ctx, room.Peer)).Logger()
	video := s.limit(bridge.OutgoingVideo(rtc.MemberIntent(evt))) // D32: Element's button decides
	log.Info().Stringer("setting", s).Stringer("video_mode", video).Msg("outbound trigger: calling the contact on " + h.net.Name)
	go h.runOutbound(l, room, c, p, nil, video, log)
}

// runOutbound runs an admitted outgoing call as the room's identity (the ghost; the bot in
// a group portal). p is the pending decline of the trigger that started it: Element rang,
// so the ghost does not (NoRing), and with the ring-recipient workaround the bot pulses at
// the accept and declines at an unanswered end. Without one (`!wa call`, D42) nobody rang:
// the identity rings the room, the first human to join (in a group portal: the owner,
// m8-plan D46) is the answer, and an unanswered ring opens the late-answer window. In a
// group portal the answer dials targets, the members `!wa call` read (D51).
func (h *Hub) runOutbound(l *login, room Room, c *activeCall, p *pending, targets []string, video bridge.VideoMode,
	log zerolog.Logger) {
	defer guard.Recover(log, nil)
	defer l.wg.Done()
	var out bridge.Outcome
	defer func() { h.callOver(l, room, c, p, h.belongsUntil(out)) }()
	ctx := l.ctx
	var pulses sync.WaitGroup
	pctx, stopPulse := context.WithCancel(ctx)
	defer pulses.Wait() // before the gate opens: the next call's pulse has the same state key
	defer stopPulse()
	o := h.callOptions(room.label(ctx, l.sess), video, log)
	o.NoRing = p != nil
	pr := &portalRoom{h: h, l: l, room: room, log: log}
	defer pr.unmarkCall() // before pulses.Wait, which may take the pulse's whole length
	if h.cfg.RingRecipientWorkaround && p != nil {
		o.OnAnswered = func() {
			pulses.Go(func() { h.pulse(pctx, l, room, log) })
		}
		// (a): the bot's decline before the ghost leaves, so Element Call shows
		// "declined" whoever it rings; the ghost's too while it never joined (its join
		// would have been the answer, m5-plan §4.5).
		o.BeforeTeardown = func(out bridge.Outcome) {
			switch out.Result {
			case bridge.Declined, bridge.Missed, bridge.Failed:
				users := []id.UserID{h.d.Bot}
				if pr.unmark == nil {
					ident, _ := h.identity(room)
					users = append(users, ident)
				}
				log.Info().Str("result", string(out.Result)).Int("declines", len(users)).
					Msg("declining the ring notification")
				h.requestDecline(context.WithoutCancel(ctx), p, true, users...)
			}
		}
	}
	dial := func(ctx context.Context, video bool) (bridge.OutboundLeg, error) {
		if room.Group {
			return l.sess.(GroupSession).DialGroup(ctx, room.Peer, targets, video, log) // groupTargets checked the session
		}
		return l.sess.Dial(ctx, room.Peer, video, func(callID string) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.markBridged(l.login, c, callID)
		}, log)
	}
	out = bridge.RunOutbound(ctx, dial, pr, c.events, o)
}

// callOver frees the gate and the room after a call; p, an outgoing call's pending
// decline, ends unless a decline still waits for its notification. Until late
// (belongsUntil) a trigger or `!wa call` is refused as belonging to this call.
func (h *Hub) callOver(l *login, room Room, c *activeCall, p *pending, late time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	l.gate.Release()
	if rs := h.rooms[room.ID]; rs != nil && rs.call == c {
		rs.call = nil
	}
	now := time.Now()
	if c.bridged != nil {
		h.bridged[*c.bridged] = now.Add(h.t.recordMaxAge)
	}
	for r, until := range h.late {
		if !now.Before(until) {
			delete(h.late, r)
		}
	}
	if now.Before(late) {
		h.late[room.ID] = late
	}
	if p != nil && len(p.decliners) == 0 {
		h.endPending(p)
	}
	h.tidy(room.ID)
}

// pulse is the ring-recipient workaround's (b): the bot joins the call, state only, and
// leaves pulse after the homeserver accepted the join, or at once when the call ends
// meanwhile. Element Call, when it picked the bot as the person it rings, takes the join
// as the answer and stops its 90 s auto-leave.
func (h *Hub) pulse(ctx context.Context, l *login, room Room, log zerolog.Logger) {
	log = log.With().Str("leg", "pulse").Logger()
	defer guard.Recover(log, nil)
	call, unmark, err := h.joinCall(ctx, l, room.ID, h.d.Bot, h.net.BotDevice, joinOptions{mode: bridge.VideoNone}, log)
	if err != nil {
		log.Warn().Err(err).Msg("ring recipient workaround: the bot could not join the call")
		return
	}
	defer unmark()
	log.Info().Msg("ring recipient workaround: the bot joined the call")
	select {
	case <-time.After(h.cfg.pulse()):
	case <-ctx.Done():
	}
	call.Hangup("ring recipient pulse over")
}

// portalRoom is a portal as the core's MatrixRoom: the room's identity (Hub.identity)
// posts the notices and joins the call.
type portalRoom struct {
	h    *Hub
	l    *login
	room Room
	log  zerolog.Logger
	// unmark drops the identity's sweep marker; set once JoinCall succeeded, run by
	// unmarkCall after the core hung the call up. Only the call's goroutine touches it.
	unmark func()

	mu     sync.Mutex
	ghosts map[id.UserID]bool // the ghosts joinPerson has in the call, or joining it
}

var _ bridge.MatrixRoom = (*portalRoom)(nil)

// Notice posts the core's end notice (the portal's calls have no start notice). In a group
// portal it says to leave the Element call, which Element Call never does by itself there
// and which would make the next `!wa call` refuse (m8-plan D55, D50).
func (r *portalRoom) Notice(ctx context.Context, text string) error {
	if r.room.Group {
		text += ". " + groupLeaveHint
	}
	user, _ := r.h.identity(r.room)
	return bridge.SendNotice(ctx, r.h.d.NewClient(user), r.room.ID, text)
}

// groupLeaveHint ends a group call's end notice: groupCallHow's leave step alone (the
// notice ends every call, also one you just hung up on purpose).
const groupLeaveHint = "If you are still in the Element call, leave it."

// JoinCall makes the portal callable first (a portal created before the fork lacks
// the power levels; a group portal has none before its first call, m8-plan D57), then
// joins as the identity's call device for the room's callers, so a failure of either
// ends the call as failed with the identity's notice.
func (r *portalRoom) JoinCall(ctx context.Context, video bridge.VideoMode) (bridge.MatrixCall, error) {
	if err := r.h.ensurePowerLevels(ctx, r.room, r.log); err != nil {
		return nil, fmt.Errorf("allowing calls in the portal: %w", err)
	}
	user, device := r.h.identity(r.room)
	o := joinOptions{mode: video, callers: r.room.callers()}
	if r.room.Group {
		o.people = r.joinPerson
	}
	call, unmark, err := r.h.joinCall(ctx, r.l, r.room.ID, user, device, o, r.log)
	r.unmark = unmark
	return call, err
}

// joinPerson is a group call's bridge.PersonJoin (m8b-plan D66): person, as the leg names
// them, joins as their ghost in the room, for nobody, voice only. Only one of the call's people
// has a ghost at a time: two joins would share a state key.
func (r *portalRoom) joinPerson(ctx context.Context, person string) (bridge.MatrixCall, func(), error) {
	ghost, err := r.h.d.Resolver.Member(ctx, r.l.login, r.room.ID, person)
	if err != nil {
		return nil, nil, err
	}
	log := r.log.With().Str("leg", "tile").Str("user", logid.Mask(string(ghost))).Logger()
	if !r.claim(ghost) {
		log.Warn().Msg("two people of the call have the same ghost: the second one gets no tile")
		return nil, nil, bridge.ErrNoGhost
	}
	nobody := func(id.UserID) bool { return false }
	call, unmark, err := r.h.joinCall(ctx, r.l, r.room.ID, ghost, r.h.net.GhostDevice,
		joinOptions{mode: bridge.VideoNone, callers: nobody}, log)
	if err != nil {
		r.release(ghost)
		return nil, nil, err
	}
	return call, func() { unmark(); r.release(ghost) }, nil
}

// claim takes ghost for one person's tile until release; false: another one has it.
func (r *portalRoom) claim(ghost id.UserID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ghosts[ghost] {
		return false
	}
	if r.ghosts == nil {
		r.ghosts = map[id.UserID]bool{}
	}
	r.ghosts[ghost] = true
	return true
}

func (r *portalRoom) release(ghost id.UserID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.ghosts, ghost)
}

// unmarkCall drops the marker of the call JoinCall joined, if it did: the core's Run has
// returned, so the call is hung up.
func (r *portalRoom) unmarkCall() {
	if r.unmark != nil {
		r.unmark()
	}
}
