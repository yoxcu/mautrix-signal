// Package portal bridges a network's 1:1 voice and video calls into its mautrix bridge's DM
// portals (m5-plan §4.5; Network says which one): the Hub turns a login's offers, its portals'
// MatrixRTC events and the bot command `call` (m7-plan D42) into bridge.RunInbound and
// bridge.RunOutbound calls, with the contact's ghost as the call identity and the bridge
// bot for refusals and the Element Call ring-recipient workaround. In a group portal
// (m8-plan D43-D65) only `call` starts a call: a voice call to the group, with
// the bot as the call identity, for the Matrix users the config names; each
// person in it whose ghost is in the room also joins, as that ghost (m8b-plan). It imports
// no network's code (SD72: pkg/waportal is WhatsApp's half) and not
// bridgev2: the fork's glue reaches bridgev2 through a Resolver and a KV store, converts
// the login ID to a LoginKey and registers the commands.
package portal

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/lk"
	"wa-rtc-bridge/pkg/matrix/rtc"
)

const (
	// TriggerMaxAge is how old a call.member may be and still start an outgoing call:
	// Synapse redelivers queued transactions after downtime, and a late replay must
	// never dial a real contact.
	TriggerMaxAge = 30 * time.Second
	// DetachTimeout bounds Detach, below bridgev2's own 5 s per login at shutdown.
	DetachTimeout = 3 * time.Second
	// PendingDeclineWait is how long a decline waits for the ring notification it
	// declines; Element Call sends that right after its call.member, or never.
	PendingDeclineWait = 10 * time.Second
	// SweepTimeout bounds Attach's sweep of the memberships an earlier run left.
	SweepTimeout = 10 * time.Second
	// RecordMaxAge is how long Bridged remembers a call ID: WhatsApp's
	// callEventMaxAge, the oldest offer it posts a notice for.
	RecordMaxAge = 15 * time.Minute
	// LateAnswerWindow is how long after a ring of ours stopped being answerable (the
	// call ended, or the ring expired) a call.member of yours is taken for a late answer
	// to that ring, not for a new call, and `!wa call` is refused: Element X sends the
	// answer's membership only once Element Call has loaded, and nothing in it tells an
	// answer from a call (m5-plan §4.5 trigger condition 4). The ring is an incoming
	// call's or `!wa call`'s (m7-plan D42).
	LateAnswerWindow = 10 * time.Second
	// LateRejoinWindow is the same after a call that ended while your connection was lost
	// (bridge.Outcome.Lost, D75): your client rejoins by itself when it is back, and nothing
	// in that membership tells it from a new call. It would ring the contact. The call may end
	// as early as the loss is seen (bridge.MatrixCall.Lost), with the membership still active
	// until its delayed leave up to 18 s later: the minute leaves a client that is back a
	// little after that enough time.
	LateRejoinWindow = time.Minute

	// StickyMemberType is Element Call's Matrix 2.0 membership (a sticky event), which
	// no Element X sends yet (m5-plan §4.5).
	StickyMemberType = "org.matrix.msc4143.rtc.member"

	// eventBuffer holds a call's room events while it is busy (joining, dialling).
	eventBuffer = 64
	// requestTimeout bounds each request outside a call: notices, declines, power
	// levels, device creation, the KV store.
	requestTimeout = 10 * time.Second
	// settingRetry is the wait before a Switched login's unreadable setting is read again.
	settingRetry = 30 * time.Second
)

// notice is one of the bot's notices. The logs name it by kind, never by its text (m5-plan
// §10), as the core's notices.
type notice struct{ kind, text string }

// The bot's notices for an outgoing call that is refused before any ghost joins, and for
// a failed sweep (m5-plan §1.3, §1.5).

func (n Network) noticeBusy() notice {
	return notice{"busy", "Another " + n.Name + " call is active"}
}

func (n Network) noticeNotConnected() notice {
	return notice{"not_connected", n.Name + " is not connected"}
}

func (n Network) noticeSweeping() notice {
	return notice{"sweeping", n.Name + " calls are cleaning up after a restart: try again in a few seconds"}
}

func (n Network) noticeCallEnded() notice {
	return notice{"call_ended", "The " + n.Name + " call has already ended. To call back, start a new call in a minute"}
}

// noticeSettingUnreadable: the owner's call setting could not be read (the bridge DB),
// so the call is not dialled; the log has the error.
func (n Network) noticeSettingUnreadable() notice {
	return notice{"setting_unreadable", "Reading your " + n.Name + " call setting failed: try again in a few seconds"}
}

// noticeCallsOff is the bot's notice for a call started in a portal while the owner's
// setting is off (m6-plan D21): it turns them on to turnOnSetting. It names the command with
// prefix: the bot posts it in the portal, where bridgev2 takes only a prefixed message for
// a command, and a bare "calls video" would go to the contact.
func (n Network) noticeCallsOff(prefix string) notice {
	return notice{"calls_off", fmt.Sprintf("%s calls are off for you. To turn them on, send \"%s %s %s\".",
		n.Name, prefix, CommandName, turnOnSetting)}
}

// noticeSweepFailed is the bot's notice for a room whose memberships the sweep could not all
// clear; why is the first failure's.
func (n Network) noticeSweepFailed(why string) notice {
	return notice{"sweep_failed", "Ending a " + n.Name + " call left over from a restart failed: " + why}
}

var (
	// stickyMemberEventType is StickyMemberType's class: sticky events are timeline events.
	stickyMemberEventType = event.Type{Type: StickyMemberType, Class: event.MessageEventType}
	// eventTypes are what OnEvent acts on.
	eventTypes = []event.Type{rtc.CallMemberEventType, event.StateMember, rtc.NotificationEventType,
		rtc.DeclineEventType, event.CallInvite, stickyMemberEventType}
	// callLevels are the power-level entries a portal needs for calls, under the
	// unstable and the stable type name: you and the ghost (PL 0) may send a MatrixRTC
	// membership (Element X enables its call buttons only then). The one source for
	// both PowerLevels (new portals, resyncs) and the inbound fix.
	callLevels = map[event.Type]int{
		rtc.CallMemberEventType:                              0,
		{Type: "m.call.member", Class: event.StateEventType}: 0,
	}
	// groupLevels are a group portal's, written at its first bridged call (m8-plan D57):
	// callLevels, and your decline of the bot's ring at 0, which an announcement group
	// (events_default 50) refuses otherwise. DM portals keep callLevels alone.
	groupLevels = func() map[event.Type]int {
		levels := maps.Clone(callLevels)
		levels[rtc.DeclineEventType] = 0
		return levels
	}()
)

// ErrNoPortal is Resolver.Inbound's error for a caller without a DM portal: the offer is
// not bridged and the bridge posts its own notice, which creates the portal.
var ErrNoPortal = errors.New("no DM portal for this chat")

// ErrSharedPortal and ErrNoLogin are Resolver.Outbound's refusals of a group portal for
// sender: another Matrix user has a login in it, or it has a relay (m8-plan D47); sender
// has no login in it (D60). The hub takes them as refusals, not as lookup failures.
var (
	ErrSharedPortal = errors.New("group portal shared with other Matrix users")
	ErrNoLogin      = errors.New("no login of the sender in this group portal")
)

// Resolver finds the portals and their ghosts; the fork's glue implements it with bridgev2
// and the bridge's helpers. All are bridgev2's reads.
type Resolver interface {
	// Inbound is the DM portal of login's chat with peer (an Offer's caller), or ErrNoPortal.
	Inbound(ctx context.Context, login LoginKey, peer string) (*Room, error)
	// Outbound is the DM or group portal with the Matrix room ID room and its login, or
	// a nil Room if room is neither. A DM portal's login is its own, and sender is only
	// for the glue's logs; a group portal's is sender's (m8-plan D60), else ErrNoLogin,
	// and a group portal shared with another Matrix user's login or with a relay is
	// ErrSharedPortal (D47).
	Outbound(ctx context.Context, room id.RoomID, sender id.UserID) (*Room, LoginKey, error)
	// Member is the ghost joined in room of person, someone in login's group call, as the
	// leg names them (bridge.PeopleSource): WhatsApp's is their LID's ghost, else their
	// number's (m8b-plan D71). bridge.ErrNoGhost if there is none, as for login's own
	// account and a name that is no peer.
	Member(ctx context.Context, login LoginKey, room id.RoomID, person string) (id.UserID, error)
}

// Room is a portal: a DM portal (Peer the contact) or a group portal (Peer the group).
type Room struct {
	ID    id.RoomID
	Ghost id.UserID // the contact's ghost in a DM portal, empty in a group portal (read via Hub.identity)
	Owner id.UserID // the login's Matrix user: the one the call is for, the only valid trigger sender
	// Peer is the contact, as Session.Dial takes it, or the group, as GroupSession.DialGroup
	// takes it. This package never reads it: only the network's code knows its form (SD72).
	Peer  string
	Group bool   // a group portal (m8-plan G1: the one source for it)
	Name  string // a group portal's name (bridgev2's Portal.Name), its calls' label; unused in a DM portal
}

// identity is the call identity (m8-plan D45): the contact's ghost in a DM portal, the
// bridge bot in a group portal, which hears you and carries the voices of the people
// without a tile (portalRoom.joinPerson), and whose own tile hides when there are none. It joins the call and posts the core's notices.
func (h *Hub) identity(r Room) (id.UserID, id.DeviceID) {
	if r.Group {
		return h.d.Bot, h.net.BotDevice
	}
	return r.Ghost, h.net.GhostDevice
}

// videoLimit is the VideoMode of a call in r that the owner's setting allows as m:
// group calls are voice calls (m8-plan D48).
func (r Room) videoLimit(m bridge.VideoMode) bridge.VideoMode {
	if r.Group {
		return bridge.VideoNone
	}
	return m
}

// callers are whom a call in r is for (bridge.Matrix.WithCallers, m8-plan D46): in a group
// portal only the owner, nil (any human) in a DM portal.
func (r Room) callers() func(id.UserID) bool {
	if !r.Group {
		return nil
	}
	owner := r.Owner
	return func(u id.UserID) bool { return u == owner }
}

// levels are the power-level entries a call in r needs (m8-plan D57).
func (r Room) levels() map[event.Type]int {
	if r.Group {
		return groupLevels
	}
	return callLevels
}

// label names the far side of a call in r in its notices: the contact (sess.Label)
// in a DM portal, the portal's name in a group portal, never a person (m8-plan D55).
func (r Room) label(ctx context.Context, sess Session) string {
	switch {
	case !r.Group:
		return sess.Label(ctx, r.Peer)
	case r.Name != "":
		return r.Name
	}
	return "the group"
}

// LoginKey is the bridgev2 login ID; the glue converts it, so this package never
// imports bridgev2.
type LoginKey string

// KV is bridgev2's kv_store for the membership markers (one key per login).
type KV interface {
	Get(ctx context.Context, key string) (string, error) // "" and a nil error when unset
	Set(ctx context.Context, key, value string) error
	Delete(ctx context.Context, key string) error
}

// Deps is what the Hub needs from bridgev2.
type Deps struct {
	// NewClient makes a fresh, uncached client acting as user through the appservice
	// (AppService.NewMautrixClient): the ghost's and the bot's call clients get their
	// device set on it, which must not touch the clients bridgev2 shares.
	NewClient func(user id.UserID) *mautrix.Client
	Bot       id.UserID // the bridge bot
	Resolver  Resolver
	KV        KV           // the membership markers and the users' call settings
	HTTP      *http.Client // plain client for lk-jwt (never the Matrix one); nil = default
	// CommandPrefix is the bridge's command prefix (bridgev2's command_prefix, "!wa"): the
	// bot's texts name the calls command with it.
	CommandPrefix string
}

// Hub bridges the calls of every attached login. A nil Hub (calls disabled) is valid:
// every method does nothing, so the fork's hooks need no nil checks.
type Hub struct {
	net   Network
	cfg   Config
	d     Deps
	log   zerolog.Logger
	start time.Time // triggers older than this are replays
	t     timing
	// join joins room's call as cli (bridge.OpenMatrix, JoinCall); tests replace it.
	join func(ctx context.Context, cli *mautrix.Client, room id.RoomID, o joinOptions, log zerolog.Logger) (
		bridge.MatrixCall, error)

	kvMu sync.Mutex // serialises the markers' read-modify-writes

	mu      sync.Mutex
	logins  map[any]*login                      // by Attach key
	current map[LoginKey]*login                 // each login's attached generation
	rooms   map[id.RoomID]*roomState            // rooms with a call or a pending decline
	members map[id.RoomID]map[string]seenMember // call.member state keys seen, for the trigger's transition
	bridged map[bridgedCall]time.Time           // the bridged calls Bridged knows → until when; zero while the call runs
	late    map[id.RoomID]time.Time             // rooms where your next membership may still belong to the last call → until when
	devices map[id.UserID]bool                  // users whose call device exists (this process created it)
	sticky  map[id.RoomID]bool                  // rooms whose Matrix 2.0 membership was warned about
}

// joinOptions are how one of our identities is in a room's call.
type joinOptions struct {
	mode    bridge.VideoMode
	callers func(id.UserID) bool // whom the call is for (bridge.Matrix.WithCallers); nil: any human
	people  bridge.PersonJoin    // the far side's people's tiles (bridge.Matrix.WithPeople); nil: none
}

// timing are the constants above, as fields so tests can shorten them; ring is the
// core's ring timeout (bridge.MaxRingTimeout), which is also the ring's lifetime, and hold
// the core's hold of a lost connection.
type timing struct {
	triggerMaxAge, pendingWait, sweep, detach, recordMaxAge, lateAnswer, lateRejoin, ring, hold, settingRetry time.Duration
}

// seenMember is the newest call.member seen for a state key.
type seenMember struct {
	active bool
	ts     int64 // origin_server_ts (ms)
	sender id.UserID
	at     time.Time // when the hub got it: D50's check at the admission (m8-plan)
}

// roomState is what a room has going on: a call, and the pending decline of an outgoing
// call's trigger.
type roomState struct {
	call    *activeCall
	pending *pending
}

// activeCall is a running call.
type activeCall struct {
	events  chan *event.Event
	bridged *bridgedCall // its record in Hub.bridged, nil if none; guarded by Hub.mu
}

// bridgedCall names a bridged call. The login is part of it: two logins of one bridge may
// call each other, and each has its own notices.
type bridgedCall struct {
	login  LoginKey
	callID string
}

// sdkLog is done once: the LiveKit SDK has one logger per process.
var sdkLog sync.Once

// New makes the hub of net, or nil when calls are disabled. log should carry component=calls;
// the LiveKit SDK's warnings go there too.
func New(net Network, cfg Config, d Deps, log zerolog.Logger) *Hub {
	if !cfg.Enabled {
		return nil
	}
	sdkLog.Do(func() { lk.SetSDKLogger(log.Level(max(log.GetLevel(), zerolog.WarnLevel))) })
	h := &Hub{net: net, cfg: cfg, d: d, log: log, start: time.Now(),
		t: timing{TriggerMaxAge, PendingDeclineWait, SweepTimeout, DetachTimeout, RecordMaxAge, LateAnswerWindow,
			LateRejoinWindow, bridge.MaxRingTimeout, bridge.DefaultHold, settingRetry},
		logins: map[any]*login{}, current: map[LoginKey]*login{}, rooms: map[id.RoomID]*roomState{},
		members: map[id.RoomID]map[string]seenMember{}, bridged: map[bridgedCall]time.Time{}, late: map[id.RoomID]time.Time{},
		devices: map[id.UserID]bool{}, sticky: map[id.RoomID]bool{}}
	h.join = func(ctx context.Context, cli *mautrix.Client, room id.RoomID, o joinOptions, log zerolog.Logger) (
		bridge.MatrixCall, error) {
		return bridge.OpenMatrix(cli, room, h.d.HTTP, log).WithCallers(o.callers).WithPeople(o.people).JoinCall(ctx, o.mode)
	}
	return h
}

// EventTypes are the Matrix event types to register OnEvent for (EventProcessor.On, in
// Init): call.member, m.room.member, rtc.notification, rtc.decline, m.call.invite and the
// Matrix 2.0 rtc.member.
func (h *Hub) EventTypes() []event.Type {
	if h == nil {
		return nil
	}
	return slices.Clone(eventTypes)
}

// PowerLevels adds the call entries to a portal's power-level overrides (events must not
// be nil): call.member and m.call.member at 0.
func (h *Hub) PowerLevels(events map[event.Type]int) {
	if h == nil {
		return
	}
	for t, level := range callLevels {
		events[t] = level
	}
}

// Bridged reports whether login's call callID is or was a bridged one, for the bridge's own
// call notice: a bridged call gets none. It counts from its admission (an outgoing one from
// Session.Dial's offering) until RecordMaxAge after its end (SD74).
func (h *Hub) Bridged(login LoginKey, callID string) bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	until, ok := h.bridged[bridgedCall{login, callID}]
	return ok && (until.IsZero() || time.Now().Before(until))
}

// markBridged records login's running call c as callID, dropping the expired records; callOver
// lets the record expire. h.mu must be held.
func (h *Hub) markBridged(login LoginKey, c *activeCall, callID string) {
	for b, until := range h.bridged {
		if !until.IsZero() && !time.Now().Before(until) {
			delete(h.bridged, b)
		}
	}
	c.bridged = &bridgedCall{login, callID}
	h.bridged[*c.bridged] = time.Time{}
}

// room is room's state, created if needed. h.mu must be held.
func (h *Hub) room(room id.RoomID) *roomState {
	rs := h.rooms[room]
	if rs == nil {
		rs = &roomState{}
		h.rooms[room] = rs
	}
	return rs
}

// tidy forgets room's state once nothing is going on there. h.mu must be held.
func (h *Hub) tidy(room id.RoomID) {
	if rs := h.rooms[room]; rs != nil && rs.call == nil && rs.pending == nil {
		delete(h.rooms, room)
	}
}
