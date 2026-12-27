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
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

// Client is what the call code uses of a login's signalmeow client. signalmeow logs with
// its own logger, as for texts; log gets this package's lines, which name nobody.
type Client struct {
	cli *signalmeow.Client
	log zerolog.Logger
}

// NewClient wraps cli, whether or not it is connected.
func NewClient(cli *signalmeow.Client, log zerolog.Logger) *Client {
	return &Client{cli: cli, log: log}
}

// OwnIdentity is our ACI identity key, as the key derivation takes it.
func (c *Client) OwnIdentity() (sig.IdentityKey, error) {
	return identityKey(c.cli.Store.ACIIdentityKeyPair.GetIdentityKey())
}

// Identity is aci's identity key from the store, where signalmeow keeps the key of every
// session it decrypts.
func (c *Client) Identity(ctx context.Context, aci uuid.UUID) (sig.IdentityKey, error) {
	k, err := c.cli.Store.IdentityKeyStore.GetIdentityKey(ctx, libsignalgo.NewACIServiceID(aci))
	switch {
	case err != nil:
		return sig.IdentityKey{}, err
	case k == nil:
		return sig.IdentityKey{}, errors.New("not in the store")
	}
	return identityKey(k)
}

func identityKey(k *libsignalgo.IdentityKey) (sig.IdentityKey, error) {
	b, err := k.Serialize()
	if err != nil {
		return sig.IdentityKey{}, err
	}
	return sig.ParseIdentityKey(b)
}

// Contact is what we know of aci. An unknown contact gets a row in the store: ask only for
// one that has a portal.
func (c *Client) Contact(ctx context.Context, aci uuid.UUID) (*types.Recipient, error) {
	return c.cli.Store.RecipientStore.LoadAndUpdateRecipient(c.cli.Log.WithContext(ctx), aci, uuid.Nil, nil)
}

// Relays fetches the TURN servers and logs their shape, never their credentials. The
// server rate limits this. Only the hostname URLs are used, so a turns: URL verifies its
// certificate (SD14). It returns when ctx ends, which signalmeow's own request does not.
func (c *Client) Relays(ctx context.Context) ([]sig.ICEServer, error) {
	type result struct {
		relays []signalmeow.CallingRelay
		err    error
	}
	ch := make(chan result, 1)
	go func() {
		defer guard.Recover(c.log, func() { ch <- result{err: guard.ErrPanic} })
		relays, err := c.cli.GetCallingRelays(c.cli.Log.WithContext(ctx))
		ch <- result{relays, err}
	}()
	var res result
	select {
	case res = <-ch:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if res.err != nil {
		return nil, res.err
	}
	var servers []sig.ICEServer
	ttl := int64(0)
	for _, r := range res.relays {
		if len(r.URLs) == 0 {
			continue
		}
		servers = append(servers, sig.ICEServer{URLs: r.URLs, Username: r.Username, Credential: r.Password})
		if ttl == 0 || r.TTL < ttl {
			ttl = r.TTL
		}
	}
	if len(servers) == 0 {
		return nil, fmt.Errorf("the server returned %d relay group(s) without URLs", len(res.relays))
	}
	c.log.Info().Str("relays", relaySummary(servers)).Int64("ttl_s", ttl).Msg("TURN relays fetched")
	return servers, nil
}

// relaySummary describes the TURN groups for the log, never their credentials: "2
// group(s): turn 4, turns 2".
func relaySummary(servers []sig.ICEServer) string {
	var order []string
	count := map[string]int{}
	for _, s := range servers {
		for _, u := range s.URLs {
			scheme, _, ok := strings.Cut(u, ":")
			if !ok {
				scheme = "?"
			}
			if !slices.Contains(order, scheme) {
				order = append(order, scheme)
			}
			count[scheme]++
		}
	}
	parts := make([]string, len(order))
	for i, s := range order {
		parts[i] = fmt.Sprintf("%s %d", s, count[s])
	}
	out := fmt.Sprintf("%d group(s)", len(servers))
	if len(parts) > 0 {
		out += ": " + strings.Join(parts, ", ")
	}
	return out
}

// Send is the endpoint's Send (sig.Config): one CallMessage to every device of the peer's
// ACI. signalmeow seals it and derives its urgency from the content (SD19). The message's
// destinationDeviceId targets one device.
func (c *Client) Send(ctx context.Context, to sig.Peer, m sig.Message) error {
	cm, err := ToSignal(m)
	if err != nil {
		return err
	}
	aci, err := uuid.Parse(to.ACI)
	if err != nil {
		return fmt.Errorf("peer %s: %w", logid.ShortID(to.ACI), err)
	}
	return c.send(ctx, aci, &signalpb.Content{Content: &signalpb.Content_CallMessage{CallMessage: cm}})
}

// SyncAnswered tells our own other devices that this one answered c, or that c was
// answered, as Signal's clients do for their call lists (sg5 question 10).
func (c *Client) SyncAnswered(ctx context.Context, call Answered) error {
	peer, err := uuid.Parse(call.Peer)
	if err != nil {
		return fmt.Errorf("peer %s: %w", logid.ShortID(call.Peer), err)
	}
	kind, direction := signalpb.SyncMessage_CallEvent_AUDIO_CALL, signalpb.SyncMessage_CallEvent_INCOMING
	if call.Video {
		kind = signalpb.SyncMessage_CallEvent_VIDEO_CALL
	}
	if call.Outgoing {
		direction = signalpb.SyncMessage_CallEvent_OUTGOING
	}
	return c.send(ctx, c.cli.Store.ACI, signalmeow.WrapSyncMessage(&signalpb.SyncMessage{
		Content: &signalpb.SyncMessage_CallEvent_{CallEvent: &signalpb.SyncMessage_CallEvent{
			ConversationId: peer[:],
			CallId:         proto.Uint64(uint64(call.ID)),
			Timestamp:      proto.Uint64(uint64(call.At.UnixMilli())),
			Type:           kind.Enum(),
			Direction:      direction.Enum(),
			Event:          signalpb.SyncMessage_CallEvent_ACCEPTED.Enum(),
		}},
	}))
}

// send sends content to aci's devices, or to our own others.
func (c *Client) send(ctx context.Context, aci uuid.UUID, content *signalpb.Content) error {
	res := c.cli.SendMessage(c.cli.Log.WithContext(ctx), libsignalgo.NewACIServiceID(aci), content)
	if res.WasSuccessful {
		return nil
	} else if res.Error == nil {
		return errors.New("send failed")
	}
	return logid.MaskError(res.Error)
}
