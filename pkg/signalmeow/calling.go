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
	"fmt"
	"net/http"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
)

// CallingRelay is one group of TURN servers for 1:1 calls, as returned by
// GET /v2/calling/relays (Signal-Server's TurnToken).
type CallingRelay struct {
	Username string `json:"username"`
	Password string `json:"password"`
	// TTL is how long the credentials are valid, in seconds.
	TTL int64 `json:"ttl"`
	// URLs are hostname-based turn:, turns: or stun: URLs.
	URLs []string `json:"urls"`
	// URLsWithIPs are the same servers by IP address; a turns: URL among them
	// must verify its certificate against Hostname.
	URLsWithIPs []string `json:"urlsWithIps"`
	Hostname    string   `json:"hostname"`
}

// callingRelaysResponse is the body of GET /v2/calling/relays.
type callingRelaysResponse struct {
	Relays []CallingRelay `json:"relays"`
}

// GetCallingRelays fetches TURN credentials for 1:1 calls. The server rate
// limits this endpoint per account, so fetch once per call, not per attempt.
//
// signalmeow's gRPC client has the same call (GRPC.Calling.GetCallingRelays),
// but the server enables gRPC services through a dynamic allow list; the
// websocket route is the one Signal Desktop uses.
func (cli *Client) GetCallingRelays(ctx context.Context) ([]CallingRelay, error) {
	resp, err := cli.AuthedWS.SendRequest(ctx, http.MethodGet, "/v2/calling/relays", nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to request calling relays: %w", err)
	}
	var body callingRelaysResponse
	if err = web.DecodeWSResponseBody(ctx, &body, resp); err != nil {
		return nil, fmt.Errorf("failed to get calling relays: %w", err)
	}
	return body.Relays, nil
}
