// Copyright (c) 2026 Jonas Kaninda.
//
// This file is part of Miabi.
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
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"time"

	"github.com/jkaninda/logger"
)

type Identity struct {
	Hostname    string // the Docker host's name (not the agent container's)
	SwarmNodeID string // this engine's id within the swarm; empty when not a member
}

// Hand-rolled to avoid the Docker SDK; best-effort, a failure must never stop the agent connecting.
func identity(ctx context.Context, dockerHost string) Identity {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dialDocker(dockerHost)
			},
		},
	}
	// The URL host is ignored (the dialer decides) but must be present and valid.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker/info", nil)
	if err != nil {
		return Identity{}
	}
	resp, err := client.Do(req)
	if err != nil {
		logger.Warn("could not read the node's identity from Docker", "error", err)
		return Identity{}
	}
	defer func() { _ = resp.Body.Close() }()

	var info struct {
		Name  string `json:"Name"`
		Swarm struct {
			NodeID string `json:"NodeID"`
		} `json:"Swarm"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		logger.Warn("could not decode Docker info", "error", err)
		return Identity{}
	}
	return Identity{Hostname: info.Name, SwarmNodeID: info.Swarm.NodeID}
}
