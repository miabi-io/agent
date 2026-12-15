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
	"errors"
	"net/http"
	"time"

	goutils "github.com/jkaninda/go-utils"
	"github.com/jkaninda/logger"
	"github.com/jkaninda/okapi/client"
	"github.com/miabi-io/agent/hoststats"
)

const (
	statsPath            = "/api/v1/agent/stats"
	defaultStatsInterval = 15 * time.Second
	statsRecheckInterval = 10 * time.Minute
)

// /proc/stat and /proc/meminfo are not namespaced, so the agent's own /proc is the host's.
type statsPusher struct {
	cfg     Config
	api     *client.Client
	sampler *hoststats.Sampler
	id      Identity
	// state is the last failure logged, so a persistent failure is logged once, not every tick.
	state string
}

func statsInterval() time.Duration {
	v := goutils.Env("MIABI_AGENT_STATS_INTERVAL", "")
	if v == "" {
		return defaultStatsInterval
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		logger.Warn("invalid MIABI_AGENT_STATS_INTERVAL, using the default", "value", v, "default", defaultStatsInterval)
		return defaultStatsInterval
	}
	return d
}

// startStatsPusher runs until ctx is cancelled. MIABI_AGENT_STATS_INTERVAL=0 turns it off.
func startStatsPusher(ctx context.Context, cfg Config) {
	interval := statsInterval()
	if interval <= 0 {
		logger.Info("host stats push disabled")
		return
	}
	p := newStatsPusher(cfg)
	p.id = identity(ctx, cfg.DockerHost)
	p.run(ctx, interval)
}

func newStatsPusher(cfg Config) *statsPusher {
	return &statsPusher{
		cfg:     cfg,
		api:     apiClient(cfg, 10*time.Second),
		sampler: &hoststats.Sampler{ProcPath: "/proc"},
	}
}

func (p *statsPusher) run(ctx context.Context, interval time.Duration) {
	_, _ = p.sampler.Sample()
	wait := interval
	for {
		sleep(ctx, wait)
		if ctx.Err() != nil {
			return
		}
		wait = p.tick(ctx, interval)
	}
}

// tick takes one reading, pushes it and returns how long to wait before the next.
func (p *statsPusher) tick(ctx context.Context, interval time.Duration) time.Duration {
	r, err := p.sampler.Sample()
	if errors.Is(err, hoststats.ErrNoBaseline) {
		return interval
	}
	if err != nil {
		// A hidepid or PID-namespaced host: the control plane falls back to sampling by container.
		p.logState("proc", func() { logger.Warn("cannot read host stats from /proc", "error", err) })
		return interval
	}

	err = p.post(ctx, r)
	var he *client.HTTPError
	switch {
	case err == nil:
		p.state = ""
		return interval
	case errors.As(err, &he) && (he.StatusCode == http.StatusNotFound || he.StatusCode == http.StatusMethodNotAllowed):
		p.logState("unsupported", func() {
			logger.Debug("control plane does not accept host stats; it will sample this node itself")
		})
		return statsRecheckInterval
	case errors.As(err, &he) && (he.StatusCode == http.StatusUnauthorized || he.StatusCode == http.StatusForbidden):
		p.logState("unauthorized", func() { logger.Warn("host stats push was not authorized", "status", he.StatusCode) })
		// A swarm agent is identified by its node id, which Docker may not have reported at startup.
		if p.id.SwarmNodeID == "" {
			p.id = identity(ctx, p.cfg.DockerHost)
		}
		return statsRecheckInterval
	case errors.As(err, &he):
		p.logState("rejected", func() { logger.Warn("host stats push rejected", "status", he.StatusCode, "error", err) })
		return interval
	default:
		p.logState("unreachable", func() { logger.Debug("host stats push failed", "error", err) })
		return interval
	}
}

func (p *statsPusher) post(ctx context.Context, r hoststats.Report) error {
	req := p.api.Post(statsPath).WithContext(ctx).
		Header("X-Agent-Version", p.cfg.Version).
		JSONBody(r)
	if p.id.Hostname != "" {
		req = req.Header("X-Agent-Hostname", p.id.Hostname)
	}
	if p.id.SwarmNodeID != "" {
		req = req.Header("X-Agent-Swarm-Node-ID", p.id.SwarmNodeID)
	}
	resp, err := req.Do()
	if err != nil {
		return err
	}
	return resp.Error()
}

func (p *statsPusher) logState(state string, log func()) {
	if p.state != state {
		log()
	}
	p.state = state
}
