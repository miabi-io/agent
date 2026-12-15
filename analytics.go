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
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	goutils "github.com/jkaninda/go-utils"
	"github.com/jkaninda/logger"
	"github.com/jkaninda/okapi/client"
	"github.com/redis/go-redis/v9"
)

// ForwarderConfig configures the analytics forwarder.
type ForwarderConfig struct {
	ControlURL string
	Token      string
	NodeName   string
	RedisAddr  string
	RedisPass  string
	Stream     string
	Version    string
	TLS        *tls.Config
	BatchSize  int
	Interval   time.Duration
}

const (
	forwarderGroup      = "miabi-forwarder"
	forwarderConsumer   = "agent"
	defaultBatchSize    = 500
	defaultInterval     = 5 * time.Second
	forwarderBlock      = 5 * time.Second
	forwarderRetryDelay = 30 * time.Second
	forwarderMaxErrors  = 5
)

// Forwarder drains the node gateway's local analytics stream and posts batches to the control plane.
type Forwarder struct {
	cfg ForwarderConfig
	rdb *redis.Client
	api *client.Client
	// replay re-reads this consumer's unacked entries, which a plain ">" read never returns again.
	replay bool
}

type forwarderSettings struct {
	Enabled       bool   `json:"enabled"`
	Node          string `json:"node"`
	Stream        string `json:"stream"`
	RedisAddr     string `json:"redis_addr"`
	RedisPassword string `json:"redis_password"`
}

// FetchForwarderConfig asks the control plane how this node should forward; env overrides win.
func FetchForwarderConfig(ctx context.Context, cfg Config) (ForwarderConfig, error) {
	resp, err := apiClient(cfg, 15*time.Second).Get("/api/v1/agent/analytics-config").WithContext(ctx).Do()
	if err != nil {
		return ForwarderConfig{}, err
	}
	// Without this a 401 would decode to an empty config and read as "forwarding off" instead of a retryable failure.
	if err := resp.Error(); err != nil {
		return ForwarderConfig{}, err
	}
	var env struct {
		Data forwarderSettings `json:"data"`
	}
	if err := resp.JSON(&env); err != nil {
		return ForwarderConfig{}, err
	}
	s := env.Data
	if !s.Enabled {
		return ForwarderConfig{}, nil
	}
	return ForwarderConfig{
		ControlURL: cfg.ControlURL, Token: cfg.Token, NodeName: s.Node,
		RedisAddr: s.RedisAddr, RedisPass: s.RedisPassword, Stream: s.Stream,
		Version: cfg.Version, TLS: cfg.TLS,
	}, nil
}

// NewForwarder builds a forwarder, or nil when the node is not configured for it.
func NewForwarder(cfg ForwarderConfig) *Forwarder {
	if cfg.RedisAddr == "" || cfg.Stream == "" || cfg.NodeName == "" {
		return nil
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultBatchSize
	}
	if cfg.Interval <= 0 {
		cfg.Interval = defaultInterval
	}
	return &Forwarder{
		cfg:    cfg,
		replay: true,
		rdb:    redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPass}),
		api: apiClient(Config{ControlURL: cfg.ControlURL, Token: cfg.Token, Version: cfg.Version, TLS: cfg.TLS}, 30*time.Second,
			client.WithRetry(client.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Second, MaxDelay: 10 * time.Second}),
		),
	}
}

// Run retries forever: events stay in the MAXLEN-capped local stream, so an outage costs history, not disk.
func (f *Forwarder) Run(ctx context.Context) {
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return
		}
		err := f.ensureGroup(ctx)
		if err == nil {
			break
		}

		if attempt == 0 {
			logger.Warn("analytics forwarder waiting for the gateway redis", "addr", f.cfg.RedisAddr, "error", err)
		}
		sleep(ctx, forwarderRetryDelay)
	}
	logger.Info("analytics forwarder started", "stream", f.cfg.Stream, "node", f.cfg.NodeName)

	errs := 0
	for {
		if ctx.Err() != nil {
			return
		}
		n, err := f.drainOnce(ctx)
		switch {
		case err != nil:
			errs++
			if errs%forwarderMaxErrors == 1 {
				logger.Warn("analytics forward failed", "error", err)
			}
			sleep(ctx, f.cfg.Interval)
		case n == 0:
			errs = 0
			sleep(ctx, f.cfg.Interval)
		default:
			errs = 0
		}
	}
}

func (f *Forwarder) ensureGroup(ctx context.Context) error {
	err := f.rdb.XGroupCreateMkStream(ctx, f.cfg.Stream, forwarderGroup, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

// readBatch reads new entries, or with replay set the entries delivered earlier but never ACKed.
func (f *Forwarder) readBatch(ctx context.Context) ([]redis.XStream, error) {
	start := ">"
	if f.replay {
		start = "0"
	}
	return f.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: forwarderGroup, Consumer: forwarderConsumer,
		Streams: []string{f.cfg.Stream, start},
		Count:   int64(f.cfg.BatchSize), Block: forwarderBlock,
	}).Result()
}

func isNoGroup(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "NOGROUP")
}

// drainOnce forwards at most one batch and returns how many events it moved.
func (f *Forwarder) drainOnce(ctx context.Context) (int, error) {
	res, err := f.readBatch(ctx)

	if isNoGroup(err) {
		logger.Info("analytics consumer group missing, recreating it (gateway redis restarted?)", "stream", f.cfg.Stream)
		if gerr := f.ensureGroup(ctx); gerr != nil {
			return 0, gerr
		}
		f.replay = false
		res, err = f.readBatch(ctx)
	}
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if f.replay && countMessages(res) == 0 {
		f.replay = false
		return f.drainOnce(ctx)
	}

	ids := make([]string, 0, f.cfg.BatchSize)
	events := make([]json.RawMessage, 0, f.cfg.BatchSize)
	for _, st := range res {
		for _, msg := range st.Messages {
			ids = append(ids, msg.ID)
			if raw, ok := eventPayload(msg.Values); ok {
				events = append(events, raw)
			}
		}
	}
	if len(ids) == 0 {
		return 0, nil
	}
	// Nothing parseable (or trimmed by MAXLEN while pending): ACK anyway, or the batch blocks the stream forever.
	if len(events) == 0 {
		return len(ids), f.ack(ctx, ids)
	}

	batchID := batchIDFor(f.cfg.Stream, ids)
	if err := f.post(ctx, batchID, events); err != nil {
		var he *client.HTTPError
		// A batch the manager will never accept must not be retried forever.
		if errors.As(err, &he) && he.StatusCode >= 400 && he.StatusCode < 500 && he.StatusCode != http.StatusTooManyRequests {
			logger.Warn("analytics batch rejected, dropping", "status", he.StatusCode, "events", len(events))
			return len(ids), f.ack(ctx, ids)
		}
		f.replay = true
		return 0, err
	}
	return len(ids), f.ack(ctx, ids)
}

func countMessages(res []redis.XStream) int {
	n := 0
	for _, st := range res {
		n += len(st.Messages)
	}
	return n
}

// ACK happens only after this returns nil; a lost reply costs a replay, which the manager dedupes on batch id.
func (f *Forwarder) post(ctx context.Context, batchID string, events []json.RawMessage) error {
	body := map[string]any{"batch_id": batchID, "events": events}
	resp, err := f.api.Post("/api/v1/provider/"+f.cfg.NodeName+"/analytics").
		WithContext(ctx).Header("Idempotency-Key", batchID).JSONBody(body).Do()
	if err != nil {
		return err
	}
	// Do reports transport failures only, so a non-2xx would otherwise be ACKed away.
	return resp.Error()
}

func (f *Forwarder) ack(ctx context.Context, ids []string) error {
	err := f.rdb.XAck(ctx, f.cfg.Stream, forwarderGroup, ids...).Err()
	if err != nil {
		f.replay = true
	}
	return err
}

// The only field Miabi's consumer reads; getting it wrong drops every event silently.
const streamEventField = "e"

// eventPayload pulls the JSON event out of a stream entry.
func eventPayload(values map[string]any) (json.RawMessage, bool) {
	for _, k := range []string{streamEventField, "event", "data"} {
		if v, ok := values[k]; ok {
			if s, ok := v.(string); ok && s != "" {
				return json.RawMessage(s), true
			}
		}
	}
	return nil, false
}

// Derived from the entry ids, so a replayed batch keeps its id and the manager's dedupe still applies.
func batchIDFor(stream string, ids []string) string {
	sum := sha256.Sum256([]byte(stream + "\x00" + strings.Join(ids, ",")))
	return hex.EncodeToString(sum[:16])
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// Keeps asking: a node is often given a gateway after being added, so the first "no" isn't final.
func startForwarder(ctx context.Context, cfg Config) {
	for attempt := 0; ctx.Err() == nil; attempt++ {
		fc, err := FetchForwarderConfig(ctx, cfg)
		if err != nil {
			if attempt == 0 {
				logger.Debug("analytics forwarder config not available yet", "error", err)
			}
			sleep(ctx, time.Minute)
			continue
		}
		applyForwarderEnv(&fc, cfg)
		if fwd := NewForwarder(fc); fwd != nil {
			fwd.Run(ctx) // returns only when ctx is cancelled
			return
		}
		sleep(ctx, time.Minute)
	}
}

// applyForwarderEnv lets the operator override any resolved setting.
func applyForwarderEnv(fc *ForwarderConfig, cfg Config) {
	if v := goutils.Env("MIABI_NODE_NAME", goutils.Env("MIABI_NODE_SLUG", "")); v != "" {
		fc.NodeName = v
	}
	if v := goutils.Env("MIABI_GATEWAY_REDIS_ADDR", ""); v != "" {
		fc.RedisAddr = v
	}
	if v := goutils.Env("MIABI_GATEWAY_REDIS_PASSWORD", goutils.Env("GATEWAY_REDIS_PASSWORD", "")); v != "" {
		fc.RedisPass = v
	}
	if v := goutils.Env("MIABI_ANALYTICS_STREAM", ""); v != "" {
		fc.Stream = v
	}
	fc.ControlURL, fc.Token = cfg.ControlURL, cfg.Token
	fc.Version, fc.TLS = cfg.Version, cfg.TLS
}
