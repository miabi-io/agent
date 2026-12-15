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
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func forwarderFor(t *testing.T, srv *httptest.Server) (*Forwarder, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	f := NewForwarder(ForwarderConfig{
		ControlURL: srv.URL, Token: "mbn_x", NodeName: "edge-1",
		RedisAddr: mr.Addr(), Stream: "goma:analytics", BatchSize: 10,
	})
	if f == nil {
		t.Fatal("forwarder not built")
	}
	t.Cleanup(func() { _ = f.rdb.Close() })
	if err := f.ensureGroup(context.Background()); err != nil {
		t.Fatalf("ensureGroup: %v", err)
	}
	return f, mr
}

func push(t *testing.T, f *Forwarder, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := f.rdb.XAdd(context.Background(), &redis.XAddArgs{
			Stream: f.cfg.Stream,
			Values: map[string]any{streamEventField: `{"ts":1,"name":"mb-ws1-web","status":200}`},
		}).Err(); err != nil {
			t.Fatalf("XAdd: %v", err)
		}
	}
}

func pending(t *testing.T, f *Forwarder) int64 {
	t.Helper()
	p, err := f.rdb.XPending(context.Background(), f.cfg.Stream, forwarderGroup).Result()
	if err != nil {
		t.Fatalf("XPending: %v", err)
	}
	return p.Count
}

func TestForwarderPostsAndAcks(t *testing.T) {
	var got struct {
		BatchID string            `json:"batch_id"`
		Events  []json.RawMessage `json:"events"`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/provider/edge-1/analytics" {
			t.Errorf("posted to %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer mbn_x" {
			t.Errorf("missing bearer token: %q", r.Header.Get("Authorization"))
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"success":true,"data":{"accepted":3}}`))
	}))
	defer srv.Close()

	f, _ := forwarderFor(t, srv)
	push(t, f, 3)

	n, err := f.drainOnce(context.Background())
	if err != nil {
		t.Fatalf("drainOnce: %v", err)
	}
	if n != 3 || len(got.Events) != 3 || got.BatchID == "" {
		t.Fatalf("moved %d events, batch=%+v", n, got)
	}
	if p := pending(t, f); p != 0 {
		t.Errorf("%d entries still pending after a 2xx", p)
	}
}

// ACKing before the manager accepts would lose the events outright.
func TestForwarderKeepsEventsWhenTheManagerFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	f, _ := forwarderFor(t, srv)
	push(t, f, 2)

	if _, err := f.drainOnce(context.Background()); err == nil {
		t.Fatal("expected an error when the manager is down")
	}
	if p := pending(t, f); p != 2 {
		t.Errorf("pending = %d, want the 2 unacked events kept for retry", p)
	}
}

func TestForwarderResendsUnackedEventsWithTheSameBatchID(t *testing.T) {
	fail := true
	var batches []string
	var sizes []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			BatchID string            `json:"batch_id"`
			Events  []json.RawMessage `json:"events"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		batches = append(batches, body.BatchID)
		sizes = append(sizes, len(body.Events))
		if fail {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer srv.Close()

	f, _ := forwarderFor(t, srv)
	push(t, f, 2)

	if _, err := f.drainOnce(context.Background()); err == nil {
		t.Fatal("expected an error when the manager is down")
	}
	fail = false
	push(t, f, 1)

	n, err := f.drainOnce(context.Background())
	if err != nil {
		t.Fatalf("drainOnce: %v", err)
	}
	if n != 2 || sizes[len(sizes)-1] != 2 {
		t.Fatalf("resent %d events, want the 2 unacked ones first", n)
	}
	if batches[0] != batches[len(batches)-1] {
		t.Errorf("replayed batch id %q differs from the original %q", batches[len(batches)-1], batches[0])
	}
	if n, err := f.drainOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("then the new event: moved %d, err %v", n, err)
	}
	if p := pending(t, f); p != 0 {
		t.Errorf("%d entries still pending", p)
	}
}

func TestForwarderReplaysEntriesLeftPendingByAPreviousRun(t *testing.T) {
	var got int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Events []json.RawMessage `json:"events"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		got += len(body.Events)
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer srv.Close()

	f, _ := forwarderFor(t, srv)
	push(t, f, 3)
	f.replay = false
	if _, err := f.readBatch(context.Background()); err != nil {
		t.Fatalf("readBatch: %v", err)
	}

	restarted := NewForwarder(f.cfg)
	t.Cleanup(func() { _ = restarted.rdb.Close() })
	if _, err := restarted.drainOnce(context.Background()); err != nil {
		t.Fatalf("drainOnce: %v", err)
	}
	if got != 3 {
		t.Errorf("replayed %d events, want the 3 left pending", got)
	}
	if p := pending(t, f); p != 0 {
		t.Errorf("%d entries still pending", p)
	}
}

// A batch the manager will never accept must be dropped, or it blocks every event behind it.
func TestForwarderDropsPermanentlyRejectedBatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"success":false,"error":{"code":"BAD_REQUEST"}}`))
	}))
	defer srv.Close()

	f, _ := forwarderFor(t, srv)
	push(t, f, 2)

	n, err := f.drainOnce(context.Background())
	if err != nil {
		t.Fatalf("a permanent rejection must not surface as a retryable error: %v", err)
	}
	if n != 2 {
		t.Errorf("moved %d, want 2 dropped", n)
	}
	if p := pending(t, f); p != 0 {
		t.Errorf("%d entries still pending after a permanent rejection", p)
	}
}

// 429 is the manager asking to slow down, not a bad batch.
func TestForwarderRetriesOnRateLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	f, _ := forwarderFor(t, srv)
	f.cfg.Interval = time.Millisecond
	push(t, f, 1)

	if _, err := f.drainOnce(context.Background()); err == nil {
		t.Fatal("a rate limit must be retried, not dropped")
	}
	if p := pending(t, f); p != 1 {
		t.Errorf("pending = %d, want the event kept", p)
	}
}

// An unreadable entry still has to be ACKed, or it stalls the stream.
func TestForwarderAcksUnparseableEntries(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("nothing parseable should have been posted")
	}))
	defer srv.Close()

	f, _ := forwarderFor(t, srv)
	if err := f.rdb.XAdd(context.Background(), &redis.XAddArgs{
		Stream: f.cfg.Stream, Values: map[string]any{"junk": "1"},
	}).Err(); err != nil {
		t.Fatalf("XAdd: %v", err)
	}

	if _, err := f.drainOnce(context.Background()); err != nil {
		t.Fatalf("drainOnce: %v", err)
	}
	if p := pending(t, f); p != 0 {
		t.Errorf("%d unreadable entries left pending", p)
	}
}

func TestNewForwarderNeedsFullConfig(t *testing.T) {
	for _, tt := range []struct {
		name string
		cfg  ForwarderConfig
	}{
		{"no redis", ForwarderConfig{Stream: "s", NodeName: "n"}},
		{"no stream", ForwarderConfig{RedisAddr: "a", NodeName: "n"}},
		{"no node name", ForwarderConfig{RedisAddr: "a", Stream: "s"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if NewForwarder(tt.cfg) != nil {
				t.Error("forwarder built from incomplete config")
			}
		})
	}
}

func TestEventPayload(t *testing.T) {
	// "e" is what Goma actually writes; the others are tolerated aliases.
	for _, key := range []string{"e", "event", "data"} {
		if raw, ok := eventPayload(map[string]any{key: `{"a":1}`}); !ok || string(raw) != `{"a":1}` {
			t.Errorf("%s: got %q ok=%v", key, raw, ok)
		}
	}
	if _, ok := eventPayload(map[string]any{"other": "x"}); ok {
		t.Error("unknown field reported as an event")
	}
	if _, ok := eventPayload(map[string]any{streamEventField: ""}); ok {
		t.Error("empty payload reported as an event")
	}
}

// Redis is unreachable until the agent joins the gateway network, so a first failure must not end the forwarder.
func TestForwarderWaitsForAnUnreachableRedis(t *testing.T) {
	f := NewForwarder(ForwarderConfig{
		NodeName: "edge", Stream: "goma:analytics",
		RedisAddr: "127.0.0.1:1", ControlURL: "http://127.0.0.1:1", Token: "t",
		BatchSize: 10, Interval: 10 * time.Millisecond,
	})
	if f == nil {
		t.Fatal("forwarder should be built from a full config")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()

	// It must still be retrying rather than having given up.
	select {
	case <-done:
		t.Fatal("Run returned on an unreachable redis; it must keep retrying")
	case <-time.After(300 * time.Millisecond):
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after the context was cancelled")
	}
}

// The gateway redis keeps nothing on disk, so the forwarder must recreate the group rather than fail with NOGROUP.
func TestForwarderRecreatesGroupAfterRedisRestart(t *testing.T) {
	posted := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Events []json.RawMessage `json:"events"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		posted += len(body.Events)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"success":true,"data":{"accepted":1}}`))
	}))
	defer srv.Close()

	f, mr := forwarderFor(t, srv)
	mr.FlushAll() // the redis restarted
	push(t, f, 2) // Goma writes into a new stream with no group

	n, err := f.drainOnce(context.Background())
	if err != nil {
		t.Fatalf("drainOnce after the restart: %v", err)
	}
	if n != 2 || posted != 2 {
		t.Fatalf("moved %d, posted %d; want the 2 events written after the restart", n, posted)
	}
	if p := pending(t, f); p != 0 {
		t.Errorf("%d entries still pending", p)
	}
}
