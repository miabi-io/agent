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
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/hashicorp/yamux"
	"github.com/jkaninda/logger"
	"github.com/jkaninda/wstunnel"
)

// Config configures the agent runtime.
type Config struct {
	ControlURL string // e.g. https://panel.example.com
	Token      string // join token (mbn_...)
	DockerHost string // e.g. unix:///var/run/docker.sock
	Insecure   bool   // skip TLS verification of the control plane (last resort)
	// CACert trusts a specific certificate authority for the control plane
	CACert      string
	TLS         *tls.Config // resolved once from Insecure/CACert; nil means the system pool
	Version     string      // agent build version, reported to the control plane
	ContainerID string      // the agent's own container id, reported so it is protected from removal
}

const connectPath = "/api/v1/agent/connect"

// Run serves Docker over the tunnel until ctx is cancelled, reconnecting with exponential backoff.
func Run(ctx context.Context, cfg Config) error {
	header := http.Header{}
	header.Set("Authorization", "Bearer "+cfg.Token)
	header.Set("X-Agent-Version", cfg.Version)
	if cfg.ContainerID != "" {
		header.Set("X-Agent-Container-ID", cfg.ContainerID)
	}

	last := identity(ctx, cfg.DockerHost)
	setIdentityHeaders(header, last)
	logger.Info("node identity", "hostname", last.Hostname, "swarm_node_id", last.SwarmNodeID)
	opts := wstunnel.ClientOptions{
		URL:    wstunnel.URL(cfg.ControlURL, connectPath),
		Header: header,

		Dialer:   tlsDialer(cfg),
		Insecure: cfg.Insecure,
		OnConnect: func() {
			logger.Info("connected to control plane", "control_url", cfg.ControlURL)
		},
		// Serve reuses the header map on its next dial, so this picks up Docker coming up late or a swarm join.
		OnError: func(err error) {
			logger.Warn("agent disconnected", "error", err)
			id := identity(ctx, cfg.DockerHost)
			if id == (Identity{}) || id == last {
				return
			}
			last = id
			setIdentityHeaders(header, id)
			logger.Info("node identity changed", "hostname", id.Hostname, "swarm_node_id", id.SwarmNodeID)
		},
	}
	// The handler blocks for the session's lifetime, so wstunnel.Serve reconnects when it returns.
	return wstunnel.Serve(ctx, opts, func(_ context.Context, sess *yamux.Session) error {
		for {
			stream, err := sess.AcceptStream()
			if err != nil {
				return err
			}
			go pipeToDocker(stream, cfg.DockerHost, sess.IsClosed)
		}
	})
}

func setIdentityHeaders(h http.Header, id Identity) {
	for key, v := range map[string]string{"X-Agent-Hostname": id.Hostname, "X-Agent-Swarm-Node-ID": id.SwarmNodeID} {
		if v == "" {
			h.Del(key)
		} else {
			h.Set(key, v)
		}
	}
}

// pipeToDocker proxies one tunnel stream to the local Docker daemon.
func pipeToDocker(stream net.Conn, dockerHost string, sessionClosed func() bool) {
	defer func() { _ = stream.Close() }()
	dconn, err := dialDocker(dockerHost)
	if err != nil {
		logger.Error("dial docker socket", "error", err)
		return
	}
	defer func() { _ = dconn.Close() }()
	fromControl := make(chan error, 1)
	fromDocker := make(chan struct{})
	go func() { _, err := io.Copy(dconn, stream); fromControl <- err }()
	go func() { _, _ = io.Copy(stream, dconn); close(fromDocker) }()
	select {
	case <-fromDocker:
	case err := <-fromControl:
		// A clean EOF is the control plane closing stdin (exec/attach); Docker may still be writing its reply.
		if err != nil || sessionClosed() {
			return
		}
		if cw, ok := dconn.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
		<-fromDocker
	}
}

// dialDocker connects to the local Docker daemon described by DOCKER_HOST.
func dialDocker(host string) (net.Conn, error) {
	switch {
	case host == "" || strings.HasPrefix(host, "unix://"):
		path := strings.TrimPrefix(host, "unix://")
		if path == "" {
			path = "/var/run/docker.sock"
		}
		return net.Dial("unix", path)
	case strings.HasPrefix(host, "tcp://"):
		return net.Dial("tcp", strings.TrimPrefix(host, "tcp://"))
	default:
		return net.Dial("unix", host)
	}
}
