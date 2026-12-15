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
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/yamux"
)

// fakeDocker answers once the request side is closed, like a hijacked exec whose stdin ended.
func fakeDocker(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "agent")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "d.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		in, _ := io.ReadAll(c)
		_, _ = c.Write(append([]byte("out:"), in...))
	}()
	return "unix://" + sock
}

func TestPipeToDockerKeepsTheReplyAfterTheControlPlaneStopsSending(t *testing.T) {
	host := fakeDocker(t)
	agentSide, controlSide := net.Pipe()
	agentSess, err := yamux.Server(agentSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	controlSess, err := yamux.Client(controlSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = controlSess.Close(); _ = agentSess.Close() })

	go func() {
		s, err := agentSess.AcceptStream()
		if err == nil {
			pipeToDocker(s, host, agentSess.IsClosed)
		}
	}()

	s, err := controlSess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte("stdin")); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	_ = s.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := io.ReadAll(s)
	if err != nil {
		t.Fatalf("read reply: %v", err)
	}
	if string(got) != "out:stdin" {
		t.Errorf("reply = %q, want %q", got, "out:stdin")
	}
}

func TestSetIdentityHeadersDropsValuesThatWentAway(t *testing.T) {
	h := http.Header{}
	setIdentityHeaders(h, Identity{Hostname: "worker-1", SwarmNodeID: "abc"})
	setIdentityHeaders(h, Identity{Hostname: "worker-1"})
	if h.Get("X-Agent-Hostname") != "worker-1" {
		t.Errorf("hostname = %q", h.Get("X-Agent-Hostname"))
	}
	if _, ok := h["X-Agent-Swarm-Node-Id"]; ok {
		t.Error("swarm node id kept after the node left the swarm")
	}
}
