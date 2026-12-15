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

// Command miabi-agent pipes control-plane tunnel streams to the local Docker socket; flags override env vars.
package main

import (
	"context"
	"flag"
	"os/signal"
	"strings"
	"syscall"

	goutils "github.com/jkaninda/go-utils"
	"github.com/jkaninda/logger"
)

// version is set at build time: -ldflags "-X main.version=1.0.0".
var version = "dev"

func main() {

	controlURL := flag.String("control-url", goutils.Env("MIABI_CONTROL_URL", goutils.Env("MIABI_API_URL", "")), "control plane base URL, e.g. https://miabi.example.com (env MIABI_CONTROL_URL)")
	token := flag.String("token", goutils.Env("MIABI_NODE_TOKEN", ""), "node join token, mbn_... (env MIABI_NODE_TOKEN)")
	insecure := flag.Bool("insecure", goutils.EnvBool("MIABI_AGENT_INSECURE_SKIP_VERIFY", false), "skip TLS verification of the control plane — last resort; prefer --ca-cert (env MIABI_AGENT_INSECURE_SKIP_VERIFY)")
	caCert := flag.String("ca-cert", goutils.Env("MIABI_CA_CERT", ""), "PEM (or path to one) of the CA that signed the control plane's certificate; verification still happens, anchored on it (env MIABI_CA_CERT)")
	flag.Parse()

	dockerHost := goutils.Env("DOCKER_HOST", "unix:///var/run/docker.sock")
	if goutils.EnvBool("MIABI_DEV_MODE", false) {
		logger.New(logger.WithDebugLevel())
	} else {
		logger.New(logger.WithJSONFormat(), logger.WithInfoLevel())
	}

	cfg := Config{
		ControlURL:  strings.TrimRight(*controlURL, "/"),
		Token:       *token,
		DockerHost:  dockerHost,
		Insecure:    *insecure,
		CACert:      *caCert,
		Version:     version,
		ContainerID: selfContainerID(),
	}
	if cfg.ControlURL == "" || cfg.Token == "" {
		logger.Fatal("control plane URL and node token are required (--control-url/--token or MIABI_CONTROL_URL/MIABI_NODE_TOKEN)")
	}
	tlsCfg, err := clientTLS(cfg)
	if err != nil {
		logger.Fatal("invalid TLS configuration", "error", err)
	}
	cfg.TLS = tlsCfg

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go startForwarder(ctx, cfg)
	go startStatsPusher(ctx, cfg)

	logger.Info("miabi-agent starting", "version", version, "control_url", cfg.ControlURL)
	if err := Run(ctx, cfg); err != nil && err != context.Canceled {
		logger.Fatal("agent error", "error", err)
	}
	logger.Info("agent stopped")
}
