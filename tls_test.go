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
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestClientTLSRejectsAnUnusableCA(t *testing.T) {
	for name, ca := range map[string]string{
		"missing file":  "/nonexistent/ca.crt",
		"relative junk": "bogus",
		"bad pem":       "-----BEGIN CERTIFICATE-----\nnope\n-----END CERTIFICATE-----",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := clientTLS(Config{CACert: ca}); err == nil {
				t.Errorf("MIABI_CA_CERT=%q accepted", ca)
			}
		})
	}
}

func TestClientTLSWithoutACAUsesTheSystemPool(t *testing.T) {
	cfg, err := clientTLS(Config{})
	if err != nil || cfg != nil {
		t.Fatalf("got %v, %v; want nil, nil", cfg, err)
	}
}

func TestAPIClientLeavesTheSharedTLSConfigAlone(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	cfg := Config{ControlURL: srv.URL, Token: "mbn_x", TLS: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}

	if _, err := apiClient(cfg, 5*time.Second).Get("/").Do(); err != nil {
		t.Fatalf("request: %v", err)
	}
	if len(cfg.TLS.NextProtos) != 0 {
		t.Errorf("NextProtos = %v: the tunnel's handshake would offer them too", cfg.TLS.NextProtos)
	}
	if d := tlsDialer(cfg); d.TLSClientConfig == cfg.TLS {
		t.Error("the WebSocket dialer shares the config instead of a copy")
	}
}
