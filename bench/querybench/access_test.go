package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const tokenVar = "QUERYBENCH_TEST_TOKEN"

func writeCert(t *testing.T, der []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// Each request of the client carries the token, with TLS and without it, and
// none carries an authorization when no token is asked for.
func TestEveryRequestCarriesTheToken(t *testing.T) {
	token := rand.Text()
	t.Setenv(tokenVar, token)
	for name, start := range map[string]func(http.Handler) *httptest.Server{"plain": httptest.NewServer, "TLS": httptest.NewTLSServer} {
		for _, tokenEnv := range []string{"", tokenVar} {
			var got [][]string
			srv := start(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = append(got, r.Header.Values("Authorization"))
				w.Write([]byte(`{}`))
			}))
			caFile := ""
			if srv.TLS != nil {
				caFile = writeCert(t, srv.Certificate().Raw)
			}
			c, err := newClient(srv.Listener.Addr().String(), 1, tokenEnv, caFile)
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, err := c.get("/api/v1/stats", nil); err != nil {
					t.Fatal(name, err)
				}
				if _, err := c.post("/api/v1/annotations", []byte(`{}`)); err != nil {
					t.Fatal(name, err)
				}
			}
			srv.Close()
			var want []string
			if tokenEnv != "" {
				want = []string{"Bearer " + token}
			}
			if len(got) != 4 {
				t.Errorf("%s: %d requests arrived, want 4", name, len(got))
			}
			for i, h := range got {
				if !slices.Equal(h, want) {
					t.Errorf("%s, request %d: %d authorization values that differ from the %d expected", name, i, len(h), len(want))
				}
			}
		}
	}
}

func TestServerOfAnotherAuthorityIsRefused(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true}
	other, err := x509.CreateCertificate(rand.Reader, ca, ca, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	asked := false
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { asked = true }))
	c, err := newClient(srv.Listener.Addr().String(), 1, "", writeCert(t, other))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.get("/api/v1/stats", nil)
	srv.Close()
	if err == nil || !strings.Contains(err.Error(), "unknown authority") || asked {
		t.Errorf("the server was asked: %v, error: %v", asked, err)
	}
}

// The certificate of the test server is for an IP address and example.com. The
// client trusts it and still does not send a request to it by another name.
func TestServerWithACertificateForAnotherNameIsRefused(t *testing.T) {
	asked := false
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { asked = true }))
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	c, err := newClient("localhost:"+port, 1, "", writeCert(t, srv.Certificate().Raw))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.get("/api/v1/stats", nil)
	srv.Close()
	if name := (x509.HostnameError{}); !errors.As(err, &name) || asked {
		t.Errorf("the server was asked: %v, error: %v", asked, err)
	}
}

// A redirect to another host is an error, and that host gets no request, so
// it does not get the token either.
func TestRedirectIsNotFollowed(t *testing.T) {
	t.Setenv(tokenVar, rand.Text())
	asked := 0
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { asked++ }))
	srv := httptest.NewServer(http.RedirectHandler(other.URL, http.StatusTemporaryRedirect))
	c, err := newClient(srv.Listener.Addr().String(), 1, tokenVar, "")
	if err != nil {
		t.Fatal(err)
	}
	_, getErr := c.get("/api/v1/stats", nil)
	_, postErr := c.post("/api/v1/annotations", []byte(`{}`))
	srv.Close()
	other.Close()
	for _, err := range []error{getErr, postErr} {
		if err == nil || !strings.Contains(err.Error(), "status 307") {
			t.Errorf("a redirect is not reported as an error: %v", err)
		}
	}
	if asked != 0 {
		t.Errorf("the other host got %d requests", asked)
	}
}

func TestAccessErrors(t *testing.T) {
	token := rand.Text()
	t.Setenv(tokenVar, token)
	t.Setenv(tokenVar+"_EMPTY", "")
	noCert := filepath.Join(t.TempDir(), "empty.crt")
	if err := os.WriteFile(noCert, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ tokenEnv, caFile, want string }{
		{tokenVar + "_UNSET", "", tokenVar + "_UNSET"},
		{tokenVar + "_EMPTY", "", tokenVar + "_EMPTY"},
		{tokenVar, noCert, noCert},
		{tokenVar, noCert + ".missing", "-ca-file"},
	} {
		_, err := newClient("127.0.0.1:1", 1, c.tokenEnv, c.caFile)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("the error does not name %s: %v", c.want, err)
		} else if strings.Contains(err.Error(), token) {
			t.Error("the token is in the error text")
		}
	}
}
