package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"flag"
	"io"
	"math/big"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const tokenVar = "TRACEGEN_TEST_TOKEN"

// otlpServer answers every export with err or an empty response, and keeps the
// authorization values of each call by method.
type otlpServer struct {
	addr  string
	err   error
	mu    sync.Mutex
	calls map[string][][]string
}

func serveOTLP(t *testing.T, err error, opts ...grpc.ServerOption) *otlpServer {
	t.Helper()
	lis, lerr := net.Listen("tcp", "127.0.0.1:0")
	if lerr != nil {
		t.Fatal(lerr)
	}
	s := &otlpServer{addr: lis.Addr().String(), err: err, calls: map[string][][]string{}}
	srv := grpc.NewServer(append(opts, grpc.ForceServerCodecV2(rawCodec{}), grpc.UnknownServiceHandler(s.export))...)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return s
}

func (s *otlpServer) export(_ any, stream grpc.ServerStream) error {
	method, _ := grpc.MethodFromServerStream(stream)
	md, _ := metadata.FromIncomingContext(stream.Context())
	s.mu.Lock()
	s.calls[method] = append(s.calls[method], md.Get("authorization"))
	s.mu.Unlock()
	var in []byte
	if err := stream.RecvMsg(&in); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	return stream.SendMsg([]byte{})
}

// testAuthority is a file with a certificate authority, and the option that
// makes a server on 127.0.0.1 show a certificate this authority signed.
func testAuthority(t *testing.T) (caFile string, tls grpc.ServerOption) {
	t.Helper()
	srv := httptest.NewTLSServer(nil) // for its certificate only
	defer srv.Close()
	return writeCert(t, srv.Certificate().Raw), grpc.Creds(credentials.NewServerTLSFromCert(&srv.TLS.Certificates[0]))
}

// otherAuthority is a file with a certificate authority that signed no
// certificate of these tests.
func otherAuthority(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	return writeCert(t, der)
}

func writeCert(t *testing.T, der []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// runMain runs the program with these arguments and drops its summary.
func runMain(t *testing.T, args ...string) error {
	t.Helper()
	flags, osArgs, stdout := flag.CommandLine, os.Args, os.Stdout
	defer func() { flag.CommandLine, os.Args, os.Stdout = flags, osArgs, stdout }()
	null, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer null.Close()
	flag.CommandLine = flag.NewFlagSet("tracegen", flag.ContinueOnError)
	flag.CommandLine.SetOutput(io.Discard)
	os.Args, os.Stdout = append([]string{"tracegen"}, args...), null
	return realMain()
}

// The whole program sends the token with each call of each signal, with TLS and
// without it, and sends no authorization when it is not asked to.
func TestEverySignalCarriesTheToken(t *testing.T) {
	token := rand.Text()
	t.Setenv(tokenVar, token)
	caFile, serverTLS := testAuthority(t)
	corpus := corpusDir(t)
	for _, c := range []struct {
		name       string
		tls, token bool
	}{{"open", false, false}, {"token", false, true}, {"TLS", true, false}, {"TLS and token", true, true}} {
		t.Run(c.name, func(t *testing.T) {
			var opts []grpc.ServerOption
			var access, want []string
			if c.tls {
				opts, access = append(opts, serverTLS), append(access, "--otlp-ca-file", caFile)
			}
			if c.token {
				access, want = append(access, "--otlp-token-env", tokenVar), []string{"Bearer " + token}
			}
			s := serveOTLP(t, nil, opts...)
			for _, load := range [][]string{
				{"--corpus", corpus, "--traces", "2", "--window", "10m", "--logs-per-span", "1", "--metrics", "--host-metrics", "1"},
				{"--profiles", "--profiles-requests", "2", "--profiles-samples", "2", "--profiles-bad=false"},
			} {
				if err := runMain(t, slices.Concat(load, []string{"--otlp-endpoint", s.addr}, access)...); err != nil {
					t.Fatal(err)
				}
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			for _, service := range []string{"trace.v1.TraceService", "logs.v1.LogsService", "metrics.v1.MetricsService",
				"profiles.v1development.ProfilesService"} {
				calls := s.calls["/opentelemetry.proto.collector."+service+"/Export"]
				if len(calls) == 0 {
					t.Errorf("no call to %s", service)
				}
				for i, got := range calls {
					if !slices.Equal(got, want) {
						t.Errorf("%s, call %d: %d authorization values that differ from the %d expected", service, i, len(got), len(want))
					}
				}
			}
		})
	}
}

func TestAccessErrors(t *testing.T) {
	token := rand.Text()
	t.Setenv(tokenVar, token)
	t.Setenv(tokenVar+"_EMPTY", "")
	caFile, serverTLS := testAuthority(t)
	open := serveOTLP(t, nil)
	withTLS := serveOTLP(t, nil, serverTLS)
	refusing := serveOTLP(t, status.Error(codes.Unauthenticated, "no valid credential"))
	noCert := filepath.Join(t.TempDir(), "empty.crt")
	if err := os.WriteFile(noCert, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, want string
		args       []string
	}{
		{"the variable is not set", tokenVar + "_UNSET", []string{"--otlp-endpoint", open.addr, "--otlp-token-env", tokenVar + "_UNSET"}},
		{"the variable is empty", tokenVar + "_EMPTY", []string{"--otlp-endpoint", open.addr, "--otlp-token-env", tokenVar + "_EMPTY"}},
		{"no file with the authority", "--otlp-ca-file", []string{"--otlp-endpoint", open.addr, "--otlp-token-env", tokenVar, "--otlp-ca-file", noCert + ".missing"}},
		{"a file without a certificate", "--otlp-ca-file", []string{"--otlp-endpoint", open.addr, "--otlp-token-env", tokenVar, "--otlp-ca-file", noCert}},
		{"no endpoint", "--otlp-endpoint", []string{"--out-file", os.DevNull, "--otlp-token-env", tokenVar}},
		{"the token is refused", "Unauthenticated", []string{"--otlp-endpoint", refusing.addr, "--otlp-token-env", tokenVar}},
		{"another authority", "certificate signed by unknown authority", []string{"--otlp-endpoint", withTLS.addr, "--otlp-token-env", tokenVar, "--otlp-ca-file", otherAuthority(t)}},
		{"a server without TLS", "handshake", []string{"--otlp-endpoint", open.addr, "--otlp-token-env", tokenVar, "--otlp-ca-file", caFile}},
	} {
		err := runMain(t, append([]string{"--topology", "--traces", "1"}, c.args...)...)
		if err == nil {
			t.Errorf("%s: no error", c.name)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: the error does not name %q: %v", c.name, c.want, err)
		}
		if strings.Contains(err.Error(), token) {
			t.Errorf("%s: the token is in the error text", c.name)
		}
	}
	for _, s := range []*otlpServer{open, withTLS} {
		if len(s.calls) != 0 {
			t.Error("a call reached a server that should have seen none")
		}
	}
}
