package gateway

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func testCertificate(t *testing.T, name string) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{name}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, roots
}

func TestMutualTLSHandle(t *testing.T) {
	s, _, a, start := setup(t, func(ctx context.Context, op *Operation) error {
		b, e := io.ReadAll(op)
		if e != nil {
			return e
		}
		if e = op.Respond(200, nil); e != nil {
			return e
		}
		return op.WriteBody(b, true)
	})
	s.requireTLS = true
	serverCert, serverRoots := testCertificate(t, "ags.test")
	clientCert, clientRoots := testCertificate(t, "drive.test")
	listener := bufconn.Listen(1 << 20)
	g := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{serverCert}, ClientCAs: clientRoots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13,
	})))
	pb.RegisterAGSGatewayServer(g, s)
	go g.Serve(listener)
	t.Cleanup(g.Stop)
	for _, tc := range []string{"no certificate", "wrong binding", "verified"} {
		t.Run(tc, func(t *testing.T) {
			config := &tls.Config{ServerName: "ags.test", RootCAs: serverRoots, MinVersion: tls.VersionTLS13}
			if tc != "no certificate" {
				config.Certificates = []tls.Certificate{clientCert}
			}
			cc, e := grpc.NewClient("passthrough:///ags.test", grpc.WithTransportCredentials(credentials.NewTLS(config)), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
			if e != nil {
				t.Fatal(e)
			}
			defer cc.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			binding := start.SessionId + "|t|ws|1"
			if tc == "wrong binding" {
				binding += "0"
			}
			stream, e := pb.NewAGSGatewayClient(cc).Handle(ctx, grpc.PerRPCCredentials(s.credentials(binding)))
			if e == nil {
				e = stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_Start{Start: start}})
			}
			var f *pb.AGSFrame
			if e == nil {
				f, e = stream.Recv()
			}
			if tc == "no certificate" {
				if e == nil || ctx.Err() != nil || a.admitted.Load() != 0 {
					t.Fatal(e)
				}
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			if tc == "wrong binding" {
				if f.GetRejected().GetHttpStatus() != 403 || a.admitted.Load() != 0 {
					t.Fatal(f)
				}
				return
			}
			if f.GetStarted().GetMetaAuthEpoch() != 9 {
				t.Fatal(f)
			}
			if f, e = stream.Recv(); e != nil || f.GetHttpBodyCredit().GetChunks() != 4 {
				t.Fatal(f, e)
			}
			if e = stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_HttpBody{HttpBody: &pb.HttpBodyChunk{Data: []byte("test"), Eof: true}}}); e != nil {
				t.Fatal(e)
			}
			if f, e = stream.Recv(); e != nil || f.GetHttpResponseHead().GetStatusCode() != 200 {
				t.Fatal(f, e)
			}
			if f, e = stream.Recv(); e != nil || string(f.GetHttpResponseChunk().GetData()) != "test" || !f.GetHttpResponseChunk().GetEof() {
				t.Fatal(f, e)
			}
			if f, e = stream.Recv(); e != nil || !f.GetFinish().GetCompleted() {
				t.Fatal(f, e)
			}
			if _, e = stream.Recv(); e != io.EOF {
				t.Fatal(e)
			}
		})
	}
}

type resultBackend struct {
	pb.UnimplementedDrive9GitBackendServer
	verifier *Server
}

func (b resultBackend) QueryOperationResult(ctx context.Context, q *pb.QueryOperationResultRequest) (*pb.QueryOperationResultResponse, error) {
	if !b.verifier.authenticated(ctx, "result|o|t|ws|2") {
		return nil, ErrDenied
	}
	return &pb.QueryOperationResultResponse{Outcome: pb.OperationOutcome_OPERATION_OUTCOME_ABORTED}, nil
}

func TestPrivatePlaintext(t *testing.T) {
	for _, name := range []string{"DRIVE9_GIT_AGS_CA_FILE", "DRIVE9_GIT_AGS_CERT_FILE", "DRIVE9_GIT_AGS_KEY_FILE"} {
		t.Setenv(name, "")
	}
	testDirections(t, TransportFromEnvironment())
}

func TestConfiguredTLS(t *testing.T) {
	cert, _ := testCertificate(t, "ags.test")
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, kind string, der []byte) string {
		path := filepath.Join(dir, name)
		if e := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600); e != nil {
			t.Fatal(e)
		}
		return path
	}
	crt := write("cert", "CERTIFICATE", cert.Certificate[0])
	priv := write("key", "PRIVATE KEY", key)
	t.Setenv("DRIVE9_GIT_AGS_CA_FILE", crt)
	t.Setenv("DRIVE9_GIT_AGS_CERT_FILE", crt)
	t.Setenv("DRIVE9_GIT_AGS_KEY_FILE", priv)
	testDirections(t, TransportFromEnvironment())
	for mask := 1; mask < 8; mask++ {
		cfg := Transport{}
		if mask&1 != 0 {
			cfg.CAFile = crt
		}
		if mask&2 != 0 {
			cfg.CertFile = crt
		}
		if mask&4 != 0 {
			cfg.KeyFile = priv
		}
		address := "localhost:1234"
		if mask == 7 {
			address = ""
		}
		if _, e := cfg.Endpoints("test", new(auth), func(context.Context, *Operation) error { return nil }, address); e == nil {
			t.Fatal(mask)
		}
	}
}

func testDirections(t *testing.T, cfg Transport) {
	t.Helper()
	verifier, _, a, start := setup(t, func(context.Context, *Operation) error { return nil })
	backend, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var clientCreds credentials.TransportCredentials = insecure.NewCredentials()
	var options []grpc.ServerOption
	if cfg.CAFile != "" {
		config, e := cfg.load()
		if e != nil {
			t.Fatal(e)
		}
		options = append(options, grpc.Creds(credentials.NewTLS(config.Clone())))
		clientCreds = credentials.NewTLS(config.Clone())
		verifier.requireTLS = true
	}
	g := grpc.NewServer(options...)
	pb.RegisterDrive9GitBackendServer(g, resultBackend{verifier: verifier})
	go g.Serve(backend)
	defer g.Stop()
	pair, err := cfg.Endpoints("test", a, func(ctx context.Context, op *Operation) error {
		if e := op.Respond(204, nil); e != nil {
			return e
		}
		return op.WriteBody(nil, true)
	}, backend.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer pair.Backend.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go pair.Listener.Serve(listener)
	defer pair.Listener.Stop()
	cc, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(clientCreds))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start.HttpRequest.HasBody = false
	start.HttpRequest.ContentLength = 0
	client := pb.NewAGSGatewayClient(cc)
	stream, e := client.Handle(ctx, grpc.PerRPCCredentials(verifier.credentials(start.SessionId+"|t|ws|1")))
	if e != nil {
		t.Fatal(e)
	}
	if e = stream.Send(&pb.ServerFrame{Payload: &pb.ServerFrame_Start{Start: start}}); e != nil {
		t.Fatal(e)
	}
	f, e := stream.Recv()
	if e != nil || f.GetStarted() == nil {
		t.Fatal(e, f)
	}
	f, e = stream.Recv()
	if e != nil || f.GetHttpResponseHead().GetStatusCode() != 204 {
		t.Fatal(e, f)
	}
	f, e = stream.Recv()
	if e != nil || !f.GetHttpResponseChunk().GetEof() {
		t.Fatal(e, f)
	}
	f, e = stream.Recv()
	if e != nil || !f.GetFinish().GetCompleted() {
		t.Fatal(e, f)
	}
	if _, e = stream.Recv(); e != io.EOF {
		t.Fatal(e)
	}
	seed, err := client.InitializeWorkspace(ctx, &pb.InitializeWorkspaceRequest{TenantId: "t", FsId: "ws", FsGeneration: 1, InitGeneration: 1, ChangeId: "init:1:1"}, grpc.PerRPCCredentials(verifier.credentials("init|init:1:1|t|ws|1|1|0")))
	if err != nil || seed.GetMetaAuthEpoch() != 1 || seed.GetInitGeneration() != 1 {
		t.Fatal(seed, err)
	}
	req := &pb.CoordinateAuthEpochRequest{TenantId: "t", FsId: "ws", FsGeneration: 1, ChangeId: "c", BumpMetaEpoch: true}
	out, e := client.CoordinateAuthEpoch(ctx, req, grpc.PerRPCCredentials(verifier.credentials("epoch|c|t|ws|1")))
	if e != nil || out.GetMetaAuthEpoch() != 10 {
		t.Fatal(out, e)
	}
	st, e := pair.Gateway.queryResult(ctx, (&recoveryFixture{t: t}).request(), pb.NewDrive9GitBackendClient(pair.Backend))
	if e != nil || st.GetOutcome() != pb.OperationOutcome_OPERATION_OUTCOME_ABORTED {
		t.Fatal(e, st)
	}
}
