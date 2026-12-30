package gateway

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"net"
	"testing"
	"time"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/test/bufconn"
)

func testCertificate(t *testing.T, name string) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{name}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature}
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
