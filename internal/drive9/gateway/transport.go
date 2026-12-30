package gateway

import (
	"crypto/tls"
	"crypto/x509"
	"os"

	pb "github.com/ngaut/agent-git-service/internal/drive9/agsv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// Transport configures the private Drive9 link only. Never register public
// HTTP routes on this listener. Empty paths select cluster-internal gRPC.
type Transport struct{ CAFile, CertFile, KeyFile string }

func (t Transport) load() (*tls.Config, error) {
	if t == (Transport{}) {
		return nil, nil
	}
	if t.CAFile == "" || t.CertFile == "" || t.KeyFile == "" {
		return nil, ErrProtocol
	}
	pem, err := os.ReadFile(t.CAFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, ErrProtocol
	}
	cert, err := tls.LoadX509KeyPair(t.CertFile, t.KeyFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: roots, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}, nil
}

type Endpoints struct {
	Listener *grpc.Server
	Backend  *grpc.ClientConn
	Gateway  *Server
}

func TransportFromEnvironment() Transport {
	return Transport{CAFile: os.Getenv("DRIVE9_GIT_AGS_CA_FILE"), CertFile: os.Getenv("DRIVE9_GIT_AGS_CERT_FILE"), KeyFile: os.Getenv("DRIVE9_GIT_AGS_KEY_FILE")}
}

// Endpoints configures both directions together. The backend address is a
// deployment setting and cannot be supplied by an operation.
func (t Transport) Endpoints(token string, a Authority, h Handler, backend string) (*Endpoints, error) {
	if backend == "" {
		return nil, ErrProtocol
	}
	service, err := New(token, a, h)
	if err != nil {
		return nil, err
	}
	config, err := t.load()
	if err != nil {
		return nil, err
	}
	var opts []grpc.ServerOption
	var outbound credentials.TransportCredentials = insecure.NewCredentials()
	if config != nil {
		service.requireTLS = true
		opts = append(opts, grpc.Creds(credentials.NewTLS(config.Clone())))
		outbound = credentials.NewTLS(config.Clone())
	}
	cc, err := grpc.NewClient(backend, grpc.WithTransportCredentials(outbound))
	if err != nil {
		return nil, err
	}
	server := grpc.NewServer(opts...)
	pb.RegisterAGSGatewayServer(server, service)
	return &Endpoints{Listener: server, Backend: cc, Gateway: service}, nil
}
