package main

import (
	"context"
	"flag"
	"os"

	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
)

func evidenceMasterTLSFlags(fs *flag.FlagSet) *link.TLSFiles {
	f := evidenceMasterTLSFromEnv()
	fs.StringVar(&f.Cert, "master-tls-cert", f.Cert, "client certificate for blockmaster (PEM; defaults to SW_BLOCK_TLS_CERT)")
	fs.StringVar(&f.Key, "master-tls-key", f.Key, "client certificate key (PEM; defaults to SW_BLOCK_TLS_KEY)")
	fs.StringVar(&f.CA, "master-ca", f.CA, "CA for blockmaster (PEM; defaults to SW_BLOCK_TLS_CA; all three TLS files required)")
	return &f
}

func evidenceMasterTLSFromEnv() link.TLSFiles {
	return link.TLSFiles{Cert: os.Getenv(link.EnvTLSCert), Key: os.Getenv(link.EnvTLSKey), CA: os.Getenv(link.EnvTLSCA)}
}

func readMasterClusterEvidenceWithTLS(ctx context.Context, addr string, files *link.TLSFiles) (ops.ClusterEvidence, error) {
	f := evidenceMasterTLSFromEnv()
	if files != nil {
		f = *files
	}
	var tls grpc.DialOption
	var err error
	if f.Enabled() {
		tls, err = link.ClientCredentials(f, "")
		if err != nil {
			return ops.ClusterEvidence{}, err
		}
	}
	conn, err := link.DialMaster(addr, tls)
	if err != nil {
		return ops.ClusterEvidence{}, err
	}
	defer conn.Close()
	resp, err := control.NewClusterEvidenceServiceClient(conn).GetClusterStatus(ctx, &control.GetClusterStatusRequest{})
	if err != nil {
		return ops.ClusterEvidence{}, err
	}
	return clusterEvidenceFromWire(resp), nil
}
