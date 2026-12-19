package storage

import (
	"context"
	"net/http"
	"time"

	"github.com/go-faster/errors"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/cluster/etcd"
	"github.com/oteldb/storage/cluster/partsync"
)

type recoveryDescriptorRepairKey struct{}

// recoveryDescriptorRepair discovers peers without advertising the recovering node.
type recoveryDescriptorRepair struct {
	storage    *Storage
	client     *clientv3.Client
	membership *etcd.Membership
	http       *http.Client
	syncer     *partsync.Syncer
}

func (r *recoveryDescriptorRepair) fetch(ctx context.Context, prefix string, root bucketindex.SeriesRoot) error {
	if r.membership == nil {
		if err := r.discover(ctx); err != nil {
			return err
		}
	}
	members := r.membership.Members()
	peers := make([]string, 0, len(members))
	for _, peer := range members {
		if peer.ID != r.storage.opts.Cluster.Self.ID && peer.Addr != "" {
			peers = append(peers, peer.Addr)
		}
	}
	return r.syncer.FetchSeriesRoot(ctx, prefix, peers, root)
}

func (r *recoveryDescriptorRepair) discover(ctx context.Context) error {
	cfg := r.storage.opts.Cluster
	root := cfg.Root
	if root == "" {
		root = cluster.DefaultRoot
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: cfg.Etcd, DialTimeout: 5 * time.Second})
	if err != nil {
		return errors.Wrap(err, "descriptor recovery etcd client")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	membership, err := etcd.Watch(ctx, client, root)
	if err != nil {
		_ = client.Close()
		return errors.Wrap(err, "discover descriptor recovery peers")
	}
	r.client, r.membership = client, membership
	r.http = newClusterHTTPClient(r.storage.opts.retryConfig())
	r.syncer = partsync.New(r.storage.backend, &partsync.Client{HTTP: r.http})
	return nil
}

func (r *recoveryDescriptorRepair) close(ctx context.Context) {
	if r.membership != nil {
		_ = r.membership.Close(ctx)
		_ = r.client.Close()
		r.http.CloseIdleConnections()
	}
}
