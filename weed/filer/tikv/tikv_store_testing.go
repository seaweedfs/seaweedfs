//go:build tikv

package tikv

import "github.com/tikv/client-go/v2/txnkv"

// NewStoreForTesting returns a store on client, for tests outside this package
// that run filers on the client library's in-process TiKV
// (testutils.NewMockTiKV). Test support only.
func NewStoreForTesting(client *txnkv.Client) *TikvStore {
	return &TikvStore{client: client, batchCommitSize: defaultBatchCommitSize}
}
