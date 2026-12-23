//go:build tikv

package tikv

import "github.com/tikv/client-go/v2/txnkv"

// NewStoreForTesting returns a store on client, for a test of another package
// that runs filers on an in-process TiKV. Test support only.
func NewStoreForTesting(client *txnkv.Client) *TikvStore {
	return &TikvStore{client: client, batchCommitSize: defaultBatchCommitSize}
}
