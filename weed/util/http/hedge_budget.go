package http

import "sync/atomic"

// HedgeBudget keeps the requests sent only to hedge a slow one below a tenth
// of the requests that could hedge, so that a cluster that is slow everywhere
// is not asked for everything twice: every such request earns a tenth of a
// token, every hedge spends a whole one, and at most ten tokens are saved
// up. Hedges therefore stay below a tenth of the requests, apart from a
// burst of ten.
type HedgeBudget struct {
	tokens atomic.Int64 // counted in thousandths
}

const (
	hedgeTokenScale = 1000
	hedgeTokenEarn  = hedgeTokenScale / 10
	hedgeTokenBurst = 10 * hedgeTokenScale
)

// NewHedgeBudget returns a budget with the burst available.
func NewHedgeBudget() *HedgeBudget {
	b := &HedgeBudget{}
	b.tokens.Store(hedgeTokenBurst)
	return b
}

// Earn credits one request that could hedge.
func (b *HedgeBudget) Earn() {
	for {
		tokens := b.tokens.Load()
		if tokens >= hedgeTokenBurst || b.tokens.CompareAndSwap(tokens, min(tokens+hedgeTokenEarn, hedgeTokenBurst)) {
			return
		}
	}
}

// Spend takes the token of a hedge, or reports that none is left.
func (b *HedgeBudget) Spend() bool {
	for {
		tokens := b.tokens.Load()
		if tokens < hedgeTokenScale {
			return false
		}
		if b.tokens.CompareAndSwap(tokens, tokens-hedgeTokenScale) {
			return true
		}
	}
}

// Refund gives back the token of a hedge that was not sent after all.
func (b *HedgeBudget) Refund() {
	for {
		tokens := b.tokens.Load()
		if b.tokens.CompareAndSwap(tokens, min(tokens+hedgeTokenScale, hedgeTokenBurst)) {
			return
		}
	}
}
