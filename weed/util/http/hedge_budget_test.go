package http

import "testing"

// TestHedgeBudgetIsATenthOfTheRequests checks the budget arithmetic: the burst
// is available at once, after that every ten requests pay for one hedge.
func TestHedgeBudgetIsATenthOfTheRequests(t *testing.T) {
	b := NewHedgeBudget()
	hedges := 0
	for b.Spend() {
		hedges++
	}
	if hedges != hedgeTokenBurst/hedgeTokenScale {
		t.Fatalf("burst allowed %d hedges, want %d", hedges, hedgeTokenBurst/hedgeTokenScale)
	}
	for i := 0; i < 9; i++ {
		b.Earn()
	}
	if b.Spend() {
		t.Fatal("nine requests paid for a hedge")
	}
	b.Earn()
	if !b.Spend() {
		t.Fatal("ten requests did not pay for a hedge")
	}
	for i := 0; i < 1000; i++ {
		b.Earn()
	}
	if got := b.tokens.Load(); got != hedgeTokenBurst {
		t.Fatalf("saved %d tokens, want at most the burst %d", got, hedgeTokenBurst)
	}
	b.Refund()
	if got := b.tokens.Load(); got != hedgeTokenBurst {
		t.Fatalf("a refund raised the tokens to %d, past the burst %d", got, hedgeTokenBurst)
	}
}
