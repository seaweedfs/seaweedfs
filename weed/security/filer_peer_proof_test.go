package security

import (
	"slices"
	"testing"
)

func TestPeerProof(t *testing.T) {
	const address = "filer1:18888"
	key, previous, other := SigningKey("the-filer-signing-key"), SigningKey("the-key-before-that"), SigningKey("another-key")
	challenge := NewPeerChallenge()
	if slices.Equal(challenge, NewPeerChallenge()) {
		t.Fatal("two challenges are the same")
	}
	for _, c := range []struct {
		name            string
		signed          []SigningKey
		answered, named string
		accepted        []SigningKey
		want            bool
	}{
		{"the same key", []SigningKey{key}, string(challenge), address, []SigningKey{key}, true},
		{"it has the new key already", []SigningKey{key, previous}, string(challenge), address, []SigningKey{previous}, true},
		{"it has only the old key yet", []SigningKey{previous}, string(challenge), address, []SigningKey{key, previous}, true},
		{"another key", []SigningKey{other}, string(challenge), address, []SigningKey{key, previous}, false},
		{"no key", []SigningKey{nil}, string(challenge), address, []SigningKey{key, nil}, false},
		{"no key on either side", []SigningKey{nil}, string(challenge), address, []SigningKey{nil}, false},
		{"passed on from another filer", []SigningKey{key}, string(challenge), "filer2:18888", []SigningKey{key}, false},
		{"from an earlier call", []SigningKey{key}, string(NewPeerChallenge()), address, []SigningKey{key}, false},
		{"a short challenge", []SigningKey{key}, "short", address, []SigningKey{key}, false},
	} {
		proofs := ProvePeer([]byte(c.answered), c.named, c.signed...)
		if got := IsPeerProven(proofs, challenge, address, c.accepted...); got != c.want {
			t.Errorf("%s: proven = %v, want %v", c.name, got, c.want)
		}
	}
	if IsPeerProven(nil, challenge, address, key) || IsPeerProven([][]byte{nil, {}}, challenge, address, key) {
		t.Error("proven without a proof")
	}
}
