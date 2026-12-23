package filer

// CountLinksForTesting makes f's store count the names of hard-linked files
// itself, as a filer's own store does (SetStore), for tests that build a filer
// around a store without the rest of SetStore. Test support only.
func CountLinksForTesting(f *Filer) {
	f.Store.(*FilerStoreWrapper).countsLinks = true
}
