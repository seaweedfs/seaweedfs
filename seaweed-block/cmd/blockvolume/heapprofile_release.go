//go:build !swblock_lab_bigvol

package main

import "flag"

func registerHeapProfileFlag(_ *flag.FlagSet, _ *flags) {}

func startHeapProfileSignal(_ string) (func(), error) { return func() {}, nil }
