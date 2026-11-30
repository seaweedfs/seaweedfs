//go:build swblock_lab_bigvol && !unix

package main

import "fmt"

func startHeapProfileSignal(dir string) (func(), error) {
	if dir != "" {
		return nil, fmt.Errorf("--heap-profile-dir requires SIGUSR2 on Unix")
	}
	return func() {}, nil
}
