//go:build swblock_lab_bigvol && unix

package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func startHeapProfileSignal(dir string) (func(), error) {
	if dir == "" {
		return func() {}, nil
	}
	fi, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("--heap-profile-dir: %w", err)
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("--heap-profile-dir: not a directory")
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGUSR2)
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-quit:
				return
			case <-sig:
				path, err := writeHeapProfile(dir)
				if err != nil {
					log.Printf("blockvolume: heap profile %s: %v", path, err)
				} else {
					log.Printf("blockvolume: heap profile written: %s", path)
				}
			}
		}
	}()
	return func() { signal.Stop(sig); close(quit); <-done }, nil
}
