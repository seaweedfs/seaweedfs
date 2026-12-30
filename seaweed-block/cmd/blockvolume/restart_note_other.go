//go:build !linux

package main

import "errors"

func inMemory(string) error { return errors.New("no memory file system is known on this system") }
