//go:build !linux

package main

import (
	"errors"
	"os"
)

func prepareOneDir(string, string, int, int, *os.FileMode) error {
	return errors.New("only on Linux")
}
