// Package kmod asks for the kernel modules that a frontend needs. The host
// may have loaded them, and an image may have no modprobe.
package kmod

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// Loaded reports whether the running kernel has the module.
func Loaded(module string) bool {
	_, err := os.Stat("/sys/module/" + strings.ReplaceAll(module, "-", "_"))
	return err == nil
}

// Load loads the module with the options, unless it is loaded: its options
// are then those of whoever loaded it. Without a modprobe the error says what
// to run on the host.
func Load(module string, options ...string) error {
	if Loaded(module) {
		return nil
	}
	command := append([]string{module}, options...)
	out, err := exec.Command("modprobe", command...).CombinedOutput()
	if errors.Is(err, exec.ErrNotFound) {
		return fmt.Errorf("kernel module %s is not loaded; on the host: modprobe %s", module, strings.Join(command, " "))
	}
	if err != nil {
		return fmt.Errorf("modprobe %s: %w: %s", module, err, strings.TrimSpace(string(out)))
	}
	return nil
}
