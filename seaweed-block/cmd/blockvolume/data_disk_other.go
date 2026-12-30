//go:build !linux

package main

import "fmt"

func (d *dataDisk) open() error {
	return fmt.Errorf("%w: --disk-root needs Linux", errDiskRefused)
}

func (d *dataDisk) holdVolume(string) (string, error) { return "", d.open() }

func (d *dataDisk) checkFiles() error { return d.open() }

func (d *dataDisk) stillMounted() error { return d.open() }
