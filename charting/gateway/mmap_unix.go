//go:build linux || darwin

package main

import (
	"errors"
	"os"
	"syscall"
)

func mapNamed(_ string, _ int) ([]byte, func(), error) {
	return nil, nil, errors.New("Windows named section returned on a Unix host")
}

func mapFile(file *os.File, size int) ([]byte, func(), error) {
	data, err := syscall.Mmap(int(file.Fd()), 0, size, syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, nil, err
	}
	return data, func() { syscall.Munmap(data) }, nil
}
