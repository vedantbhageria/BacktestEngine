//go:build windows

package main

import (
	"os"
	"syscall"
	"unsafe"
)

func mapFile(file *os.File, size int) ([]byte, func(), error) {
	mapping, err := syscall.CreateFileMapping(syscall.Handle(file.Fd()), nil, syscall.PAGE_READONLY, 0, 0, nil)
	if err != nil {
		return nil, nil, err
	}
	return readMapping(mapping, size)
}

var openFileMapping = syscall.NewLazyDLL("kernel32.dll").NewProc("OpenFileMappingW")

func mapNamed(name string, size int) ([]byte, func(), error) {
	wide, err := syscall.UTF16PtrFromString(name)
	if err != nil {
		return nil, nil, err
	}
	result, _, lastErr := openFileMapping.Call(uintptr(syscall.FILE_MAP_READ), 0, uintptr(unsafe.Pointer(wide)))
	if result == 0 {
		return nil, nil, lastErr
	}
	return readMapping(syscall.Handle(result), size)
}

func readMapping(mapping syscall.Handle, size int) ([]byte, func(), error) {
	address, err := syscall.MapViewOfFile(mapping, syscall.FILE_MAP_READ, 0, 0, uintptr(size))
	syscall.CloseHandle(mapping)
	if err != nil {
		return nil, nil, err
	}
	// The memory view pins the mapped contents until release. The Arrow
	// transfer remains immutable for the lifetime of the HTTP response.
	data := unsafe.Slice((*byte)(unsafe.Pointer(address)), size)
	return data, func() { syscall.UnmapViewOfFile(address) }, nil
}
