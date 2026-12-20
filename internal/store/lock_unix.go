//go:build darwin || linux || freebsd || openbsd || netbsd || dragonfly

package store

import (
	"fmt"
	"io"
	"os"
	"syscall"
)

func lockFile(path string) (io.Closer, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		return nil, fmt.Errorf("lock data directory (another writer may be running): %w", err)
	}
	return file, nil
}
