//go:build !linux

package server

import "os"

// fdatasync falls back to a full sync where fdatasync is not available.
func fdatasync(f *os.File) error {
	return f.Sync()
}
