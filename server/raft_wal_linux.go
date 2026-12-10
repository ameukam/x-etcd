//go:build linux

package server

import (
	"os"
	"syscall"
)

// syncWALFile uses fdatasync on Linux for preallocated WAL segments, skipping
// inode mtime/ctime journal updates while preserving data durability (~21% lower
// WAL fsync latency on GCP hyperdisk-balanced ext4).
func syncWALFile(f walFile) error {
	if osf, ok := f.(*os.File); ok {
		return syscall.Fdatasync(int(osf.Fd()))
	}
	return f.Sync()
}
