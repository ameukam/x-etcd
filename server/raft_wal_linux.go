//go:build linux

package server

import (
	"os"
	"syscall"
)

// syncWALFile uses fdatasync on Linux for preallocated WAL segments, skipping
// inode mtime/ctime journal updates while preserving data durability (~21% lower
// WAL fsync latency on GCP hyperdisk-balanced ext4). Uses SyscallConn + EINTR
// retry so Go runtime signals (e.g. SIGURG) cannot cause spurious sync errors.
func syncWALFile(f walFile) error {
	if osf, ok := f.(*os.File); ok {
		raw, err := osf.SyscallConn()
		if err != nil {
			return err
		}
		var syncErr error
		if cerr := raw.Control(func(fd uintptr) {
			for {
				syncErr = syscall.Fdatasync(int(fd))
				if syncErr != syscall.EINTR {
					return
				}
			}
		}); cerr != nil {
			return cerr
		}
		return syncErr
	}
	return f.Sync()
}
