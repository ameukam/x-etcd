//go:build !linux

package server

func syncWALFile(f walFile) error {
	return f.Sync()
}
