//go:build linux

package javaupgrade

import (
	"fmt"
	"os"
	"syscall"
)

// Pin one immutable root-owned inode across checksum, signature, payload and
// manifest inspection. A parcel rename cannot swap the package between probes.
func pinRPMArchive(path string) (string, func(), error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return "", nil, fmt.Errorf("open staged RPM without following links: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return "", nil, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() || stat.Uid != 0 || info.Mode().Perm()&0022 != 0 {
		f.Close()
		return "", nil, fmt.Errorf("staged RPM must be a root-owned regular file without group/world write access")
	}
	return fmt.Sprintf("/proc/%d/fd/%d", os.Getpid(), f.Fd()), func() { f.Close() }, nil
}
