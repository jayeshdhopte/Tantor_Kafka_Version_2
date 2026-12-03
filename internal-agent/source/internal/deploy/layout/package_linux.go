//go:build linux

package layout

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

func ReadPackageOwner(operation, digest string) (*PackageOwner, error) {
	path := filepath.Join(operation, "package-owner.json")
	if err := CheckDirectory(operation); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1024 || info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("unsafe Kafka package ownership record")
	}
	stat := info.Sys().(*syscall.Stat_t)
	var owner PackageOwner
	if stat.Uid != 0 || stat.Nlink != 1 || json.NewDecoder(io.LimitReader(f, 1025)).Decode(&owner) != nil || owner.Digest != digest || owner.UID < 0 || owner.GID < 0 {
		return nil, fmt.Errorf("Kafka package ownership record does not match the addition")
	}
	return &owner, nil
}

func ClaimPackage(operation, digest, username string) (*PackageOwner, error) {
	account, err := user.Lookup(username)
	if err != nil {
		return nil, err
	}
	uid, err := strconv.Atoi(account.Uid)
	if err != nil {
		return nil, err
	}
	gid, err := strconv.Atoi(account.Gid)
	if err != nil {
		return nil, err
	}
	owner := &PackageOwner{Digest: digest, UID: uid, GID: gid}
	raw, err := json.Marshal(owner)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(operation, "package-owner.json")
	if err := publishPackageFile(path, strings.NewReader(string(raw)), 0600, PackageOwner{}); err != nil {
		return nil, err
	}
	dir, err := os.Open(operation)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	return owner, dir.Sync()
}

type packageEntry struct {
	source, target string
	mode           os.FileMode
}

func packageEntries(ctx context.Context, source, install string, generated map[string]bool) ([]packageEntry, error) {
	if !Approved(install) || !Approved(source) || Overlap(source, install) {
		return nil, fmt.Errorf("invalid approved Kafka package paths")
	}
	for _, dir := range []string{source, install} {
		if err := CheckDirectory(dir); err != nil {
			return nil, err
		}
	}
	var entries []packageEntry
	var total int64
	err := filepath.WalkDir(source, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		target := filepath.Join(install, rel)
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.IsDir() && !info.Mode().IsRegular() {
			return fmt.Errorf("invalid package entry %s", rel)
		}
		if !info.IsDir() {
			total += info.Size()
			if info.Size() > 256<<20 || total > 4<<30 {
				return fmt.Errorf("Kafka package exceeds file or total size limit")
			}
		}
		if len(entries) >= 100000 {
			return fmt.Errorf("Kafka package contains too many entries")
		}
		if generated[target] {
			if info.IsDir() {
				return fmt.Errorf("generated Kafka file conflicts with a distribution directory: %s", target)
			}
			return nil
		}
		entries = append(entries, packageEntry{path, target, info.Mode()})
		return nil
	})
	return entries, err
}

// PreparePackage copies the full verified parcel and leaves selected template
// paths for the addition's generated properties, JVM exporter and log policy.
func (owner PackageOwner) PreparePackage(ctx context.Context, source, install string, generated map[string]bool) error {
	entries, err := packageEntries(ctx, source, install, generated)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.mode.IsDir() {
			if err := owner.Directory(entry.target); err != nil {
				return err
			}
			continue
		}
		if _, err := os.Lstat(entry.target); err == nil {
			if err := entry.verify(); err != nil {
				return err
			}
			if err := owner.File(entry.target); err != nil {
				return err
			}
			continue
		} else if !os.IsNotExist(err) {
			return err
		}
		source, err := os.OpenFile(entry.source, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if err != nil {
			return err
		}
		mode := os.FileMode(0644) | entry.mode.Perm()&0111
		err = publishPackageFile(entry.target, io.LimitReader(source, 256<<20+1), mode, owner)
		source.Close()
		if err != nil {
			return err
		}
	}
	return VerifyRuntime(ctx, source, install)
}

func publishPackageFile(path string, content io.Reader, mode os.FileMode, owner PackageOwner) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".tantor-package-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = io.Copy(f, content); err == nil {
		err = f.Chown(owner.UID, owner.GID)
	}
	if err == nil {
		err = f.Chmod(mode)
	}
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Link(f.Name(), path)
}

func (owner PackageOwner) Directory(path string) error {
	if err := CheckDirectory(path); err != nil {
		return err
	}
	if err := CreateRuntimeDirectory(path); err != nil {
		return err
	}
	return os.Lchown(path, owner.UID, owner.GID)
}

func (owner PackageOwner) File(path string) error {
	if err := CheckDirectory(filepath.Dir(path)); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Sys().(*syscall.Stat_t).Nlink != 1 {
		return fmt.Errorf("unsafe Kafka file: %s", path)
	}
	return f.Chown(owner.UID, owner.GID)
}

// InstallExporter downloads into private operation state before publishing the
// approved artifact into a directory writable by the Kafka runtime account.
func (owner PackageOwner) InstallExporter(operation, target, artifact, expected string, download func(string, string) (string, error)) error {
	if _, err := os.Lstat(target); err == nil {
		return nil // The callers verify existing bytes against the frozen checksum.
	} else if !os.IsNotExist(err) {
		return err
	}
	if download == nil {
		return fmt.Errorf("approved JMX exporter downloader is unavailable")
	}
	if err := CheckDirectory(filepath.Dir(target)); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(operation, "jmx-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	staged := filepath.Join(dir, "exporter.jar")
	if _, err := download(artifact, staged); err != nil {
		return err
	}
	f, err := os.OpenFile(staged, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 128<<20 {
		return fmt.Errorf("invalid approved JMX exporter file")
	}
	sum := sha256.New()
	n, err := io.Copy(sum, io.LimitReader(f, 128<<20+1))
	if err != nil || n != info.Size() || hex.EncodeToString(sum.Sum(nil)) != expected {
		return fmt.Errorf("downloaded JMX exporter checksum mismatch")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return publishPackageFile(target, f, 0644, owner)
}

func (entry packageEntry) verify() error {
	if err := CheckDirectory(filepath.Dir(entry.target)); err != nil {
		return err
	}
	info, err := os.Lstat(entry.target)
	if err != nil {
		return err
	}
	if entry.mode.IsDir() && info.IsDir() {
		return nil
	}
	if !entry.mode.IsRegular() || !info.Mode().IsRegular() || info.Size() > 256<<20 || info.Sys().(*syscall.Stat_t).Nlink != 1 {
		return fmt.Errorf("unsafe installed Kafka entry: %s", entry.target)
	}
	hash := func(path string) ([32]byte, error) {
		var sum [32]byte
		f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if err != nil {
			return sum, err
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil || !info.Mode().IsRegular() || info.Size() > 256<<20 {
			return sum, fmt.Errorf("unsafe Kafka package file: %s", path)
		}
		h := sha256.New()
		_, err = io.Copy(h, io.LimitReader(f, 256<<20+1))
		copy(sum[:], h.Sum(nil))
		return sum, err
	}
	a, err := hash(entry.source)
	if err != nil {
		return err
	}
	b, err := hash(entry.target)
	if err != nil {
		return err
	}
	if a != b || entry.mode.Perm()&0111 != info.Mode().Perm()&0111 {
		return fmt.Errorf("installed Kafka package file changed: %s", entry.target)
	}
	return nil
}

// PackageCleanup returns a remover only after verifying the listed package
// entries. Removal is limited to those entries. Local files and backups stay.
func PackageCleanup(ctx context.Context, source, install string, generated map[string]bool, recovering bool) (func() error, error) {
	entries, err := packageEntries(ctx, source, install, generated)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if err := entry.verify(); err != nil && !(recovering && os.IsNotExist(err)) {
			return nil, err
		}
	}
	return func() error {
		for i := len(entries) - 1; i >= 0; i-- {
			if err := ctx.Err(); err != nil {
				return err
			}
			entry := entries[i]
			if err := entry.verify(); os.IsNotExist(err) {
				continue
			} else if err != nil {
				return err
			}
			err := os.Remove(entry.target)
			if err != nil && !os.IsNotExist(err) && !(entry.mode.IsDir() && errors.Is(err, syscall.ENOTEMPTY)) {
				return err
			}
		}
		return nil
	}, nil
}
