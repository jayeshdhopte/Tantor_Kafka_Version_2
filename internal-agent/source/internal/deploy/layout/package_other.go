//go:build !linux

package layout

import (
	"context"
	"errors"
)

var errPackagePlatform = errors.New("managed Kafka package installation requires Linux")

func ReadPackageOwner(string, string) (*PackageOwner, error)     { return nil, errPackagePlatform }
func ClaimPackage(string, string, string) (*PackageOwner, error) { return nil, errPackagePlatform }
func (PackageOwner) PreparePackage(context.Context, string, string, map[string]bool) error {
	return errPackagePlatform
}
func (PackageOwner) Directory(string) error { return errPackagePlatform }
func (PackageOwner) File(string) error      { return errPackagePlatform }
func (PackageOwner) InstallExporter(string, string, string, string, func(string, string) (string, error)) error {
	return errPackagePlatform
}
