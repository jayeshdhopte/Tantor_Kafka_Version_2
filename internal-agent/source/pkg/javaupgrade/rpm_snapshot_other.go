//go:build !linux

package javaupgrade

import "fmt"

func pinRPMArchive(string) (string, func(), error) {
	return "", nil, fmt.Errorf("RPM transactions require Linux")
}
