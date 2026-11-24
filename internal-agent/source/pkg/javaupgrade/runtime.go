package javaupgrade

import (
	"context"
	"regexp"
	"strings"
	"time"
)

var runtimeProperty = regexp.MustCompile(`(?m)^\s*(java\.(?:version|vendor|runtime\.name)) = ([^\r\n]+)`)

// InstalledRuntime describes the default Java executable that Java Upgrade will replace.
func InstalledRuntime(ctx context.Context, run func(context.Context, string, ...string) (string, string, error)) string {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	stdout, stderr, err := run(ctx, "java", "-XshowSettings:properties", "-version")
	if err != nil {
		return "Unknown/Not Installed"
	}

	properties := make(map[string]string)
	for _, match := range runtimeProperty.FindAllStringSubmatch(stdout+"\n"+stderr, -1) {
		properties[match[1]] = strings.TrimSpace(match[2])
	}
	version := properties["java.version"]
	if version == "" {
		return "Unknown"
	}

	vendor := properties["java.vendor"]
	runtime := properties["java.runtime.name"]
	switch {
	case strings.Contains(runtime, "OpenJDK"):
		runtime = "OpenJDK"
	case vendor == "Oracle Corporation" && strings.HasPrefix(runtime, "Java(TM)"):
		runtime = "Oracle JDK"
		vendor = ""
	}
	if runtime == "" {
		runtime, vendor = vendor, ""
	}
	if runtime == "" {
		return version
	}
	if vendor != "" {
		runtime += " (" + vendor + ")"
	}
	return version + " · " + runtime
}
