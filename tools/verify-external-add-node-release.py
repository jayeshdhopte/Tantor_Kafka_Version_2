#!/usr/bin/env python3
"""Read-only checksum, source identity and held-release validation; never extracts or deploys."""
import argparse
import hashlib
import json
from pathlib import PurePosixPath
import re
import zipfile


def verify(path):
    with zipfile.ZipFile(path) as archive:
        entries = archive.infolist()
        if len(entries) > 20000 or sum(v.file_size for v in entries) > 1024 ** 3:
            raise ValueError("Release exceeds bounded archive limits")
        names = set()
        for entry in entries:
            p = PurePosixPath(entry.filename)
            if p.is_absolute() or ".." in p.parts or "\\" in entry.filename or entry.filename.lower() in names or entry.is_dir():
                raise ValueError("Ambiguous or escaping release path")
            if (entry.external_attr >> 16) & 0o170000 not in (0, 0o100000):
                raise ValueError("Only regular release files are supported")
            names.add(entry.filename.lower())
        def text(name, limit):
            if archive.getinfo(name).file_size > limit:
                raise ValueError("Oversized release metadata")
            return archive.read(name).decode("utf-8")
        manifest = json.loads(text("BUILD.json", 1024 * 1024))
        if manifest.get("schemaVersion") != "external-add-node-release/v1" or not re.fullmatch("[a-f0-9]{40}", manifest.get("sourceCommit", "")):
            raise ValueError("Invalid source identity")
        if not manifest.get("agentVersion", "").endswith("-an.5") or manifest.get("minimumMigration") != "V113":
            raise ValueError("Incompatible external Add Node release")
        if manifest.get("deploymentStatus") != "HELD_NOT_INSTALLED" or manifest.get("liveAcceptance") is not False:
            raise ValueError("This package is an undeployed candidate, not live acceptance evidence")
        gates = manifest.get("executionEnabled", {})
        if set(gates) != {"broker", "controller", "separate"} or any(v is not False for v in gates.values()):
            raise ValueError("Execution must remain disabled in the candidate package")
        sums = {}
        for line in text("SHA256SUMS", 2 * 1024 * 1024).splitlines():
            checksum, name = line.split("  ", 1)
            if not re.fullmatch("[a-f0-9]{64}", checksum) or name in sums:
                raise ValueError("Invalid checksum entry")
            sums[name] = checksum
        expected = {v.filename for v in entries} - {"SHA256SUMS"}
        if set(sums) != expected or set(manifest.get("files", {})) != expected - {"BUILD.json"}:
            raise ValueError("Archive/manifest/checksum coverage differs")
        for name, checksum in sums.items():
            digest = hashlib.sha256()
            with archive.open(name) as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            if digest.hexdigest() != checksum or name != "BUILD.json" and manifest["files"][name] != checksum:
                raise ValueError("Checksum mismatch: " + name)
        for arch, machine in [("amd64", 62), ("arm64", 183)]:
            content = archive.read("bin/tantor-discovery-agent-linux-" + arch)
            if content[:4] != b"\x7fELF" or int.from_bytes(content[18:20], "little") != machine or manifest["sourceCommit"].encode() not in content or manifest["agentVersion"].encode() not in content:
                raise ValueError("Agent source/format identity mismatch")
        if manifest.get("includesPlatform") is True:
            if "backend/tantor-server.jar" not in expected or "ui/index.html" not in expected or "ui/runtime-config.js" in expected or manifest.get("uiRequiresDeploymentRuntimeConfiguration") is not True:
                raise ValueError("Platform payload requires an explicit deployment runtime configuration")
        return {"sourceCommit": manifest["sourceCommit"], "verifiedFiles": len(expected), "deploymentStatus": "HELD_NOT_INSTALLED", "liveAcceptance": False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive")
    print(json.dumps(verify(parser.parse_args().archive), indent=2))
