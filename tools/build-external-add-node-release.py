#!/usr/bin/env python3
"""Build a held external Add Node release from one exact Git commit; never connect/deploy."""
import argparse
import datetime
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import struct
import subprocess
import tarfile
import zipfile


def run(args, cwd=None, env=None):
    subprocess.run([str(x) for x in args], cwd=cwd, env=env, check=True)


def extract(raw, destination):
    with tarfile.open(fileobj=io.BytesIO(raw)) as archive:
        for member in archive.getmembers():
            relative = PurePosixPath(member.name)
            if relative.is_absolute() or ".." in relative.parts or not (member.isfile() or member.isdir()):
                raise ValueError("Unsupported source archive member")
            target = destination.joinpath(*relative.parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            if member.isdir():
                target.mkdir(exist_ok=True)
            else:
                target.write_bytes(archive.extractfile(member).read())


def manifest_files(root):
    return {str(p.relative_to(root)).replace("\\", "/"): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*")) if p.is_file() and p.name not in {"BUILD.json", "SHA256SUMS"}}


def backend_jars(target):
    jars = sorted(target.glob("*.jar"))
    executable = []
    for jar in jars:
        with zipfile.ZipFile(jar) as archive:
            if any(name.startswith("BOOT-INF/classes/") for name in archive.namelist()):
                executable.append(jar)
    if len(executable) != 1:
        raise ValueError("Expected one Spring Boot executable backend JAR")
    return executable[0], [jar for jar in jars if jar != executable[0]]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-commit", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--go", default="go")
    parser.add_argument("--platform", action="store_true", help="Also build the matching backend and UI")
    parser.add_argument("--java-home", type=Path)
    parser.add_argument("--maven-home", type=Path)
    parser.add_argument("--node", default=shutil.which("node"))
    parser.add_argument("--npm-cli", type=Path)
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[1]
    commit = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "--verify", args.source_commit + "^{commit}"], text=True).strip()
    if not re.fullmatch("[a-f0-9]{40}", commit):
        raise ValueError("An exact verified Git commit is required")
    output = args.output.resolve()
    if output.exists():
        raise ValueError("Output must be a new directory; existing releases are never overwritten")
    output.mkdir(parents=True)
    source = output / "build-source"
    source.mkdir()
    raw = subprocess.check_output(["git", "-C", str(repo), "archive", commit,
                                   "tantor-discovery-agent", "internal-agent/source", "tantor-server", "tantor-ui",
                                   "docs/external-add-node-phase7.md", "docs/external-add-node-phase7-acceptance.json"])
    extract(raw, source)
    payload = output / "release"
    payload.mkdir()
    version = re.search(r'var buildVersion = "([^"]+)"', (source / "tantor-discovery-agent/main.go").read_text(encoding="utf-8")).group(1)
    if not version.endswith("-an.5"):
        raise ValueError("Unexpected external Add Node capability version")
    env = {key: value for key, value in os.environ.items() if not key.startswith(("TANTOR_", "VITE_"))}
    goenv = {**env, "CGO_ENABLED": "0", "GOOS": "linux"}
    (payload / "bin").mkdir()
    for arch, machine in [("amd64", 62), ("arm64", 183)]:
        binary = payload / "bin" / ("tantor-discovery-agent-linux-" + arch)
        run([args.go, "build", "-trimpath", "-buildvcs=false", "-ldflags", "-s -w -X main.buildCommit=" + commit,
             "-o", binary, "."], source / "tantor-discovery-agent", {**goenv, "GOARCH": arch})
        data = binary.read_bytes()
        if data[:4] != b"\x7fELF" or data[5] != 1 or struct.unpack_from("<H", data, 18)[0] != machine or commit.encode() not in data or version.encode() not in data:
            raise ValueError("Agent format/source/version identity mismatch: " + arch)
    if args.platform:
        if not args.java_home or not args.maven_home or not args.node or not args.npm_cli:
            raise ValueError("Platform build requires Java/Maven homes and Node/npm CLI paths")
        java = args.java_home.resolve() / "bin" / ("java.exe" if os.name == "nt" else "java")
        maven = args.maven_home.resolve()
        launcher = next((maven / "boot").glob("plexus-classworlds-*.jar"))
        platformenv = {**env, "JAVA_HOME": str(args.java_home.resolve())}
        run([java, "-Dmaven.home=" + str(maven), "-Dclassworlds.conf=" + str(maven / "bin/m2.conf"),
             "-Dmaven.multiModuleProjectDirectory=" + str(source / "tantor-server"), "-classpath", launcher,
             "org.codehaus.plexus.classworlds.launcher.Launcher", "-q", "-DskipTests", "package"], source / "tantor-server", platformenv)
        executable, auxiliary = backend_jars(source / "tantor-server/target")
        (payload / "backend").mkdir()
        shutil.copy2(executable, payload / "backend/tantor-server.jar")
        for jar in auxiliary:
            shutil.copy2(jar, payload / "backend" / jar.name)
        run([args.node, args.npm_cli.resolve(), "ci", "--no-audit", "--no-fund"], source / "tantor-ui", env)
        run([args.node, args.npm_cli.resolve(), "run", "build"], source / "tantor-ui", env)
        shutil.copytree(source / "tantor-ui/dist", payload / "ui")
        runtime = payload / "ui/runtime-config.js"
        if runtime.exists():
            runtime.rename(payload / "ui/runtime-config.example.js")
    guide = source / "docs/external-add-node-phase7.md"
    shutil.copy2(guide, payload / "RUNBOOK.md")
    shutil.copy2(source / "docs/external-add-node-phase7-acceptance.json", payload / "external-add-node-phase7-acceptance.json")
    (payload / "agent.env.example").write_text("""# Replace placeholders; never commit a real token. Preserve an existing enrolled host ID.
TANTOR_AGENT_SERVER_URL=https://TANTOR_BACKEND
TANTOR_AGENT_HOST_ID=ENROLLED_HOST_ID
TANTOR_AGENT_SCAN_PATHS=/opt/tantor/kafka
TANTOR_AGENT_AUTH_TYPE=bearer
TANTOR_AGENT_AUTH_TOKEN_FILE=/etc/tantor-discovery-agent/token
TANTOR_AGENT_ENABLE_TASKS=true
TANTOR_AGENT_ENABLE_ADD_NODE_INSPECTION=true
TANTOR_AGENT_ENABLE_ADD_NODE_EXECUTION=false
TANTOR_AGENT_ENABLE_CONTROLLER_ADDITION=false
TANTOR_AGENT_ENABLE_SEPARATE_ADDITION=false
TANTOR_AGENT_ALLOW_CONFIG_WRITE=false
TANTOR_AGENT_ALLOW_SERVICE_RESTART=false
TANTOR_AGENT_ENABLE_SERVICE_DEPLOYMENT=false
""", encoding="utf-8", newline="\n")
    (payload / "tantor-discovery-agent.service.example").write_text("""[Unit]
Description=Tantor external discovery agent
After=network-online.target
Wants=network-online.target
[Service]
Type=simple
User=root
EnvironmentFile=/etc/tantor-discovery-agent/agent.env
ExecStart=/opt/tantor-discovery-agent/tantor-discovery-agent
Restart=on-failure
RestartSec=5
[Install]
WantedBy=multi-user.target
""", encoding="utf-8", newline="\n")
    checks = manifest_files(payload)
    manifest = {"schemaVersion": "external-add-node-release/v1", "sourceCommit": commit, "agentVersion": version,
                "builtAtUtc": datetime.datetime.now(datetime.timezone.utc).isoformat(), "minimumMigration": "V113",
                "includesPlatform": args.platform, "uiRequiresDeploymentRuntimeConfiguration": args.platform,
                "deploymentStatus": "HELD_NOT_INSTALLED", "liveAcceptance": False,
                "executionEnabled": {"broker": False, "controller": False, "separate": False},
                "goVersion": subprocess.check_output([args.go, "version"], text=True).strip(), "files": checks}
    (payload / "BUILD.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n")
    checks["BUILD.json"] = hashlib.sha256((payload / "BUILD.json").read_bytes()).hexdigest()
    (payload / "SHA256SUMS").write_text("".join(value + "  " + name + "\n" for name, value in sorted(checks.items())), encoding="ascii", newline="\n")
    archive = output / ("Tantor_external_Add_Node_" + commit[:8] + ".zip")
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as target:
        for path in sorted(payload.rglob("*")):
            if path.is_file():
                info = zipfile.ZipInfo(str(path.relative_to(payload)).replace("\\", "/"))
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = (0o100755 if path.parent.name == "bin" else 0o100644) << 16
                target.writestr(info, path.read_bytes())
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    archive.with_suffix(".zip.sha256").write_text(digest + "  " + archive.name + "\n", encoding="ascii", newline="\n")
    print(json.dumps({"sourceCommit": commit, "archive": str(archive), "sha256": digest, "deploymentStatus": "HELD_NOT_INSTALLED"}))


if __name__ == "__main__":
    main()
