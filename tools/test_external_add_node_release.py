import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
import zipfile


def load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


builder = load("build-external-add-node-release")
verifier = load("verify-external-add-node-release")


class ReleaseValidationTest(unittest.TestCase):
    def package(self, root, mode="valid"):
        commit = "a" * 40
        version = "3.4.0-fixture-an.5"
        files = {"RUNBOOK.md": b"Fixture only"}
        for arch, machine in [("amd64", 62), ("arm64", 183)]:
            body = bytearray(20)
            body[:4] = b"\x7fELF"
            body[18:20] = machine.to_bytes(2, "little")
            files["bin/tantor-discovery-agent-linux-" + arch] = bytes(body) + commit.encode() + version.encode()
        manifest = {"schemaVersion": "external-add-node-release/v1", "sourceCommit": commit, "agentVersion": version,
                    "minimumMigration": "V113", "deploymentStatus": "HELD_NOT_INSTALLED", "liveAcceptance": False,
                    "executionEnabled": {"broker": False, "controller": False, "separate": mode == "enabled"},
                    "files": {n: hashlib.sha256(v).hexdigest() for n, v in files.items()}}
        files["BUILD.json"] = json.dumps(manifest).encode()
        files["SHA256SUMS"] = "".join(hashlib.sha256(v).hexdigest() + "  " + n + "\n" for n, v in sorted(files.items())).encode()
        if mode == "tampered":
            files["RUNBOOK.md"] = b"Changed after checksums were generated"
        if mode == "escape":
            files["../escape"] = b"outside"
        path = root / "candidate.zip"
        with zipfile.ZipFile(path, "w") as archive:
            for name, value in files.items():
                archive.writestr(name, value)
        return path

    def test_held_candidate_has_complete_checksum_coverage(self):
        with tempfile.TemporaryDirectory() as directory:
            result = verifier.verify(self.package(Path(directory)))
            self.assertFalse(result["liveAcceptance"])
            self.assertEqual("HELD_NOT_INSTALLED", result["deploymentStatus"])

    def test_corruption_execution_enablement_and_path_escape_are_rejected(self):
        for mode in ["tampered", "enabled", "escape"]:
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                with self.assertRaises(ValueError):
                    verifier.verify(self.package(Path(directory), mode))

    def test_platform_keeps_the_dns_classifier_beside_the_executable_jar(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            main = root / "tantor-server-1.0.0.jar"
            resolver = root / "tantor-server-1.0.0-dns-resolver.jar"
            with zipfile.ZipFile(main, "w") as archive:
                archive.writestr("BOOT-INF/classes/example.class", b"fixture")
            with zipfile.ZipFile(resolver, "w") as archive:
                archive.writestr("META-INF/services/java.net.spi.InetAddressResolverProvider", b"fixture")
            executable, auxiliary = builder.backend_jars(root)
            self.assertEqual(main, executable)
            self.assertEqual([resolver], auxiliary)

    def test_git_snapshot_extraction_rejects_links_and_parent_paths(self):
        for name, link in [("../escape", False), ("linked", True)]:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                data = io.BytesIO()
                with tarfile.open(fileobj=data, mode="w") as archive:
                    member = tarfile.TarInfo(name)
                    if link:
                        member.type = tarfile.SYMTYPE
                        member.linkname = "/etc/passwd"
                    archive.addfile(member, io.BytesIO())
                with self.assertRaises(ValueError):
                    builder.extract(data.getvalue(), Path(directory))


if __name__ == "__main__":
    unittest.main()
