import importlib.util
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from zipfile import ZipFile


SCRIPT = Path(__file__).with_name("package-release-assets.py")
SPEC = importlib.util.spec_from_file_location("package_release_assets", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
packaging = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(packaging)
TEST_DUCKDB_VERSION = "v9.8.7"


class PackageReleaseAssetsTests(unittest.TestCase):
    def artifacts(self) -> list[dict]:
        return [
            {
                "id": index,
                "name": f"spanner-{TEST_DUCKDB_VERSION}-extension-{platform}",
                "digest": f"sha256:{index:064x}",
                "size_in_bytes": 1024,
                "expired": False,
            }
            for index, platform in enumerate(packaging.PLATFORMS, start=1)
        ]

    def run_preflight(self, artifacts: list[dict]) -> subprocess.CompletedProcess[str]:
        # Exercise the workflow's actual shell and jq, substituting only the API
        # response. A synthetic version catches any leftover literal prefixes.
        workflow = SCRIPT.parent.parent / ".github/workflows/ReleaseAssets.yml"
        source = workflow.read_text()
        start = source.index("          expected=$(")
        fetch = source.index("          artifacts_json=$(gh api", start)
        validate = source.index("          active_artifacts=", fetch)
        end = source.index("          artifact_ids_csv=", validate)
        script = source[start:fetch] + source[validate:end]
        return subprocess.run(
            ["bash", "-euo", "pipefail", "-c", script + '\n printf "%s" "$artifact_ids"'],
            env={
                **os.environ,
                "EXTENSION_NAME": "spanner",
                "DUCKDB_VERSION": TEST_DUCKDB_VERSION,
                "artifacts_json": json.dumps({"artifacts": artifacts}),
            },
            capture_output=True,
            text=True,
        )

    def test_workflow_selects_each_platform_artifact_for_configured_version(self) -> None:
        artifacts = self.artifacts()
        result = self.run_preflight([*reversed(artifacts), {**artifacts[0], "expired": True}])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            json.loads(result.stdout),
            {
                platform: str(index)
                for index, platform in enumerate(packaging.PLATFORMS, 1)
            },
        )

    def test_workflow_rejects_invalid_source_artifacts(self) -> None:
        for field, value in [
            ("id", 2),  # Same ID as the second platform.
            ("id", 0),
            ("id", 1.5),
            ("id", "1"),
            ("size_in_bytes", 0),
            ("size_in_bytes", None),
            ("size_in_bytes", -1),
            ("size_in_bytes", 0.5),
            ("expired", True),
            ("digest", "sha256:1234"),
            ("name", "spanner-v0.1.0-extension-linux_amd64"),
        ]:
            with self.subTest(field=field, value=value):
                artifacts = self.artifacts()
                artifacts[0][field] = value
                result = self.run_preflight(artifacts)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn("Source ", result.stderr)

    def create_inputs(self, root: Path) -> dict[str, bytes]:
        payloads = {}
        for platform in packaging.PLATFORMS:
            payload = f"extension bytes for {platform}".encode()
            payloads[platform] = payload
            artifact = (
                root
                / f"spanner-{TEST_DUCKDB_VERSION}-extension-{platform}"
                / packaging.CANONICAL_FILENAME
            )
            artifact.parent.mkdir(parents=True)
            artifact.write_bytes(payload)
        return payloads

    def test_packages_exact_bytes_under_canonical_name(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            payloads = self.create_inputs(root / "input")
            archives = packaging.package_release_assets(
                root / "input", root / "output", TEST_DUCKDB_VERSION
            )

            self.assertEqual(len(archives), len(packaging.PLATFORMS))
            for platform, archive in zip(packaging.PLATFORMS, archives, strict=True):
                self.assertEqual(
                    archive.name, f"spanner-{TEST_DUCKDB_VERSION}-{platform}.zip"
                )
                with ZipFile(archive) as zip_file:
                    self.assertEqual(
                        zip_file.namelist(), [packaging.CANONICAL_FILENAME]
                    )
                    self.assertEqual(
                        zip_file.read(packaging.CANONICAL_FILENAME), payloads[platform]
                    )

    def test_output_is_deterministic(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            self.create_inputs(root / "input")
            first = packaging.package_release_assets(
                root / "input", root / "first", TEST_DUCKDB_VERSION
            )
            second = packaging.package_release_assets(
                root / "input", root / "second", TEST_DUCKDB_VERSION
            )
            self.assertEqual(
                [archive.read_bytes() for archive in first],
                [archive.read_bytes() for archive in second],
            )

    def test_external_unzip_reads_exact_payload(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            payloads = self.create_inputs(root / "input")
            archives = packaging.package_release_assets(
                root / "input", root / "output", TEST_DUCKDB_VERSION
            )
            archive = archives[0]
            subprocess.run(
                ["unzip", "-t", archive], check=True, capture_output=True
            )
            extracted = subprocess.run(
                ["unzip", "-p", archive, packaging.CANONICAL_FILENAME],
                check=True,
                capture_output=True,
            ).stdout
            self.assertEqual(extracted, payloads[packaging.PLATFORMS[0]])

    def test_rejects_empty_artifact_and_cleans_partial_output(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            self.create_inputs(root / "input")
            empty = (
                root
                / "input"
                / f"spanner-{TEST_DUCKDB_VERSION}-extension-osx_arm64"
                / packaging.CANONICAL_FILENAME
            )
            empty.write_bytes(b"")
            with self.assertRaisesRegex(RuntimeError, "verified artifact is empty"):
                packaging.package_release_assets(
                    root / "input", root / "output", TEST_DUCKDB_VERSION
                )
            self.assertFalse((root / "output").exists())
            self.assertFalse((root / ".output.tmp").exists())

    def test_rejects_missing_platform(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            self.create_inputs(root / "input")
            missing = (
                root
                / "input"
                / f"spanner-{TEST_DUCKDB_VERSION}-extension-osx_arm64"
                / packaging.CANONICAL_FILENAME
            )
            missing.unlink()
            with self.assertRaisesRegex(RuntimeError, "missing verified artifact"):
                packaging.package_release_assets(
                    root / "input", root / "output", TEST_DUCKDB_VERSION
                )
            self.assertFalse((root / "output").exists())
            self.assertFalse((root / ".output.tmp").exists())

    def test_rejects_existing_output_directory(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            self.create_inputs(root / "input")
            (root / "output").mkdir()
            with self.assertRaisesRegex(RuntimeError, "output directory already exists"):
                packaging.package_release_assets(
                    root / "input", root / "output", TEST_DUCKDB_VERSION
                )

    def test_rejects_existing_temporary_output_directory(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            self.create_inputs(root / "input")
            (root / ".output.tmp").mkdir()
            with self.assertRaisesRegex(
                RuntimeError, "temporary output directory already exists"
            ):
                packaging.package_release_assets(
                    root / "input", root / "output", TEST_DUCKDB_VERSION
                )

    def test_rejects_invalid_duckdb_version(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            self.create_inputs(root / "input")
            with self.assertRaisesRegex(RuntimeError, "invalid DuckDB version"):
                packaging.package_release_assets(
                    root / "input", root / "output", "../../unexpected"
                )


if __name__ == "__main__":
    unittest.main()
