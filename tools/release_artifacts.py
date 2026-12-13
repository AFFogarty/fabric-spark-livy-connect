"""Verify the approved SDK, release bundles, and anonymous public downloads."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
from email.parser import BytesParser
from pathlib import Path
from urllib.request import urlopen
from zipfile import BadZipFile, ZipFile

PUBLIC_REPOSITORY = "arshadali-dev/fabric-spark-livy-connect"
PUBLIC_URL = f"https://github.com/{PUBLIC_REPOSITORY}"
SDK_FILENAME = "microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl"
SDK_SHA256 = "dc5cafd1b12a0f83832e2bdd17754ad7eeabd4f4e059c2e3e2960b9114a5529d"
SDK_COMMIT = "949236fd96750f7229e6aa6c485995ce9dbe71cb"


def verify_sdk(path: Path) -> None:
    if path.name != SDK_FILENAME or hashlib.sha256(path.read_bytes()).hexdigest() != SDK_SHA256:
        raise ValueError("SDK artifact does not match the approved source-qualified wheel")
    with ZipFile(path) as archive:
        if archive.testzip() is not None:
            raise ValueError("SDK wheel archive is corrupt")
        metadata = BytesParser().parsebytes(archive.read(
            "microsoft_fabric_livy-0.1.0.dev2.dist-info/METADATA"
        ))
        license_text = archive.read(
            "microsoft_fabric_livy-0.1.0.dev2.dist-info/licenses/LICENSE"
        ).decode("utf-8")
        if (
            metadata["Name"] != "microsoft-fabric-livy"
            or metadata["Version"] != "0.1.0.dev2"
            or "MIT License" not in license_text or "Microsoft" not in license_text
        ):
            raise ValueError("SDK metadata or redistribution notice is invalid")


def verify_bundle(directory: Path, manifest_sha256: str, version: str) -> None:
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:(?:a|b|rc)[0-9]+)?"
                        r"(?:\.post[0-9]+)?(?:\.dev[0-9]+)?", version):
        raise ValueError("Invalid release version")
    manifest = directory / "SHA256SUMS"
    if hashlib.sha256(manifest.read_bytes()).hexdigest() != manifest_sha256:
        raise ValueError("Release manifest changed")
    expected = {
        f"fabric_spark_livy_connect-{version}-py3-none-any.whl",
        f"fabric_spark_livy_connect-{version}.tar.gz",
        SDK_FILENAME,
    }
    if {path.name for path in directory.iterdir()} != expected | {"SHA256SUMS"}:
        raise ValueError("Release bundle must contain exactly two wheels, sdist and manifest")
    seen: set[str] = set()
    for line in manifest.read_text(encoding="utf-8").splitlines():
        match = re.fullmatch(r"([0-9a-f]{64})  ([A-Za-z0-9_.+-]+)", line)
        if match is None:
            raise ValueError("Invalid release checksum entry")
        digest, name = match.groups()
        if name not in expected or name in seen:
            raise ValueError("Unexpected or duplicate release checksum entry")
        if hashlib.sha256((directory / name).read_bytes()).hexdigest() != digest:
            raise ValueError(f"Distribution checksum mismatch: {name}")
        seen.add(name)
    if seen != expected:
        raise ValueError("Release manifest omits a required distribution")
    verify_sdk(directory / SDK_FILENAME)


def verify_handoff(directory: Path, files: dict[str, bytes], version: str) -> None:
    names = (SDK_FILENAME, f"fabric_spark_livy_connect-{version}-py3-none-any.whl")
    if set(files) != {*names, "SHA256SUMS"}:
        raise ValueError("Handoff must contain exactly two wheels and their manifest")
    for name in names:
        if files[name] != (directory / name).read_bytes():
            raise ValueError(f"Handoff differs from validated release: {name}")
    expected = {
        f"{hashlib.sha256((directory / name).read_bytes()).hexdigest()}  {name}"
        for name in names
    }
    manifest = files["SHA256SUMS"].decode("utf-8").splitlines()
    if len(manifest) != 2 or set(manifest) != expected:
        raise ValueError("Handoff manifest must identify exactly the validated wheel pair")


def public_preflight(version: str, directory: Path) -> None:
    # No credentials are sent: these resources must be accessible to external users.
    with urlopen(f"https://api.github.com/repos/{PUBLIC_REPOSITORY}", timeout=30) as response:
        repository = json.load(response)
    if repository.get("private") is not False or repository.get("has_issues") is not True:
        raise ValueError("Public release repository and issue reporting must be enabled")
    with urlopen(
        f"https://api.github.com/repos/{PUBLIC_REPOSITORY}/private-vulnerability-reporting",
        timeout=30,
    ) as response:
        reporting = json.load(response)
    if reporting.get("enabled") is not True:
        raise ValueError("Private vulnerability reporting must be enabled")
    base = f"https://raw.githubusercontent.com/{PUBLIC_REPOSITORY}/v{version}"
    for name in ("README.md", "SUPPORT.md", "SECURITY.md", "LICENSE"):
        with urlopen(f"{base}/{name}", timeout=30) as response:
            if not response.read(1):
                raise ValueError(f"Public release document is empty: {name}")
    for suffix in ("issues", "security/advisories/new"):
        with urlopen(f"{PUBLIC_URL}/{suffix}", timeout=30) as response:
            if response.status != 200:
                raise ValueError(f"Public support/reporting URL is unavailable: {suffix}")
    # Verify public bytes, not just HTTP success or a GitHub file-view page.
    names = (
        SDK_FILENAME, f"fabric_spark_livy_connect-{version}-py3-none-any.whl", "SHA256SUMS",
    )
    files = {}
    for name in names:
        with urlopen(f"{base}/dist/{name}", timeout=30) as response:
            files[name] = response.read()
    verify_handoff(directory, files, version)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    sdk = commands.add_parser("verify-sdk")
    sdk.add_argument("path", type=Path)
    stage = commands.add_parser("stage-sdk")
    stage.add_argument("source", type=Path)
    stage.add_argument("destination", type=Path)
    bundle = commands.add_parser("verify-bundle")
    bundle.add_argument("directory", type=Path)
    bundle.add_argument("--manifest-sha256", required=True)
    bundle.add_argument("--version", required=True)
    handoff = commands.add_parser("verify-handoff")
    handoff.add_argument("directory", type=Path)
    handoff.add_argument("handoff", type=Path)
    handoff.add_argument("--version", required=True)
    public = commands.add_parser("public-preflight")
    public.add_argument("directory", type=Path)
    public.add_argument("--version", required=True)
    args = parser.parse_args()
    try:
        if args.command == "verify-sdk":
            verify_sdk(args.path)
        elif args.command == "stage-sdk":
            source = args.source / SDK_FILENAME
            verify_sdk(source)
            shutil.copyfile(source, args.destination / SDK_FILENAME)
        elif args.command == "verify-bundle":
            verify_bundle(args.directory, args.manifest_sha256, args.version)
        elif args.command == "verify-handoff":
            files = {path.name: path.read_bytes() for path in args.handoff.iterdir()}
            verify_handoff(args.directory, files, args.version)
        else:
            public_preflight(args.version, args.directory)
    except (OSError, ValueError, KeyError, BadZipFile) as error:
        parser.exit(1, f"Release verification failed: {error}\n")
    print(f"Release verification passed: {args.command}")


if __name__ == "__main__":
    main()
