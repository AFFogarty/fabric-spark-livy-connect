import hashlib
import io
import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from tools import release_artifacts as release

ROOT = Path(__file__).resolve().parents[1]


def bundle(tmp_path: Path, version: str = "1.0.0") -> tuple[Path, str]:
    for name in (
        f"fabric_spark_livy_connect-{version}-py3-none-any.whl",
        f"fabric_spark_livy_connect-{version}.tar.gz",
    ):
        (tmp_path / name).write_bytes(b"fixture")
    (tmp_path / release.SDK_FILENAME).write_bytes(
        (ROOT / "dist" / release.SDK_FILENAME).read_bytes()
    )
    return tmp_path, manifest(tmp_path)


def manifest(directory: Path) -> str:
    lines = [
        f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n"
        for path in sorted(directory.iterdir()) if path.name != "SHA256SUMS"
    ]
    path = directory / "SHA256SUMS"
    path.write_bytes("".join(lines).encode("utf-8"))
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.mark.parametrize("version", ["1.0.0", "1.0.1.dev1"])
def test_approved_sdk_and_complete_bundle(tmp_path: Path, version: str) -> None:
    directory, digest = bundle(tmp_path, version)
    release.verify_bundle(directory, digest, version)


@pytest.mark.parametrize("change", [None, "line-endings", "manifest", "extra", "missing"])
def test_handoff_requires_exact_wheel_bytes_and_two_entry_manifest(
    tmp_path: Path, change: str | None,
) -> None:
    directory, _ = bundle(tmp_path)
    names = (release.SDK_FILENAME, "fabric_spark_livy_connect-1.0.0-py3-none-any.whl")
    files = {name: (directory / name).read_bytes() for name in names}
    if change == "line-endings":
        files[names[1]] = files[names[1]].replace(b"fixture", b"fixture\r\n")
    files["SHA256SUMS"] = "".join(
        f"{hashlib.sha256(data).hexdigest()}  {name}\n" for name, data in files.items()
    ).encode()
    if change == "manifest":
        files["SHA256SUMS"] += files["SHA256SUMS"]
    elif change == "extra":
        files["unexpected.whl"] = b"extra"
    elif change == "missing":
        del files[names[0]]
    if change:
        with pytest.raises(ValueError):
            release.verify_handoff(directory, files, "1.0.0")
    else:
        release.verify_handoff(directory, files, "1.0.0")


@pytest.mark.parametrize("autocrlf", ["true", "false"])
def test_git_checkout_has_canonical_package_text_and_unchanged_binaries(
    tmp_path: Path, autocrlf: str,
) -> None:
    repository = tmp_path / "source"
    repository.mkdir()
    output = tmp_path / "export"
    output.mkdir()

    def git(*args: str) -> None:
        subprocess.run(["git", "-C", str(repository), *args], check=True, capture_output=True)

    git("init", "--quiet")
    (repository / ".gitattributes").write_bytes((ROOT / ".gitattributes").read_bytes())
    (repository / "example.py").write_bytes(b"print('example')\r\n")
    (repository / "LICENSE").write_bytes(b"MIT License\r\n")
    (repository / "script.cmd").write_bytes(b"@echo off\r\n")
    binary = b"\x00binary\r\nunchanged\xff"
    (repository / "example.whl").write_bytes(binary)
    git("add", "--", ".gitattributes", "example.py", "LICENSE", "script.cmd", "example.whl")
    git("-c", f"core.autocrlf={autocrlf}", "checkout-index", "--all",
        f"--prefix={output}{os.sep}")
    assert (output / "example.py").read_bytes() == b"print('example')\n"
    assert (output / "LICENSE").read_bytes() == b"MIT License\n"
    assert (output / "script.cmd").read_bytes() == b"@echo off\r\n"
    assert (output / "example.whl").read_bytes() == binary


@pytest.mark.parametrize("change", ["bytes", "extra", "missing", "manifest", "version", "sdk"])
def test_invalid_release_bundle_fails_closed(tmp_path: Path, change: str) -> None:
    directory, digest = bundle(tmp_path)
    version = "1.0.0"
    if change == "bytes":
        (directory / "fabric_spark_livy_connect-1.0.0.tar.gz").write_bytes(b"changed")
    elif change == "extra":
        (directory / "extra.whl").write_bytes(b"unexpected")
    elif change == "missing":
        (directory / "fabric_spark_livy_connect-1.0.0.tar.gz").unlink()
    elif change == "manifest":
        (directory / "SHA256SUMS").write_bytes(b"")
    elif change == "version":
        version = "../../other"
    else:
        (directory / release.SDK_FILENAME).write_bytes(b"unapproved")
        digest = manifest(directory)
    with pytest.raises(ValueError):
        release.verify_bundle(directory, digest, version)


@pytest.mark.parametrize("entries", ["duplicate", "omitted", "traversal"])
def test_manifest_requires_exact_nonduplicated_safe_entries(tmp_path: Path, entries: str) -> None:
    directory, _ = bundle(tmp_path)
    path = directory / "SHA256SUMS"
    lines = path.read_text().splitlines()
    if entries == "duplicate":
        lines.append(lines[0])
    elif entries == "omitted":
        lines.pop()
    else:
        lines[0] = f"{'0' * 64}  ../outside.whl"
    path.write_bytes(("\n".join(lines) + "\n").encode())
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    with pytest.raises(ValueError):
        release.verify_bundle(directory, digest, "1.0.0")


@pytest.mark.parametrize("failure", [None, "private", "issues", "reporting", "wheel", "hashes"])
def test_public_preflight_checks_anonymous_availability_and_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str | None,
) -> None:
    directory, _ = bundle(tmp_path)
    seen: list[str] = []

    def fetch(url: str, *, timeout: int) -> Any:
        seen.append(url)
        assert timeout == 30
        if url.endswith("/private-vulnerability-reporting"):
            data = json.dumps({"enabled": failure != "reporting"}).encode()
        elif url == f"https://api.github.com/repos/{release.PUBLIC_REPOSITORY}":
            data = json.dumps({
                "private": failure == "private", "has_issues": failure != "issues",
            }).encode()
        elif url.endswith(".whl"):
            data = (directory / url.rsplit("/", 1)[1]).read_bytes()
            if failure == "wheel":
                data += b"changed"
        elif url.endswith("/SHA256SUMS"):
            data = b"" if failure == "hashes" else "".join(
                f"{hashlib.sha256((directory / name).read_bytes()).hexdigest()}  {name}\n"
                for name in (
                    release.SDK_FILENAME, "fabric_spark_livy_connect-1.0.0-py3-none-any.whl",
                )
            ).encode()
        else:
            data = b"public document"
        response = io.BytesIO(data)
        response.status = 200  # type: ignore[attr-defined]
        return response

    monkeypatch.setattr(release, "urlopen", fetch)
    if failure:
        with pytest.raises(ValueError):
            release.public_preflight("1.0.0", directory)
    else:
        release.public_preflight("1.0.0", directory)
        assert any("/v1.0.0/dist/" in url for url in seen)
        assert "fabric-spark-livy-connect-pr" not in "\n".join(seen)


def workflow(name: str) -> dict[str, Any]:
    return yaml.load(
        (ROOT / ".github" / "workflows" / name).read_text(encoding="utf-8"),
        Loader=yaml.BaseLoader,
    )


def test_sdk_is_required_by_shared_release_validation_without_private_tokens() -> None:
    validation = workflow("validation.yml")
    jobs = validation["jobs"]
    sdk = jobs["offline"]
    assert sdk["env"]["FABRIC_CONNECT_REQUIRE_SDK_TESTS"] == "1"
    assert sdk["strategy"]["matrix"] == {
        "os": ["ubuntu-latest", "windows-latest"], "python": ["3.11", "3.12", "3.13"],
    }
    text = json.dumps(validation)
    assert "stage-sdk dist ci-dist" in text
    assert "verify-handoff ci-dist dist" in text
    assert "verify-handoff checkout-dist dist" in text
    assert "python -m build --outdir checkout-dist" in text
    assert release.SDK_FILENAME in text
    assert "SDK_REPO_READ_TOKEN" not in text
    assert "git clone" not in text
    assert "import microsoft.fabric.livy" in text
    audit = json.dumps(jobs["audit"])
    assert release.SDK_FILENAME in audit and "httpcore==" in audit and "httpx==" in audit
    assert "microsoft[-_]fabric[-_]livy" in audit
    assert "install" in json.dumps(jobs["custom"])
    for name in ("ci.yml", "sdk-validation.yml", "release.yml"):
        assert workflow(name)["jobs"]["validate"]["uses"] == "./.github/workflows/validation.yml"


def test_publication_requires_public_repo_approval_and_exact_validated_bundle() -> None:
    release_flow = workflow("release.yml")
    source = release_flow["jobs"]["source"]
    assert release.PUBLIC_REPOSITORY in source["if"] and "refs/heads/main" in source["if"]
    assert release_flow["on"]["workflow_dispatch"]["inputs"][
        "sdk-redistribution-approved"
    ]["default"] == "false"
    text = json.dumps(release_flow["jobs"]["publish"])
    assert "verify-bundle ci-dist" in text and "public-preflight ci-dist" in text
    assert "verify-handoff ci-dist dist" in text
    assert "ci-publish/" in text
    assert "cp --" in text and "fabric_spark_livy_connect-" in text


def test_public_package_metadata_does_not_link_private_development_repository() -> None:
    import tomllib

    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    assert project["project"]["urls"]["Repository"] == release.PUBLIC_URL
    assert "-pr/" not in json.dumps(project["tool"]["hatch"]["metadata"])
    assert project["build-system"]["requires"] == [
        "hatchling==1.33.0", "hatch-fancy-pypi-readme==25.1.0",
    ]
