#!/usr/bin/env python3
"""Verify a public GitHub Release's published tarballs and Linux musl binaries."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from urllib.parse import quote


MUSL_MACHINES = {
    "aarch64-unknown-linux-musl": "AArch64",
    "x86_64-unknown-linux-musl": "Advanced Micro Devices X86-64",
}
ARCHIVE_SUFFIX = ".tar.gz"
MANIFEST = "SHA256SUMS"
SAFE_NAME = r"[A-Za-z0-9][A-Za-z0-9._+-]*"


def download(url, destination):
    subprocess.run([
        "curl", "--disable", "--fail", "--silent", "--show-error", "--location", "--retry", "3",
        "--proto", "=https", "--proto-redir", "=https", "--max-time", "180",
        "--output", str(destination), url,
    ], check=True)


def github_api(endpoint, *flags):
    result = subprocess.run(
        ["gh", "api", "--hostname", "github.com", *flags, endpoint],
        check=True, stdout=subprocess.PIPE,
    )
    return json.loads(result.stdout)


def release_archives(repository, tag):
    api = f"repos/{repository}/releases"
    release = github_api(f"{api}/tags/{quote(tag, safe='')}")
    if release["tag_name"] != tag or release["draft"]:
        raise ValueError(f"Expected a public release for {tag}")

    names = set()
    pages = github_api(f"{api}/{int(release['id'])}/assets?per_page=100", "--paginate", "--slurp")
    for page in pages:
        for asset in page:
            name = asset["name"]
            if name != MANIFEST and not name.endswith(ARCHIVE_SUFFIX):
                continue
            if not re.fullmatch(SAFE_NAME, name) or name in names:
                raise ValueError(f"Invalid or duplicate release asset name: {name!r}")
            names.add(name)

    targets = {"aarch64-apple-darwin", *MUSL_MACHINES}
    if tag == "v0.3.0-preview":
        targets.update({"aarch64-unknown-linux-gnu", "x86_64-unknown-linux-gnu"})
    required = {MANIFEST, *(f"kbr-{tag}-{target}{ARCHIVE_SUFFIX}" for target in targets)}
    if missing := required - names:
        raise ValueError(f"Missing release assets: {', '.join(sorted(missing))}")
    return names - {MANIFEST}


def read_manifest(path, archives):
    digests = {}
    for number, line in enumerate(path.read_text(encoding="ascii").splitlines(), 1):
        match = re.fullmatch(rf"([0-9a-fA-F]{{64}}) [ *]({SAFE_NAME})", line)
        if match is None:
            raise ValueError(f"Malformed {MANIFEST} entry on line {number}")
        digest, name = match.groups()
        if name in digests:
            raise ValueError(f"Duplicate {MANIFEST} entry: {name}")
        digests[name] = digest.lower()

    missing = sorted(archives - digests.keys())
    extra = sorted(digests.keys() - archives)
    if missing or extra:
        raise ValueError(f"{MANIFEST} differs from published archives (missing {missing}, extra {extra})")
    return digests


def sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def verify_static_elf(binary, machine, label):
    elf = subprocess.run(
        ["readelf", "-hW", "-lW", "-dW", str(binary)],
        check=True, capture_output=True, text=True, env={**os.environ, "LC_ALL": "C"},
    ).stdout
    if not re.search(rf"^\s*Machine:\s+{re.escape(machine)}$", elf, re.MULTILINE):
        raise ValueError(f"{label} does not have the expected ELF architecture ({machine})")
    if not re.search(r"^\s*Class:\s+ELF64$", elf, re.MULTILINE) or not re.search(
        r"^\s+LOAD\s", elf, re.MULTILINE
    ):
        raise ValueError(f"{label} is not a loadable 64-bit ELF binary")
    if re.search(r"^\s*INTERP\s|\(NEEDED\)", elf, re.MULTILINE):
        raise ValueError(f"{label} has an ELF interpreter or shared library dependency")
    print(f"{label}: static ELF ({machine})", flush=True)


def verify_musl(path):
    bundle = path.name.removesuffix(ARCHIVE_SUFFIX)
    machine = next((value for target, value in MUSL_MACHINES.items() if bundle.endswith(f"-{target}")), None)
    if machine is None:
        raise ValueError(f"Unknown musl architecture: {path.name}")

    # Copy only the two regular file members to a scratch file for inspection.
    # Archive paths, links and modes never reach the filesystem.
    with tarfile.open(path, mode="r:gz") as archive:
        members = archive.getmembers()
        for binary in ("kbr", "kafka-broker"):
            name = f"{bundle}/{binary}"
            matches = [member for member in members if member.name == name]
            if len(matches) != 1 or not matches[0].isreg():
                raise ValueError(f"{path.name} must contain one regular file at {name}")
            with archive.extractfile(matches[0]) as source, tempfile.NamedTemporaryFile() as scratch:
                shutil.copyfileobj(source, scratch)
                scratch.flush()
                verify_static_elf(Path(scratch.name), machine, f"{path.name}/{binary}")


def verify_release(repository, tag):
    archives = release_archives(repository, tag)
    base = f"https://github.com/{repository}/releases/download/{quote(tag, safe='')}"
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        manifest = work / MANIFEST
        download(f"{base}/{MANIFEST}", manifest)
        manifest_digest = sha256(manifest)
        for name, expected in sorted(read_manifest(manifest, archives).items()):
            path = work / name
            download(f"{base}/{quote(name, safe='')}", path)
            actual = sha256(path)
            if actual != expected:
                raise ValueError(f"SHA-256 mismatch for {name}: expected {expected}, got {actual}")
            print(f"{name}: SHA-256 verified", flush=True)
            if name.endswith(f"-linux-musl{ARCHIVE_SUFFIX}"):
                verify_musl(path)
    print(f"Verified {len(archives)} published archives for {repository} {tag}")
    return manifest_digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag", help="published GitHub Release tag")
    arguments = parser.parse_args()
    repository = os.environ.get("GITHUB_REPOSITORY", "manojpardeshi/kbr")
    if not re.fullmatch(SAFE_NAME, arguments.tag):
        parser.error("expected a release tag consisting of letters, digits, dots, underscores, pluses or hyphens")
    if not re.fullmatch(r"[A-Za-z0-9-]+/[A-Za-z0-9_.-]+", repository):
        parser.error("expected GITHUB_REPOSITORY in owner/repository format")
    try:
        manifest_digest = verify_release(repository, arguments.tag)
        if output_path := os.environ.get("GITHUB_OUTPUT"):
            with Path(output_path).open("a", encoding="ascii") as output:
                print(f"manifest_sha256={manifest_digest}", file=output)
    except (OSError, ValueError, subprocess.CalledProcessError, tarfile.TarError) as error:
        sys.exit(f"Release verification failed: {error}")


if __name__ == "__main__":
    main()
