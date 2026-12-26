#!/usr/bin/env python3
"""Create a source release and optional native bundles from local build artifacts."""

import argparse
import gzip
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tarfile
from tempfile import TemporaryDirectory


ROOT = Path(__file__).resolve().parents[1]
TARGETS = ("aarch64-apple-darwin", "aarch64-unknown-linux-gnu")
TREE_EXTENSIONS = {
    "src": {".rs"},
    "tests": {".rs"},
    "examples": {".rs"},
    "scripts": {".py", ".sh"},
    "docs": {".md", ".png", ".csv", ".json"},
    "benchmarks": {".java", ".patch"},
}


def source_files():
    files = {
        name: ROOT / name for name in (
            ".github/workflows/ci.yml", ".gitignore", "Cargo.toml", "Cargo.lock", "LICENSE", "README.md",
        )
    }
    for directory, extensions in TREE_EXTENSIONS.items():
        for path in (ROOT / directory).rglob("*"):
            if path.is_file() and path.suffix in extensions:
                member = path.relative_to(ROOT)
                if member.parts[:2] != ("docs", "source"):
                    files[member.as_posix()] = path
    return files


def cargo_metadata(*args):
    return json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--offline", "--format-version", "1", *args],
        cwd=ROOT,
    ))


def version():
    return next(package["version"] for package in cargo_metadata("--no-deps")["packages"]
                if Path(package["manifest_path"]) == ROOT / "Cargo.toml")


def dependency_notices(target):
    flags = ["--features", "uring"] if target.endswith("linux-gnu") else []
    files = {}
    for package in cargo_metadata("--filter-platform", target, *flags)["packages"]:
        if package["source"] is None:
            continue
        directory = Path(package["manifest_path"]).parent
        notices = {path for path in directory.iterdir() if path.is_file()
                   and path.name.upper().startswith(("LICENSE", "COPYING", "NOTICE"))}
        if package["license_file"]:
            notices.add(directory / package["license_file"])
        if not notices:
            raise FileNotFoundError(f"no license files found in {directory}")
        for notice in notices:
            files[f"licenses/{package['name']}-{package['version']}/{notice.name}"] = notice
    return files


def write_archive(output, name, files):
    path = output / f"{name}.tar.gz"
    with path.open("xb") as target:
        with gzip.GzipFile(fileobj=target, filename="", mode="wb", mtime=0) as compressed:
            with tarfile.open(fileobj=compressed, mode="w|", format=tarfile.PAX_FORMAT) as archive:
                for member, source in sorted(files.items()):
                    if not source.is_file():
                        raise FileNotFoundError(source)
                    item = tarfile.TarInfo(f"{name}/{member}")
                    item.mode = 0o755 if member.endswith(".sh") or member == "bin/kvraft" else 0o644
                    item.size = source.stat().st_size
                    with source.open("rb") as data:
                        archive.addfile(item, data)
    return path


def bundle_binary(spec):
    target, separator, path = spec.partition("=")
    binary = Path(path).resolve()
    if not separator or target not in TARGETS or not binary.is_file():
        raise argparse.ArgumentTypeError("use TARGET=/path/to/kvraft with a supported ARM64 target")
    with binary.open("rb") as handle:
        header = handle.read(20)
    valid = {
        "aarch64-apple-darwin": header[:8] == bytes.fromhex("cffaedfe0c000001"),
        "aarch64-unknown-linux-gnu": (
            header[:6] == b"\x7fELF\x02\x01" and header[18:20] == b"\xb7\x00"
        ),
    }
    if not valid[target]:
        raise argparse.ArgumentTypeError(f"{binary} does not match {target}")
    return target, binary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for archives and checksums")
    parser.add_argument("--binary", action="append", default=[], type=bundle_binary,
                        metavar="TARGET=PATH", help="add a verified native executable bundle")
    parser.add_argument("--evidence", action="append", default=[], type=Path,
                        help="include a verification JSON file or log by basename")
    options = parser.parse_args()
    if len(dict(options.binary)) != len(options.binary):
        parser.error("each native target can be supplied once")
    evidence = {}
    for path in options.evidence:
        if not path.is_file() or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*\.(json|log)", path.name):
            parser.error(f"expected a verification .json or .log file: {path}")
        member = f"verification/{path.name}"
        if member in evidence:
            parser.error(f"duplicate verification filename: {path.name}")
        evidence[member] = path

    prefix = f"p3-kvraft-v{version()}"
    destination = options.output.absolute()
    if destination.exists() or destination.is_symlink():
        parser.error(f"output already exists: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    source = source_files()
    runtime = {name: path for name, path in source.items()
               if name in {"LICENSE", "README.md", "Cargo.lock"}
               or name.split("/")[0] in {"docs", "scripts", "benchmarks"}}
    contents = [(f"{prefix}-source", source | evidence)]
    for target, binary in options.binary:
        files = runtime | evidence | dependency_notices(target) | {"bin/kvraft": binary}
        contents.append((f"{prefix}-{target}", files))

    with TemporaryDirectory(dir=destination.parent, prefix=".p3-release-") as temp:
        staging = Path(temp) / destination.name
        staging.mkdir()
        archives = [write_archive(staging, name, files) for name, files in contents]
        checksums = []
        for path in sorted(archives):
            sha256 = hashlib.sha256()
            with path.open("rb") as archive:
                for chunk in iter(lambda: archive.read(1024 * 1024), b""):
                    sha256.update(chunk)
            checksums.append(f"{sha256.hexdigest()}  {path.name}\n")
        (staging / "SHA256SUMS").write_text("".join(checksums))
        staging.rename(destination)
    print("".join(checksums), end="")



if __name__ == "__main__":
    main()
