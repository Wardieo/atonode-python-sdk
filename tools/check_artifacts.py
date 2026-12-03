#!/usr/bin/env python3
"""Inspect SDK wheels/sdists without extracting them or printing file contents."""

import argparse
import hashlib
import json
import re
import tarfile
import zipfile
from pathlib import Path, PurePosixPath

SECRET = re.compile(
    rb"(?:exprts|atonode)_(?:sk|dev)_[0-9a-f]{24}_[A-Za-z0-9_-]{43}"
    rb"|AKIA[0-9A-Z]{16}|-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"
)


def inspect(path):
    path = Path(path)
    entries = []
    total = 0
    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as archive:
            for member in archive.infolist():
                if total + member.file_size > 20_000_000 or len(entries) >= 1000:
                    raise ValueError("Artifact exceeds review bounds")
                total += member.file_size
                entries.append((member.filename, archive.read(member)))
    elif path.name.endswith(".tar.gz"):
        with tarfile.open(path, "r:gz") as archive:
            for member in archive:
                if member.issym() or member.islnk():
                    raise ValueError("Links are not allowed in release artifacts")
                if member.isfile():
                    if total + member.size > 20_000_000 or len(entries) >= 1000:
                        raise ValueError("Artifact exceeds review bounds")
                    source = archive.extractfile(member)
                    assert source is not None
                    total += member.size
                    entries.append((member.name, source.read()))
    else:
        raise ValueError("Expected SDK wheel or source archive")
    for name, body in entries:
        parts = PurePosixPath(name).parts
        if (
            PurePosixPath(name).is_absolute()
            or ".." in parts
            or any(
                part
                in (".git", ".storage", "backups", "__pycache__", "offline-test-buffer")
                or part.startswith(".env")
                for part in parts
            )
            or name.endswith((".pyc", ".pem", ".key", ".dump", ".sqlite", ".sqlite3"))
            or SECRET.search(body)
        ):
            raise ValueError(
                "Artifact contains a private path or credential pattern; review locally"
            )
    with path.open("rb") as source:
        digest = hashlib.sha256()
        for block in iter(lambda: source.read(65536), b""):
            digest.update(block)
        checksum = digest.hexdigest()
    return {
        "artifact": path.name,
        "files": len(entries),
        "sha256": checksum,
        "scan": "passed",
        "limits": "Pattern scan only; manual secret and licensing review still required",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archives", nargs="+", type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps([inspect(path) for path in args.archives], indent=2))
    except (OSError, ValueError, tarfile.TarError, zipfile.BadZipFile):
        parser.exit(
            1,
            "SDK artifact review failed; inspect archives locally without publishing them.\n",
        )


if __name__ == "__main__":
    main()
