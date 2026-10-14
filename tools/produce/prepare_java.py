#!/usr/bin/env python3
"""Prepare the exact Kafka3.4 producer dependencies; print their classpath.

Hashes match the independently qualified client artifacts. A missing/downloaded
artifact never becomes an optional test skip. This runs outside broker shards.
"""
import argparse
import hashlib
import os
from pathlib import Path
import urllib.request

# One authoritative artifact/version/hash list is shared with Rust preflight.
ARTIFACTS = tuple((artifact, digest) for digest, artifact in
                  (line.split() for line in Path(__file__).with_name("java-artifacts.sha256").read_text().splitlines()))
assert len(ARTIFACTS) == 3
MAX_ARTIFACT_BYTES = 16 * 1024 * 1024


def prepare(output):
    output.mkdir(parents=True, exist_ok=True)
    paths = []
    for artifact, expected in ARTIFACTS:
        path = output.resolve() / Path(artifact).name
        if path.exists():
            if path.stat().st_size > MAX_ARTIFACT_BYTES:
                raise ValueError(f"oversized cached artifact: {path}")
            data = path.read_bytes()
        else:
            with urllib.request.urlopen("https://repo.maven.apache.org/maven2/" + artifact, timeout=30) as response:
                data = response.read(MAX_ARTIFACT_BYTES + 1)
        if len(data) > MAX_ARTIFACT_BYTES or hashlib.sha256(data).hexdigest() != expected:
            raise ValueError(f"pinned artifact hash mismatch: {artifact}")
        if not path.exists():
            path.write_bytes(data)
        paths.append(str(path))
    return os.pathsep.join(paths)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    print(prepare(args.output))


if __name__ == "__main__":
    main()
