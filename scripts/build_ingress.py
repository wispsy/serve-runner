"""Build a pinned qualification-only nginx binary without installing a service."""

import argparse
import hashlib
from pathlib import Path
import subprocess
import tarfile
import urllib.request

VERSION = "1.30.8"
SHA256 = "f867314ada32e717b949930859656c48a72dc6657aec598db58af2f98a40e1c1"


def build(directory):
    directory.mkdir(parents=True, exist_ok=True)
    archive = directory / f"nginx-{VERSION}.tar.gz"
    if not archive.exists():
        with urllib.request.urlopen(f"https://nginx.org/download/nginx-{VERSION}.tar.gz", timeout=30) as response:
            archive.write_bytes(response.read(4 * 1024 * 1024))
    if hashlib.sha256(archive.read_bytes()).hexdigest() != SHA256:
        raise ValueError("nginx source digest mismatch")
    source = directory / f"nginx-{VERSION}"
    if not source.exists():
        with tarfile.open(archive) as compressed:
            compressed.extractall(directory, filter="data")
    executable = source / "objs/nginx"
    if not executable.exists():
        with (directory / "build.log").open("w") as log:
            subprocess.run(["./configure", f"--prefix={directory / 'prefix'}", "--without-http_rewrite_module",
                            "--without-http_gzip_module", "--without-http-cache", "--without-pcre"], cwd=source,
                           stdout=log, stderr=subprocess.STDOUT, check=True)
            subprocess.run(["make", "-j2"], cwd=source, stdout=log, stderr=subprocess.STDOUT, check=True)
    return executable


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    print(build(args.directory.resolve()))
