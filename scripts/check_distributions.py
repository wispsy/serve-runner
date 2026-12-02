"""Validate metadata, then exercise isolated wheel and source installations."""

import email
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import zipfile

root = Path(__file__).resolve().parents[1]
project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
artifacts = sorted([*(root / "dist").glob("*.whl"), *(root / "dist").glob("*.tar.gz")])
assert len(artifacts) == 2, "Expected exactly one wheel and one source distribution"
assert sum(p.suffix == ".whl" for p in artifacts) == 1
assert sum(p.name.endswith(".tar.gz") for p in artifacts) == 1

for artifact in artifacts:
    if artifact.suffix == ".whl":
        with zipfile.ZipFile(artifact) as archive:
            metadata = archive.read(next(n for n in archive.namelist() if n.endswith(".dist-info/METADATA")))
    else:
        with tarfile.open(artifact) as archive:
            names = archive.getnames()
            assert any(n.endswith("/LICENSE") for n in names)
            assert any("/tests/" in n for n in names)
            metadata = archive.extractfile(next(n for n in names if n.endswith("/PKG-INFO"))).read()
    parsed = email.message_from_bytes(metadata)
    assert parsed["Name"] == project["name"]
    assert parsed["Version"] == project["version"]
    assert parsed["Requires-Python"] == project["requires-python"]
    assert parsed["License-Expression"] == "MIT"
    assert not parsed.get_all("Requires-Dist"), "Base installation must have no runtime dependencies"
    assert parsed.get_payload().strip(), "Long description is empty"
    with tempfile.TemporaryDirectory(prefix="serve-installed-") as directory:
        env = Path(directory) / "env"
        python = env / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        subprocess.run(["uv", "venv", str(env), "--python", sys.executable], check=True)
        subprocess.run(["uv", "pip", "install", "--python", str(python), str(artifact)], check=True)
        subprocess.run(["uv", "pip", "check", "--python", str(python)], check=True)
        subprocess.run([str(python), "-I", str(root / "scripts/smoke_installed.py")], cwd=directory, check=True)
        for pattern in ("test_ipc.py", "test_jobs.py", "test_worker_profile.py",
                        "test_public_api.py", "test_restoration.py", "test_connectivity.py"):
            subprocess.run([str(python), "-I", "-W", "error", "-m", "unittest", "discover", "-s", str(root / "tests"), "-p", pattern, "-v"], cwd=directory, check=True, env={k: v for k, v in os.environ.items() if k != "PYTHONPATH"})
        executable = env / ("Scripts" if os.name == "nt" else "bin") / project["name"]
        subprocess.run([str(executable), "--help"], cwd=directory, check=True, stdout=subprocess.DEVNULL)
    print(f"Verified installed {artifact.name}", flush=True)
