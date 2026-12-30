import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _dry(*args):
    return subprocess.run(["make", "-n", *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout


def test_seed_uses_profile_days_by_default():
    assert "--days" not in _dry("seed", "PROFILE=medium")


def test_seed_passes_explicit_days():
    assert "--days 3" in _dry("seed", "PROFILE=tiny", "DAYS=3")
