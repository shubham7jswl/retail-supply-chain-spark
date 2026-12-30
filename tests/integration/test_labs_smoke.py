import subprocess
import sys
from pathlib import Path

import pytest

LABS = sorted(Path(__file__).resolve().parents[2].joinpath("labs").glob("0*_*.py"))


@pytest.fixture(scope="module")
def lake_ready(s3spark):
    from scm.io.readers import path_exists
    if not path_exists(s3spark, "s3a://lake/silver/pos_sales/_delta_log"):
        pytest.skip("lake is empty — run 'make seed' and 'make backfill' first")


@pytest.mark.integration
@pytest.mark.parametrize("lab", LABS, ids=lambda p: p.stem)
def test_lab_smoke(lake_ready, lab):
    r = subprocess.run([sys.executable, str(lab), "--smoke"], capture_output=True, text=True, timeout=900)
    assert r.returncode == 0, r.stderr[-3000:]
    if lab.stem.startswith("01_"):
        assert "SortMergeJoin" in r.stdout and "BroadcastHashJoin" in r.stdout
    assert "variant" in r.stdout  # comparison table printed
    if lab.stem.startswith("02_"):  # review finding: AQE must actually detect the skew
        assert any("AQE skew-join on" in line and "skew=true=yes" in line for line in r.stdout.splitlines())
    if lab.stem.startswith("06_"):  # review finding: Z-order must let the lookup skip files
        import re
        m = re.search(r"files read by lookup: (\d+) -> (\d+)", r.stdout)
        assert m and int(m.group(2)) < int(m.group(1)), r.stdout[-2000:]
