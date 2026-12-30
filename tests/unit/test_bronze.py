from datetime import date

from scm.bronze.ingest import ingest
from tests.unit.conftest import make_inventory_fixture


def test_ingest_rerun_is_idempotent(spark, tmp_path):
    src = make_inventory_fixture(tmp_path)
    lake = str(tmp_path / "lake")
    r1 = ingest(spark, "inventory_snapshots", date(2026, 1, 1), src, lake=lake)
    r2 = ingest(spark, "inventory_snapshots", date(2026, 1, 1), src, lake=lake)
    assert r1 == r2 == {"rows": 2, "quarantined": 1}
    bronze = spark.read.format("delta").load(f"{lake}/bronze/inventory_snapshots")
    assert bronze.count() == 2
    assert {"_ingest_ts", "_source", "_file", "dt"} <= set(bronze.columns)
    assert spark.read.format("delta").load(f"{lake}/bronze/_quarantine/inventory_snapshots").count() == 1
