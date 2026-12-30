from datetime import date

import pytest

from scm.config import load_profile
from scm.generate.dims import gen_suppliers
from scm.generate.publish import publish_day
from scm.io.readers import load_sources, path_exists, read_source
from tests.integration.conftest import it_sources


@pytest.mark.integration
def test_it_sources_never_touch_user_data():
    real, it = load_sources(), it_sources()
    for name in real:
        assert real[name].get("path") != it[name].get("path") or real[name].get("url") != it[name].get("url")


@pytest.mark.integration
def test_publish_day_tiny(s3spark):
    sources = it_sources()
    counts = publish_day(s3spark, load_profile("tiny"), 42, date(2026, 1, 1), sources)
    assert set(counts) >= {"suppliers", "products", "stores", "warehouses", "purchase_orders", "po_lines",
                           "pos_sales", "shipments", "inventory_snapshots"}
    assert all(v > 0 for k, v in counts.items() if k != "shipments")  # no shipment lands on day 1
    assert path_exists(s3spark, "s3a://raw/_it/pos_sales/dt=2026-01-01")
    assert read_source(s3spark, "pos_sales", date(2026, 1, 1), sources).count() == counts["pos_sales"]


@pytest.mark.integration
def test_publish_day_is_idempotent_for_purchase_orders(s3spark):
    sources = it_sources()
    publish_day(s3spark, load_profile("tiny"), 42, date(2026, 1, 1), sources)
    publish_day(s3spark, load_profile("tiny"), 42, date(2026, 1, 1), sources)
    po = read_source(s3spark, "purchase_orders", date(2026, 1, 1), sources)
    assert po.count() == load_profile("tiny").pos_per_day


@pytest.mark.integration
def test_dimension_snapshot_is_as_of_date(s3spark):
    # review finding: Postgres held only the latest day's dims, so every bronze snapshot showed today's values
    p, sources = load_profile("tiny"), it_sources()
    for d in (1, 2, 3, 4, 5, 6):
        publish_day(s3spark, p, 42, date(2026, 1, d), sources)
    for d in (2, 6):
        got = {r.supplier_id: r.lead_time_days for r in read_source(s3spark, "suppliers", date(2026, 1, d), sources).collect()}
        want = {r.supplier_id: r.lead_time_days for r in gen_suppliers(s3spark, p, 42, date(2026, 1, d)).collect()}
        assert got == want
