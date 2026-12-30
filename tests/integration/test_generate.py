from datetime import date

import pytest

from scm.config import load_profile
from scm.generate.publish import publish_day
from scm.io.readers import load_sources, read_source


@pytest.mark.integration
def test_publish_day_tiny(s3spark):
    sources = load_sources()
    counts = publish_day(s3spark, load_profile("tiny"), 42, date(2026, 1, 1), sources)
    assert set(counts) >= {"suppliers", "products", "stores", "warehouses", "purchase_orders", "po_lines",
                           "pos_sales", "shipments", "inventory_snapshots"}
    assert all(v > 0 for k, v in counts.items() if k != "shipments")  # no shipment lands on day 1
    assert read_source(s3spark, "pos_sales", date(2026, 1, 1), sources).count() == counts["pos_sales"]


@pytest.mark.integration
def test_publish_day_is_idempotent_for_purchase_orders(s3spark):
    sources = load_sources()
    publish_day(s3spark, load_profile("tiny"), 42, date(2026, 1, 1), sources)
    publish_day(s3spark, load_profile("tiny"), 42, date(2026, 1, 1), sources)
    po = read_source(s3spark, "purchase_orders", date(2026, 1, 1), sources)
    assert po.count() == load_profile("tiny").pos_per_day
