"""Row-level expectations. Failing rows go to a quarantine table instead of the lake."""
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from scm.io.readers import CORRUPT


@dataclass(frozen=True)
class Rule:
    name: str
    expr: str  # SQL boolean, true for good rows; NULL counts as a failure


RULES: dict[str, list[Rule]] = {
    "pos_sales": [Rule("qty_positive", "qty > 0"), Rule("product_not_null", "product_id is not null"),
                  Rule("store_not_null", "store_id is not null")],
    "shipments": [Rule("event_id_not_null", "event_id is not null"),
                  Rule("event_type_valid", "event_type in ('shipped', 'delivered')"),
                  Rule("qty_non_negative", "qty >= 0")],
    "inventory_snapshots": [Rule("on_hand_non_negative", "on_hand >= 0"),
                            Rule("keys_not_null", "warehouse_id is not null and product_id is not null")],
    "products": [Rule("product_id_not_null", "product_id is not null")],
    "suppliers": [Rule("supplier_id_not_null", "supplier_id is not null")],
    "purchase_orders": [Rule("promised_after_order", "promised_date >= order_date")],
    "po_lines": [Rule("ordered_qty_positive", "ordered_qty > 0")],
}


def apply_expectations(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame]:
    checks = [F.when(F.coalesce(F.expr(r.expr), F.lit(False)), F.lit(None)).otherwise(F.lit(r.name))
              for r in rules]
    failed = F.filter(F.array(*checks), lambda x: x.isNotNull()) if checks else F.array().cast("array<string>")
    if CORRUPT in df.columns:
        failed = F.when(F.col(CORRUPT).isNotNull(), F.array(F.lit("parse_error"))).otherwise(failed)
    tagged = df.withColumn("_failed_rules", failed)
    good = tagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    if CORRUPT in df.columns:
        good = good.drop(CORRUPT)
    bad = tagged.filter(F.size("_failed_rules") > 0)
    return good, bad
