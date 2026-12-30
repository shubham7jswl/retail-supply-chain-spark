from pyspark.sql import functions as F

from labs._harness import Variant, run_variants


def _q(s):
    return s.range(100).groupBy((F.col("id") % 3).alias("k")).count()


def test_run_variants_restores_conf_and_reports(spark):
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    res = run_variants(spark, [Variant("a", {"spark.sql.shuffle.partitions": "8"}, _q)])
    assert res[0]["name"] == "a" and res[0]["seconds"] >= 0
    assert spark.conf.get("spark.sql.shuffle.partitions") == "4"


def test_run_variants_unsets_conf_that_was_not_set(spark):
    key = "spark.sql.adaptive.skewJoin.skewedPartitionFactor"
    spark.conf.unset(key)
    default = spark.conf.get(key)
    run_variants(spark, [Variant("a", {key: "2"}, _q)])
    assert spark.conf.get(key) == default


def test_plan_contains_reports_tokens(spark):
    big = lambda s: s.range(1000).join(F.broadcast(s.range(10)), "id")
    res = run_variants(spark, [Variant("bhj", {}, big, look_for=("BroadcastHashJoin", "SortMergeJoin"))],
                       action="collect")
    assert res[0]["plan_contains"] == {"BroadcastHashJoin": True, "SortMergeJoin": False}


def test_warmup_runs_first_variant_once_untimed(spark):
    calls = []

    def build(s):
        calls.append(1)
        return _q(s)
    run_variants(spark, [Variant("a", {}, build), Variant("b", {}, _q)], warmup=True)
    assert len(calls) == 2  # one warm-up + one timed run
    calls.clear()
    run_variants(spark, [Variant("a", {}, build)], warmup=False)
    assert len(calls) == 1
