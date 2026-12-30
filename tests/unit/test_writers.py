from scm.io.writers import merge_delta, write_delta


def test_merge_delta_upsert_idempotent(spark, tmp_path):
    p = str(tmp_path / "t")
    merge_delta(spark, spark.createDataFrame([(1, "a"), (2, "b")], "k int, v string"), p, ["k"])
    upd = spark.createDataFrame([(2, "B"), (3, "c")], "k int, v string")
    merge_delta(spark, upd, p, ["k"])
    merge_delta(spark, upd, p, ["k"])
    assert sorted(map(tuple, spark.read.format("delta").load(p).collect())) == [(1, "a"), (2, "B"), (3, "c")]


def test_write_delta_replace_where_only_touches_partition(spark, tmp_path):
    p = str(tmp_path / "t")
    df = spark.createDataFrame([("2026-01-01", 1), ("2026-01-02", 2)], "dt string, v int")
    write_delta(df, p, partition_by=["dt"])
    write_delta(spark.createDataFrame([("2026-01-02", 9)], "dt string, v int"), p,
                partition_by=["dt"], replace_where="dt = '2026-01-02'")
    assert sorted(map(tuple, spark.read.format("delta").load(p).collect())) == [("2026-01-01", 1), ("2026-01-02", 9)]
