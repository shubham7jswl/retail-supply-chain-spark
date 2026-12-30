from datetime import date

from scm.silver.scd2 import scd2_merge


def sup_df(spark, rows):
    return spark.createDataFrame(rows, "supplier_id int, lead_time_days int")


def _rows(spark, p):
    return {(r.supplier_id, r.lead_time_days, str(r.valid_from), str(r.valid_to), r.is_current)
            for r in spark.read.format("delta").load(p).collect()}


def test_scd2_change_closes_and_opens(spark, tmp_path):
    p = str(tmp_path / "sup")
    scd2_merge(spark, sup_df(spark, [(1, 5), (2, 7)]), p, "supplier_id", ["lead_time_days"], date(2026, 1, 1))
    scd2_merge(spark, sup_df(spark, [(1, 9), (2, 7)]), p, "supplier_id", ["lead_time_days"], date(2026, 1, 5))
    assert _rows(spark, p) == {(1, 5, "2026-01-01", "2026-01-04", False), (1, 9, "2026-01-05", "None", True),
                               (2, 7, "2026-01-01", "None", True)}


def test_scd2_new_key_inserted_as_current(spark, tmp_path):
    p = str(tmp_path / "sup")
    scd2_merge(spark, sup_df(spark, [(1, 5)]), p, "supplier_id", ["lead_time_days"], date(2026, 1, 1))
    scd2_merge(spark, sup_df(spark, [(1, 5), (3, 4)]), p, "supplier_id", ["lead_time_days"], date(2026, 1, 2))
    assert _rows(spark, p) == {(1, 5, "2026-01-01", "None", True), (3, 4, "2026-01-02", "None", True)}


def test_scd2_rerun_same_day_no_new_rows(spark, tmp_path):
    p = str(tmp_path / "sup")
    u = sup_df(spark, [(1, 9)])
    scd2_merge(spark, u, p, "supplier_id", ["lead_time_days"], date(2026, 1, 5))
    scd2_merge(spark, u, p, "supplier_id", ["lead_time_days"], date(2026, 1, 5))
    assert spark.read.format("delta").load(p).count() == 1


def test_scd2_rerun_of_older_date_does_not_corrupt_history(spark, tmp_path):
    # review finding: merging 01-05 again after 01-08/01-10 made valid_to < valid_from and a stale current row
    p = str(tmp_path / "sup")
    for d, lt in [(1, 5), (5, 5), (8, 9), (10, 9)]:
        scd2_merge(spark, sup_df(spark, [(1, lt)]), p, "supplier_id", ["lead_time_days"], date(2026, 1, d))
    before = _rows(spark, p)
    scd2_merge(spark, sup_df(spark, [(1, 5)]), p, "supplier_id", ["lead_time_days"], date(2026, 1, 5))
    assert _rows(spark, p) == before == {(1, 5, "2026-01-01", "2026-01-07", False), (1, 9, "2026-01-08", "None", True)}
