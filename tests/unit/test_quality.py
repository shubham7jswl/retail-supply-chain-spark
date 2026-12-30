from scm.quality import Rule, apply_expectations


def test_bad_rows_quarantined(spark):
    df = spark.createDataFrame([(1, 2), (0, 3)], "qty int, product_id int")
    good, bad = apply_expectations(df, [Rule("qty_pos", "qty > 0")])
    assert good.count() == 1 and bad.first()._failed_rules == ["qty_pos"]


def test_null_fails_rule(spark):
    df = spark.createDataFrame([(None, 2)], "qty int, product_id int")
    good, bad = apply_expectations(df, [Rule("qty_pos", "qty > 0")])
    assert good.count() == 0 and bad.first()._failed_rules == ["qty_pos"]


def test_corrupt_record_is_parse_error_and_dropped_from_good(spark):
    df = spark.createDataFrame([(1, None), (None, "garbage")], "qty int, _corrupt_record string")
    good, bad = apply_expectations(df, [Rule("qty_pos", "qty > 0")])
    assert "_corrupt_record" not in good.columns and good.count() == 1
    assert bad.first()._failed_rules == ["parse_error"]
