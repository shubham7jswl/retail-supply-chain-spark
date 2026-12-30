import pytest

from scm.session import ServiceUnavailable, preflight


def test_delta_roundtrip_local(spark, tmp_path):
    spark.range(3).write.format("delta").save(str(tmp_path / "t"))
    assert spark.read.format("delta").load(str(tmp_path / "t")).count() == 3


def test_preflight_unreachable_message():
    with pytest.raises(ServiceUnavailable, match=r"Cannot reach MinIO at http://127.0.0.1:1 — run 'make up'"):
        preflight("http://127.0.0.1:1", "127.0.0.1", 1, timeout=0.2)
