from datetime import date

from typer.testing import CliRunner

from scm.cli import app


def _stub(monkeypatch, calls):
    monkeypatch.setattr("scm.cli.preflight", lambda *a, **k: None)
    monkeypatch.setattr("scm.cli.build_spark", lambda *a, **k: None)
    monkeypatch.setattr("scm.cli.publish_day", lambda spark, p, seed, dt, sources: calls.append(dt) or {"pos_sales": 1})


def test_generate_backfills_each_day(monkeypatch):
    calls = []
    _stub(monkeypatch, calls)
    r = CliRunner().invoke(app, ["generate", "--profile", "tiny", "--start", "2026-01-01", "--days", "3"])
    assert r.exit_code == 0, r.output
    assert calls == [date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 3)]
    assert "pos_sales" in r.output


def test_generate_emit_day_single(monkeypatch):
    calls = []
    _stub(monkeypatch, calls)
    r = CliRunner().invoke(app, ["generate", "--profile", "tiny", "--emit-day", "2026-01-15"])
    assert r.exit_code == 0, r.output
    assert calls == [date(2026, 1, 15)]
