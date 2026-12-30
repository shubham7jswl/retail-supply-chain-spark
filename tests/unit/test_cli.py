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


def _stub_run(monkeypatch, run_day):
    monkeypatch.setattr("scm.cli.preflight", lambda *a, **k: None)
    monkeypatch.setattr("scm.cli.build_spark", lambda *a, **k: None)
    monkeypatch.setattr("scm.cli.run_day", run_day)


def test_run_missing_date_clear_error(monkeypatch):
    from scm.io.readers import SourceMissing

    def boom(*a, **k):
        raise SourceMissing("pos_sales", date(2030, 1, 1), "s3a://raw/pos_sales/dt=2030-01-01")
    _stub_run(monkeypatch, boom)
    r = CliRunner().invoke(app, ["run", "--date", "2030-01-01"])
    assert r.exit_code == 1
    assert "No source data for pos_sales on 2030-01-01 at s3a://raw/pos_sales/dt=2030-01-01" in r.output
    assert "Traceback" not in r.output


def test_run_services_down_clear_error(monkeypatch):
    from scm.session import ServiceUnavailable

    def down(*a, **k):
        raise ServiceUnavailable("Cannot reach MinIO at http://localhost:9000 — run 'make up'")
    monkeypatch.setattr("scm.cli.preflight", down)
    r = CliRunner().invoke(app, ["run", "--date", "2026-01-05"])
    assert r.exit_code == 1 and "run 'make up'" in r.output


def test_run_passes_layers(monkeypatch):
    seen = []
    _stub_run(monkeypatch, lambda spark, dt, layers, **k: seen.append((dt, layers)) or {})
    r = CliRunner().invoke(app, ["run", "--date", "2026-01-05", "--layers", "bronze,silver"])
    assert r.exit_code == 0, r.output
    assert seen == [(date(2026, 1, 5), ["bronze", "silver"])]


def test_backfill_runs_each_day_in_order(monkeypatch):
    seen = []
    _stub_run(monkeypatch, lambda spark, dt, layers, **k: seen.append(dt) or {})
    r = CliRunner().invoke(app, ["backfill", "--from", "2026-01-01", "--to", "2026-01-03"])
    assert r.exit_code == 0, r.output
    assert seen == [date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 3)]


def test_unknown_layer_rejected(monkeypatch):
    _stub_run(monkeypatch, lambda *a, **k: {})
    r = CliRunner().invoke(app, ["run", "--date", "2026-01-05", "--layers", "platinum"])
    assert r.exit_code != 0 and "platinum" in r.output
