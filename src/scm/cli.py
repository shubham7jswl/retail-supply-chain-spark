"""`scm` command line: generate data, run the pipeline, backfill."""
import os
import sys
from datetime import date, timedelta
from typing import Optional

import typer

from scm.config import load_profile, pipeline_conf
from scm.generate.publish import publish_day
from scm.io.readers import SourceMissing, load_sources
from scm.session import ServiceUnavailable, build_spark, preflight

app = typer.Typer(add_completion=False, help="Retail supply chain PySpark playground")


@app.callback()
def main():
    """Retail supply chain PySpark playground."""


def _parse(d: str) -> date:
    try:
        return date.fromisoformat(d)
    except ValueError:
        raise typer.BadParameter(f"{d!r} is not a date (YYYY-MM-DD)")


def _preflight() -> None:
    preflight(os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
              os.environ.get("PG_HOST", "localhost"), int(os.environ.get("PG_PORT", "5432")))


def _fail(msg: str) -> None:
    typer.echo(msg, err=True)
    raise typer.Exit(1)


def _print_counts(dt: date, counts: dict) -> None:
    typer.echo(f"\n{dt}")
    for k, v in counts.items():
        typer.echo(f"  {k:<22}{v:>12,}")


@app.command()
def generate(profile: str = typer.Option("tiny", help="tiny | medium | large"),
             start: Optional[str] = typer.Option(None, help="first day to generate (default: start_date in conf)"),
             days: Optional[int] = typer.Option(None, help="number of days (default: the profile's days)"),
             emit_day: Optional[str] = typer.Option(None, help="generate just this one day (incremental practice)"),
             seed: Optional[int] = typer.Option(None, help="generator seed (default: conf seed)")):
    """Generate synthetic data into Postgres, MinIO and data/landing."""
    p = load_profile(profile)
    conf = pipeline_conf()
    seed = conf["seed"] if seed is None else seed
    if emit_day:
        dates = [_parse(emit_day)]
    else:
        first = _parse(start) if start else _parse(str(conf["start_date"]))
        dates = [first + timedelta(days=i) for i in range(days or p.days)]
    try:
        _preflight()
        spark = build_spark("scm-generate")
        sources = load_sources()
        for dt in dates:
            _print_counts(dt, publish_day(spark, p, seed, dt, sources))
    except ServiceUnavailable as e:
        _fail(str(e))


if __name__ == "__main__":
    app()
