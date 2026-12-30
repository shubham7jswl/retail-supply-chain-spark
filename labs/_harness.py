"""Shared lab harness: run the same query under different settings, show plans and timings side by side."""
import argparse
import contextlib
import io
import time
from dataclasses import dataclass, field
from typing import Callable

from pyspark.sql import DataFrame, SparkSession

LAKE = "s3a://lake"


@dataclass
class Variant:
    name: str
    conf: dict[str, str]
    build: Callable[[SparkSession], DataFrame]
    look_for: tuple[str, ...] = field(default_factory=tuple)


def plan_string(df: DataFrame, mode: str = "formatted") -> str:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode)
    return buf.getvalue()


def timed(label: str, fn: Callable[[], object]) -> float:
    t0 = time.perf_counter()
    fn()
    secs = time.perf_counter() - t0
    print(f"  {label}: {secs:.2f}s")
    return secs


def _apply(spark: SparkSession, conf: dict[str, str]) -> dict[str, str]:
    # Remember which keys were explicitly set (restore them) vs. defaulted (unset them afterwards).
    saved = {k: spark.conf.get(k) for k in conf if _is_set(spark, k)}
    for k, val in conf.items():
        spark.conf.set(k, str(val))
    return saved


def _restore(spark: SparkSession, conf: dict[str, str], saved: dict[str, str]) -> None:
    for k in conf:
        if k in saved:
            spark.conf.set(k, saved[k])
        else:
            spark.conf.unset(k)


def run_variants(spark: SparkSession, variants: list[Variant], action: str = "noop",
                 show_plan: bool = True, warmup: bool = True) -> list[dict]:
    """action="noop": write to the noop sink (executes everything, keeps nothing); plan shown is the initial one.
    action="collect": collect the (small) result; the plan shown afterwards is AQE's *final* plan.
    warmup: run the first variant once, untimed, so it doesn't pay for JVM warm-up and file listing."""
    if warmup and variants:
        saved = _apply(spark, variants[0].conf)
        try:
            variants[0].build(spark).write.format("noop").mode("overwrite").save()
        finally:
            _restore(spark, variants[0].conf, saved)
    results = []
    for v in variants:
        saved = _apply(spark, v.conf)
        try:
            df = v.build(spark)
            print(f"\n=== {v.name}  {v.conf or ''}")
            t0 = time.perf_counter()
            if action == "collect":
                df.collect()
            else:
                df.write.format("noop").mode("overwrite").save()
            secs = time.perf_counter() - t0
            plan = plan_string(df)
            if show_plan:
                print(plan)
            results.append({"name": v.name, "seconds": secs,
                            "plan_contains": {tok: tok in plan for tok in v.look_for}})
        finally:
            _restore(spark, v.conf, saved)
    print_table(results)
    return results


def _is_set(spark: SparkSession, key: str) -> bool:
    return spark._jsparkSession.sessionState().conf().contains(key)


def print_table(results: list[dict]) -> None:
    print("\n" + "-" * 72)
    print(f"{'variant':<40}{'seconds':>10}  plan")
    for r in results:
        found = ", ".join(f"{k}={'yes' if v else 'no'}" for k, v in r["plan_contains"].items())
        print(f"{r['name']:<40}{r['seconds']:>10.2f}  {found}")
    print("-" * 72)


def lab_args(doc: str) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=doc, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--smoke", action="store_true", help="quick run on whatever data exists (CI)")
    return ap.parse_args()


def lab_spark(app: str) -> SparkSession:
    from scm.session import build_spark
    return build_spark(app, overrides={"spark.ui.enabled": "true"})
