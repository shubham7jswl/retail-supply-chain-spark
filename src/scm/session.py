"""SparkSession builder (Delta + S3A + JDBC jars) and a service preflight check."""
import socket
from urllib.parse import urlparse

from pyspark.sql import SparkSession

from scm import CONF
from scm.config import load_yaml


class ServiceUnavailable(RuntimeError):
    pass


def build_spark(app_name: str = "scm", overrides: dict[str, str] | None = None,
                use_s3: bool = True) -> SparkSession:
    cfg = load_yaml(CONF / "spark.yaml")
    conf = {"spark.master": cfg["master"],
            "spark.jars.packages": ",".join(cfg["packages"]),
            **cfg["conf"]}
    if use_s3:
        conf.update(cfg["s3"])
    conf.update(overrides or {})
    builder = SparkSession.builder.appName(app_name)
    for k, v in conf.items():
        builder = builder.config(k, str(v))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _reachable(host: str, port: int, timeout: float) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def preflight(endpoint: str, pg_host: str, pg_port: int, timeout: float = 2.0) -> None:
    u = urlparse(endpoint)
    if not _reachable(u.hostname, u.port or 80, timeout):
        raise ServiceUnavailable(f"Cannot reach MinIO at {endpoint} — run 'make up'")
    if not _reachable(pg_host, pg_port, timeout):
        raise ServiceUnavailable(f"Cannot reach Postgres at {pg_host}:{pg_port} — run 'make up'")
