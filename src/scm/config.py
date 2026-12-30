"""YAML config loading with ${VAR} / ${VAR:-default} environment interpolation."""
import os
from dataclasses import dataclass
import re
from pathlib import Path

import yaml

_VAR = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


def _interpolate(value):
    if isinstance(value, str):
        return _VAR.sub(lambda m: os.environ.get(m.group(1), m.group(2) or ""), value)
    if isinstance(value, dict):
        return {k: _interpolate(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_interpolate(v) for v in value]
    return value


def load_yaml(path: str | Path) -> dict:
    with open(path) as f:
        return _interpolate(yaml.safe_load(f) or {})


@dataclass(frozen=True)
class Profile:
    name: str
    n_products: int
    n_stores: int
    n_suppliers: int
    n_warehouses: int
    sales_per_day: int
    pos_per_day: int
    days: int


def pipeline_conf() -> dict:
    from scm import CONF
    return load_yaml(CONF / "pipeline.yaml")


def load_profile(name: str) -> Profile:
    profiles = pipeline_conf()["profiles"]
    if name not in profiles:
        raise ValueError(f"Unknown profile {name!r}; choose one of {sorted(profiles)}")
    return Profile(name=name, **profiles[name])
