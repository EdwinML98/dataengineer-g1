# Databricks notebook source
import sys
from pathlib import Path

repo_root = str(Path.cwd().parent)
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from src.config import get_spark, load_config
from src.silver import run_silver_transformation

if "dbutils" in globals():
    dbutils.widgets.text("catalog", "macro_peru", "Catálogo")
    dbutils.widgets.text("max_reject_pct", "5.0", "Umbral Quality Gate (%)")
    overrides = {
        "catalog": dbutils.widgets.get("catalog"),
        "max_reject_pct": dbutils.widgets.get("max_reject_pct"),
    }
else:
    overrides = {}

cfg = load_config(overrides)
spark = get_spark(cfg)
res = run_silver_transformation(spark, cfg)
print("Transformación Silver y Quality Gate completados:", res)