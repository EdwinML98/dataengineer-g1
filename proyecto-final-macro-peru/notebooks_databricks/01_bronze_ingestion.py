# Databricks notebook source
import sys
from pathlib import Path

repo_root = str(Path.cwd().parent)
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from src.bronze import run_bronze_ingestion
from src.config import get_spark, load_config

if "dbutils" in globals():
    dbutils.widgets.text("catalog", "macro_peru", "Catálogo")
    dbutils.widgets.text("start_date", "2022-01-01", "Fecha Inicio (YYYY-MM-DD)")
    dbutils.widgets.text("end_date", "2026-12-04", "Fecha Fin (YYYY-MM-DD)")
    dbutils.widgets.dropdown("source_mode", "auto", ["auto", "api", "backup"], "Modo de Fuente")
    overrides = {
        "catalog": dbutils.widgets.get("catalog"),
        "start_date": dbutils.widgets.get("start_date"),
        "end_date": dbutils.widgets.get("end_date"),
        "source_mode": dbutils.widgets.get("source_mode"),
    }
else:
    overrides = {}

cfg = load_config(overrides)
spark = get_spark(cfg)
res = run_bronze_ingestion(spark, cfg)
print("Ingesta Bronze completada:", res)