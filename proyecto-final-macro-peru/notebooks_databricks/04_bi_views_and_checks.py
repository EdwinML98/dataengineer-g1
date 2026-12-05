# Databricks notebook source
import sys
from pathlib import Path

repo_root = str(Path.cwd().parent)
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from src.bi import run_bi_layer
from src.config import get_spark, load_config

if "dbutils" in globals():
    dbutils.widgets.text("catalog", "macro_peru", "Catálogo")
    overrides = {"catalog": dbutils.widgets.get("catalog")}
else:
    overrides = {}

cfg = load_config(overrides)
spark = get_spark(cfg)
res = run_bi_layer(spark, cfg)
print("Capa BI y 7 Tests de Integridad aprobados:", res)