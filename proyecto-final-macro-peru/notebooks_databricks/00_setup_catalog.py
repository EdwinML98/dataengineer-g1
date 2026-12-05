# Databricks notebook source
import sys
from pathlib import Path

repo_root = str(Path.cwd().parent)
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from src.bronze import initialize_lakehouse_schemas
from src.config import get_spark, load_config

if "dbutils" in globals():
    dbutils.widgets.text("catalog", "macro_peru", "Catálogo Unity Catalog")
    catalog_param = dbutils.widgets.get("catalog")
else:
    catalog_param = None

cfg = load_config({"catalog": catalog_param})
spark = get_spark(cfg)
initialize_lakehouse_schemas(spark, cfg)
print(f"Catálogo '{cfg.catalog}' y esquemas (bronze, silver, gold, bi) listos.")