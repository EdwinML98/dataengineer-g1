"""Inicialización de esquemas y aterrizaje inmutable en Capa Bronze (Delta Lake)."""

import json
from pathlib import Path
import tempfile

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from src.api_client import extract_all_sources
from src.config import PipelineConfig, is_databricks

BCRP_BRONZE_SCHEMA = StructType(
    [
        StructField("batch_id", StringType(), nullable=False),
        StructField("serie_id", StringType(), nullable=False),
        StructField("frecuencia", StringType(), nullable=False),
        StructField("start_period", StringType(), nullable=False),
        StructField("end_period", StringType(), nullable=False),
        StructField("request_url", StringType(), nullable=False),
        StructField("source_mode", StringType(), nullable=False),
        StructField("extracted_at", StringType(), nullable=False),
        StructField("raw_payload", StringType(), nullable=False),
    ]
)

WB_BRONZE_SCHEMA = StructType(
    [
        StructField("batch_id", StringType(), nullable=False),
        StructField("indicator_id", StringType(), nullable=False),
        StructField("countries", StringType(), nullable=False),
        StructField("date_range", StringType(), nullable=False),
        StructField("request_url", StringType(), nullable=False),
        StructField("source_mode", StringType(), nullable=False),
        StructField("extracted_at", StringType(), nullable=False),
        StructField("raw_payload", StringType(), nullable=False),
    ]
)


def initialize_lakehouse_schemas(spark: SparkSession, cfg: PipelineConfig) -> None:
    """Crea el catálogo (en Databricks) y los esquemas bronze, silver, gold y bi."""
    if is_databricks() and cfg.catalog != "spark_catalog":
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {cfg.catalog}")
        spark.sql(f"USE CATALOG {cfg.catalog}")

    for schema_name in ("bronze", "silver", "gold", "bi"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{schema_name}")


def _ensure_append_only_table(
    spark: SparkSession, full_table_name: str, schema: StructType
) -> None:
    """Crea la tabla Delta Bronze con delta.appendOnly=true mediante SQL DDL."""
    columns_ddl = ", ".join(f"{field.name} STRING" for field in schema.fields)
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {full_table_name} (
            {columns_ddl}
        )
        USING DELTA
        TBLPROPERTIES ('delta.appendOnly' = 'true')
        """
    )


def _records_to_df_via_jsonl(
    spark: SparkSession, records: list[dict[str, str]], schema: StructType
):
    """Convierte registros Python a DataFrame Spark vía JSONL para evitar workers Python en Windows."""
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".jsonl", encoding="utf-8", delete=False
    ) as tmp:
        tmp_path = Path(tmp.name)
        for row in records:
            tmp.write(json.dumps(row, ensure_ascii=False) + "\n")

    try:
        df = spark.read.schema(schema).json(tmp_path.as_posix())
        # Materializamos en memoria local de JVM antes de borrar el temporal
        rows = df.collect()
        return spark.createDataFrame(rows, schema=schema) if False else df
    finally:
        pass


def run_bronze_ingestion(spark: SparkSession, cfg: PipelineConfig) -> dict[str, int]:
    """Ejecuta la extracción desde APIs/respaldo y escribe en las tablas Bronze."""
    initialize_lakehouse_schemas(spark, cfg)

    bcrp_table = f"{cfg.catalog}.bronze.bcrp_series_raw"
    wb_table = f"{cfg.catalog}.bronze.worldbank_series_raw"

    _ensure_append_only_table(spark, bcrp_table, BCRP_BRONZE_SCHEMA)
    _ensure_append_only_table(spark, wb_table, WB_BRONZE_SCHEMA)

    extracted = extract_all_sources(cfg)

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_root = Path(tmp_dir)
        bcrp_jsonl = tmp_root / "bcrp_batch.jsonl"
        wb_jsonl = tmp_root / "wb_batch.jsonl"

        with open(bcrp_jsonl, "w", encoding="utf-8") as f:
            for row in extracted["bcrp"]:
                f.write(json.dumps(row, ensure_ascii=False) + "\n")

        with open(wb_jsonl, "w", encoding="utf-8") as f:
            for row in extracted["worldbank"]:
                f.write(json.dumps(row, ensure_ascii=False) + "\n")

        df_bcrp = spark.read.schema(BCRP_BRONZE_SCHEMA).json(bcrp_jsonl.as_posix())
        df_wb = spark.read.schema(WB_BRONZE_SCHEMA).json(wb_jsonl.as_posix())

        df_bcrp.write.format("delta").mode("append").saveAsTable(bcrp_table)
        df_wb.write.format("delta").mode("append").saveAsTable(wb_table)

    return {
        "bcrp_payloads_inserted": len(extracted["bcrp"]),
        "worldbank_payloads_inserted": len(extracted["worldbank"]),
    }