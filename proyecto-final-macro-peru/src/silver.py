"""Transformación Bronze -> Silver: limpieza, normalización, calidad y MERGE idempotente."""

from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from src.config import PipelineConfig

BCRP_JSON_SCHEMA = StructType(
    [
        StructField("config", StructType([StructField("title", StringType())])),
        StructField(
            "periods",
            ArrayType(
                StructType(
                    [
                        StructField("name", StringType()),
                        StructField("values", ArrayType(StringType())),
                    ]
                )
            ),
        ),
    ]
)

WB_ITEM_SCHEMA = StructType(
    [
        StructField("countryiso3code", StringType()),
        StructField("country", StructType([StructField("value", StringType())])),
        StructField("indicator", StructType([StructField("id", StringType())])),
        StructField("date", StringType()),
        StructField("value", DoubleType()),
    ]
)


def _normalize_spanish_month_expr(col_expr: F.Column) -> F.Column:
    """Reemplaza meses abreviados en español del BCRP por número de mes (01..12)."""
    replacements = [
        ("Ene", "01"),
        ("Feb", "02"),
        ("Mar", "03"),
        ("Abr", "04"),
        ("May", "05"),
        ("Jun", "06"),
        ("Jul", "07"),
        ("Ago", "08"),
        ("Set", "09"),
        ("Sep", "09"),
        ("Oct", "10"),
        ("Nov", "11"),
        ("Dic", "12"),
    ]
    expr = F.trim(col_expr)
    for es_abbr, num_str in replacements:
        expr = F.regexp_replace(expr, es_abbr, num_str)
    return expr


def _build_series_bounds_df(spark: SparkSession, cfg: PipelineConfig) -> DataFrame:
    """Construye un DataFrame de referencia con rangos válidos por serie desde el catálogo JSON."""
    rows = cfg.series_catalog["bcrp"]["series"]
    values_sql = ", ".join(
        f"('{r['serie_id']}', '{r['nombre']}', '{r['categoria']}', "
        f"'{r['unidad']}', CAST({r['min_valid']} AS DOUBLE), CAST({r['max_valid']} AS DOUBLE))"
        for r in rows
    )
    return spark.sql(
        f"""
        SELECT * FROM VALUES {values_sql}
        AS t(serie_id, serie_nombre, categoria, unidad, min_valid, max_valid)
        """
    )


def _build_wb_bounds_df(spark: SparkSession, cfg: PipelineConfig) -> DataFrame:
    """Construye referencia en JVM con rangos válidos de indicadores del Banco Mundial."""
    rows = cfg.series_catalog["worldbank"]["indicators"]
    values_sql = ", ".join(
        f"('{r['indicator_id']}', '{r['nombre']}', '{r['unidad']}', "
        f"CAST({r['min_valid']} AS DOUBLE), CAST({r['max_valid']} AS DOUBLE))"
        for r in rows
    )
    return spark.sql(
        f"""
        SELECT * FROM VALUES {values_sql}
        AS t(indicator_id, indicator_nombre, unidad, min_valid, max_valid)
        """
    )


def _merge_delta_table(
    spark: SparkSession,
    target_table: str,
    source_df: DataFrame,
    merge_keys: list[str],
) -> dict[str, int]:
    """Ejecuta un MERGE idempotente basado en claves naturales y row_hash."""
    if not spark.catalog.tableExists(target_table):
        source_df.write.format("delta").mode("overwrite").saveAsTable(target_table)
        inserted = source_df.count()
        return {"inserted": inserted, "updated": 0}

    delta_target = DeltaTable.forName(spark, target_table)
    join_cond = " AND ".join(f"target.{k} = source.{k}" for k in merge_keys)

    (
        delta_target.alias("target")
        .merge(source_df.alias("source"), join_cond)
        .whenMatchedUpdateAll(
            condition="target.row_hash <> source.row_hash AND source.extracted_at >= target.extracted_at"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    last_op = delta_target.history(1).select("operationMetrics").collect()[0]["operationMetrics"]
    return {
        "inserted": int(last_op.get("numTargetRowsInserted", 0)),
        "updated": int(last_op.get("numTargetRowsUpdated", 0)),
    }


def run_silver_transformation(spark: SparkSession, cfg: PipelineConfig) -> dict[str, object]:
    """Ejecuta limpieza, calidad, cuarentena y carga idempotente hacia Silver."""
    processed_at = datetime.now(timezone.utc).isoformat()

    # 1. Leer Bronze BCRP y explotar períodos
    df_bcrp_raw = spark.table(f"{cfg.catalog}.bronze.bcrp_series_raw")
    df_bcrp_parsed = (
        df_bcrp_raw.withColumn("parsed", F.from_json(F.col("raw_payload"), BCRP_JSON_SCHEMA))
        .withColumn("period_item", F.explode(F.col("parsed.periods")))
        .select(
            F.col("batch_id"),
            F.col("serie_id"),
            F.col("frecuencia"),
            F.col("extracted_at"),
            F.col("period_item.name").alias("raw_period_name"),
            F.col("period_item.values")[0].alias("raw_value"),
        )
    )

    norm_period = _normalize_spanish_month_expr(F.col("raw_period_name"))
    df_bcrp_norm = df_bcrp_parsed.withColumn("norm_period", norm_period)

    parsed_date = (
        F.when(
            (F.col("frecuencia") == "D") & F.col("norm_period").rlike(r"^\d{2}\.\d{2}\.\d{2}$"),
            F.to_date(F.col("norm_period"), "dd.MM.yy"),
        )
        .when(
            (F.col("frecuencia") == "D") & F.col("norm_period").rlike(r"^\d{2}\.\d{2}\.\d{4}$"),
            F.to_date(F.col("norm_period"), "dd.MM.yyyy"),
        )
        .when(
            (F.col("frecuencia") == "M") & F.col("norm_period").rlike(r"^\d{2}\.\d{2}$"),
            F.to_date(F.concat(F.lit("01."), F.col("norm_period")), "dd.MM.yy"),
        )
        .when(
            (F.col("frecuencia") == "M") & F.col("norm_period").rlike(r"^\d{2}\.\d{4}$"),
            F.to_date(F.concat(F.lit("01."), F.col("norm_period")), "dd.MM.yyyy"),
        )
        .otherwise(F.lit(None).cast("date"))
    )

    df_bounds = _build_series_bounds_df(spark, cfg)

    df_bcrp_evaluated = (
        df_bcrp_norm.join(df_bounds, on="serie_id", how="left")
        .withColumn("fecha", parsed_date)
        .withColumn("raw_value_clean", F.trim(F.col("raw_value")))
        .withColumn(
            "valor",
            F.when(
                F.col("raw_value_clean").isNull() | (F.lower(F.col("raw_value_clean")) == "n.d."),
                F.lit(None).cast(DoubleType()),
            ).otherwise(F.expr("try_cast(raw_value_clean as double)")),
        )
        .withColumn(
            "motivo_rechazo",
            F.when(F.col("serie_id").isNull() | F.col("serie_nombre").isNull(), "serie_no_catalogada")
            .when(F.col("fecha").isNull(), "fecha_invalida")
            .when(F.lower(F.col("raw_value_clean")) == "n.d.", "dato_no_disponible_nd")
            .when(F.col("valor").isNull(), "valor_no_numerico")
            .when(
                (F.col("valor") < F.col("min_valid")) | (F.col("valor") > F.col("max_valid")),
                "fuera_de_rango_fisico",
            )
            .otherwise(F.lit(None)),
        )
    )

    # 2. Leer Bronze Banco Mundial y explotar observaciones
    df_wb_raw = spark.table(f"{cfg.catalog}.bronze.worldbank_series_raw")
    df_wb_items = (
        df_wb_raw.withColumn(
            "data_array_json",
            F.get_json_object(F.col("raw_payload"), "$[1]"),
        )
        .withColumn("items", F.from_json(F.col("data_array_json"), ArrayType(WB_ITEM_SCHEMA)))
        .withColumn("item", F.explode(F.col("items")))
        .select(
            F.col("batch_id"),
            F.col("extracted_at"),
            F.col("item.countryiso3code").alias("pais_id"),
            F.col("item.country.value").alias("pais_nombre_raw"),
            F.col("item.indicator.id").alias("indicator_id"),
            F.expr("try_cast(item.date as int)").alias("anio"),
            F.col("item.value").alias("valor"),
        )
    )

    df_wb_bounds = _build_wb_bounds_df(spark, cfg)
    df_wb_evaluated = df_wb_items.join(df_wb_bounds, on="indicator_id", how="left").withColumn(
        "motivo_rechazo",
        F.when(F.col("pais_id").isNull() | F.col("anio").isNull(), "clave_nula_wb")
        .when(F.col("valor").isNull(), "valor_nulo_wb")
        .when(
            (F.col("valor") < F.col("min_valid")) | (F.col("valor") > F.col("max_valid")),
            "fuera_de_rango_wb",
        )
        .otherwise(F.lit(None)),
    )

    # 3. Consolidar Cuarentena (BCRP + Banco Mundial)
    q_bcrp = df_bcrp_evaluated.filter(F.col("motivo_rechazo").isNotNull()).select(
        F.lit("bcrp_series_raw").alias("tabla_origen"),
        F.concat_ws("|", F.col("serie_id"), F.col("raw_period_name")).alias("clave_natural"),
        F.col("raw_value_clean").alias("valor_crudo"),
        F.col("motivo_rechazo").alias("motivo"),
        F.col("batch_id"),
        F.lit(processed_at).alias("quarantined_at"),
    )
    q_wb = df_wb_evaluated.filter(F.col("motivo_rechazo").isNotNull()).select(
        F.lit("worldbank_series_raw").alias("tabla_origen"),
        F.concat_ws("|", F.col("pais_id"), F.col("indicator_id"), F.col("anio").cast("string")).alias(
            "clave_natural"
        ),
        F.col("valor").cast("string").alias("valor_crudo"),
        F.col("motivo_rechazo").alias("motivo"),
        F.col("batch_id"),
        F.lit(processed_at).alias("quarantined_at"),
    )
    df_quarantine = q_bcrp.unionByName(q_wb)
    df_quarantine.write.format("delta").mode("overwrite").saveAsTable(
        f"{cfg.catalog}.silver.data_quality_quarantine"
    )

    # 4. Quality Gate: evaluar tasa de errores reales (excluyendo 'n.d.' de feriados)
    total_bcrp = df_bcrp_evaluated.count()
    hard_errors_bcrp = df_bcrp_evaluated.filter(
        F.col("motivo_rechazo").isNotNull()
        & (~F.col("motivo_rechazo").isin("dato_no_disponible_nd"))
    ).count()
    reject_pct = (hard_errors_bcrp / total_bcrp * 100.0) if total_bcrp > 0 else 0.0

    if reject_pct > cfg.max_reject_pct:
        raise RuntimeError(
            f"QUALITY GATE FALLIDO: {reject_pct:.2f}% de registros BCRP con errores graves "
            f"(umbral máximo permitido: {cfg.max_reject_pct}%)."
        )

    # 5. Deduplicar y escribir tablas Silver limpias mediante MERGE
    w_bcrp = Window.partitionBy("serie_id", "fecha").orderBy(F.col("extracted_at").desc())

    df_daily_clean = (
        df_bcrp_evaluated.filter(F.col("motivo_rechazo").isNull() & (F.col("frecuencia") == "D"))
        .withColumn("rn", F.row_number().over(w_bcrp))
        .filter(F.col("rn") == 1)
        .select(
            F.col("fecha"),
            F.col("serie_id"),
            F.col("serie_nombre"),
            F.col("categoria"),
            F.col("unidad"),
            F.col("valor"),
            F.sha2(
                F.concat_ws(
                    "|", F.col("fecha").cast("string"), F.col("serie_id"), F.col("valor").cast("string")
                ),
                256,
            ).alias("row_hash"),
            F.col("batch_id"),
            F.col("extracted_at"),
            F.lit(processed_at).alias("updated_at"),
        )
    )

    df_monthly_clean = (
        df_bcrp_evaluated.filter(F.col("motivo_rechazo").isNull() & (F.col("frecuencia") == "M"))
        .withColumn("rn", F.row_number().over(w_bcrp))
        .filter(F.col("rn") == 1)
        .select(
            F.col("fecha").alias("periodo_fecha"),
            F.date_format(F.col("fecha"), "yyyy-MM").alias("anio_mes"),
            F.col("serie_id"),
            F.col("serie_nombre"),
            F.col("categoria"),
            F.col("unidad"),
            F.col("valor"),
            F.sha2(
                F.concat_ws(
                    "|", F.col("fecha").cast("string"), F.col("serie_id"), F.col("valor").cast("string")
                ),
                256,
            ).alias("row_hash"),
            F.col("batch_id"),
            F.col("extracted_at"),
            F.lit(processed_at).alias("updated_at"),
        )
    )

    w_wb = Window.partitionBy("pais_id", "anio", "indicator_id").orderBy(F.col("extracted_at").desc())
    df_regional_clean = (
        df_wb_evaluated.filter(F.col("motivo_rechazo").isNull())
        .withColumn("rn", F.row_number().over(w_wb))
        .filter(F.col("rn") == 1)
        .select(
            F.col("pais_id"),
            F.col("anio"),
            F.col("indicator_id"),
            F.col("indicator_nombre"),
            F.col("unidad"),
            F.col("valor"),
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("pais_id"),
                    F.col("anio").cast("string"),
                    F.col("indicator_id"),
                    F.col("valor").cast("string"),
                ),
                256,
            ).alias("row_hash"),
            F.col("batch_id"),
            F.col("extracted_at"),
            F.lit(processed_at).alias("updated_at"),
        )
    )

    daily_metrics = _merge_delta_table(
        spark, f"{cfg.catalog}.silver.market_daily_clean", df_daily_clean, ["fecha", "serie_id"]
    )
    monthly_metrics = _merge_delta_table(
        spark,
        f"{cfg.catalog}.silver.macro_monthly_clean",
        df_monthly_clean,
        ["periodo_fecha", "serie_id"],
    )
    regional_metrics = _merge_delta_table(
        spark,
        f"{cfg.catalog}.silver.regional_annual_clean",
        df_regional_clean,
        ["pais_id", "anio", "indicator_id"],
    )

    return {
        "daily_merge": daily_metrics,
        "monthly_merge": monthly_metrics,
        "regional_merge": regional_metrics,
        "quarantine_rows": df_quarantine.count(),
        "hard_reject_pct": round(reject_pct, 4),
    }