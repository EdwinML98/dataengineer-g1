"""Capa BI (vistas semánticas en español) y suite de tests automáticos sobre Gold."""

from pyspark.sql import SparkSession

from src.config import PipelineConfig, is_databricks


def create_bi_views(spark: SparkSession, cfg: PipelineConfig) -> list[str]:
    """Crea las vistas desacopladas en el esquema bi."""
    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {cfg.catalog}.bi.vw_mercado_diario AS
        SELECT
            f.fecha_key,
            d.fecha,
            d.anio,
            d.trimestre,
            d.mes,
            d.nombre_mes,
            d.anio_mes,
            d.semana_iso,
            f.tc_compra,
            f.tc_venta,
            f.tc_venta_ffill,
            f.spread_tc,
            f.cobre_cusd_lb,
            f.cobre_ffill,
            f.oro_usd_oz,
            f.plata_usd_oz,
            f.zinc_cusd_lb,
            f.petroleo_wti_usd,
            f.var_pct_tc_venta,
            f.var_pct_cobre,
            f.volatilidad_7d_tc_pct
        FROM {cfg.catalog}.gold.fact_mercado_diario f
        INNER JOIN {cfg.catalog}.gold.dim_fecha d ON f.fecha_key = d.fecha_key
        """
    )

    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {cfg.catalog}.bi.vw_macro_mensual AS
        SELECT
            periodo_fecha,
            anio_mes,
            inflacion_mensual_pct,
            inflacion_12m_pct,
            tasa_referencia_pct,
            tc_venta_prom_mes,
            cobre_prom_mes,
            oro_prom_mes,
            wti_prom_mes,
            volatilidad_max_mes_pct
        FROM {cfg.catalog}.gold.fact_macro_mensual
        """
    )

    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {cfg.catalog}.bi.vw_comparativa_regional AS
        SELECT
            r.pais_id,
            p.nombre_pais,
            p.region,
            p.perfil_exportador,
            r.anio,
            r.crecimiento_pbi_pct,
            r.inflacion_anual_pct,
            r.exportaciones_pct_pbi,
            r.pbi_per_capita_usd
        FROM {cfg.catalog}.gold.fact_regional_anual r
        INNER JOIN {cfg.catalog}.gold.dim_pais p ON r.pais_id = p.pais_id
        """
    )

    return [
        f"{cfg.catalog}.bi.vw_mercado_diario",
        f"{cfg.catalog}.bi.vw_macro_mensual",
        f"{cfg.catalog}.bi.vw_comparativa_regional",
    ]


def run_gold_quality_tests(spark: SparkSession, cfg: PipelineConfig) -> list[dict[str, object]]:
    """Ejecuta 7 tests automáticos de integridad, unicidad, relaciones y rangos en Gold."""
    tests = [
        (
            "unique_fact_mercado_diario_fecha",
            f"SELECT COUNT(*) - COUNT(DISTINCT fecha_key) AS err FROM {cfg.catalog}.gold.fact_mercado_diario",
        ),
        (
            "not_null_fact_mercado_diario_pk",
            f"SELECT COUNT(*) AS err FROM {cfg.catalog}.gold.fact_mercado_diario WHERE fecha_key IS NULL",
        ),
        (
            "rel_fact_mercado_to_dim_fecha",
            f"""
            SELECT COUNT(*) AS err
            FROM {cfg.catalog}.gold.fact_mercado_diario f
            LEFT JOIN {cfg.catalog}.gold.dim_fecha d ON f.fecha_key = d.fecha_key
            WHERE d.fecha_key IS NULL
            """,
        ),
        (
            "unique_fact_macro_mensual_pk",
            f"SELECT COUNT(*) - COUNT(DISTINCT anio_mes) AS err FROM {cfg.catalog}.gold.fact_macro_mensual",
        ),
        (
            "unique_fact_regional_anual_pk",
            f"""
            SELECT COUNT(*) - COUNT(DISTINCT CONCAT(pais_id, '-', anio)) AS err
            FROM {cfg.catalog}.gold.fact_regional_anual
            """,
        ),
        (
            "rel_fact_regional_to_dim_pais",
            f"""
            SELECT COUNT(*) AS err
            FROM {cfg.catalog}.gold.fact_regional_anual r
            LEFT JOIN {cfg.catalog}.gold.dim_pais p ON r.pais_id = p.pais_id
            WHERE p.pais_id IS NULL
            """,
        ),
        (
            "range_tc_venta_positivo",
            f"""
            SELECT COUNT(*) AS err
            FROM {cfg.catalog}.gold.fact_mercado_diario
            WHERE tc_venta_ffill IS NULL OR tc_venta_ffill <= 0
            """,
        ),
    ]

    results = []
    failed = []
    for test_name, query in tests:
        err_count = int(spark.sql(query).collect()[0]["err"])
        passed = err_count == 0
        results.append({"test": test_name, "errors": err_count, "passed": passed})
        if not passed:
            failed.append(f"{test_name} ({err_count} errores)")

    if failed:
        raise AssertionError(f"Tests de integridad Gold fallidos: {', '.join(failed)}")

    return results


def export_bi_csv_fallback(spark: SparkSession, cfg: PipelineConfig) -> None:
    """Exporta las vistas BI a CSV en local como respaldo offline para Power BI."""
    if is_databricks():
        return
    cfg.export_dir.mkdir(parents=True, exist_ok=True)
    for view_short in ("vw_mercado_diario", "vw_macro_mensual", "vw_comparativa_regional"):
        pdf_rows = spark.table(f"{cfg.catalog}.bi.{view_short}").collect()
        if not pdf_rows:
            continue
        cols = pdf_rows[0].__fields__
        out_file = cfg.export_dir / f"{view_short}.csv"
        with open(out_file, "w", encoding="utf-8") as f:
            f.write(",".join(cols) + "\n")
            for r in pdf_rows:
                vals = ["" if r[c] is None else str(r[c]) for c in cols]
                f.write(",".join(vals) + "\n")


def run_bi_layer(spark: SparkSession, cfg: PipelineConfig) -> dict[str, object]:
    """Construye vistas BI, valida integridad de Gold y exporta CSV de respaldo."""
    views = create_bi_views(spark, cfg)
    test_results = run_gold_quality_tests(spark, cfg)
    export_bi_csv_fallback(spark, cfg)
    return {
        "views_created": views,
        "tests_passed": len(test_results),
        "test_details": test_results,
    }