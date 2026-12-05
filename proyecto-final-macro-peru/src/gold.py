"""Construcción del Modelo Estrella en Capa Gold (Dimensiones y Hechos analíticos)."""

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from src.config import PipelineConfig


def _escape_sql(value: str) -> str:
    return value.replace("'", "''")


def build_dimensions(spark: SparkSession, cfg: PipelineConfig) -> dict[str, int]:
    """Construye dim_fecha, dim_serie y dim_pais en el esquema gold."""
    # 1. dim_fecha: calendario continuo sin huecos entre fecha mínima y máxima de Silver
    bounds = spark.sql(
        f"""
        SELECT MIN(fecha) AS min_f, MAX(fecha) AS max_f
        FROM {cfg.catalog}.silver.market_daily_clean
        """
    ).collect()[0]

    min_date, max_date = bounds["min_f"], bounds["max_f"]

    df_dim_fecha = spark.sql(
        f"""
        WITH fechas AS (
            SELECT explode(sequence(DATE '{min_date}', DATE '{max_date}', INTERVAL 1 DAY)) AS fecha
        )
        SELECT
            CAST(date_format(fecha, 'yyyyMMdd') AS INT) AS fecha_key,
            fecha,
            year(fecha) AS anio,
            quarter(fecha) AS trimestre,
            month(fecha) AS mes,
            date_format(fecha, 'yyyy-MM') AS anio_mes,
            CASE month(fecha)
                WHEN 1 THEN 'Enero' WHEN 2 THEN 'Febrero' WHEN 3 THEN 'Marzo'
                WHEN 4 THEN 'Abril' WHEN 5 THEN 'Mayo' WHEN 6 THEN 'Junio'
                WHEN 7 THEN 'Julio' WHEN 8 THEN 'Agosto' WHEN 9 THEN 'Septiembre'
                WHEN 10 THEN 'Octubre' WHEN 11 THEN 'Noviembre' WHEN 12 THEN 'Diciembre'
            END AS nombre_mes,
            weekofyear(fecha) AS semana_iso,
            dayofweek(fecha) AS dia_semana_num,
            CASE WHEN dayofweek(fecha) IN (1, 7) THEN 1 ELSE 0 END AS es_fin_de_semana
        FROM fechas
        """
    )
    df_dim_fecha.write.format("delta").mode("overwrite").saveAsTable(f"{cfg.catalog}.gold.dim_fecha")

    # 2. dim_serie: catálogo unificado de series BCRP y Banco Mundial
    serie_rows = []
    for s in cfg.series_catalog["bcrp"]["series"]:
        serie_rows.append(
            f"('{_escape_sql(s['serie_id'])}', '{_escape_sql(s['nombre'])}', "
            f"'{_escape_sql(s['categoria'])}', '{_escape_sql(s['frecuencia'])}', "
            f"'{_escape_sql(s['unidad'])}', 'BCRP')"
        )
    for ind in cfg.series_catalog["worldbank"]["indicators"]:
        serie_rows.append(
            f"('{_escape_sql(ind['indicator_id'])}', '{_escape_sql(ind['nombre'])}', "
            f"'Benchmark Regional', 'A', '{_escape_sql(ind['unidad'])}', 'Banco Mundial')"
        )

    df_dim_serie = spark.sql(
        f"""
        SELECT * FROM VALUES {', '.join(serie_rows)}
        AS t(serie_id, nombre_serie, categoria, frecuencia, unidad, fuente)
        """
    )
    df_dim_serie.write.format("delta").mode("overwrite").saveAsTable(f"{cfg.catalog}.gold.dim_serie")

    # 3. dim_pais: catálogo de países comparables de la región
    pais_rows = [
        f"('{_escape_sql(c['pais_id'])}', '{_escape_sql(c['nombre_pais'])}', "
        f"'{_escape_sql(c['region'])}', '{_escape_sql(c['perfil_exportador'])}')"
        for c in cfg.series_catalog["worldbank"]["countries"]
    ]
    df_dim_pais = spark.sql(
        f"""
        SELECT * FROM VALUES {', '.join(pais_rows)}
        AS t(pais_id, nombre_pais, region, perfil_exportador)
        """
    )
    df_dim_pais.write.format("delta").mode("overwrite").saveAsTable(f"{cfg.catalog}.gold.dim_pais")

    return {
        "dim_fecha": df_dim_fecha.count(),
        "dim_serie": df_dim_serie.count(),
        "dim_pais": df_dim_pais.count(),
    }


def build_facts(spark: SparkSession, cfg: PipelineConfig) -> dict[str, int]:
    """Construye fact_mercado_diario, fact_macro_mensual y fact_regional_anual."""
    # 1. fact_mercado_diario (Grano: 1 fila por día hábil con cotizaciones)
    df_pivoted_daily = spark.sql(
        f"""
        SELECT
            CAST(date_format(fecha, 'yyyyMMdd') AS INT) AS fecha_key,
            fecha,
            date_format(fecha, 'yyyy-MM') AS anio_mes,
            MAX(CASE WHEN serie_id = 'PD04637PD' THEN valor END) AS tc_compra,
            MAX(CASE WHEN serie_id = 'PD04638PD' THEN valor END) AS tc_venta,
            MAX(CASE WHEN serie_id = 'PD04701XD' THEN valor END) AS cobre_cusd_lb,
            MAX(CASE WHEN serie_id = 'PD04704XD' THEN valor END) AS oro_usd_oz,
            MAX(CASE WHEN serie_id = 'PD04702XD' THEN valor END) AS plata_usd_oz,
            MAX(CASE WHEN serie_id = 'PD04703XD' THEN valor END) AS zinc_cusd_lb,
            MAX(CASE WHEN serie_id = 'PD04692MD' THEN valor END) AS petroleo_wti_usd
        FROM {cfg.catalog}.silver.market_daily_clean
        GROUP BY fecha
        """
    )

    w_ffill = Window.orderBy("fecha").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    w_lag = Window.orderBy("fecha")
    w_vol_7d = Window.orderBy("fecha").rowsBetween(-6, Window.currentRow)

    df_fact_daily = (
        df_pivoted_daily.withColumn("tc_compra_ffill", F.last("tc_compra", ignorenulls=True).over(w_ffill))
        .withColumn("tc_venta_ffill", F.last("tc_venta", ignorenulls=True).over(w_ffill))
        .withColumn("cobre_ffill", F.last("cobre_cusd_lb", ignorenulls=True).over(w_ffill))
        .withColumn("oro_ffill", F.last("oro_usd_oz", ignorenulls=True).over(w_ffill))
        .withColumn("plata_ffill", F.last("plata_usd_oz", ignorenulls=True).over(w_ffill))
        .withColumn("zinc_ffill", F.last("zinc_cusd_lb", ignorenulls=True).over(w_ffill))
        .withColumn("wti_ffill", F.last("petroleo_wti_usd", ignorenulls=True).over(w_ffill))
        .withColumn("spread_tc", F.round(F.col("tc_venta") - F.col("tc_compra"), 4))
        .withColumn(
            "var_pct_tc_venta",
            F.round(
                (F.col("tc_venta_ffill") / F.lag("tc_venta_ffill").over(w_lag) - 1.0) * 100.0, 4
            ),
        )
        .withColumn(
            "var_pct_cobre",
            F.round((F.col("cobre_ffill") / F.lag("cobre_ffill").over(w_lag) - 1.0) * 100.0, 4),
        )
        .withColumn(
            "volatilidad_7d_tc_pct",
            F.round(F.stddev("var_pct_tc_venta").over(w_vol_7d), 4),
        )
    )

    df_fact_daily.write.format("delta").mode("overwrite").saveAsTable(
        f"{cfg.catalog}.gold.fact_mercado_diario"
    )

    # 2. fact_macro_mensual (Grano: 1 fila por anio_mes, cruzando macro mensual + promedio commodities)
    df_macro_m = spark.sql(
        f"""
        SELECT
            periodo_fecha,
            anio_mes,
            MAX(CASE WHEN serie_id = 'PN01273PM' THEN valor END) AS inflacion_mensual_pct,
            MAX(CASE WHEN serie_id = 'PD04722MM' THEN valor END) AS tasa_referencia_pct
        FROM {cfg.catalog}.silver.macro_monthly_clean
        GROUP BY periodo_fecha, anio_mes
        """
    )

    df_market_m = (
        df_fact_daily.groupBy("anio_mes")
        .agg(
            F.round(F.avg("tc_venta"), 4).alias("tc_venta_prom_mes"),
            F.round(F.avg("cobre_cusd_lb"), 2).alias("cobre_prom_mes"),
            F.round(F.avg("oro_usd_oz"), 2).alias("oro_prom_mes"),
            F.round(F.avg("petroleo_wti_usd"), 2).alias("wti_prom_mes"),
            F.round(F.max("volatilidad_7d_tc_pct"), 4).alias("volatilidad_max_mes_pct"),
        )
    )

    w_12m = Window.orderBy("periodo_fecha").rowsBetween(-11, Window.currentRow)
    df_fact_monthly = (
        df_macro_m.join(df_market_m, on="anio_mes", how="left")
        .withColumn("meses_ventana", F.count("inflacion_mensual_pct").over(w_12m))
        .withColumn(
            "inflacion_12m_pct",
            F.when(
                F.col("meses_ventana") == 12,
                F.round(
                    (F.exp(F.sum(F.log(F.lit(1.0) + F.col("inflacion_mensual_pct") / 100.0)).over(w_12m)) - 1.0)
                    * 100.0,
                    2,
                ),
            ).otherwise(F.lit(None)),
        )
        .drop("meses_ventana")
    )

    df_fact_monthly.write.format("delta").mode("overwrite").saveAsTable(
        f"{cfg.catalog}.gold.fact_macro_mensual"
    )

    # 3. fact_regional_anual (Grano: 1 fila por pais_id x anio)
    df_fact_regional = spark.sql(
        f"""
        SELECT
            pais_id,
            anio,
            ROUND(MAX(CASE WHEN indicator_id = 'NY.GDP.MKTP.KD.ZG' THEN valor END), 2) AS crecimiento_pbi_pct,
            ROUND(MAX(CASE WHEN indicator_id = 'FP.CPI.TOTL.ZG' THEN valor END), 2) AS inflacion_anual_pct,
            ROUND(MAX(CASE WHEN indicator_id = 'NE.EXP.GNFS.ZS' THEN valor END), 2) AS exportaciones_pct_pbi,
            ROUND(MAX(CASE WHEN indicator_id = 'NY.GDP.PCAP.CD' THEN valor END), 2) AS pbi_per_capita_usd
        FROM {cfg.catalog}.silver.regional_annual_clean
        GROUP BY pais_id, anio
        """
    )

    df_fact_regional.write.format("delta").mode("overwrite").saveAsTable(
        f"{cfg.catalog}.gold.fact_regional_anual"
    )

    return {
        "fact_mercado_diario": df_fact_daily.count(),
        "fact_macro_mensual": df_fact_monthly.count(),
        "fact_regional_anual": df_fact_regional.count(),
    }


def run_gold_modeling(spark: SparkSession, cfg: PipelineConfig) -> dict[str, int]:
    """Orquesta la construcción completa de dimensiones y hechos en Gold."""
    dims = build_dimensions(spark, cfg)
    facts = build_facts(spark, cfg)
    return {**dims, **facts}