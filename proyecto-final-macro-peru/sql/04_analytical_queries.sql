-- ============================================================================
-- CONSULTAS ANALÍTICAS FINALES (CAPA BI - MACRO PERÚ LAKEHOUSE)
-- ============================================================================

-- Pregunta 1: ¿Qué tan fuerte es la correlación entre el cobre y el dólar (USD/PEN)?
SELECT
    COUNT(*) AS dias_analizados,
    ROUND(CORR(cobre_ffill, tc_venta_ffill), 4) AS correlacion_niveles,
    ROUND(CORR(var_pct_cobre, var_pct_tc_venta), 4) AS correlacion_variaciones_diarias,
    ROUND(AVG(cobre_ffill), 2) AS cobre_promedio_cusd_lb,
    ROUND(AVG(tc_venta_ffill), 4) AS tc_venta_promedio_pen
FROM bi.vw_mercado_diario;

-- Pregunta 2: ¿Cuáles fueron las semanas de mayor volatilidad cambiaria?
SELECT
    anio,
    semana_iso,
    MIN(fecha) AS inicio_semana,
    MAX(fecha) AS fin_semana,
    ROUND(MAX(volatilidad_7d_tc_pct), 4) AS volatilidad_max_7d_pct,
    ROUND(MAX(tc_venta) - MIN(tc_venta), 4) AS amplitud_semanal_pen
FROM bi.vw_mercado_diario
GROUP BY anio, semana_iso
ORDER BY volatilidad_max_7d_pct DESC
LIMIT 5;

-- Pregunta 3: ¿Cómo evolucionan la inflación a 12 meses y la tasa de referencia del BCRP?
SELECT
    anio_mes,
    inflacion_mensual_pct,
    inflacion_12m_pct,
    tasa_referencia_pct,
    ROUND(tasa_referencia_pct - inflacion_12m_pct, 2) AS tasa_interes_real_ex_post,
    cobre_prom_mes,
    tc_venta_prom_mes
FROM bi.vw_macro_mensual
WHERE inflacion_12m_pct IS NOT NULL
ORDER BY anio_mes DESC
LIMIT 12;

-- Pregunta 4: ¿Cómo se compara el desempeño macroeconómico del Perú frente a la región?
SELECT
    nombre_pais,
    perfil_exportador,
    anio,
    crecimiento_pbi_pct,
    inflacion_anual_pct,
    exportaciones_pct_pbi,
    pbi_per_capita_usd
FROM bi.vw_comparativa_regional
WHERE anio = (
    SELECT MAX(anio)
    FROM bi.vw_comparativa_regional
    WHERE crecimiento_pbi_pct IS NOT NULL
)
ORDER BY crecimiento_pbi_pct DESC;