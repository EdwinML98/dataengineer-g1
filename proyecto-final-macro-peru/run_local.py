"""Orquestador local: Bronze -> Silver -> Gold -> BI & Tests."""

import time

from src.bi import run_bi_layer
from src.bronze import run_bronze_ingestion
from src.config import get_spark, load_config
from src.gold import run_gold_modeling
from src.silver import run_silver_transformation


def main() -> None:
    t0 = time.perf_counter()
    cfg = load_config()
    print(f"=== Iniciando Pipeline Macro Perú [{cfg.env.upper()}] ===")
    print(
        f"Catálogo: {cfg.catalog} | Rango: {cfg.start_date} -> {cfg.end_date} | "
        f"Modo: {cfg.source_mode} | Max Reject: {cfg.max_reject_pct}%"
    )

    spark = get_spark(cfg)

    print("\n[1/4] Ejecutando Capa Bronze (Extracción API / Respaldo)...")
    bronze_res = run_bronze_ingestion(spark, cfg)
    print(" -> Resultado Bronze:", bronze_res)

    print("\n[2/4] Ejecutando Capa Silver (Limpieza, Calidad y MERGE)...")
    silver_res = run_silver_transformation(spark, cfg)
    print(" -> Resultado Silver:", silver_res)

    print("\n[3/4] Ejecutando Capa Gold (Modelo Estrella)...")
    gold_res = run_gold_modeling(spark, cfg)
    print(" -> Resultado Gold:", gold_res)

    print("\n[4/4] Ejecutando Capa BI y Suite de Tests de Integridad...")
    bi_res = run_bi_layer(spark, cfg)
    print(f" -> Vistas creadas: {bi_res['views_created']}")
    print(f" -> Tests aprobados: {bi_res['tests_passed']}/7")

    elapsed = time.perf_counter() - t0
    print(f"\n=== Pipeline finalizado exitosamente en {elapsed:.1f} segundos ===")


if __name__ == "__main__":
    main()