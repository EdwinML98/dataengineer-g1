"""Exporta todas las tablas de Bronze, Silver, Gold y BI a archivos CSV individuales para GitHub."""

import csv
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import get_spark, load_config

TABLAS_A_EXPORTAR = {
    "bronze": [
        "bcrp_series_raw",
        "worldbank_series_raw",
    ],
    "silver": [
        "market_daily_clean",
        "macro_monthly_clean",
        "regional_annual_clean",
        "data_quality_quarantine",
    ],
    "gold": [
        "dim_fecha",
        "dim_serie",
        "dim_pais",
        "fact_mercado_diario",
        "fact_macro_mensual",
        "fact_regional_anual",
    ],
    "bi": [
        "vw_mercado_diario",
        "vw_macro_mensual",
        "vw_comparativa_regional",
    ],
}


def main() -> None:
    cfg = load_config()
    spark = get_spark(cfg)
    out_base = PROJECT_ROOT / "data" / "tablas_github"

    for esquema, tablas in TABLAS_A_EXPORTAR.items():
        carpeta_esquema = out_base / esquema
        carpeta_esquema.mkdir(parents=True, exist_ok=True)

        for tabla in tablas:
            nombre_completo = f"{esquema}.{tabla}"
            df = spark.table(nombre_completo)
            columnas = df.columns
            filas = df.collect()

            ruta_csv = carpeta_esquema / f"{tabla}.csv"
            with open(ruta_csv, "w", newline="", encoding="utf-8-sig") as f:
                writer = csv.writer(f)
                writer.writerow(columnas)
                for row in filas:
                    writer.writerow([row[c] for c in columnas])

            print(f"[OK] {nombre_completo} -> {ruta_csv.relative_to(PROJECT_ROOT)} ({len(filas)} filas)")


if __name__ == "__main__":
    main()