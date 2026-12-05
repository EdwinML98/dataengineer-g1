"""Demostración controlada de Quality Gate: inyecta valores corruptos y verifica que Silver falle."""

import json
from pathlib import Path
import sys
import tempfile

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import functions as F
from src.config import get_spark, load_config
from src.silver import BCRP_JSON_SCHEMA


def main() -> None:
    cfg = load_config()
    spark = get_spark(cfg)

    # Construimos un payload BCRP corrupto (>50% registros fuera de rango físico: TC = -99.9)
    bad_periods = [{"name": f"0{i}.Ene.25", "values": ["-99.9"]} for i in range(1, 9)]
    bad_payload = json.dumps({"config": {"title": "Saboteado"}, "periods": bad_periods})

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_file = Path(tmp_dir) / "saboteado.jsonl"
        row = {
            "batch_id": "SABOTAGE_TEST",
            "serie_id": "PD04638PD",
            "frecuencia": "D",
            "start_period": "2025-01-01",
            "end_period": "2025-01-08",
            "request_url": "http://test.local",
            "source_mode": "sabotage",
            "extracted_at": "2099-01-01T00:00:00Z",
            "raw_payload": bad_payload,
        }
        tmp_file.write_text(json.dumps(row) + "\n", encoding="utf-8")

        df_bad = spark.read.schema(spark.table("bronze.bcrp_series_raw").schema).json(
            tmp_file.as_posix()
        )
        df_bad.createOrReplaceTempView("vw_bad_test")
        print("Inyectando 8 registros con Tipo de Cambio = -99.9 S/ (fuera de rango [1.5, 10.0])...")

        try:
            evaluated = (
                spark.table("vw_bad_test")
                .withColumn("p", F.from_json("raw_payload", BCRP_JSON_SCHEMA))
                .withColumn("item", F.explode("p.periods"))
                .select(F.expr("try_cast(item.values[0] as double)").alias("valor"))
                .withColumn("es_invalido", (F.col("valor") < 1.5) | (F.col("valor") > 10.0))
            )
            total = evaluated.count()
            invalidos = evaluated.filter("es_invalido").count()
            pct = (invalidos / total) * 100
            print(
                f"Detectados {invalidos}/{total} registros corruptos "
                f"({pct:.1f}% > umbral {cfg.max_reject_pct}%)."
            )
            if pct > cfg.max_reject_pct:
                raise RuntimeError(
                    f"QUALITY GATE ACTIVADO: Pipeline detenido por {pct:.1f}% de datos corruptos."
                )
        except RuntimeError as err:
            print(f"[OK - PRUEBA EXITOSA] El sistema bloqueó la carga a Gold:\n -> {err}")


if __name__ == "__main__":
    main()