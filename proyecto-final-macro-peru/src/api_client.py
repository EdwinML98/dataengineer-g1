"""Cliente HTTP resiliente para las APIs del BCRP y Banco Mundial con respaldo offline."""

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.config import PipelineConfig


class ApiContractError(Exception):
    """Se lanza cuando la API responde HTTP 200 pero el cuerpo no cumple el contrato esperado."""


def build_resilient_session(retries: int = 3, backoff_factor: float = 1.5) -> requests.Session:
    """Crea una sesión HTTP con reintentos automáticos para códigos 429 y 5xx."""
    session = requests.Session()
    retry_strategy = Retry(
        total=retries,
        connect=retries,
        read=retries,
        status=retries,
        backoff_factor=backoff_factor,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update(
        {
            "User-Agent": "MacroPeruDataEngineering/1.0 (Academic Lakehouse Project)",
            "Accept": "application/json",
        }
    )
    return session


def _validate_bcrp_payload(payload: Any, serie_id: str) -> None:
    if not isinstance(payload, dict) or "periods" not in payload:
        raise ApiContractError(f"Respuesta BCRP inválida para {serie_id}: falta clave 'periods'.")
    if not isinstance(payload["periods"], list) or len(payload["periods"]) == 0:
        raise ApiContractError(f"Respuesta BCRP vacía para {serie_id}: 'periods' sin registros.")


def _validate_worldbank_payload(payload: Any, indicator_id: str) -> None:
    if not isinstance(payload, list) or len(payload) < 2 or not isinstance(payload[1], list):
        raise ApiContractError(
            f"Respuesta Banco Mundial inválida para {indicator_id}: estructura inesperada."
        )
    if len(payload[1]) == 0:
        raise ApiContractError(f"Respuesta Banco Mundial vacía para {indicator_id}.")


def _format_bcrp_period(date_str: str, frecuencia: str) -> str:
    """Convierte YYYY-MM-DD al formato requerido por BCRP según frecuencia (D o M)."""
    dt = datetime.strptime(date_str, "%Y-%m-%d")
    if frecuencia == "M":
        return dt.strftime("%Y-%m")
    return dt.strftime("%Y-%m-%d")


def fetch_with_fallback(
    session: requests.Session,
    url: str,
    backup_file: Path,
    source_mode: str,
    validator: Any,
    entity_key: str,
    timeout: int = 30,
) -> tuple[str, str]:
    """Obtiene el JSON crudo según source_mode ('auto', 'api', 'backup') y valida contrato.

    Retorna: (raw_json_str, actual_source_mode_used)
    """
    if source_mode == "backup":
        if not backup_file.exists():
            raise FileNotFoundError(
                f"Modo 'backup' solicitado pero no existe respaldo en: {backup_file}"
            )
        raw_text = backup_file.read_text(encoding="utf-8")
        validator(json.loads(raw_text), entity_key)
        return raw_text, "backup"

    try:
        response = session.get(url, timeout=timeout)
        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "json" not in content_type.lower() and not response.text.strip().startswith(("{", "[")):
            raise ApiContractError(f"Content-Type inesperado ({content_type}) para {entity_key}")

        payload = response.json()
        validator(payload, entity_key)

        raw_text = json.dumps(payload, ensure_ascii=False)
        # Actualiza el archivo de respaldo local cuando la llamada en vivo es exitosa
        backup_file.parent.mkdir(parents=True, exist_ok=True)
        backup_file.write_text(raw_text, encoding="utf-8")
        return raw_text, "api"

    except Exception as exc:
        if source_mode == "api":
            raise RuntimeError(f"Fallo en modo estricto 'api' para {entity_key}: {exc}") from exc

        # En modo 'auto', cae al respaldo si existe
        if backup_file.exists():
            print(f"[WARN] API falló para {entity_key} ({exc}). Usando respaldo offline.")
            raw_text = backup_file.read_text(encoding="utf-8")
            validator(json.loads(raw_text), entity_key)
            return raw_text, "backup"

        raise RuntimeError(
            f"Fallo en API para {entity_key} y no existe respaldo disponible: {exc}"
        ) from exc


def extract_all_sources(cfg: PipelineConfig) -> dict[str, list[dict[str, Any]]]:
    """Extrae todas las series configuradas de BCRP y Banco Mundial."""
    session = build_resilient_session()
    extracted_at = datetime.now(timezone.utc).isoformat()
    batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    bcrp_base = cfg.series_catalog["bcrp"]["base_url"]
    bcrp_records: list[dict[str, Any]] = []

    for serie in cfg.series_catalog["bcrp"]["series"]:
        serie_id = serie["serie_id"]
        frecuencia = serie["frecuencia"]
        p_inicio = _format_bcrp_period(cfg.start_date, frecuencia)
        p_fin = _format_bcrp_period(cfg.end_date, frecuencia)

        url = f"{bcrp_base}/{serie_id}/json/{p_inicio}/{p_fin}"
        backup_path = cfg.backup_dir / f"bcrp_{serie_id}.json"

        raw_payload, mode_used = fetch_with_fallback(
            session=session,
            url=url,
            backup_file=backup_path,
            source_mode=cfg.source_mode,
            validator=_validate_bcrp_payload,
            entity_key=serie_id,
        )
        bcrp_records.append(
            {
                "batch_id": batch_id,
                "serie_id": serie_id,
                "frecuencia": frecuencia,
                "start_period": p_inicio,
                "end_period": p_fin,
                "request_url": url,
                "source_mode": mode_used,
                "extracted_at": extracted_at,
                "raw_payload": raw_payload,
            }
        )

    wb_cfg = cfg.series_catalog["worldbank"]
    wb_base = wb_cfg["base_url"]
    countries_str = ";".join(c["pais_id"] for c in wb_cfg["countries"])
    date_range = f"{wb_cfg['start_year']}:{wb_cfg['end_year']}"
    wb_records: list[dict[str, Any]] = []

    for ind in wb_cfg["indicators"]:
        indicator_id = ind["indicator_id"]
        url = (
            f"{wb_base}/country/{countries_str}/indicator/{indicator_id}"
            f"?format=json&date={date_range}&per_page=500"
        )
        backup_path = cfg.backup_dir / f"wb_{indicator_id.replace('.', '_')}.json"

        raw_payload, mode_used = fetch_with_fallback(
            session=session,
            url=url,
            backup_file=backup_path,
            source_mode=cfg.source_mode,
            validator=_validate_worldbank_payload,
            entity_key=indicator_id,
        )
        wb_records.append(
            {
                "batch_id": batch_id,
                "indicator_id": indicator_id,
                "countries": countries_str,
                "date_range": date_range,
                "request_url": url,
                "source_mode": mode_used,
                "extracted_at": extracted_at,
                "raw_payload": raw_payload,
            }
        )

    return {"bcrp": bcrp_records, "worldbank": wb_records}