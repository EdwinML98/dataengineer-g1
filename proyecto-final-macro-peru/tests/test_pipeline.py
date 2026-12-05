"""Pruebas unitarias sin red para validación de contratos API y parseo de fechas BCRP."""

import pytest

from src.api_client import ApiContractError, _validate_bcrp_payload, _validate_worldbank_payload
from src.config import load_config


def test_catalog_loads_valid_series():
    cfg = load_config()
    assert len(cfg.series_catalog["bcrp"]["series"]) == 9
    assert len(cfg.series_catalog["worldbank"]["indicators"]) == 4
    assert len(cfg.series_catalog["worldbank"]["countries"]) == 5


def test_bcrp_contract_rejects_empty_periods():
    with pytest.raises(ApiContractError):
        _validate_bcrp_payload({"config": {"title": "Test"}, "periods": []}, "PN01288PM")


def test_bcrp_contract_accepts_valid_payload():
    payload = {"config": {"title": "TC"}, "periods": [{"name": "03.Ene.22", "values": ["3.98"]}]}
    _validate_bcrp_payload(payload, "PD04638PD")


def test_worldbank_contract_rejects_malformed_response():
    with pytest.raises(ApiContractError):
        _validate_worldbank_payload([{"page": 1}, []], "NY.GDP.MKTP.KD.ZG")