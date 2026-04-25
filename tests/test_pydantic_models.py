"""Tests for the Pydantic models that validate the Banxico API contract."""

from datetime import date

import pytest
from pydantic import ValidationError

from vmetrix.pipeline.parsing import (
    BanxicoDato,
    BanxicoResponse,
    BanxicoSerie,
)


class TestBanxicoDato:
    def test_parses_string_date_and_value(self):
        d = BanxicoDato(fecha="01/04/2026", dato="17.3")
        assert d.fecha == date(2026, 4, 1)
        assert d.dato == 17.3

    def test_missing_token_becomes_none(self):
        for token in ["N/E", "ND", ""]:
            assert BanxicoDato(fecha="01/04/2026", dato=token).dato is None

    def test_invalid_date_raises_with_field_path(self):
        with pytest.raises(ValidationError) as exc:
            BanxicoDato(fecha="2026-04-01", dato="1.0")
        assert "fecha" in str(exc.value)

    def test_invalid_value_raises(self):
        with pytest.raises(ValidationError):
            BanxicoDato(fecha="01/04/2026", dato="not-a-number")


class TestBanxicoSerie:
    def test_empty_datos_is_allowed(self):
        # The /metadata endpoint returns series without ``datos``.
        s = BanxicoSerie(idSerie="SF43718")
        assert s.datos == []

    def test_idserie_required_non_empty(self):
        with pytest.raises(ValidationError):
            BanxicoSerie(idSerie="")


class TestBanxicoResponse:
    def test_full_payload_round_trips(self):
        payload = {
            "bmx": {
                "series": [
                    {"idSerie": "SF43718", "datos": [
                        {"fecha": "01/04/2026", "dato": "17.3"},
                    ]}
                ]
            }
        }
        r = BanxicoResponse.from_payload(payload)
        assert r.bmx.series[0].idSerie == "SF43718"
        assert r.bmx.series[0].datos[0].dato == 17.3

    def test_missing_bmx_raises(self):
        with pytest.raises(ValidationError) as exc:
            BanxicoResponse.from_payload({})
        assert "bmx" in str(exc.value)

    def test_unexpected_dato_shape_raises_with_path(self):
        payload = {"bmx": {"series": [{"idSerie": "X", "datos": [
            {"fecha": "01/04/2026", "dato": "ok"},   # bad
        ]}]}}
        with pytest.raises(ValidationError) as exc:
            BanxicoResponse.from_payload(payload)
        # The error should reference the offending path so a maintainer
        # can locate the broken field instantly.
        msg = str(exc.value)
        assert "datos" in msg and "dato" in msg
