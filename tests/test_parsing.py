from datetime import date

import pytest

from vmetrix.pipeline.parsing import (
    SeriesPoint,
    iter_series_points,
    parse_banxico_date,
    parse_banxico_value,
    to_records,
)


class TestParseBanxicoDate:
    def test_round_trip(self):
        assert parse_banxico_date("01/04/2026") == date(2026, 4, 1)

    def test_day_month_order(self):
        # Banxico: DD/MM/YYYY — 12/01 must be Jan 12, not Dec 1.
        assert parse_banxico_date("12/01/2026") == date(2026, 1, 12)

    def test_invalid_raises(self):
        with pytest.raises(ValueError):
            parse_banxico_date("2026-01-12")


class TestParseBanxicoValue:
    @pytest.mark.parametrize("raw,expected", [
        ("17.3033", 17.3033),
        ("0", 0.0),
        ("-1.5", -1.5),
    ])
    def test_numeric(self, raw, expected):
        assert parse_banxico_value(raw) == expected

    @pytest.mark.parametrize("raw", ["N/E", "ND", "", None])
    def test_missing_returns_none(self, raw):
        assert parse_banxico_value(raw) is None


class TestIterSeriesPoints:
    def test_full_payload(self):
        payload = {
            "bmx": {
                "series": [
                    {
                        "idSerie": "SF43718",
                        "datos": [
                            {"fecha": "01/04/2026", "dato": "17.3"},
                            {"fecha": "02/04/2026", "dato": "17.4"},
                        ],
                    },
                    {
                        "idSerie": "SP68257",
                        "datos": [{"fecha": "10/04/2026", "dato": "8.81"}],
                    },
                ]
            }
        }
        out = list(iter_series_points(payload))
        assert out == [
            SeriesPoint("SF43718", date(2026, 4, 1), 17.3),
            SeriesPoint("SF43718", date(2026, 4, 2), 17.4),
            SeriesPoint("SP68257", date(2026, 4, 10), 8.81),
        ]

    def test_skips_missing_values(self):
        payload = {"bmx": {"series": [{"idSerie": "X", "datos": [
            {"fecha": "01/04/2026", "dato": "N/E"},
            {"fecha": "02/04/2026", "dato": "1.0"},
        ]}]}}
        out = list(iter_series_points(payload))
        assert len(out) == 1
        assert out[0].value == 1.0

    def test_empty_series_list(self):
        assert list(iter_series_points({"bmx": {"series": []}})) == []

    def test_invalid_payload_raises_with_field_path(self):
        # Pydantic now validates the response shape; a missing `bmx`
        # surfaces as a clear validation error (not a downstream
        # KeyError 50 lines later).
        from pydantic import ValidationError
        with pytest.raises(ValidationError):
            list(iter_series_points({}))
        with pytest.raises(ValidationError):
            list(iter_series_points({"bmx": "not-a-dict"}))


class TestToRecords:
    def test_records_columns(self):
        payload = {"bmx": {"series": [{"idSerie": "X", "datos": [
            {"fecha": "01/04/2026", "dato": "1.0"},
        ]}]}}
        rows = to_records(payload)
        assert rows == [{"IDSERIE": "X", "VALUE_DATE": date(2026, 4, 1), "VALUE": 1.0}]
