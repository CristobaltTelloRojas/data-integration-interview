import pytest

from vmetrix.pipeline.catalog import Security, resolve


def test_resolve_returns_in_input_order(tmp_db):
    out = resolve(["MXN.TIIE-1D", "USDMXN.FIX"], db=tmp_db)
    assert out == [
        Security("MXN.TIIE-1D", "SF331451"),
        Security("USDMXN.FIX", "SF43718"),
    ]


def test_resolve_missing_security_raises(tmp_db):
    with pytest.raises(KeyError, match="Securities not in BANXICO_SERIES"):
        resolve(["USDMXN.FIX", "DOES.NOT.EXIST"], db=tmp_db)
