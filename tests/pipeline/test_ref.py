import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_scale_lab.pipeline.ref import check_unique_symbols, read_exchange_info, to_symbols


def symbol(name: str, tick: str) -> dict[str, object]:
    return {
        "symbol": name,
        "status": "TRADING",
        "baseAsset": name[:-4],
        "quoteAsset": "USDT",
        "icebergAllowed": True,  # unused field: must be ignored by the explicit schema
        "filters": [
            {"filterType": "PRICE_FILTER", "minPrice": "0.01", "tickSize": tick},
            {"filterType": "LOT_SIZE", "stepSize": "0.00001000"},
            {"filterType": "NOTIONAL", "minNotional": "5.00000000"},
        ],
    }


def write_doc(path: Path, *symbols: dict[str, object]) -> str:
    path.write_text(json.dumps({"timezone": "UTC", "symbols": list(symbols)}, indent=2))
    return str(path)


def test_to_symbols_flattens_filters(spark: SparkSession, tmp_path: Path) -> None:
    doc = write_doc(tmp_path / "info.json", symbol("BTCUSDT", "0.01000000"), symbol("SHIBUSDT", "0.00000001"))

    rows = {r.symbol: r for r in to_symbols(read_exchange_info(spark, doc), date(2026, 12, 29)).collect()}

    assert rows["BTCUSDT"].base_asset == "BTC"
    assert rows["BTCUSDT"].tick_size == Decimal("0.01000000")
    assert rows["SHIBUSDT"].tick_size == Decimal("0.00000001")
    assert rows["SHIBUSDT"].min_notional == Decimal("5.00000000")
    assert rows["SHIBUSDT"].snapshot_date == date(2026, 12, 29)


def test_duplicate_symbol_is_rejected(spark: SparkSession, tmp_path: Path) -> None:
    doc = write_doc(tmp_path / "dup.json", symbol("BTCUSDT", "0.01"), symbol("BTCUSDT", "0.01"))

    with pytest.raises(ValueError, match="1 symbols"):
        check_unique_symbols(to_symbols(read_exchange_info(spark, doc), date(2026, 12, 29)))
