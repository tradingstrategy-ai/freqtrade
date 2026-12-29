from unittest.mock import MagicMock, PropertyMock

import ccxt
import pytest

from freqtrade.enums import MarginMode, PriceType, TradingMode
from freqtrade.exceptions import TemporaryError
from tests.conftest import get_patched_exchange


def _make_aster(mocker, conf):
    """Return a patched Aster exchange instance with setMarginMode capability."""
    api_mock = MagicMock()
    type(api_mock).has = PropertyMock(return_value={"setMarginMode": True})
    conf["dry_run"] = False
    return get_patched_exchange(mocker, conf, api_mock, exchange="aster"), api_mock


@pytest.mark.parametrize(
    ("side", "stop_price", "price_type", "expected"),
    [
        ("buy", 0.02376, PriceType.LAST, False),
        ("buy", 0.02377, PriceType.LAST, False),
        ("buy", 0.02380, PriceType.LAST, True),
        ("sell", 0.02376, PriceType.LAST, True),
        ("sell", 0.02380, PriceType.LAST, False),
        ("buy", 0.02376, PriceType.MARK, True),
    ],
)
def test_aster_stop_replacement_preflight(mocker, default_conf, side, stop_price, price_type, expected):
    exchange, _ = _make_aster(mocker, default_conf)
    exchange.trading_mode = TradingMode.FUTURES
    mocker.patch.object(exchange, "fetch_ticker", return_value={"last": 0.02377})
    mocker.patch.object(exchange, "fetch_funding_rate", return_value={"markPrice": 0.02375})

    assert exchange.stoploss_replacement_can_rest(
        "MOODENG/USDT:USDT", stop_price, side, {"stoploss_price_type": price_type}
    ) is expected


def test_set_margin_mode_nochange_is_ignored(mocker, default_conf):
    """Aster -4046 NoChange must be treated as success, not a TemporaryError."""
    exchange, api_mock = _make_aster(mocker, default_conf)

    api_mock.set_margin_mode = MagicMock(side_effect=ccxt.NoChange("No need to change margin type"))

    # Should not raise — NoChange means the mode is already correctly set.
    exchange.set_margin_mode("BTC/USDT:USDT", MarginMode.ISOLATED)


def test_set_margin_mode_nochange_accept_fail_also_ignored(mocker, default_conf):
    """NoChange is ignored regardless of accept_fail value."""
    exchange, api_mock = _make_aster(mocker, default_conf)

    api_mock.set_margin_mode = MagicMock(side_effect=ccxt.NoChange("No need to change margin type"))

    exchange.set_margin_mode("BTC/USDT:USDT", MarginMode.ISOLATED, accept_fail=True)
    exchange.set_margin_mode("BTC/USDT:USDT", MarginMode.ISOLATED, accept_fail=False)


def test_set_margin_mode_other_errors_still_raise(mocker, default_conf):
    """Non-NoChange TemporaryErrors must still propagate."""
    exchange, api_mock = _make_aster(mocker, default_conf)

    api_mock.set_margin_mode = MagicMock(side_effect=ccxt.OperationRejected("Some other rejection"))

    with pytest.raises(TemporaryError):
        exchange.set_margin_mode("BTC/USDT:USDT", MarginMode.ISOLATED)


def test_set_margin_mode_success_unchanged(mocker, default_conf):
    """Normal successful set_margin_mode call still works."""
    exchange, api_mock = _make_aster(mocker, default_conf)

    api_mock.set_margin_mode = MagicMock(return_value={"code": 200})

    exchange.set_margin_mode("BTC/USDT:USDT", MarginMode.ISOLATED)
    assert api_mock.set_margin_mode.call_count == 1
