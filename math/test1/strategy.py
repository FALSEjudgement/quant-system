import uuid
from collections.abc import Sequence
from dataclasses import dataclass

from redis_client import AccountState, Kline, OrderSignal


@dataclass
class StrategyParams:
    fast_window: int = 5
    slow_window: int = 20
    trade_quantity: float = 0.001
    base_asset: str = "BTC"
    quote_asset: str = "USDT"
    flat_threshold: float = 1e-5


def _sma(closes: Sequence[float], window: int) -> float:
    return sum(closes[-window:]) / window


def _free(account: AccountState, asset: str) -> float:
    return account.balances.get(asset, {}).get("free", 0.0)


def generate_signal(klines: Sequence[Kline],
                    account: AccountState,
                    params: StrategyParams) -> OrderSignal | None:
    closed = [k for k in klines if k.is_closed]
    if len(closed) < params.slow_window + 1:
        return None

    closes = [k.close for k in closed]
    fast_now = _sma(closes, params.fast_window)
    slow_now = _sma(closes, params.slow_window)
    fast_prev = _sma(closes[:-1], params.fast_window)
    slow_prev = _sma(closes[:-1], params.slow_window)

    last = closed[-1]
    base_free = _free(account, params.base_asset)
    quote_free = _free(account, params.quote_asset)

    if (fast_prev <= slow_prev and fast_now > slow_now
            and base_free < params.flat_threshold
            and quote_free >= last.close * params.trade_quantity):
        return OrderSignal(
            signal_id=str(uuid.uuid4()),
            timestamp=last.close_time,
            symbol=last.symbol,
            side="BUY",
            order_type="MARKET",
            quantity=params.trade_quantity,
            price=None,
            reason=(f"golden_cross fast={params.fast_window} slow={params.slow_window} "
                    f"fast_now={fast_now:.2f} slow_now={slow_now:.2f} close={last.close}"),
        )

    if (fast_prev >= slow_prev and fast_now < slow_now
            and base_free >= params.flat_threshold):
        return OrderSignal(
            signal_id=str(uuid.uuid4()),
            timestamp=last.close_time,
            symbol=last.symbol,
            side="SELL",
            order_type="MARKET",
            quantity=min(base_free, params.trade_quantity),
            price=None,
            reason=(f"death_cross fast={params.fast_window} slow={params.slow_window} "
                    f"fast_now={fast_now:.2f} slow_now={slow_now:.2f} close={last.close}"),
        )

    return None
