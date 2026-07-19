import json
import logging
from dataclasses import asdict, dataclass

import redis
import yaml

logger = logging.getLogger(__name__)

_REQUIRED_REDIS_FIELDS = (
    "unix_socket_path", "password", "db",
    "socket_timeout", "socket_connect_timeout", "decode_responses",
)
_REQUIRED_KEY_FIELDS = ("kline_stream", "account_hash", "signal_channel")
_REQUIRED_SETTINGS_FIELDS = (
    "buffer_size", "cold_start_count", "read_count", "read_block_ms",
    "max_delay_ms", "account_poll_interval_s", "account_wait_timeout_s",
    "reconnect_base_s", "reconnect_max_s",
)


@dataclass
class Kline:

    stream_id: str
    symbol: str
    open_time: int
    close_time: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_closed: bool


@dataclass
class AccountState:

    update_time: int
    balances: dict[str, dict[str, float]]


@dataclass
class OrderSignal:

    signal_id: str
    timestamp: int
    symbol: str
    side: str
    order_type: str
    quantity: float
    price: float | None
    reason: str


class RedisClient:

    def __init__(self,
                 redis_yaml: str = "config/redis.yaml",
                 key_yaml: str = "config/redis_key.yaml") -> None:
        conn = self._load_section(redis_yaml, "redis", _REQUIRED_REDIS_FIELDS)
        keys = self._load_section(key_yaml, "keys", _REQUIRED_KEY_FIELDS)
        settings = self._load_section(key_yaml, "settings", _REQUIRED_SETTINGS_FIELDS)

        self.kline_stream: str = keys["kline_stream"]
        self.account_hash: str = keys["account_hash"]
        self.signal_channel: str = keys["signal_channel"]

        self.buffer_size: int = int(settings["buffer_size"])
        self.cold_start_count: int = int(settings["cold_start_count"])
        self.read_count: int = int(settings["read_count"])
        self.read_block_ms: int = int(settings["read_block_ms"])
        self.max_delay_ms: int = int(settings["max_delay_ms"])
        self.account_poll_interval_s: float = float(settings["account_poll_interval_s"])
        self.account_wait_timeout_s: float = float(settings["account_wait_timeout_s"])
        self.reconnect_base_s: float = float(settings["reconnect_base_s"])
        self.reconnect_max_s: float = float(settings["reconnect_max_s"])

        self._redis = redis.Redis(
            unix_socket_path=conn["unix_socket_path"],
            password=conn["password"] or None,
            db=int(conn["db"]),
            socket_timeout=conn["socket_timeout"],
            socket_connect_timeout=conn["socket_connect_timeout"],
            decode_responses=bool(conn["decode_responses"]),
        )
        self._redis.ping()

    @staticmethod
    def _load_section(path: str, section: str, required: tuple[str, ...]) -> dict:
        with open(path, encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
        if section not in data or not isinstance(data[section], dict):
            raise ValueError(f"{path}: missing '{section}' section")
        missing = [k for k in required if k not in data[section]]
        if missing:
            raise ValueError(f"{path}: '{section}' section missing fields {missing}")
        return data[section]

    def read_klines(self, last_id: str | None,
                    count: int | None = None,
                    block_ms: int | None = None) -> list[Kline]:
        count = count if count is not None else self.read_count
        if last_id is None:
            entries = self._redis.xrevrange(self.kline_stream, "+", "-", count=count)
            entries.reverse()
        else:
            block_ms = block_ms if block_ms is not None else self.read_block_ms
            resp = self._redis.xread({self.kline_stream: last_id},
                                     count=count, block=block_ms)
            entries = resp[0][1] if resp else []

        klines: list[Kline] = []
        for stream_id, fields in entries:
            try:
                klines.append(self._parse_kline(stream_id, fields))
            except (KeyError, ValueError, TypeError) as e:
                logger.warning("Kline parse failed, skip stream_id=%s: %s", stream_id, e)
        return klines

    @staticmethod
    def _parse_kline(stream_id: str, f: dict[str, str]) -> Kline:
        return Kline(
            stream_id=stream_id,
            symbol=f["symbol"],
            open_time=int(f["open_time"]),
            close_time=int(f["close_time"]),
            open=float(f["open"]),
            high=float(f["high"]),
            low=float(f["low"]),
            close=float(f["close"]),
            volume=float(f["volume"]),
            is_closed=f["is_closed"].lower() in ("1", "true"),
        )

    def read_account(self) -> AccountState:
        raw = self._redis.hgetall(self.account_hash)
        if not raw:
            raise ValueError(f"Account hash '{self.account_hash}' does not exist or is empty")
        if "update_time" not in raw:
            raise ValueError(f"Account hash '{self.account_hash}' missing update_time field")
        balances: dict[str, dict[str, float]] = {}
        for asset, value in raw.items():
            if asset == "update_time":
                continue
            try:
                bal = json.loads(value)
                balances[asset] = {"free": float(bal["free"]),
                                   "locked": float(bal["locked"])}
            except (json.JSONDecodeError, KeyError, TypeError, ValueError) as e:
                raise ValueError(
                    f"Account hash '{self.account_hash}' field '{asset}' parse failed: {e}") from e
        return AccountState(update_time=int(raw["update_time"]), balances=balances)

    def publish_signal(self, signal: OrderSignal) -> int:
        receivers = self._redis.publish(self.signal_channel,
                                        json.dumps(asdict(signal)))
        if receivers == 0:
            logger.warning("No signal receivers (exec layer may be offline): %s", signal.signal_id)
        return receivers

    def close(self) -> None:
        self._redis.close()
