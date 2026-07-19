import logging
import time
from collections import deque

import redis

from redis_client import Kline, RedisClient
from strategy import StrategyParams, generate_signal

logger = logging.getLogger("main")

_CONN_ERRORS = (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError)

_FALLBACK_RECONNECT_BASE_S = 1.0
_FALLBACK_RECONNECT_MAX_S = 30.0


def now_ms() -> int:
    return int(time.time() * 1000)


def update_buffer(buffer: deque[Kline], new_klines: list[Kline]) -> None:
    for k in new_klines:
        if buffer and buffer[-1].open_time == k.open_time:
            buffer[-1] = k
        else:
            buffer.append(k)


def reconnect(prev: RedisClient | None = None) -> RedisClient:
    base_s = prev.reconnect_base_s if prev else _FALLBACK_RECONNECT_BASE_S
    max_s = prev.reconnect_max_s if prev else _FALLBACK_RECONNECT_MAX_S
    attempt = 0
    while True:
        try:
            client = RedisClient()
            logger.info("Redis reconnected (attempt=%d)", attempt)
            return client
        except _CONN_ERRORS as e:
            sleep_s = min(base_s * 2 ** attempt, max_s)
            logger.warning("Redis connect failed (attempt=%d): %s, retrying in %.1fs",
                           attempt, e, sleep_s)
            time.sleep(sleep_s)
            attempt += 1


def wait_account_update(client: RedisClient,
                        prev_update_time: int) -> tuple[RedisClient, float]:
    timeout_s = client.account_wait_timeout_s
    start = time.monotonic()
    while True:
        time.sleep(client.account_poll_interval_s)
        try:
            account = client.read_account()
            if account.update_time > prev_update_time:
                return client, time.monotonic() - start
        except _CONN_ERRORS:
            client = reconnect(client)
        except ValueError as e:
            logger.warning("Failed to read account during update wait: %s", e)
        if timeout_s > 0 and time.monotonic() - start > timeout_s:
            logger.warning("Account update wait timeout (%.1fs > %.1fs), next round",
                           time.monotonic() - start, timeout_s)
            return client, time.monotonic() - start


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    try:
        client = RedisClient()
    except _CONN_ERRORS:
        client = reconnect()

    params = StrategyParams()
    buffer: deque[Kline] = deque(maxlen=client.buffer_size)

    cold = client.read_klines(last_id=None, count=client.cold_start_count)
    if cold:
        update_buffer(buffer, cold)
        last_id = cold[-1].stream_id
        logger.info("Cold start done: %d klines loaded, last_id=%s", len(cold), last_id)
    else:
        last_id = "$"
        logger.warning("Cold start: empty stream, last_id='$', reading only new data")

    try:
        while True:
            try:
                klines = client.read_klines(last_id, client.read_count,
                                            client.read_block_ms)
            except _CONN_ERRORS:
                client = reconnect(client)
                continue
            if not klines:
                continue

            update_buffer(buffer, klines)
            last_id = klines[-1].stream_id

            delay_ms = now_ms() - buffer[-1].close_time
            if delay_ms > client.max_delay_ms:
                logger.warning("Kline delay %dms exceeds limit %dms, skipping round",
                               delay_ms, client.max_delay_ms)
                continue

            try:
                account = client.read_account()
            except _CONN_ERRORS:
                client = reconnect(client)
                continue
            except ValueError as e:
                logger.warning("Account read failed, skipping round: %s", e)
                continue
            prev_update_time = account.update_time

            signal = generate_signal(buffer, account, params)

            waited_s = 0.0
            if signal is not None:
                try:
                    client.publish_signal(signal)
                except _CONN_ERRORS:
                    client = reconnect(client)
                    continue
                logger.info("Signal published: %s", signal)
                client, waited_s = wait_account_update(client, prev_update_time)

            logger.info("Round: klines=%d last_id=%s delay=%dms %s account_wait=%.1fs",
                        len(klines), last_id, delay_ms,
                        "no signal" if signal is None else f"signal_id={signal.signal_id}",
                        waited_s)
    except KeyboardInterrupt:
        client.close()
        logger.info("Interrupted, connection closed, final last_id=%s", last_id)


if __name__ == "__main__":
    main()
