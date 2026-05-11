import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import websockets
from dotenv import load_dotenv

from config.logging_config import setup_logger


load_dotenv()

logger = setup_logger()

BINANCE_STREAM_URL = os.getenv(
    "BINANCE_STREAM_URL",
    "wss://stream.binance.com:9443/ws",
)

CONFIG_PATH = Path("config/symbols.json")

SYMBOL_MAPPING_PATH = Path("config/symbol_mapping.json")

with SYMBOL_MAPPING_PATH.open("r", encoding="utf-8") as file:
    symbol_mapping = json.load(file)

with CONFIG_PATH.open("r", encoding="utf-8") as file:
    config = json.load(file)

SYMBOLS = config["symbols"]

STREAMS = "/".join([f"{symbol}@ticker" for symbol in SYMBOLS])
STREAM_URL = f"{BINANCE_STREAM_URL.replace('/ws', '')}/stream?streams={STREAMS}"

LOG_DIR = Path("logs")

REQUIRED_TICKER_FIELDS = ["E", "s", "c", "P", "v", "q"]


def validate_ticker_event(raw_event: dict) -> bool:
    if "stream" not in raw_event:
        logger.warning("Invalid event: missing stream field")
        return False

    if "data" not in raw_event:
        logger.warning("Invalid event: missing data field")
        return False

    data = raw_event["data"]

    missing_fields = [
        field for field in REQUIRED_TICKER_FIELDS if field not in data
    ]

    if missing_fields:
        logger.warning("Invalid event: missing fields=%s", missing_fields)
        return False

    return True


def parse_ticker_event(raw_event: dict) -> dict:
    data = raw_event["data"]

    event_time = datetime.fromtimestamp(
        data["E"] / 1000,
        tz=timezone.utc,
    )

    return {
        "stream": raw_event["stream"],
        "symbol": data["s"],
        "price": float(data["c"]),
        "price_change_percent": float(data["P"]),
        "volume": float(data["v"]),
        "quote_volume": float(data["q"]),
        "event_time_utc": event_time.isoformat(),
        "coin_id": symbol_mapping.get(data["s"]),
    }


def write_jsonl(event: dict) -> None:
    LOG_DIR.mkdir(exist_ok=True)

    current_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    log_file = (
        LOG_DIR /
        f"binance_ticker_events_{current_date}.jsonl"
    )

    with log_file.open("a", encoding="utf-8") as file:
        file.write(json.dumps(event) + "\n")

async def listen_tickers() -> None:
    logger.info("Connecting to Binance combined stream...")
    logger.info("Watching %s symbols", len(SYMBOLS))
    logger.info("Writing events to daily JSONL files in logs/")

    async with websockets.connect(STREAM_URL) as websocket:
        logger.info("Connected. Press CTRL+C to stop.")

        while True:
            message = await websocket.recv()
            raw_event = json.loads(message)

            if not validate_ticker_event(raw_event):
                continue

            parsed_event = parse_ticker_event(raw_event)
            write_jsonl(parsed_event)

            logger.info(
                "%s | %s | price=%s | change=%s%%",
                parsed_event["event_time_utc"],
                parsed_event["symbol"],
                parsed_event["price"],
                parsed_event["price_change_percent"],
            )


async def run_forever() -> None:
    reconnect_delay_seconds = 5

    while True:
        try:
            await listen_tickers()
        except KeyboardInterrupt:
            logger.info("Stopped by user.")
            break
        except Exception as error:
            logger.exception("Connection error: %s", error)
            logger.info("Reconnecting in %s seconds...", reconnect_delay_seconds)
            await asyncio.sleep(reconnect_delay_seconds)


if __name__ == "__main__":
    asyncio.run(run_forever())