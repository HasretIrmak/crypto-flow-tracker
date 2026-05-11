import json
from pathlib import Path

import requests

from config.logging_config import setup_logger


logger = setup_logger()

OUTPUT_DIR = Path("logs")
OUTPUT_FILE = OUTPUT_DIR / "coingecko_coin_metadata.json"

COINGECKO_MARKETS_URL = "https://api.coingecko.com/api/v3/coins/markets"

COIN_IDS = [
    "bitcoin",
    "ethereum",
    "binancecoin",
    "solana",
    "ripple",
    "cardano",
    "dogecoin",
    "avalanche-2",
    "polkadot",
    "chainlink",
    "matic-network",
    "litecoin",
    "bitcoin-cash",
    "uniswap",
    "cosmos",
    "arbitrum",
    "optimism",
    "near",
    "aptos",
    "filecoin",
]


def fetch_coin_metadata() -> list[dict]:
    params = {
        "vs_currency": "usd",
        "ids": ",".join(COIN_IDS),
        "order": "market_cap_desc",
        "per_page": len(COIN_IDS),
        "page": 1,
        "sparkline": "false",
    }

    logger.info("Fetching CoinGecko metadata for %s coins", len(COIN_IDS))

    response = requests.get(
        COINGECKO_MARKETS_URL,
        params=params,
        timeout=30,
    )
    response.raise_for_status()

    coins = response.json()
    logger.info("Fetched %s coin metadata records", len(coins))

    return coins


def save_metadata(coins: list[dict]) -> None:
    OUTPUT_DIR.mkdir(exist_ok=True)

    with OUTPUT_FILE.open("w", encoding="utf-8") as file:
        json.dump(coins, file, indent=2)

    logger.info("Saved metadata to %s", OUTPUT_FILE)


def main() -> None:
    coins = fetch_coin_metadata()
    save_metadata(coins)


if __name__ == "__main__":
    main()