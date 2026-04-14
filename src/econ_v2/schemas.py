from __future__ import annotations

from pathlib import Path

import pandas as pd


STOCK_CANONICAL_PATH = Path("data/canonical/stock/daily_bars.csv")
ECONOMY_CANONICAL_PATH = Path("data/canonical/economy/economic_indicators.csv")
NEWS_CANONICAL_PATH = Path("data/canonical/news/news_articles.csv")

STOCK_REQUIRED_COLUMNS = [
    "trading_date",
    "symbol",
    "ticker",
    "name",
    "market",
    "exchange",
    "asset_type",
    "currency",
    "open",
    "high",
    "low",
    "close",
    "adj_close",
    "volume",
    "source",
    "interval",
    "data_status",
    "fetched_at",
]

ECONOMY_REQUIRED_COLUMNS = [
    "observation_date",
    "indicator_id",
    "indicator_name",
    "source",
    "country",
    "frequency",
    "unit",
    "value",
    "release_date",
    "reference_period",
    "data_status",
    "fetched_at",
]

NEWS_REQUIRED_COLUMNS = [
    "published_at",
    "keyword_id",
    "keyword",
    "source",
    "title",
    "link",
    "originallink",
    "description",
    "data_status",
    "fetched_at",
]

STOCK_KEY_COLUMNS = ["trading_date", "symbol", "source"]
ECONOMY_KEY_COLUMNS = ["observation_date", "indicator_id", "source"]
NEWS_KEY_COLUMNS = ["published_at", "keyword_id", "link", "source"]

STOCK_NUMERIC_COLUMNS = ["open", "high", "low", "close", "adj_close", "volume"]
ECONOMY_NUMERIC_COLUMNS = ["value"]

DATA_STATUS_CODE = {
    "missing": 0,
    "final": 1,
    "preliminary": 2,
    "revised": 3,
    "stale": -1,
    "error": -2,
}


def normalize_date_series(values: pd.Series) -> pd.Series:
    return pd.to_datetime(values, errors="coerce").dt.strftime("%Y-%m-%d")


def write_canonical(df: pd.DataFrame, csv_path: Path) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(csv_path, index=False)
    parquet_path = csv_path.with_suffix(".parquet")
    try:
        df.to_parquet(parquet_path, index=False)
    except Exception:
        # Parquet is a convenience artifact. CSV remains the contract.
        pass


def read_csv_or_empty(path: Path, columns: list[str]) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame(columns=columns)
    return pd.read_csv(path)
