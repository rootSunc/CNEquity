from datetime import date

import polars as pl
import pytest

import cnequity.steps  # noqa: F401
from cnequity.config import Config
from cnequity.derive.sentiment_scores import compute_sentiment_scores
from cnequity.domain.schemas import validate_dataframe
from cnequity.query import load


@pytest.fixture
def sentiment_lake(tmp_path):
    root = tmp_path / "data"
    part = root / "curated" / "announcement_index" / "announce_date=2024-06-28"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "announcement_id": ["a1", "a2", "a3", "a2"],
            "symbol": ["600519.SH", "600519.SH", "000001.SZ", "600519.SH"],
            "title": ["业绩超预期增长", "分红方案公布", "日常经营公告", "分红方案公布修订"],
            "announce_date": [date(2024, 6, 28)] * 4,
            "category": ["", "", "", ""],
            "url": ["", "", "", ""],
            "source": ["cninfo"] * 4,
            "data_version": ["v1"] * 4,
            "fetched_at": [
                "2024-06-28T00:00:00+00:00",
                "2024-06-28T00:00:00+00:00",
                "2024-06-28T00:00:00+00:00",
                "2024-06-28T00:00:01+00:00",
            ],
        }
    ).write_parquet(part / "part-0.parquet")
    return Config(data_root=root)


def test_sentiment_scores_from_announcements(sentiment_lake):
    df = compute_sentiment_scores(sentiment_lake, date(2024, 6, 28))
    ann = df.filter(pl.col("score_channel") == "announcement_keywords")
    assert ann.height == 2
    moutai = ann.filter(pl.col("symbol") == "600519.SH")
    assert moutai["sentiment_score"][0] > 0
    assert moutai["headline_count"][0] == 2


def test_sentiment_scores_schema(sentiment_lake):
    raw = (
        compute_sentiment_scores(sentiment_lake, date(2024, 6, 28))
        .filter(pl.col("score_channel") == "announcement_keywords")
        .with_columns(
            source=pl.lit("derived"),
            data_version=pl.lit("v1"),
            fetched_at=pl.lit("2024-06-28T00:00:00+00:00"),
        )
    )
    out = validate_dataframe(raw, "sentiment_scores")
    assert out.height == 2


def test_load_analyst_consensus(tmp_path):
    root = tmp_path / "data"
    part = root / "curated" / "analyst_consensus" / "forecast_date=2024-06-28"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600519.SH"],
            "forecast_date": [date(2024, 6, 28)],
            "forecast_year": [2024],
            "eps_forecast": [50.5],
            "pe_forecast": [25.0],
            "target_price": [1800.0],
            "rating": ["买入"],
            "analyst_count": [12],
            "source": ["eastmoney"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-28T00:00:00+00:00"],
        }
    ).write_parquet(part / "part-0.parquet")
    cfg = Config(data_root=root)
    df = load("analyst_consensus", start="2024-06-28", end="2024-06-28", config=cfg)
    assert df.height == 1


# AkShare is a retired package now; `test_tdx_decoupling.py` guards both the
# import ban and the pyproject declaration for the whole retired set.
