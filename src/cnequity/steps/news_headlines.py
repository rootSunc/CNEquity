"""The ``news_headlines`` and ``flash_news_wire`` steps: one shared fast-news fetch."""

from __future__ import annotations

from datetime import date

from cnequity.config import Config
from cnequity.orchestrator.registry import register_step


@register_step("news_headlines", group="research")
def step_news_headlines(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    # One incremental fetch shared with flash_news_wire (steps/news_feed.py).
    from cnequity.steps.news_feed import stage_news

    return stage_news(config, trade_date, run_id, "news_headlines")


@register_step("flash_news_wire", group="research")
def step_flash_news_wire(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    # Same EastMoney fast-news list as news_headlines: one shared incremental
    # fetch per run (steps/news_feed.py). Fails on empty only while the lake
    # holds no flash news at all — an empty 15-minute window is normal.
    from cnequity.steps.news_feed import stage_news

    return stage_news(config, trade_date, run_id, "flash_news_wire")
