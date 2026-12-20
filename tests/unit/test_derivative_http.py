"""Refusal circuits and request-count contracts, without outbound requests."""

import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import httpx
import polars as pl
import pytest

from cnequity.config import Config
from cnequity.datasets.derivatives import shfe
from cnequity.datasets.derivatives.dce_sina import SinaDceHistory
from cnequity.run_scope import set_run_flags
from cnequity.sources import futures_exchange as common


@pytest.fixture(autouse=True)
def clean():
    common.clear_cache()
    yield
    common.clear_cache()


def test_relative_egress_ledger_has_one_absolute_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CNE_RATE_LIMIT_ROOT", "egress-budget")
    cfg = Config(data_root=tmp_path / "lake")

    assert common._budget_root(cfg) == common._budget_root(None) == cfg.rate_limit_root
    assert cfg.rate_limit_root == tmp_path / "egress-budget"


@pytest.mark.parametrize("status", [403, 412, 429, 456, 503, 567])
def test_refusal_stops_other_dates_and_is_shared_across_configs(tmp_path, monkeypatch, status):
    monkeypatch.setenv("CNE_RATE_LIMIT_ROOT", str(tmp_path / "egress-budget"))
    cfg = Config(data_root=tmp_path / "one")
    other = Config(data_root=tmp_path / "two")
    calls = []

    def handler(req):
        calls.append(req.url)
        return httpx.Response(status, content=b"blocked", headers={"Retry-After": "600"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        for config, day in [(cfg, "1"), (cfg, "2"), (other, "3")]:
            with pytest.raises(common.FuturesSourceBlocked):
                common.fetch_bytes(
                    f"https://hq.sinajs.cn/{day}", config=config, source="sina", client=client
                )
    assert len(calls) == 1
    assert not list((cfg.meta_root / "derivatives" / "http_cache").glob("*.json"))


def test_cache_survives_process_cache_clear_and_simultaneous_misses_are_merged(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    calls = []

    def handler(req):
        calls.append(req.url)
        return httpx.Response(200, content=b'{"data":[1]}')

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:

        def fetch():
            return common.fetch_bytes("https://example.test/daily", config=cfg, client=client)

        with ThreadPoolExecutor(max_workers=2) as pool:
            assert list(pool.map(lambda _: fetch(), range(2))) == [b'{"data":[1]}'] * 2
        common.clear_cache()
        assert fetch() == b'{"data":[1]}'
        assert len(calls) == 1
        set_run_flags(cfg, derivatives_refresh=True)
        fetch()
        assert len(calls) == 2


def test_first_request_removes_disk_entries_past_the_longest_ttl(tmp_path):
    import os
    import time

    cfg = Config(data_root=tmp_path / "lake")
    cache = cfg.meta_root / "derivatives" / "http_cache"
    cache.mkdir(parents=True)
    now = time.time()
    expired, live, other = cache / "old.json", cache / "fresh.json", cache / "notes.txt"
    for path in (expired, live, other):
        path.write_text("{}")
    os.utime(expired, (now - 31 * 86400, now - 31 * 86400))
    os.utime(other, (now - 31 * 86400, now - 31 * 86400))
    os.utime(live, (now - 29 * 86400, now - 29 * 86400))

    def handler(request):
        return httpx.Response(200, content=b"ok")

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        common.fetch_bytes("https://example.test/a", config=cfg, client=client)
        os.utime(live, (now - 31 * 86400, now - 31 * 86400))
        common.fetch_bytes("https://example.test/b", config=cfg, client=client)

    assert not expired.exists()
    # Once per process: a later request does not rescan the directory.
    assert live.exists() and other.exists()


def test_retry_event_counts_the_extra_admitted_send(tmp_path, monkeypatch):
    from equitylake_core.rate_limit import read_state

    cfg = Config(data_root=tmp_path / "lake", source_intervals={"sina": 0})
    monkeypatch.setattr(common.time, "sleep", lambda _seconds: None)
    calls = []

    def handler(request):
        calls.append(request.url)
        if len(calls) == 1:
            raise httpx.ReadError("transient read", request=request)
        return httpx.Response(200, content=b"ok")

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        assert (
            common.fetch_bytes(
                "https://example.test/retry", config=cfg, source="sina", client=client
            )
            == b"ok"
        )
    assert len(calls) == 2
    assert read_state(cfg.rate_limit_root / "events-sina.json")["retry"] == 1


def test_prior_receipts_survive_transport_change_but_czce_options_reparse(tmp_path):
    from cnequity.storage.derivative_evidence import (
        PRE_2004_ARCHIVE_PARSER,
        PRE_ARCHIVE_DECOUPLING_PARSER,
        PRE_CZCE_EXPIRY_REPAIR_PARSER,
        receipt_path,
        record_session,
        session_matches,
    )

    cfg = Config(data_root=tmp_path / "lake")
    day = date(2026, 1, 13)
    frame = pl.DataFrame({"symbol": ["FG2602C1220.CZC"], "trade_date": [day]})
    for dataset, exchange, expected in [
        ("option_bars", "CZC", False),
        ("futures_bars", "CZC", True),
        ("option_bars", "CFE", True),
    ]:
        record_session(cfg, dataset, day, exchange, frame)
        path = receipt_path(cfg, dataset, day, exchange)
        receipt = json.loads(path.read_text())
        receipt["parser"] = PRE_CZCE_EXPIRY_REPAIR_PARSER
        path.write_text(json.dumps(receipt))
        assert session_matches(cfg, dataset, day, exchange, frame) is expected
        receipt["parser"] = PRE_2004_ARCHIVE_PARSER
        path.write_text(json.dumps(receipt))
        assert session_matches(cfg, dataset, day, exchange, frame)
        receipt["parser"] = PRE_ARCHIVE_DECOUPLING_PARSER
        path.write_text(json.dumps(receipt))
        assert session_matches(cfg, dataset, day, exchange, frame)


def test_receipt_cache_sees_a_same_size_rewrite_with_the_old_mtime(tmp_path):
    from cnequity.storage.derivative_evidence import read_json

    path = tmp_path / "receipt.json"
    first = {"parser": "a" * 64}
    second = {"parser": "b" * 64}
    path.write_text(json.dumps(first))
    assert read_json(path)["parser"] == first["parser"]
    stamp = path.stat()
    path.write_text(json.dumps(second))
    os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    assert path.stat().st_size == stamp.st_size
    assert path.stat().st_mtime_ns == stamp.st_mtime_ns
    assert read_json(path)["parser"] == second["parser"]


def test_historical_reader_receipts_require_observed_route_date_and_rows(tmp_path):
    from cnequity.storage.derivative_evidence import (
        PRE_HISTORICAL_READER_REFACTOR_PARSER,
        receipt_path,
        record_session,
        session_matches,
    )

    cfg = Config(data_root=tmp_path / "lake")
    frame = pl.DataFrame({"symbol": ["CU2607.SHF"], "trade_date": [date(2026, 7, 6)]})
    for day, dataset, exchange, expected in [
        (date(2026, 7, 6), "futures_bars", "SHF", True),
        (date(2026, 7, 6), "option_bars", "CZC", False),
        (date(2026, 9, 1), "futures_bars", "SHF", False),
    ]:
        record_session(cfg, dataset, day, exchange, frame)
        path = receipt_path(cfg, dataset, day, exchange)
        receipt = json.loads(path.read_text())
        receipt["parser"] = PRE_HISTORICAL_READER_REFACTOR_PARSER
        path.write_text(json.dumps(receipt))
        assert session_matches(cfg, dataset, day, exchange, frame) is expected
        assert not session_matches(
            cfg,
            dataset,
            day,
            exchange,
            pl.DataFrame({"symbol": ["CU2608.SHF"], "trade_date": [date(2026, 7, 6)]}),
        )


def test_receipts_name_an_explicit_parser_version_that_one_reader_can_bump(tmp_path, monkeypatch):
    from cnequity.storage import derivative_evidence as evidence

    cfg = Config(data_root=tmp_path / "lake")
    day = date(2026, 11, 30)
    frame = pl.DataFrame({"symbol": ["CU2601.SHF"], "trade_date": [day]})
    for dataset, exchange in (("futures_bars", "SHF"), ("option_bars", "CZC")):
        evidence.record_session(cfg, dataset, day, exchange, frame)
        path = evidence.receipt_path(cfg, dataset, day, exchange)
        assert json.loads(path.read_text())["parser"] == "v1"
        assert evidence.session_matches(cfg, dataset, day, exchange, frame)

    # Bumping CZCE options reparses only them.
    monkeypatch.setitem(evidence.PARSER_VERSIONS, ("option_bars", "CZC"), 2)
    assert not evidence.session_matches(cfg, "option_bars", day, "CZC", frame)
    assert evidence.session_matches(cfg, "futures_bars", day, "SHF", frame)


def test_source_hash_receipts_after_the_last_parse_change_count_as_version_one(
    tmp_path, monkeypatch
):
    from cnequity.storage import derivative_evidence as evidence

    cfg = Config(data_root=tmp_path / "lake")
    day = date(2026, 11, 30)
    frame = pl.DataFrame({"symbol": ["CU2601.SHF"], "trade_date": [day]})
    evidence.record_session(cfg, "futures_bars", day, "SHF", frame)
    path = evidence.receipt_path(cfg, "futures_bars", day, "SHF")
    receipt = json.loads(path.read_text())
    for parser, expected in (
        *((h, True) for h in sorted(evidence.V1_SOURCE_HASHES)),
        # Parsed before blank cells were kept null (2026-11-09).
        ("8dc7" + "0" * 60, False),
    ):
        path.write_text(json.dumps({**receipt, "parser": parser}))
        assert evidence.session_matches(cfg, "futures_bars", day, "SHF", frame) is expected
    # Still bound to the rows: a different session does not match.
    path.write_text(json.dumps({**receipt, "parser": sorted(evidence.V1_SOURCE_HASHES)[0]}))
    other = pl.DataFrame({"symbol": ["CU2602.SHF"], "trade_date": [day]})
    assert not evidence.session_matches(cfg, "futures_bars", day, "SHF", other)
    # A later version leaves the old hashes behind.
    monkeypatch.setattr(evidence, "PARSER_VERSION", 2)
    assert not evidence.session_matches(cfg, "futures_bars", day, "SHF", frame)


def test_empty_live_contract_cache_expires_and_does_not_hide_a_new_listing(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    calls = []
    now = common.time.time()
    monkeypatch.setattr(common.time, "time", lambda: now)

    def handler(req):
        calls.append(req.url)
        body = b"x([])" if len(calls) == 1 else b'x([{"d":"2026-09-24","v":1,"p":1,"s":3000}])'
        return httpx.Response(200, content=body)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        history = SinaDceHistory()
        assert history.contract("M2711", config=cfg, client=client) == {}
        assert history.contract("M2711", config=cfg, client=client) == {}
        now += 3601
        assert date(2026, 9, 24) in history.contract("M2711", config=cfg, client=client)
    assert len(calls) == 2


def test_futures_only_does_not_request_or_depend_on_options(monkeypatch):
    urls = []
    monkeypatch.setattr(shfe, "parse_futures", lambda *_: pl.DataFrame({"symbol": ["CU2611.SHF"]}))

    def fetch(url, **kwargs):
        urls.append(url)
        if "kx" in url:
            return b"future"
        raise common.FuturesDayUnavailable("option file unavailable")

    monkeypatch.setattr(shfe, "fetch_bytes", fetch)
    # Match the actual futures URL without assuming its current filename.
    monkeypatch.setattr(shfe, "FUTURES_URL", "https://example.test/kx/{ymd}")
    result = shfe.fetch_shfe_day(date(2026, 9, 24), kind="futures")
    assert result.futures.height == 1 and result.options.is_empty()
    assert len(urls) == 1
