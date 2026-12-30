"""Fetching under a policy: pacing, retries, the budget, the count and the raw archive."""

from __future__ import annotations

from dataclasses import replace

import pytest

from equitylake_core.raw import RawArchive
from equitylake_core.source import (
    BudgetExhausted,
    Fetcher,
    FetchError,
    Policy,
    Request,
    Response,
    SourceDisabled,
)

REQUEST = Request(
    "vendor", "bars/2024-01-02", "https://example.test/bars", (("day", "2024-01-02"),)
)


class Wire:
    """Answers from a script; records what was sent and how long was slept."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.sent: list[tuple[str, dict]] = []
        self.slept: list[float] = []
        self.now = 0.0

    def transport(self, url, headers, timeout):
        self.sent.append((url, dict(headers)))
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds

    def fetcher(self, policy, archive=None):
        return Fetcher(
            {policy.name: policy},
            archive=archive,
            transport=self.transport,
            sleep=self.sleep,
            clock=lambda: self.now,
        )


def test_a_request_is_sent_with_its_parameters_and_the_policys_headers():
    wire = Wire(Response(200, b"ok"))
    fetcher = wire.fetcher(Policy("vendor", headers={"Authorization": "Bearer secret"}))
    assert fetcher.fetch(REQUEST) == b"ok"
    assert wire.sent == [
        ("https://example.test/bars?day=2024-01-02", {"Authorization": "Bearer secret"})
    ]
    assert fetcher.requests == {"vendor": 1} and fetcher.bytes == {"vendor": 2}


def test_requests_to_one_source_keep_their_distance():
    wire = Wire(Response(200, b"a"), Response(200, b"b"))
    fetcher = wire.fetcher(Policy("vendor", min_interval=13.0))
    fetcher.fetch(REQUEST)
    wire.now += 4.0
    fetcher.fetch(REQUEST)
    assert wire.slept == [9.0]


def test_throttling_and_a_dropped_connection_are_asked_again():
    wire = Wire(Response(429, b"slow down"), ConnectionResetError("reset"), Response(200, b"ok"))
    fetcher = wire.fetcher(Policy("vendor"))
    assert fetcher.fetch(REQUEST) == b"ok"
    assert wire.slept == [2.0, 4.0]
    assert fetcher.requests == {"vendor": 3}


def test_a_refusal_is_not_asked_again_and_says_what_it_was():
    wire = Wire(Response(403, b"no"))
    with pytest.raises(FetchError, match="vendor bars/2024-01-02: HTTP 403") as caught:
        wire.fetcher(Policy("vendor")).fetch(REQUEST)
    assert caught.value.status == 403 and len(wire.sent) == 1


def test_attempts_run_out():
    wire = Wire(*[Response(503, b"")] * 2)
    with pytest.raises(FetchError, match="HTTP 503"):
        wire.fetcher(Policy("vendor", attempts=2)).fetch(REQUEST)
    assert len(wire.sent) == 2


def test_a_spent_budget_sends_nothing_more():
    wire = Wire(Response(200, b"a"), Response(200, b"b"))
    fetcher = wire.fetcher(Policy("vendor", budget=1))
    fetcher.fetch(REQUEST)
    with pytest.raises(BudgetExhausted, match="budget of 1"):
        fetcher.fetch(REQUEST)
    assert len(wire.sent) == 1


def test_a_source_switched_off_is_refused_before_anything_is_sent_waited_for_or_counted():
    wire = Wire()
    fetcher = wire.fetcher(Policy("vendor", min_interval=5.0, budget=1, disabled="off in config"))
    with pytest.raises(SourceDisabled, match="vendor bars/2024-01-02: off in config"):
        fetcher.fetch(REQUEST)
    (answer,) = fetcher.fetch_all([REQUEST])
    assert isinstance(answer, SourceDisabled) and isinstance(answer, FetchError)
    assert wire.sent == [] and wire.slept == [] and fetcher.requests == {}
    assert fetcher.disabled("vendor") == "off in config"
    assert fetcher.disabled("someone else") is None


def test_an_archived_answer_still_serves_a_source_switched_off():
    class Kept:
        def fresh(self, source, key, max_age):
            return b"kept"

    fetcher = Wire().fetcher(Policy("vendor", disabled="off in config"), archive=Kept())
    assert fetcher.fetch(replace(REQUEST, reuse_within=60.0)) == b"kept"


def test_pages_follow_what_each_body_says_comes_next():
    wire = Wire(Response(200, b"next=2"), Response(200, b"next="))

    def following(request, body):
        token = body.decode().partition("=")[2]
        if not token:
            return None
        return Request(request.source, f"{REQUEST.key}#{token}", request.url).with_params(
            page=token
        )

    pages = list(wire.fetcher(Policy("vendor")).pages(REQUEST, following))
    assert [(request.key, body) for request, body in pages] == [
        ("bars/2024-01-02", b"next=2"),
        ("bars/2024-01-02#2", b"next="),
    ]
    assert wire.sent[1][0] == "https://example.test/bars?page=2"


def test_every_answer_is_archived_without_its_credentials(tmp_path):
    archive = RawArchive(tmp_path)
    wire = Wire(Response(500, b"oops"), Response(200, b'{"rows": 1}'))
    fetcher = wire.fetcher(Policy("vendor", headers={"Authorization": "Bearer secret"}), archive)
    fetcher.fetch(REQUEST)
    entries = list(archive.entries("vendor"))
    assert [(entry["key"], entry["status"], entry["bytes"]) for entry in entries] == [
        ("bars/2024-01-02", 500, 4),
        ("bars/2024-01-02", 200, 11),
    ]
    assert entries[1]["params"] == {"day": "2024-01-02"}
    assert archive.body("vendor", entries[0]) == b"oops"
    assert archive.latest("vendor", "bars/2024-01-02") == b'{"rows": 1}'
    assert archive.latest("vendor", "other") is None
    assert list(archive.entries("nobody")) == []
    kept = b"".join(path.read_bytes() for path in (tmp_path / "raw").rglob("*") if path.is_file())
    assert b"secret" not in kept


def test_a_request_can_keep_its_answer_out_of_the_archive(tmp_path):
    archive = RawArchive(tmp_path)
    wire = Wire(Response(200, b"large"), Response(200, b"small"))
    fetcher = wire.fetcher(Policy("vendor"), archive)
    assert (
        fetcher.fetch(Request("vendor", "big", "https://example.test/big", archive=False))
        == b"large"
    )
    kept = Request("vendor", "small", "https://example.test/small", archive=False).with_params(
        a="1"
    )
    assert kept.archive is False
    assert fetcher.fetch(Request("vendor", "small", "https://example.test/small")) == b"small"
    assert [entry["key"] for entry in archive.entries("vendor")] == ["small"]
    assert fetcher.requests == {"vendor": 2}


@pytest.mark.real_backoff
def test_several_requests_are_in_flight_but_their_starts_keep_their_distance():
    import threading
    import time

    starts: list[float] = []
    in_flight = peak = 0
    lock = threading.Lock()

    def slow(url, headers, timeout):
        nonlocal in_flight, peak
        with lock:
            starts.append(time.monotonic())
            in_flight += 1
            peak = max(peak, in_flight)
        time.sleep(0.2)
        with lock:
            in_flight -= 1
        return Response(404 if url.endswith("/7") else 200, url.encode())

    fetcher = Fetcher(
        {"vendor": Policy("vendor", min_interval=0.05, concurrency=4, attempts=1)}, transport=slow
    )
    requests = [Request("vendor", str(i), f"https://example.test/{i}") for i in range(12)]
    began = time.monotonic()
    answers = fetcher.fetch_all(requests)
    assert [a for i, a in enumerate(answers) if i != 7] == [
        f"https://example.test/{i}".encode() for i in range(12) if i != 7
    ]
    assert isinstance(answers[7], FetchError) and answers[7].status == 404
    # Slots are booked min_interval apart from a first one taken after `began`,
    # and none starts before its slot. A thread that wakes late only moves its
    # own start later, so this holds however loaded the machine is.
    assert all(at >= began + k * 0.05 for k, at in enumerate(sorted(starts)))
    # Each request holds the transport four slots long, so requests overlap,
    # and never more than the policy allows. Counted, not timed.
    assert 1 < peak <= 4
    assert fetcher.requests == {"vendor": 12}


def test_a_budget_holds_across_threads():
    fetcher = Fetcher(
        {"vendor": Policy("vendor", concurrency=4, budget=5)},
        transport=lambda url, headers, timeout: Response(200, b"x"),
    )
    answers = fetcher.fetch_all(
        [Request("vendor", str(i), "https://example.test") for i in range(9)]
    )
    assert sum(1 for a in answers if a == b"x") == 5
    assert sum(1 for a in answers if isinstance(a, BudgetExhausted)) == 4
    assert fetcher.requests == {"vendor": 5}


def test_a_source_plans_the_gaps_and_gather_sorts_the_answers():
    import json

    import polars as pl

    from equitylake_core.source import gather

    class Daily:
        def plan(self, gaps):
            return [
                Request("vendor", period, f"https://example.test/{period}", cells=((period, ""),))
                for period in gaps["period"].to_list()
            ]

        def parse(self, request, body):
            return pl.DataFrame(json.loads(body), schema={"day": pl.String, "v": pl.Int64})

    bodies = {
        "https://example.test/2026-11-18": Response(200, b'[{"day": "2026-11-18", "v": 1}]'),
        "https://example.test/2026-11-19": Response(200, b"[]"),
        "https://example.test/2026-11-20": Response(503, b""),
    }
    fetcher = Fetcher(
        {"vendor": Policy("vendor", attempts=1)}, transport=lambda url, h, t: bodies[url]
    )
    gaps = pl.DataFrame({"period": list(d[-10:] for d in bodies), "entity": [""] * 3})
    got = gather(fetcher, Daily(), gaps)
    assert got.rows["day"].to_list() == ["2026-11-18"]
    assert got.empty == [("2026-11-19", "")]
    assert [failure.request.key for failure in got.failed] == ["2026-11-20"]


def test_a_policy_can_bring_its_own_transport():
    wire = Wire(Response(200, b"own"))
    fetcher = Fetcher(
        {"vendor": Policy("vendor", transport=wire.transport)},
        transport=lambda url, h, t: pytest.fail("the fetcher's own transport was used"),
    )
    assert fetcher.fetch(REQUEST) == b"own"
    assert len(wire.sent) == 1


def test_a_body_the_check_refuses_is_asked_again_then_fails():
    from equitylake_core.source import Retry

    def busy(body):
        if body == b"busy":
            raise Retry("server busy")

    wire = Wire(Response(200, b"busy"), Response(200, b"ok"))
    assert wire.fetcher(Policy("vendor")).fetch(REQUEST, check=busy) == b"ok"
    assert wire.slept == [2.0]

    wire = Wire(*(Response(200, b"busy") for _ in range(2)))
    with pytest.raises(FetchError, match="retry: server busy") as caught:
        wire.fetcher(Policy("vendor", attempts=2)).fetch(REQUEST, check=busy)
    assert caught.value.status == 200


def test_gather_walks_every_page_and_a_failed_page_fails_its_request():
    import json

    import polars as pl

    from equitylake_core.source import Retry, gather

    class Paged:
        def plan(self, gaps):
            return [
                Request("vendor", f"{p}:1", f"https://example.test/{p}/1", cells=((p, ""),))
                for p in gaps["period"].to_list()
            ]

        def following(self, request, body, earlier):
            page = json.loads(body)
            if page.get("busy"):
                raise Retry("busy")
            if len(earlier) + 1 >= page["pages"]:
                return None
            n = len(earlier) + 2
            day = request.key.split(":")[0]
            return Request("vendor", f"{day}:{n}", f"https://example.test/{day}/{n}")

        def parse(self, request, body):
            rows = json.loads(body)["rows"]
            return pl.DataFrame(rows, schema={"v": pl.Int64})

    def page(pages, *rows):
        return Response(
            200, json.dumps({"pages": pages, "rows": [{"v": v} for v in rows]}).encode()
        )

    answers = {
        "https://example.test/a/1": [page(2, 1)],
        "https://example.test/a/2": [Response(200, b'{"busy": true}'), page(2, 2)],
        "https://example.test/b/1": [page(1)],
        "https://example.test/c/1": [page(2, 3)],
        "https://example.test/c/2": [Response(404, b"")],
    }
    fetcher = Fetcher(
        {"vendor": Policy("vendor", attempts=2)},
        transport=lambda url, h, t: answers[url].pop(0),
        sleep=lambda s: None,
    )
    got = gather(fetcher, Paged(), pl.DataFrame({"period": ["a", "b", "c"], "entity": [""] * 3}))
    assert got.rows["v"].to_list() == [1, 2]
    assert got.empty == [("b", "")]
    assert [f.request.key for f in got.failed] == ["c:2"]


def test_any_object_with_put_is_an_archive():
    kept = []

    class Mine:
        def put(self, source, key, url, params, status, body):
            kept.append((source, key, status, body))

    wire = Wire(Response(500, b"no"), Response(200, b"ok"))
    wire.fetcher(Policy("vendor"), archive=Mine()).fetch(REQUEST)
    assert kept == [
        ("vendor", "bars/2024-01-02", 500, b"no"),
        ("vendor", "bars/2024-01-02", 200, b"ok"),
    ]


def test_a_request_with_a_body_is_posted_and_one_without_is_not():
    seen = []

    def transport(url, headers, timeout, body=None):
        seen.append((url, body))
        return Response(200, b"ok")

    fetcher = Fetcher({"s": Policy("s")}, transport=transport, sleep=lambda _s: None)
    fetcher.fetch(Request("s", "get", "https://example.test/a"))
    fetcher.fetch(Request("s", "post/1", "https://example.test/b", body=b"[1]"))
    assert seen == [("https://example.test/a", None), ("https://example.test/b", b"[1]")]


def test_an_answer_the_source_cannot_read_fails_only_its_request():
    import polars as pl

    from equitylake_core.source import gather

    class Picky:
        def plan(self, gaps):
            return [Request("vendor", p, f"https://example.test/{p}") for p in gaps["period"]]

        def parse(self, request, body):
            if body == b"garbled":
                raise FetchError(request, "unreadable")
            return pl.DataFrame({"v": [1]})

    bodies = {"https://example.test/a": b"ok", "https://example.test/b": b"garbled"}
    fetcher = Fetcher(
        {"vendor": Policy("vendor")}, transport=lambda url, h, t: Response(200, bodies[url])
    )
    got = gather(fetcher, Picky(), pl.DataFrame({"period": ["a", "b"], "entity": ["", ""]}))
    assert got.rows.height == 1
    assert [str(f) for f in got.failed] == ["vendor b: unreadable"]


def test_a_fresh_archived_answer_is_used_instead_of_asking_again(tmp_path):
    from dataclasses import replace
    from datetime import datetime, timedelta, timezone

    archive = RawArchive(tmp_path)
    request = replace(REQUEST, reuse_within=3600.0)
    wire = Wire(Response(200, b"first"))
    fetcher = wire.fetcher(Policy("vendor"), archive=archive)
    assert fetcher.fetch(request) == b"first"
    assert fetcher.fetch(request) == b"first"
    assert len(wire.sent) == 1 and fetcher.reused == {"vendor": 1}

    # Too old, a refusal, or a body the check refuses: ask the source.
    old = datetime.now(timezone.utc) - timedelta(hours=2)
    archive.put("vendor", "stale", "u", {}, 200, b"old", fetched_at=old)
    assert archive.fresh("vendor", "stale", 3600) is None
    archive.put("vendor", "refused", "u", {}, 503, b"busy")
    assert archive.fresh("vendor", "refused", 3600) is None

    from equitylake_core.source import Retry

    def busy(body):
        if body == b"first":
            raise Retry("not an answer")

    wire = Wire(Response(200, b"second"))
    again = wire.fetcher(Policy("vendor"), archive=archive)
    assert again.fetch(request, check=busy) == b"second"
    assert again.reused == {}


def test_a_request_without_reuse_always_asks():
    class Keeps:
        def put(self, *args):
            return None

        def fresh(self, source, key, max_age):
            raise AssertionError("not asked")

    wire = Wire(Response(200, b"ok"))
    assert wire.fetcher(Policy("vendor"), archive=Keeps()).fetch(REQUEST) == b"ok"


def test_a_driven_source_fans_out_and_returns_only_the_pages_it_keeps():
    import json

    import polars as pl

    from equitylake_core.source import gather

    class Splitting:
        """Asks the whole day; a total over 2 is asked again in two halves."""

        def plan(self, gaps):
            return [Request("vendor", "day", "https://example.test/all", cells=(("d", ""),))]

        def answer(self, fetcher, request):
            body = fetcher.fetch(request)
            if json.loads(body)["total"] <= 2:
                return [(request, body)]
            halves = [replace_url(request, part) for part in ("a", "b")]
            return [(half, fetcher.fetch(half)) for half in halves]

        def parse(self, request, body):
            return pl.DataFrame({"id": json.loads(body)["ids"]}, schema={"id": pl.String})

    def replace_url(request, part):
        from dataclasses import replace

        return replace(request, key=f"day:{part}", url=f"https://example.test/{part}")

    bodies = {
        "https://example.test/all": b'{"total": 3, "ids": ["1", "2"]}',
        "https://example.test/a": b'{"total": 2, "ids": ["1", "2"]}',
        "https://example.test/b": b'{"total": 1, "ids": ["3"]}',
    }
    sent = []

    def transport(url, headers, timeout):
        sent.append(url)
        return Response(200, bodies[url])

    fetcher = Fetcher({"vendor": Policy("vendor")}, transport=transport)
    got = gather(fetcher, Splitting(), pl.DataFrame({"period": ["d"], "entity": [""]}))
    assert sorted(got.rows["id"].to_list()) == ["1", "2", "3"]
    assert fetcher.requests == {"vendor": 3} and len(sent) == 3


def test_a_driven_source_that_cannot_answer_fails_only_its_request():
    import polars as pl

    from equitylake_core.source import gather

    class Refusing:
        def plan(self, gaps):
            return [
                Request("vendor", p, f"https://example.test/{p}", cells=((p, ""),))
                for p in gaps["period"].to_list()
            ]

        def answer(self, fetcher, request):
            if request.key == "bad":
                raise FetchError(request, "the split did not add up")
            return [(request, fetcher.fetch(request))]

        def parse(self, request, body):
            return pl.DataFrame()

    fetcher = Fetcher({"vendor": Policy("vendor")}, transport=lambda url, h, t: Response(200, b""))
    got = gather(fetcher, Refusing(), pl.DataFrame({"period": ["bad", "ok"], "entity": ["", ""]}))
    assert [f.request.key for f in got.failed] == ["bad"]
    assert got.empty == [("ok", "")]


def test_a_replay_answers_each_key_in_capture_order_and_repeats_the_last():
    from equitylake_core.source import ReplayFetcher, Retry

    replay = ReplayFetcher({"bars/2024-01-02": [b"first", b"second"]})
    assert replay.fetch(REQUEST) == b"first"
    assert replay.fetch(REQUEST) == b"second"
    assert replay.fetch(REQUEST) == b"second"
    assert replay.requests == {"vendor": 3}

    def wants_second(body):
        if body != b"second":
            raise Retry("not yet")

    again = ReplayFetcher({"bars/2024-01-02": [b"first", b"second"]})
    assert again.fetch(REQUEST, check=wants_second) == b"second"

    def never(body):
        raise Retry("never")

    with pytest.raises(FetchError, match="retry: never"):
        ReplayFetcher({"bars/2024-01-02": [b"x"]}).fetch(REQUEST, check=never)
    with pytest.raises(FetchError, match="no saved answer"):
        ReplayFetcher({}).fetch(REQUEST)


def test_raw_archive_masks_credentials_but_keeps_cursors(tmp_path):
    archive = RawArchive(tmp_path)
    archive.put(
        "vendor",
        "k",
        "https://user:pw@example.test/v1?symbols=A,B&apiKey=s3cret&page_token=abc",
        {"apiKey": "s3cret", "access_token": "t", "page_token": "abc", "symbols": "A,B"},
        200,
        b"{}",
    )
    archive.put("vendor", "k2", "https://example.test/v1?symbols=A,B", {"limit": "5"}, 200, b"{}")
    archive.put(
        "vendor",
        "k3",
        "https://example.test/v1",
        {"key": "s", "auth": "a", "proxy": "p", "csrf_token": "c", "NextToken": "n"},
        200,
        b"{}",
    )
    first, second, third = archive.entries("vendor")
    assert third["params"] == {
        "key": "<redacted>",
        "auth": "<redacted>",
        "proxy": "<redacted>",
        "csrf_token": "<redacted>",
        "NextToken": "n",
    }
    assert first["params"] == {
        "apiKey": "<redacted>",
        "access_token": "<redacted>",
        "page_token": "abc",
        "symbols": "A,B",
    }
    assert "s3cret" not in first["url"] and "pw" not in first["url"]
    assert "page_token=abc" in first["url"]
    assert second["url"] == "https://example.test/v1?symbols=A,B"
    assert archive.latest("vendor", "k") == b"{}"


def test_an_archive_of_the_earlier_layout_moves_into_sidecars(tmp_path):
    import gzip
    import hashlib
    import json

    from equitylake_core.raw import migrate_layout, old_layout_days
    from equitylake_core.upgrade import format_migrations, owed

    day = tmp_path / "raw" / "vendor" / "2024-01-02"
    day.mkdir(parents=True)
    lines = []
    for key, status, body in [("bars/2024-01-02", 500, b"oops"), ("bars/2024-01-02", 200, b"ok")]:
        digest = hashlib.sha256(body).hexdigest()
        (day / f"{digest}.gz").write_bytes(gzip.compress(body))
        lines.append(
            {
                "key": key,
                "url": "https://example.test/bars",
                "params": {"apiKey": "<redacted>", "day": "2024-01-02"},
                "status": status,
                "bytes": len(body),
                "sha256": digest,
                "fetched_at": f"2024-01-02T10:00:0{len(lines)}+00:00",
            }
        )
    (day / "index.jsonl").write_text("".join(json.dumps(line) + "\n" for line in lines))
    assert [m.id for m in owed({}, format_migrations(tmp_path))] == ["core.raw-sidecars"]
    assert migrate_layout(tmp_path, apply=False) == {"days": 1, "affected": 2, "bytes": 6}
    assert day.is_dir()

    migrate_layout(tmp_path, apply=True)
    assert old_layout_days(tmp_path) == [] and not (tmp_path / "raw" / "vendor").exists()
    archive = RawArchive(tmp_path)
    entries = list(archive.entries("vendor"))
    assert [(e["key"], e["status"], e["fetched_at"]) for e in entries] == [
        ("bars/2024-01-02", 500, "2024-01-02T10:00:00+00:00"),
        ("bars/2024-01-02", 200, "2024-01-02T10:00:01+00:00"),
    ]
    assert archive.latest("vendor", "bars/2024-01-02") == b"ok"
    assert entries[1]["params"]["apiKey"] == "<redacted>"
    assert (tmp_path / "raw/bars/source=vendor/captured_date=2024-01-02").is_dir()
    assert owed({}, format_migrations(tmp_path)) == []
