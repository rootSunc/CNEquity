"""Shared EastMoney request budgets and host-family breakers.

The ledger follows ``CNE_RATE_LIMIT_ROOT`` so lakes using one egress can
coordinate. A legacy lake-local ledger is imported once per lake and day.
Rules are enforced before a request leaves the process, for the datacenter
host family (push2's were removed with push2, 2026-11-29):

==============  ===================================================
breaker trips   3 refusals in a row (a success resets the count);
                timeouts are not refusals
refusal         403/429/5xx, connection refused / reset / dropped,
                "busy" retries exhausted
not a refusal   this machine offline or asleep, a dead local proxy
rest            5xx or a dropped connection: 5, 15, then 60 minutes;
                403/429/"busy": an hour, then the rest of the day
daily budget    ``datacenter_daily_budget`` (0 = count only)
==============  ===================================================

A vendor-wide ``daily_budget`` caps every guarded EastMoney request.

A tripped breaker rests that host family, across processes. Once the rest is
over one request goes out to test the host: an answer closes the breaker,
another refusal starts the next, longer rest. A request refused here raises a
:class:`EastMoneyHostBlockedError`, an ``httpx.ConnectError``, so every caller
already treats it as a dead route: fail fast, no retry, and its own fallbacks
run.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

import httpx

from cnequity.sources.network import never_sent
from equitylake_core.lock import LockLevel, exclusive_lock
from equitylake_core.rate_limit import write_state

if TYPE_CHECKING:
    from cnequity.config import Config

logger = logging.getLogger(__name__)

# Statuses that mean "this IP is being refused", not "this request was bad".
_TRIP_STATUSES = frozenset({403, 429})

#: Minutes a tripped breaker rests before one request tests the host, by how
#: many tests have failed; the last entry repeats. ``None`` is the rest of the
#: day: asking on while this IP is being refused is what gets it banned.
_REST_MINUTES: dict[str, tuple[int | None, ...]] = {
    "unstable": (5, 15, 60),
    "refused": (60, None),
}
#: A test that has not reported back for this long was cut off; another may go.
_TEST_LEASE_SECONDS = 120.0


class EastMoneyHostBlockedError(httpx.ConnectError):
    """An EastMoney request refused locally, before anything was sent."""


class EastMoneyProxyUnreachableError(httpx.ConnectError, httpx.ProxyError):
    """The configured local proxy refused the connection; EastMoney was never reached.

    Still a ``ConnectError`` so every caller treats the route as dead, and a
    ``ProxyError`` so it never counts as the host refusing this IP.
    """


class DatacenterBlockedError(EastMoneyHostBlockedError):
    """A datacenter request refused locally."""


class DatacenterBreakerOpenError(DatacenterBlockedError):
    """Refused because datacenter is resting after refusing this IP repeatedly."""


class DatacenterBudgetExhaustedError(DatacenterBlockedError):
    """Refused because today's datacenter request budget is spent."""


@dataclass(frozen=True)
class _Profile:
    name: str
    hosts: tuple[str, ...]
    breaker_attr: str
    budget_attr: str
    strikes_attr: str | None
    timeouts_are_refusals: bool
    breaker_error: type[EastMoneyHostBlockedError]
    budget_error: type[EastMoneyHostBlockedError]

    def matches(self, url: str) -> bool:
        host = (urlparse(url).hostname or "").lower()
        return any(host == h or host.endswith("." + h) for h in self.hosts)

    def strikes_needed(self, config: Config) -> int:
        if self.strikes_attr is None:
            return 1
        return max(1, int(getattr(config, self.strikes_attr, 3) or 3))


DATACENTER = _Profile(
    name="datacenter",
    hosts=("datacenter-web.eastmoney.com", "datacenter.eastmoney.com"),
    breaker_attr="eastmoney_datacenter_breaker",
    budget_attr="eastmoney_datacenter_daily_budget",
    strikes_attr="eastmoney_datacenter_breaker_strikes",
    timeouts_are_refusals=False,
    breaker_error=DatacenterBreakerOpenError,
    budget_error=DatacenterBudgetExhaustedError,
)
_PROFILES = (DATACENTER,)


def profile_for(url: str) -> _Profile | None:
    return next((p for p in _PROFILES if p.matches(url)), None)


def is_datacenter_url(url: str) -> bool:
    return DATACENTER.matches(url)


def _today() -> date:
    """The local calendar day; budgets and strikes reset at midnight."""
    return datetime.now().astimezone().date()


def _now() -> float:
    return time.time()


def _rest_until(kind: str, tests_failed: int) -> float:
    steps = _REST_MINUTES[kind]
    minutes = steps[min(tests_failed, len(steps) - 1)]
    if minutes is not None:
        return _now() + minutes * 60
    local = datetime.fromtimestamp(_now()).astimezone()
    return datetime.combine(local.date() + timedelta(days=1), datetime.min.time()).timestamp()


def _resting_until(breaker: dict[str, Any]) -> float:
    """When *breaker*'s rest ends (epoch seconds)."""
    until = breaker.get("until")
    if isinstance(until, int | float) and not isinstance(until, bool):
        return float(until)
    # Written by a version that rested until midnight: count from the trip.
    try:
        tripped_at = datetime.fromisoformat(str(breaker.get("at"))).timestamp()
    except ValueError:
        return 0.0
    return tripped_at + (_REST_MINUTES["unstable"][0] or 0) * 60


def _clock(moment: float) -> str:
    return datetime.fromtimestamp(moment).astimezone().isoformat(timespec="minutes")


def resting_until(section: dict[str, Any]) -> datetime:
    """When the tripped breaker of a :func:`status` section next lets a request through."""
    return datetime.fromtimestamp(_resting_until(section["breaker"])).astimezone()


def breaker_state(section: dict[str, Any]) -> str:
    """``closed``, ``open`` (resting) or ``half_open`` (one request may test the host)."""
    breaker = section.get("breaker")
    if not breaker:
        return "closed"
    return "open" if _now() < _resting_until(breaker) else "half_open"


def _state_path(config: Config) -> Path:
    return config.rate_limit_root / "eastmoney_guard.json"


def _legacy_state_path(config: Config) -> Path:
    return Path(config.meta_root) / "state" / "eastmoney_guard.json"


@contextmanager
def _locked(config: Config):
    path = _state_path(config)
    path.parent.mkdir(parents=True, exist_ok=True)
    with exclusive_lock(path.with_suffix(".lock"), timeout=60.0, level=LockLevel.LEAF):
        yield path


def _read_raw(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8")
    except OSError:
        return None


def _load(
    path: Path, today: date, legacy_path: Path | None = None, *, raw_text: str | None = None
) -> dict[str, Any]:
    try:
        text = raw_text if raw_text is not None else path.read_text(encoding="utf-8")
        state = json.loads(text)
    except (OSError, ValueError):
        state = {}
    if not isinstance(state, dict) or state.get("day") != today.isoformat():
        # Counts start afresh each day; a rest that runs past midnight does not end there.
        resting = {}
        for profile in _PROFILES if isinstance(state, dict) else ():
            section = state.get(profile.name)
            if isinstance(section, dict) and breaker_state(section) == "open":
                resting[profile.name] = {"breaker": section["breaker"]}
        state = {"day": today.isoformat(), **resting}
    for profile in _PROFILES:
        section = state.setdefault(profile.name, {})
        section.setdefault("requests", 0)
        section.setdefault("breaker", None)
        section.setdefault("strikes", 0)
    if legacy_path is not None and legacy_path != path and legacy_path.exists():
        # A hash identifies the imported lake without exposing its path.
        identity = hashlib.sha256(str(legacy_path).encode()).hexdigest()[:24]
        imported = state.setdefault("imported_lakes", [])
        if identity not in imported:
            try:
                legacy = json.loads(legacy_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                legacy = {}
            if isinstance(legacy, dict) and legacy.get("day") == today.isoformat():
                for profile in _PROFILES:
                    old = legacy.get(profile.name)
                    if not isinstance(old, dict):
                        continue
                    section = state[profile.name]
                    section["requests"] = max(0, int(section["requests"])) + max(
                        0, int(old.get("requests", 0))
                    )
                    section["strikes"] = max(int(section["strikes"]), int(old.get("strikes", 0)))
                    section["breaker"] = section["breaker"] or old.get("breaker")
            imported.append(identity)
    vendor = state.setdefault("vendor", {})
    vendor["requests"] = max(
        int(vendor.get("requests", 0) or 0),
        sum(int(state[profile.name]["requests"]) for profile in _PROFILES),
    )
    return state


def _save(path: Path, state: dict[str, Any]) -> None:
    write_state(path, state)


def _section_policy(section: dict[str, Any], profile: _Profile, config: Config) -> None:
    """Use the strictest positive budget and strike threshold seen today."""
    requested = int(getattr(config, profile.budget_attr, 0) or 0)
    current = int(section.get("budget", 0) or 0)
    section["budget"] = min(current, requested) if current and requested else current or requested
    section["breaker_policy"] = bool(section.get("breaker_policy")) or bool(
        getattr(config, profile.breaker_attr, True)
    )
    needed = profile.strikes_needed(config)
    previous = int(section.get("strikes_needed", needed) or needed)
    section["strikes_needed"] = min(previous, needed)


def _vendor_policy(state: dict[str, Any], config: Config) -> None:
    section = state["vendor"]
    requested = int(getattr(config, "eastmoney_daily_budget", 0) or 0)
    if requested < 0:
        raise ValueError("eastmoney daily_budget must be >= 0")
    current = int(section.get("budget", 0) or 0)
    section["budget"] = min(current, requested) if current and requested else current or requested


def _host(url: str) -> str:
    return urlparse(url).netloc


def _check_policy(config: Config, url: str, profile: _Profile, state: dict) -> None:
    section = state[profile.name]
    vendor = state["vendor"]
    if vendor["budget"] and int(vendor["requests"]) >= int(vendor["budget"]):
        raise EastMoneyHostBlockedError(
            f"EastMoney shared daily budget spent ({vendor['requests']}/{vendor['budget']}); "
            f"not sent: {_host(url)}"
        )
    tripped = section.get("breaker")
    if tripped:
        why = f"{tripped.get('reason')} on {tripped.get('host')}"
        if breaker_state(section) == "open":
            raise profile.breaker_error(
                f"{profile.name} breaker open since {tripped.get('at')} ({why}); "
                f"not sent before {_clock(_resting_until(tripped))}: {_host(url)}"
            )
        if float(tripped.get("testing_until") or 0) > _now():
            raise profile.breaker_error(
                f"{profile.name} breaker is being tested by another request ({why}); "
                f"not sent: {_host(url)}"
            )
    budget = int(section["budget"])
    if budget > 0 and int(section["requests"]) >= budget:
        raise profile.budget_error(
            f"{profile.name} daily budget spent ({section['requests']}/{budget}); "
            f"not sent: {_host(url)}"
        )


def ensure_open(config: Config | None, url: str) -> None:
    """Early rejection and legacy import before auth headers or handshakes."""
    if config is None or (profile := profile_for(url)) is None:
        return
    with _locked(config) as path:
        raw_text = _read_raw(path)
        state = _load(path, _today(), _legacy_state_path(config), raw_text=raw_text)
        section = state[profile.name]
        _section_policy(section, profile, config)
        _vendor_policy(state, config)
        if raw_text is None or json.dumps(state, sort_keys=True) != raw_text:
            _save(path, state)
        _check_policy(config, url, profile, state)


def admit(config: Config | None, url: str) -> None:
    """Refuse *url* locally, or count it against today's ledger and let it go.

    URLs outside the guarded hosts and bare (config-less) clients pass untouched.
    """
    if config is None:
        return
    profile = profile_for(url)
    if profile is None:
        return
    with _locked(config) as path:
        raw_text = _read_raw(path)
        state = _load(path, _today(), _legacy_state_path(config), raw_text=raw_text)
        section = state[profile.name]
        _section_policy(section, profile, config)
        _vendor_policy(state, config)
        try:
            _check_policy(config, url, profile, state)
        except BaseException:
            # Persist a newly imported legacy ledger or policy update before refusing.
            if raw_text is None or json.dumps(state, sort_keys=True) != raw_text:
                _save(path, state)
            raise
        if section.get("breaker"):
            # The rest is over and nobody is testing: this request is the test.
            section["breaker"]["testing_until"] = _now() + _TEST_LEASE_SECONDS
        section["requests"] = int(section["requests"]) + 1
        state["vendor"]["requests"] = int(state["vendor"]["requests"]) + 1
        _save(path, state)


def refusal_reason(
    *,
    status_code: int | None = None,
    exc: BaseException | None = None,
    url: str | None = None,
) -> str | None:
    """Why an outcome counts as the host refusing this IP, or None."""
    profile = profile_for(url) if url else DATACENTER
    if exc is not None:
        if isinstance(exc, EastMoneyHostBlockedError | httpx.ProxyError):
            # Our own refusal, or a dead local proxy: neither is EastMoney talking.
            return None
        if isinstance(exc, httpx.TimeoutException) and not (
            profile is None or profile.timeouts_are_refusals
        ):
            return None
        if isinstance(exc, httpx.TransportError) and not never_sent(exc):
            return type(exc).__name__
        return None
    if status_code is not None and (status_code in _TRIP_STATUSES or status_code >= 500):
        return f"HTTP {status_code}"
    return None


def note_outcome(
    config: Config | None,
    url: str,
    *,
    status_code: int | None = None,
    exc: BaseException | None = None,
    lost_here: bool = False,
) -> None:
    """Record one request's outcome: a refusal strikes, a success clears strikes.

    The outcome of the request testing a tripped breaker decides it.
    *lost_here* says this machine lost the request (it slept meanwhile), so
    the outcome tells nothing about the host.
    """
    if config is None:
        return
    profile = profile_for(url)
    if profile is None or isinstance(exc, EastMoneyHostBlockedError):
        return
    reason = None if lost_here else refusal_reason(status_code=status_code, exc=exc, url=url)
    if reason is not None:
        kind = "refused" if status_code in _TRIP_STATUSES else "unstable"
        strike(config, url, reason, kind=kind)
    elif exc is None:
        _answered(config, profile)
    elif isinstance(exc, httpx.TimeoutException) and not lost_here:
        _test_inconclusive(config, profile, rest_again=True)
    else:
        _test_inconclusive(config, profile, rest_again=False)


def _answered(config: Config, profile: _Profile) -> None:
    """The host served a request: clear its strikes, and a breaker being tested."""
    with _locked(config) as path:
        state = _load(path, _today(), _legacy_state_path(config))
        section = state[profile.name]
        # Only the test closes it: a straggler sent before the trip may still
        # come back, and says nothing about a refusal that followed it.
        recovered = bool(section["breaker"] and section["breaker"].get("testing_until"))
        if not section["strikes"] and not recovered:
            return
        section["strikes"] = 0
        if recovered:
            section["breaker"] = None
        _save(path, state)
    if recovered:
        logger.info("%s breaker closed: the host answers again", profile.name)


def _test_inconclusive(config: Config, profile: _Profile, *, rest_again: bool) -> None:
    """The test said nothing about the host: allow another, after the same rest if *rest_again*."""
    with _locked(config) as path:
        state = _load(path, _today(), _legacy_state_path(config))
        breaker = state[profile.name]["breaker"]
        if not breaker or not breaker.get("testing_until"):
            return
        breaker["testing_until"] = None
        if rest_again:
            # No answer in time is no recovery, but no refusal either.
            breaker["until"] = _rest_until(
                breaker.get("kind", "unstable"), int(breaker.get("tests_failed", 0))
            )
        _save(path, state)


def strike(config: Config | None, url: str, reason: str, *, kind: str = "unstable") -> None:
    """Count one refusal; trip the host's breaker once enough have landed in a row."""
    _refused(config, url, reason, kind=kind, at_once=False)


def trip(config: Config | None, url: str, reason: str) -> None:
    """Rest *url*'s host family now, as one that refuses this IP."""
    _refused(config, url, reason, kind="refused", at_once=True)


def _refused(config: Config | None, url: str, reason: str, *, kind: str, at_once: bool) -> None:
    if config is None:
        return
    profile = profile_for(url)
    if profile is None:
        return
    with _locked(config) as path:
        state = _load(path, _today(), _legacy_state_path(config))
        section = state[profile.name]
        _section_policy(section, profile, config)
        if not section["breaker_policy"]:
            _save(path, state)
            return
        needed = int(section["strikes_needed"])
        previous = section.get("breaker")
        if previous and not previous.get("testing_until"):
            return  # already resting; this answer was on its way when it tripped
        if not at_once:
            section["strikes"] = int(section["strikes"]) + 1
        until = None
        if previous or at_once or section["strikes"] >= needed:
            tests_failed = int(previous.get("tests_failed", 0)) + 1 if previous else 0
            if previous and previous.get("kind", "unstable") != kind:
                tests_failed = 0
            until = _rest_until(kind, tests_failed)
            section["breaker"] = {
                "at": datetime.fromtimestamp(_now()).astimezone().isoformat(timespec="seconds"),
                "reason": reason,
                "host": _host(url),
                "strikes": section["strikes"],
                "kind": kind,
                "tests_failed": tests_failed,
                "until": until,
            }
        _save(path, state)
    if until is not None:
        logger.warning(
            "%s breaker tripped: %s on %s; no %s request before %s",
            profile.name,
            reason,
            _host(url),
            profile.name,
            _clock(until),
        )
    else:
        logger.warning(
            "%s refusal %d/%d: %s on %s",
            profile.name,
            section["strikes"],
            needed,
            reason,
            _host(url),
        )


def status(config: Config) -> dict[str, Any]:
    """Today's ledger, for reporting."""
    # Atomic writes allow a read-only snapshot: status/--plan must not create
    # a lake or an egress directory merely to inspect protection.
    state = _load(_state_path(config), _today(), _legacy_state_path(config))
    for profile in _PROFILES:
        section = state[profile.name]
        _section_policy(section, profile, config)
        section["breaker_state"] = breaker_state(section)
        section["budget_remaining"] = (
            max(0, section["budget"] - section["requests"]) if section["budget"] else None
        )
    _vendor_policy(state, config)
    vendor = state["vendor"]
    vendor["budget_remaining"] = (
        max(0, vendor["budget"] - vendor["requests"]) if vendor["budget"] else None
    )
    return state
