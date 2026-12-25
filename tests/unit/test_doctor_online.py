"""`cne doctor --online`, and what a failed `cne init` tells the person who ran it."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest
from click.testing import CliRunner
from tests.catalog_seed import publish_folders

from cnequity.cli.init_summary import beijing_missing, render_init_summary
from cnequity.cli.main import cli
from cnequity.config import Config
from cnequity.diagnostics import online
from cnequity.diagnostics.preflight import PreflightResult
from cnequity.diagnostics.report import Severity
from cnequity.diagnostics.source_health import PROBES_BY_KEY, ProbeResult

KEYS = ("tdx_protocol", "exchange_sse", "exchange_szse", "eastmoney_datacenter")


def _probe(undecided=(), **statuses):
    def run(config, *, ceiling):
        run.config = config
        rows = [
            ProbeResult(
                key=key,
                label=PROBES_BY_KEY[key].label,
                host="",
                powers=[],
                status=statuses.get(key, "ok"),
                latency_ms=1,
                detail="why",
            )
            for key in KEYS
        ]
        return PreflightResult(rows, required=("tdx_protocol",), undecided=undecided)

    return run


def _offline():
    raise ConnectionError("no route")


def _find(findings, text):
    return next(f for f in findings if text in str(f.title))


@pytest.mark.parametrize(
    ("installed", "latest", "outdated"),
    [
        ("0.30.0", "0.31.0", True),
        ("0.9.0", "0.10.0", True),
        ("0.30.0", "0.30.0", False),
        ("0.31.0", "0.30.0", False),
        ("0.31.0.dev1", "0.30.0", False),
        ("unknown (not installed)", "0.30.0", False),
    ],
)
def test_only_an_older_install_is_told_to_upgrade(installed, latest, outdated):
    findings = online.online_findings(None, installed, fetch=lambda: latest, probe=_probe())
    first = findings[0]
    assert (first.severity is Severity.WARN) is outdated
    assert ("pip install -U cnequity" in first.fix) is outdated


def test_tdx_down_is_an_error_and_a_side_source_is_not():
    probe = _probe(tdx_protocol="down", exchange_sse="blocked")
    findings = online.online_findings(None, "0.30.0", fetch=lambda: "0.30.0", probe=probe)
    tdx = _find(findings, "TDX")
    assert tdx.severity is Severity.ERROR
    assert "7709" in tdx.fix
    assert _find(findings, "SSE").severity is Severity.WARN


def test_tdx_without_data_is_not_blamed_on_the_network():
    findings = online.online_findings(
        None, "0.30.0", fetch=lambda: "0.30.0", probe=_probe(tdx_protocol="empty")
    )
    assert "Not your network" in _find(findings, "TDX").fix


def test_a_slow_tdx_is_not_called_unreachable():
    findings = online.online_findings(
        None,
        "0.30.0",
        fetch=lambda: "0.30.0",
        probe=_probe(undecided=("tdx_protocol",), tdx_protocol="down"),
    )
    assert _find(findings, "TDX").severity is Severity.WARN


def test_everything_down_is_one_finding():
    down = _probe(**dict.fromkeys(KEYS, "down"))
    findings = online.online_findings(None, "0.30.0", fetch=_offline, probe=down)
    assert [f.severity for f in findings] == [Severity.ERROR]
    assert "no network" in findings[0].title


def test_pypi_alone_unreachable_is_a_warning():
    findings = online.online_findings(None, "0.30.0", fetch=_offline, probe=_probe())
    assert findings[0].severity is Severity.WARN
    assert not any(f.severity is Severity.ERROR for f in findings)


@pytest.mark.parametrize("trial", [{"tdx_allow_mock": True}, {"lake_profile": "sample"}])
def test_a_synthetic_lake_is_probed_with_the_defaults(tmp_path, trial):
    probe = _probe()
    synthetic = Config(data_root=tmp_path, tdx_enabled=False, **trial)
    online.online_findings(synthetic, "0.30.0", fetch=lambda: "0.30.0", probe=probe)
    assert probe.config.tdx_enabled and not probe.config.tdx_allow_mock
    real = Config(data_root=tmp_path)
    online.online_findings(real, "0.30.0", fetch=lambda: "0.30.0", probe=probe)
    assert probe.config is real


def test_doctor_asks_the_network_only_when_told(monkeypatch, tmp_path):
    asked = []
    monkeypatch.setattr(online, "online_findings", lambda *args: asked.append(args) or [])
    monkeypatch.chdir(tmp_path)
    plain = CliRunner().invoke(cli, ["doctor"])
    assert not asked
    assert "cne doctor --online" in plain.output
    assert CliRunner().invoke(cli, ["doctor", "--online"]).exit_code in {0, 1}
    assert len(asked) == 1


def _summary(causes, *, usable=False, owed=("daily_bars",)):
    result = {
        "run_id": "r1",
        "status": "failed",
        "lake_usable": usable,
        "owed_steps": list(owed),
        "causes": causes,
    }
    return "\n".join(
        render_init_summary(
            result,
            config_arg=" --config x.toml",
            config_abs=Path("/x.toml"),
            data_root=Path("/lake"),
            log_path=None,
            result_path=None,
        )
    )


def _cause(reason, message="boom\n  a second line", dataset="daily_bars"):
    return {"dataset": dataset, "state": "failed", "reason": reason, "message": message}


def test_a_program_error_is_not_described_as_an_outage():
    text = _summary([_cause("execution_error", "trading calendar holiday seed ends at 2027-12-31")])
    assert "holiday seed ends" in text
    assert "a fault in cnequity" in text
    assert "cne doctor --online --config x.toml" in text
    assert "github.com/rootSunc/CNEquity/issues" in text
    assert "network or data source is back" not in text


def test_an_outage_says_wait_and_resume():
    text = _summary([_cause("source_unavailable")])
    assert "daily bars (daily_bars): boom" in text
    assert "a second line" not in text
    assert "network or data source is back" in text
    assert "a fault in cnequity" not in text


def test_a_full_disk_says_so():
    text = _summary([_cause("storage_failure", "No space left on device")])
    assert "free space and permissions" in text
    assert "network or data source is back" not in text


def test_a_result_without_causes_still_says_what_to_do():
    assert "re-run `cne init --config x.toml`" in _summary([])


def test_a_usable_lake_names_why_each_part_is_missing():
    text = _summary(
        [_cause("source_unavailable", "SSE refused", "trading_status")],
        usable=True,
        owed=("trading_status", "audit"),
    )
    assert "trading status (trading_status): SSE refused" in text
    assert "newer version" not in text


def test_a_lake_built_without_beijing_says_so_and_how_to_add_it():
    """The board answered 403 during an init that ended "ready to use" with no Beijing stock."""

    def summary(**extra):
        return "\n".join(
            render_init_summary(
                {"run_id": "r1", "status": "degraded"},
                config_arg=" --config x.toml",
                config_abs=Path("/x.toml"),
                data_root=Path("/lake"),
                log_path=None,
                result_path=None,
                **extra,
            )
        )

    text = summary(beijing_from=date(2023, 12, 25))
    assert "No Beijing stocks yet" in text
    assert "cne run daily --config x.toml" in text
    assert "cne backfill daily_bars --start 2023-12-25 --config x.toml" in text
    assert "No Beijing" not in summary()


def test_a_lake_short_of_delisted_stocks_says_how_many_and_how_to_add_them():
    def summary(**extra):
        return "\n".join(
            render_init_summary(
                {"run_id": "r1", "status": "degraded", **extra},
                config_arg=" --config x.toml",
                config_abs=Path("/x.toml"),
                data_root=Path("/lake"),
                log_path=None,
                result_path=None,
            )
        )

    text = summary(delisted_missing={"count": 3, "start": "2023-12-25"})
    assert "without complete daily bars: 3" in text
    assert "cne backfill daily_bars --profile delisted --start 2023-12-25 --config x.toml" in text
    assert "Delisted stocks" not in summary(delisted_missing=None)


@pytest.mark.parametrize(
    ("symbols", "settings", "missing"),
    [
        (["600519.SH", "000001.SZ"], {}, True),
        (["600519.SH", "920038.BJ"], {}, False),
        ([], {}, False),
        (["600519.SH"], {"ingest_universe": "all_a_sh_sz"}, False),
        (["600519.SH"], {"sources": {"bse": False}}, False),
    ],
)
def test_beijing_is_missing_only_from_a_lake_meant_to_hold_it(tmp_path, symbols, settings, missing):
    cfg = Config(data_root=tmp_path, **settings)
    if symbols:
        folder = cfg.curated_root / "instruments"
        folder.mkdir(parents=True)
        pl.DataFrame({"symbol": symbols}).write_parquet(folder / "part-merged.parquet")
        publish_folders(cfg, "instruments")
    assert beijing_missing(cfg) is missing
