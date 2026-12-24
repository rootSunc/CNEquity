"""Assemble the `cne doctor` report from environment, packages, and config.

Scope is deliberately narrow: `cne config validate` already checks whether a
config file is well-formed, offline and without touching the machine. This
answers the question it cannot — whether that config works in *this* environment.
"""

from __future__ import annotations

import platform
import sys
from dataclasses import dataclass, field
from enum import Enum
from importlib import metadata
from pathlib import Path

from cnequity.diagnostics.packages import (
    PackageStatus,
    probe_packages,
)
from cnequity.i18n import N_, Message


class Severity(str, Enum):
    OK = "ok"
    WARN = "warn"
    ERROR = "error"


@dataclass(frozen=True)
class Finding:
    severity: Severity
    title: str
    detail: str = ""
    fix: str = ""


@dataclass
class Report:
    environment: dict[str, str] = field(default_factory=dict)
    packages: list[PackageStatus] = field(default_factory=list)
    findings: list[Finding] = field(default_factory=list)

    @property
    def errors(self) -> list[Finding]:
        return [f for f in self.findings if f.severity is Severity.ERROR]

    @property
    def warnings(self) -> list[Finding]:
        return [f for f in self.findings if f.severity is Severity.WARN]

    @property
    def ok(self) -> bool:
        return not self.errors


def _environment() -> dict[str, str]:
    try:
        version = metadata.version("cnequity")
    except metadata.PackageNotFoundError:  # pragma: no cover - source tree without install
        version = "unknown (not installed)"
    pkg_root = Path(__file__).resolve().parent.parent
    return {
        "cnequity": version,
        "python": f"{sys.version.split()[0]} ({platform.machine()})",
        "platform": f"{platform.system()} {platform.release()}",
        "package": str(pkg_root),
        "executable": sys.executable,
    }


def _check_packages(statuses: list[PackageStatus], findings: list[Finding]) -> None:
    """A declared dependency that will not import means the install is damaged."""
    missing = [s for s in statuses if not s.importable]
    if not missing:
        return
    findings.append(
        Finding(
            severity=Severity.ERROR,
            title=Message(N_("%d required dependencies cannot be imported"), len(missing)),
            # One "  module — purpose" line per package, then the explanation;
            # each purpose is its own catalog message.
            detail=Message(
                "\n".join("  %s — %s" for _status in missing) + "%s",
                *(arg for s in missing for arg in (s.package.module, Message(s.package.purpose))),
                Message(
                    N_(
                        "\n  These are all hard dependencies; a missing one means the environment "
                        "is incomplete (usually left over from an uninstall or an interrupted "
                        "install).\n  Adapters import them lazily inside functions, so they fail "
                        "only when data is actually fetched, and the daily update silently thins out."
                    )
                ),
            ),
            fix="pip install --force-reinstall cnequity",
        )
    )


def _data_root_writable(data_root: Path) -> bool:
    """True when a file can be created and removed under *data_root*."""
    probe = data_root / ".cne_write_probe"
    try:
        probe.write_text("ok", encoding="utf-8")
        probe.unlink(missing_ok=True)
        return True
    except OSError:
        return False


#: Inline key → (environment variable, file key) that keep it out of the config.
_CREDENTIAL_HOMES = {
    "sources.tushare.token": ("TUSHARE_TOKEN", "token_file"),
    "sources.ths_official.api_key": ("HITHINK_FINANCE_API_KEY", "api_key_file"),
}


def _check_credentials(config, findings: list[Finding]) -> None:
    """A credential written into the config file travels with every copy of it."""
    inline = tuple(getattr(config, "inline_credentials", ()) or ())
    for key in inline:
        env, file_key = _CREDENTIAL_HOMES.get(key, ("", ""))
        table = key.rsplit(".", 1)[0]
        findings.append(
            Finding(
                severity=Severity.WARN,
                title=Message(N_("A credential is written in the config file: %s"), key),
                detail=N_(
                    "The config file gets copied, backed up and pasted into bug reports. "
                    "An environment variable does not reach launchd/cron jobs, so a scheduled "
                    "lake should read the credential from a file only you can read."
                ),
                fix=Message(
                    N_("Move it to a file and set [%s].%s = <path> (chmod 600), or export %s"),
                    table,
                    file_key,
                    env,
                ),
            )
        )
    path = getattr(config, "config_path", None)
    if not inline or path is None or sys.platform == "win32":
        return
    try:
        mode = Path(path).stat().st_mode
    except OSError:
        return
    if mode & 0o077:
        findings.append(
            Finding(
                severity=Severity.WARN,
                title=Message(
                    N_("The config file holding a credential is readable by others: %s"), path
                ),
                fix=f"chmod 600 {path}",
            )
        )


def _check_migrations(config, findings: list[Finding]) -> None:
    """One-off fixes for rows an older version wrote, not yet run on this lake."""
    from cnequity.storage.lake_record import BRIDGE_VERSION, bridge_owed
    from cnequity.storage.migrations import owed

    meta_root = getattr(config, "meta_root", None)
    if meta_root is None or not Path(meta_root).is_dir():
        return
    missing = bridge_owed(config)
    if missing:
        findings.append(
            Finding(
                severity=Severity.ERROR,
                title=Message(N_("This lake has not finished the %s upgrade"), BRIDGE_VERSION),
                detail=N_(
                    "It was built before 0.25.0, and this release cannot upgrade it: install "
                    "cnequity 0.25.x, run `cne upgrade --apply`, then install this release again."
                ),
                fix="pip install 'cnequity>=0.25,<0.26' && cne upgrade --apply",
            )
        )
        return
    from cnequity.storage.migrations import format_owed

    pending = [*format_owed(config), *owed(config)]
    if pending:
        findings.append(
            Finding(
                severity=Severity.WARN,
                title=Message(
                    N_("%s lake migration(s) not yet checked on this lake"), len(pending)
                ),
                detail=N_(
                    "This lake was built by an earlier version. `cne upgrade` shows what it "
                    "still needs; `cne upgrade --apply` does all of it in one step."
                ),
                fix="cne upgrade",
            )
        )


def _check_tushare(config, findings: list[Finding]) -> None:
    """What the optional Tushare account may call, from the cached probe only.

    Doctor stays offline: the probe itself runs with the audit's peer checks.
    """
    from cnequity.sources.tushare import cached_permissions, tushare_enabled

    if not tushare_enabled(config):
        return
    statuses = cached_permissions(config)
    if not statuses:
        findings.append(
            Finding(
                severity=Severity.OK,
                title=N_("Tushare is enabled; its endpoint permissions are not probed yet"),
                detail=N_("The next `cne audit` probes them and caches the result for a week."),
            )
        )
        return
    denied = sorted(api for api, status in statuses.items() if status != "ok")
    findings.append(
        Finding(
            severity=Severity.WARN if denied else Severity.OK,
            title=Message(
                N_("Tushare permissions: %s of %s probed endpoints usable"),
                len(statuses) - len(denied),
                len(statuses),
            ),
            detail=Message(N_("Not usable: %s"), ", ".join(denied)) if denied else "",
            fix=N_(
                "Checks that need these endpoints are skipped; your account decides which apply."
            )
            if denied
            else "",
        )
    )


def _check_data_root(data_root: Path, findings: list[Finding]) -> None:
    if not data_root.is_absolute():
        findings.append(
            Finding(
                severity=Severity.ERROR,
                title=Message(N_("data.root is a relative path: %s"), data_root),
                detail=N_(
                    "A relative path resolves against the process CWD. A scheduler's "
                    "(launchd/cron) CWD differs from the one you run by hand, so it silently "
                    "builds a second, empty lake elsewhere, which may go unnoticed for days."
                ),
                fix=Message(
                    N_("Change data.root in the config to an absolute path, e.g. %s"),
                    data_root.resolve(),
                ),
            )
        )
        return

    if not data_root.exists():
        findings.append(
            Finding(
                severity=Severity.WARN,
                title=Message(N_("data.root does not exist yet: %s"), data_root),
                detail=N_("The first `cne init` creates it."),
                fix=N_("cne init --config <config path>"),
            )
        )
        return

    # Probe a real write: ``os.access(..., W_OK)`` is unreliable on Windows ACLs,
    # and ``chmod`` is the wrong remediation there.
    if not _data_root_writable(data_root):
        fix = (
            Message(
                N_('In File Explorer, grant the current user the "Modify" permission on: %s'),
                data_root,
            )
            if sys.platform == "win32"
            else f"chmod u+w {data_root}"
        )
        findings.append(
            Finding(
                severity=Severity.ERROR,
                title=Message(N_("data.root is not writable: %s"), data_root),
                detail=N_("Orchestration will fail on its first write."),
                fix=fix,
            )
        )


def _check_locks(meta_root: Path, findings: list[Finding]) -> None:
    """File locks must work where the lake lives, and only one kernel may use it."""
    from equitylake_core.lock_domain import (
        SHARED_FILESYSTEMS,
        filesystem_type,
        overlapping_kernels,
        self_test,
    )

    lock_dir = meta_root / "locks"
    probe_dir = lock_dir if lock_dir.is_dir() else meta_root
    if not probe_dir.is_dir():
        return
    result = self_test(probe_dir)
    if not result.ok:
        findings.append(
            Finding(
                severity=Severity.ERROR,
                title=Message(N_("File locks do not work under %s"), probe_dir),
                detail=Message(
                    N_(
                        "%s. Two cne processes could then write the lake at once. Move data.root to a local disk."
                    ),
                    result.problem,
                ),
                fix=N_("Set data.root to a directory on a local disk"),
            )
        )
    kind = filesystem_type(probe_dir)
    if kind in SHARED_FILESYSTEMS:
        findings.append(
            Finding(
                severity=Severity.WARN,
                title=Message(N_("data.root is on a shared filesystem (%s)"), kind),
                detail=N_(
                    "Locks there keep apart only the processes on this machine or VM. A cne on the other side of the mount (the host of a Docker container, another computer) may not see them."
                ),
                fix=N_(
                    "Run every cne that writes this lake on the same machine, or in the same Docker VM"
                ),
            )
        )
    others = overlapping_kernels(lock_dir)
    if others:
        findings.append(
            Finding(
                severity=Severity.WARN,
                title=N_(
                    "This lake has been written from more than one machine or VM in the same period"
                ),
                detail=Message(
                    N_(
                        "Seen from: %s. File locks keep processes apart only within one kernel unless the filesystem passes them on (NFSv4 between Linux hosts does; Docker Desktop and OrbStack host mounts and SMB do not)."
                    ),
                    "; ".join(f"{use.host} ({use.platform})" for use in others),
                ),
                fix=N_(
                    "Run every cne that writes this lake on one side, e.g. only in the container"
                ),
            )
        )


def _cpu_flags() -> set[str]:
    """Instruction flags this CPU reports, lower case."""
    machine = platform.machine().lower()
    if machine not in {"x86_64", "amd64", "i386", "i686", "x86"}:
        return set()
    flags: set[str] = set()
    if sys.platform == "linux":
        try:
            text = Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace")
        except OSError:
            return flags
        for line in text.splitlines():
            if line.lower().startswith("flags") or line.lower().startswith("features"):
                flags.update(part.lower() for part in line.split(":", 1)[-1].split())
        return flags
    if sys.platform == "darwin":
        import subprocess

        for key in ("machdep.cpu.features", "machdep.cpu.leaf7_features"):
            try:
                out = subprocess.run(
                    ["sysctl", "-n", key], capture_output=True, text=True, timeout=5
                )
            except (OSError, subprocess.TimeoutExpired):
                continue
            if out.returncode == 0:
                flags.update(part.lower() for part in out.stdout.split())
        return flags
    if sys.platform == "win32":
        # The Polars wheel for Windows x86_64 requires AVX; without a portable
        # flag reader, treat a missing check as unknown rather than a failure.
        return {"avx"}
    return flags


def _check_cpu(findings: list[Finding]) -> None:
    """Polars on x86_64 needs AVX; say so before a lake is built."""
    machine = platform.machine().lower()
    if machine not in {"x86_64", "amd64", "i386", "i686", "x86"}:
        return
    flags = _cpu_flags()
    if flags and "avx" not in flags:
        findings.append(
            Finding(
                severity=Severity.ERROR,
                title=N_("This CPU has no AVX; Polars cannot run here"),
                detail=N_(
                    "The installed Polars build for x86_64 requires AVX. "
                    "A lake cannot be built or read on this machine."
                ),
                fix=N_("Use a machine whose CPU supports AVX, or an ARM build of the packages."),
            )
        )


def _check_scheduler(findings: list[Finding]) -> None:
    """Whether this user can install the packaged timer."""
    import shutil

    if sys.platform == "darwin":
        commands = ("launchctl",)
        backend = "launchd"
    elif sys.platform == "win32":
        commands = ("schtasks", "powershell")
        backend = "Windows Task Scheduler"
    elif sys.platform.startswith("linux"):
        commands = ("crontab",)
        backend = "cron"
    else:
        findings.append(
            Finding(
                severity=Severity.WARN,
                title=N_("This platform has no packaged system scheduler"),
                detail=Message(N_("Platform: %s"), sys.platform),
                fix=N_("Run `cne sync` from another scheduler, or update by hand."),
            )
        )
        return
    missing = [name for name in commands if shutil.which(name) is None]
    if missing:
        findings.append(
            Finding(
                severity=Severity.WARN,
                title=Message(N_("This user cannot use the system scheduler (%s)"), backend),
                detail=Message(N_("Missing: %s"), ", ".join(missing)),
                fix=N_("Install the missing scheduler command, or run updates by hand."),
            )
        )


def _check_duckdb_extensions(findings: list[Finding]) -> None:
    """Report offline whether DuckDB already has the lake catalog extensions installed."""
    import os

    try:
        import duckdb
    except ImportError:
        return
    from equitylake_core.extensions import (
        CATALOG_EXTENSIONS,
        LOCAL_DIR_ENV,
        MIRROR_ENV,
        local_extension_file,
    )

    local_raw = os.environ.get(LOCAL_DIR_ENV)
    local_dir = Path(local_raw).expanduser() if local_raw else None
    missing: list[str] = []
    with duckdb.connect(":memory:") as con:
        for name in CATALOG_EXTENSIONS:
            try:
                con.execute(f"LOAD {name}")
                continue
            except Exception:
                pass
            if local_extension_file(name, local_dir) is not None:
                continue
            missing.append(name)
    if missing:
        findings.append(
            Finding(
                severity=Severity.WARN,
                title=Message(
                    N_("DuckDB catalog extensions not installed locally yet: %s"),
                    ", ".join(missing),
                ),
                detail=N_(
                    "The lake catalog downloads these DuckDB extensions on first publish. "
                    "If the official DuckDB extension repository is unreachable from your network, "
                    "first publish or upgrade will fail."
                ),
                fix=f"Set {LOCAL_DIR_ENV} (local .duckdb_extension directory) or {MIRROR_ENV}",
            )
        )


def build_report(config=None, config_path: Path | None = None) -> Report:
    """Collect environment, package probes, and (when available) config checks."""
    statuses = probe_packages()
    findings: list[Finding] = []

    _check_packages(statuses, findings)
    _check_cpu(findings)
    _check_scheduler(findings)
    _check_duckdb_extensions(findings)

    if config is None:
        findings.append(
            Finding(
                severity=Severity.WARN,
                title=N_("No config loaded — only the environment was checked"),
                detail=N_("Without a config, data.root cannot be checked."),
                fix=N_("cne init --profile demo  (one-minute trial), or cne init  (the full lake)"),
            )
        )
    else:
        _check_data_root(Path(config.data_root), findings)
        _check_locks(Path(getattr(config, "meta_root", Path(config.data_root) / "meta")), findings)
        _check_credentials(config, findings)
        _check_migrations(config, findings)
        _check_tushare(config, findings)
        from cnequity.diagnostics.memory_check import check_memory

        check_memory(config, findings)

    env = _environment()
    if config_path is not None:
        env["config"] = str(config_path)

    return Report(environment=env, packages=statuses, findings=findings)
