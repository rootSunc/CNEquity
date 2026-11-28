import pytest

from cnequity.config.resources import DuckDBResources
from cnequity.diagnostics import memory_check
from cnequity.diagnostics.report import Severity

GIB = 1024**3


class _Config:
    def __init__(self, **limits):
        self.duckdb_resources = {name: DuckDBResources(limit) for name, limit in limits.items()}
        self.duckdb_memory_limit = limits.get("read", "2GB")
        self.duckdb_threads = 4


@pytest.mark.parametrize(
    ("text", "expected"),
    [("2GB", 2 * 1000**3), ("1.5GB", 1_500_000_000), ("512MiB", 512 * 1024**2), ("10 gb", 10**10)],
)
def test_parse_size_follows_duckdb_units(text, expected):
    assert memory_check.parse_size(text) == expected


def test_parse_size_rejects_unknown_forms():
    assert memory_check.parse_size("80%") is None
    assert memory_check.parse_size("lots") is None


def test_defaults_are_reported_on_a_4gb_machine():
    findings = []
    memory_check.check_memory(_Config(), findings, physical=4 * GIB)
    assert [f.severity for f in findings] == [Severity.WARN]
    title = str(findings[0].title)
    assert "write 4GB" in title and "maintenance 8GB" in title
    assert "audit" not in title


def test_on_8gb_only_maintenance_is_too_large():
    assert memory_check.oversized_limits(_Config(), 8 * GIB) == [("maintenance", "8GB")]


def test_small_machine_settings_and_large_machines_pass():
    small = _Config(read="1GB", write="1.5GB", export="1.5GB", maintenance="2GB")
    for config, physical in ((small, 4 * GIB), (_Config(), 16 * GIB)):
        findings = []
        memory_check.check_memory(config, findings, physical=physical)
        assert findings == []


def test_this_machine_reports_its_memory():
    assert memory_check.physical_memory_bytes() > GIB


def test_a_container_limit_is_read_from_cgroup_files(tmp_path):
    v2, v1 = tmp_path / "memory.max", tmp_path / "limit_in_bytes"
    v2.write_text("max\n")
    v1.write_text(f"{4 * GIB}\n")
    assert memory_check.cgroup_limit_bytes((v2, v1)) == 4 * GIB
    v2.write_text(f"{2 * GIB}\n")
    assert memory_check.cgroup_limit_bytes((v2, v1)) == 2 * GIB
    v1.write_text("9223372036854771712\n")
    assert memory_check.cgroup_limit_bytes((tmp_path / "absent", v1)) is None
