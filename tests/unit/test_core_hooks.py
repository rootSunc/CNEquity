"""The core reports into cnequity only through the hooks cnequity installs."""

from __future__ import annotations

import subprocess
import sys

import pytest

import cnequity  # noqa: F401 - installs the hooks
from equitylake_core import hooks


def test_install_rejects_an_unknown_hook():
    with pytest.raises(TypeError, match="unknown hooks"):
        hooks.install(progress=lambda: None)


def test_cnequity_installs_its_source_families_and_redaction():
    assert hooks.source_family("eastmoney_dc_board") == "eastmoney_dc"
    assert "secret" not in hooks.redact("https://user:secret@example.com/x")


def test_the_core_alone_runs_on_the_defaults():
    probe = (
        "from equitylake_core import hooks\n"
        "assert hooks.source_family(' Sina ') == 'sina'\n"
        "assert hooks.redact('a') == 'a'\n"
        "with hooks.wait_scope('x', lambda: 'y'), hooks.step_scope('z'):\n"
        "    hooks.record_route('s', 'attempted')\n"
        "import sys; assert 'cnequity' not in sys.modules\n"
    )
    subprocess.run([sys.executable, "-c", probe], check=True)
