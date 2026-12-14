"""Render the legacy page with current and older published catalog entries."""

import shutil
import subprocess
from pathlib import Path

import pytest


@pytest.mark.skipif(shutil.which("bun") is None, reason="the page test needs bun")
def test_legacy_page_renders_credit_and_listed_only_tables():
    result = subprocess.run(
        ["bun", "test", "app/page.test.jsx"],
        cwd=Path(__file__).resolve().parents[1] / "web",
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
