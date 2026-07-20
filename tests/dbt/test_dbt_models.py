"""dbt Model Tests — pytest wrapper."""
import subprocess
import pytest


def _dbt(*args):
    return subprocess.run(
        ["dbt"] + list(args) + ["--project-dir", "dbt", "--profiles-dir", "dbt"],
        capture_output=True, text=True,
    )


class TestDbtCompilation:
    def test_compile(self):
        r = _dbt("compile")
        assert r.returncode == 0, r.stderr

    def test_source_freshness(self):
        r = _dbt("source", "freshness")
        assert r.returncode in (0, 1), r.stderr   # 1 = warn only


class TestDbtModels:
    def test_staging(self):
        r = _dbt("run", "--select", "staging")
        assert r.returncode == 0, r.stderr

    def test_intermediate(self):
        r = _dbt("run", "--select", "intermediate")
        assert r.returncode == 0, r.stderr

    def test_marts(self):
        r = _dbt("run", "--select", "marts")
        assert r.returncode == 0, r.stderr


class TestDbtTests:
    def test_all_pass(self):
        r = _dbt("test")
        assert r.returncode == 0, r.stdout + r.stderr

    def test_singular(self):
        r = _dbt("test", "--select", "test_type:singular")
        assert r.returncode == 0, r.stderr
