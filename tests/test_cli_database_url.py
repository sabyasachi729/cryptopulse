"""Tests that the CLI commands use the same database as the pipeline.

Regression test: ``report`` and ``init-db`` used
``resolve_database_url()`` directly, which reads only the
``--database-url`` flag and the shell's ``DATABASE_URL`` variable — it
never reads the project's ``.env`` file. The pipeline runner loads
``.env`` through ``load_config()``, so with ``DATABASE_URL`` set only
in ``.env`` the pipeline wrote to PostgreSQL while ``report`` looked
at the empty SQLite file and said "No pipeline runs found."

These tests use a temporary SQLite database reached through a
temporary ``.env`` file, so no live server is needed.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import main as main_module  # noqa: E402
from cryptopulse.storage.database import (  # noqa: E402
    create_engine_for,
    init_db,
    session_factory,
)
from cryptopulse.storage.models import PipelineRun  # noqa: E402


def _args(**overrides):
    values = {"database_url": None, "run_id": None, "last": 10, "log_level": "ERROR"}
    values.update(overrides)
    return argparse.Namespace(**values)


def _write_env(monkeypatch, tmp_path, url):
    """Point load_config() at a temporary .env file holding the URL."""
    env_path = tmp_path / ".env"
    env_path.write_text(f"DATABASE_URL={url}\n", encoding="utf-8")
    monkeypatch.setattr("cryptopulse.config.DEFAULT_ENV_PATH", env_path)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    return env_path


def _sqlite_url(tmp_path, name="cli_test.db"):
    return f"sqlite:///{(tmp_path / name).as_posix()}"


def _seed_run(db_url, run_id="test-run-1"):
    engine = create_engine_for(db_url)
    init_db(engine)
    session = session_factory(engine)()
    session.add(
        PipelineRun(
            run_id=run_id,
            started_at=datetime.now(timezone.utc),
            finished_at=datetime.now(timezone.utc),
            status="SUCCESS",
            source="file",
            records_extracted=50,
            records_inserted=38,
            records_rejected=12,
            duplicates=0,
        )
    )
    session.commit()
    session.close()
    return engine


# --- URL resolution ---------------------------------------------------------


def test_flag_wins_over_env_file(monkeypatch, tmp_path):
    _write_env(monkeypatch, tmp_path, _sqlite_url(tmp_path, "from_env.db"))
    url = main_module._resolve_cli_database_url(
        _args(database_url=_sqlite_url(tmp_path, "from_flag.db"))
    )
    assert url == _sqlite_url(tmp_path, "from_flag.db")


def test_env_file_used_when_no_flag_or_shell_var(monkeypatch, tmp_path):
    _write_env(monkeypatch, tmp_path, _sqlite_url(tmp_path, "from_env.db"))
    url = main_module._resolve_cli_database_url(_args())
    assert url == _sqlite_url(tmp_path, "from_env.db")


def test_shell_env_wins_over_env_file(monkeypatch, tmp_path):
    _write_env(monkeypatch, tmp_path, _sqlite_url(tmp_path, "from_env.db"))
    monkeypatch.setenv("DATABASE_URL", _sqlite_url(tmp_path, "from_shell.db"))
    url = main_module._resolve_cli_database_url(_args())
    assert url == _sqlite_url(tmp_path, "from_shell.db")


def test_default_sqlite_when_nothing_set(monkeypatch, tmp_path):
    monkeypatch.setattr(
        "cryptopulse.config.DEFAULT_ENV_PATH", tmp_path / ".env"
    )  # absent file
    monkeypatch.delenv("DATABASE_URL", raising=False)
    url = main_module._resolve_cli_database_url(_args())
    assert url.startswith("sqlite:///")
    # Windows builds the default path with backslashes
    # (sqlite:///C:\...\data\cryptopulse.db); normalise before checking.
    assert url.replace("\\", "/").endswith("data/cryptopulse.db")


# --- report / init-db against the .env database ------------------------------


def test_report_finds_runs_in_env_file_database(monkeypatch, tmp_path, capsys):
    db_url = _sqlite_url(tmp_path)
    _write_env(monkeypatch, tmp_path, db_url)
    _seed_run(db_url)
    # main.py resolves logs/ and reports/ from __file__; point it at the
    # temp dir so the test never touches the real project folders.
    monkeypatch.setattr(main_module, "__file__", str(tmp_path / "main.py"))

    result = main_module.cmd_report(_args())
    out = capsys.readouterr().out
    assert result == 0
    assert "test-run-1" in out
    assert "No pipeline runs found." not in out


def test_report_detail_shows_run_from_env_file_database(monkeypatch, tmp_path, capsys):
    db_url = _sqlite_url(tmp_path)
    _write_env(monkeypatch, tmp_path, db_url)
    _seed_run(db_url)
    monkeypatch.setattr(main_module, "__file__", str(tmp_path / "main.py"))

    result = main_module.cmd_report(_args(run_id="test-run-1"))
    out = capsys.readouterr().out
    assert result == 0
    assert "run_id: test-run-1" in out
    assert "status: SUCCESS" in out


def test_init_db_creates_tables_in_env_file_database(monkeypatch, tmp_path, capsys):
    from sqlalchemy import inspect

    db_url = _sqlite_url(tmp_path)
    _write_env(monkeypatch, tmp_path, db_url)
    monkeypatch.setattr(main_module, "__file__", str(tmp_path / "main.py"))

    result = main_module.cmd_init_db(_args())
    assert result == 0
    engine = create_engine_for(db_url)
    try:
        assert "pipeline_runs" in inspect(engine).get_table_names()
    finally:
        engine.dispose()
