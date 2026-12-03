"""Tests for the one-command PostgreSQL setup (``setup-postgres``).

Everything here uses a mocked ``psycopg`` connection — no live server
is needed, so these tests run in both modes (plain and with
``DATABASE_URL`` pointing at the real test database).
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import main as main_module  # noqa: E402
from cryptopulse.storage.postgres_setup import (  # noqa: E402
    build_database_url,
    mask_database_url,
    setup_postgres,
    write_database_url_to_env,
)

ADMIN_PASSWORD = "admin-secret"
APP_PASSWORD = "app-secret-123"


class FakeCursor:
    """Records statements; answers the two existence SELECTs."""

    def __init__(self, fake):
        self.fake = fake

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, query, params=None):
        self.fake.executed.append((query, params))

    def fetchone(self):
        query, _params = self.fake.executed[-1]
        text = query if isinstance(query, str) else ""
        if "pg_roles" in text:
            return (1,) if self.fake.role_exists else None
        if "pg_database" in text:
            return (1,) if self.fake.db_exists else None
        return None


class FakeConnection:
    """Stand-in for a psycopg connection (autocommit on)."""

    def __init__(self, role_exists=False, db_exists=False):
        self.role_exists = role_exists
        self.db_exists = db_exists
        self.executed: list = []
        self.closed = False
        self.autocommit = True

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = True


def _connect(role_exists=False, db_exists=False):
    fake = FakeConnection(role_exists=role_exists, db_exists=db_exists)

    def _factory(**kwargs):
        fake.connect_kwargs = kwargs
        return fake

    return fake, _factory


def _composed_statements(fake):
    return [q for q, _ in fake.executed if isinstance(q, sql.Composed)]


# --- setup_postgres: role handling ---------------------------------------


def test_role_missing_is_created():
    fake, factory = _connect(role_exists=False, db_exists=True)
    result = setup_postgres(
        admin_password=ADMIN_PASSWORD, app_password=APP_PASSWORD, connect=factory
    )
    assert result["role_created"] is True
    assert result["db_created"] is False
    assert fake.closed is True
    # Connect went to the maintenance database as the admin user.
    assert fake.connect_kwargs["dbname"] == "postgres"
    assert fake.connect_kwargs["user"] == "postgres"
    assert fake.connect_kwargs["autocommit"] is True
    # CREATE ROLE went through safe composition, never a formatted string.
    composed = _composed_statements(fake)
    assert len(composed) == 1
    parts = list(composed[0])
    assert any(isinstance(p, sql.Identifier) for p in parts)
    assert any(isinstance(p, sql.Literal) for p in parts)
    # The password never appears in a plain-string statement.
    assert not any(
        isinstance(q, str) and APP_PASSWORD in q for q, _ in fake.executed
    )


def test_role_present_is_skipped():
    fake, factory = _connect(role_exists=True, db_exists=True)
    result = setup_postgres(
        admin_password=ADMIN_PASSWORD, app_password=APP_PASSWORD, connect=factory
    )
    assert result["role_created"] is False
    assert _composed_statements(fake) == []


# --- setup_postgres: database handling ------------------------------------


def test_database_missing_is_created():
    fake, factory = _connect(role_exists=True, db_exists=False)
    result = setup_postgres(
        admin_password=ADMIN_PASSWORD, app_password=APP_PASSWORD, connect=factory
    )
    assert result["db_created"] is True
    assert result["role_created"] is False
    composed = _composed_statements(fake)
    assert len(composed) == 1
    parts = list(composed[0])
    assert sum(isinstance(p, sql.Identifier) for p in parts) == 2  # db + owner


def test_database_present_is_skipped():
    fake, factory = _connect(role_exists=True, db_exists=True)
    result = setup_postgres(
        admin_password=ADMIN_PASSWORD, app_password=APP_PASSWORD, connect=factory
    )
    assert result["db_created"] is False
    assert _composed_statements(fake) == []


def test_empty_app_password_is_rejected_without_connecting():
    called = []

    def _factory(**kwargs):
        called.append(kwargs)
        raise AssertionError("must not connect without an app password")

    with pytest.raises(ValueError, match="password"):
        setup_postgres(admin_password=ADMIN_PASSWORD, app_password="", connect=_factory)
    assert called == []


# --- .env writer -----------------------------------------------------------


def test_env_writer_replaces_existing_database_url(tmp_path):
    env = tmp_path / ".env"
    env.write_text(
        "DATABASE_URL=sqlite:///old.db\nOTHER=keep-me\n", encoding="utf-8"
    )
    write_database_url_to_env(tmp_path, "postgresql+psycopg://cryptopulse:x@localhost:5432/cryptopulse")
    lines = env.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "DATABASE_URL=postgresql+psycopg://cryptopulse:x@localhost:5432/cryptopulse"
    assert lines[1] == "OTHER=keep-me"
    assert len(lines) == 2


def test_env_writer_replaces_commented_database_url(tmp_path):
    env = tmp_path / ".env"
    env.write_text("#DATABASE_URL=sqlite:///old.db\n", encoding="utf-8")
    write_database_url_to_env(tmp_path, "postgresql+psycopg://cryptopulse:x@localhost:5432/cryptopulse")
    text = env.read_text(encoding="utf-8")
    assert text.startswith("DATABASE_URL=postgresql+psycopg://")
    assert "#DATABASE_URL" not in text


def test_env_writer_appends_when_absent_and_preserves_other_lines(tmp_path):
    env = tmp_path / ".env"
    env.write_text("COINGECKO_API_KEY=abc\nCRYPTOPULSE_COINS=bitcoin\n", encoding="utf-8")
    write_database_url_to_env(tmp_path, "postgresql+psycopg://cryptopulse:x@localhost:5432/cryptopulse")
    lines = env.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "COINGECKO_API_KEY=abc"
    assert lines[1] == "CRYPTOPULSE_COINS=bitcoin"
    assert lines[2].startswith("DATABASE_URL=postgresql+psycopg://")
    assert len(lines) == 3


def test_env_writer_creates_env_when_missing(tmp_path):
    path = write_database_url_to_env(tmp_path, "postgresql+psycopg://cryptopulse:x@localhost:5432/cryptopulse")
    assert path == tmp_path / ".env"
    assert path.read_text(encoding="utf-8").startswith("DATABASE_URL=postgresql+psycopg://")


def test_env_writer_drops_duplicate_database_url_lines(tmp_path):
    env = tmp_path / ".env"
    env.write_text(
        "DATABASE_URL=sqlite:///one.db\nKEEP=1\nDATABASE_URL=sqlite:///two.db\n",
        encoding="utf-8",
    )
    write_database_url_to_env(tmp_path, "postgresql+psycopg://cryptopulse:x@localhost:5432/cryptopulse")
    text = env.read_text(encoding="utf-8")
    assert text.count("DATABASE_URL=") == 1
    assert "KEEP=1" in text


# --- URL helpers ------------------------------------------------------------


def test_build_database_url_encodes_special_password_chars():
    url = build_database_url("localhost", 5432, "cryptopulse", "p@ss:word/x", "cryptopulse")
    assert url == "postgresql+psycopg://cryptopulse:p%40ss%3Aword%2Fx@localhost:5432/cryptopulse"


def test_mask_database_url_hides_password():
    url = "postgresql+psycopg://cryptopulse:s3cret-pw@localhost:5432/cryptopulse"
    masked = mask_database_url(url)
    assert masked == "postgresql+psycopg://cryptopulse:***@localhost:5432/cryptopulse"
    assert "s3cret-pw" not in masked


# --- CLI: setup-postgres ----------------------------------------------------


def _setup_args(**overrides):
    values = {
        "host": "localhost",
        "port": 5432,
        "admin_user": "postgres",
        "app_user": "cryptopulse",
        "db_name": "cryptopulse",
        "admin_password": ADMIN_PASSWORD,
        "app_password": APP_PASSWORD,
    }
    values.update(overrides)
    return argparse.Namespace(**values)


def test_cli_setup_postgres_success_prints_masked_summary(monkeypatch, tmp_path, capsys):
    calls = {}

    def _fake_setup(**kwargs):
        calls["setup"] = kwargs
        return {"role_created": True, "db_created": False,
                "host": "localhost", "port": 5432,
                "app_user": "cryptopulse", "db_name": "cryptopulse"}

    def _fake_write(root, url):
        calls["env_url"] = url
        return Path(root) / ".env"

    monkeypatch.setattr(main_module, "setup_postgres", _fake_setup)
    monkeypatch.setattr(main_module, "write_database_url_to_env", _fake_write)
    monkeypatch.setattr(main_module, "create_engine_for", lambda url: object())
    monkeypatch.setattr(main_module, "init_db", lambda engine: calls.setdefault("init_db", True))

    # main.py resolves the project root from __file__; point it at tmp_path
    # so the test never touches the real project .env.
    monkeypatch.setattr(main_module, "__file__", str(tmp_path / "main.py"))

    result = main_module.cmd_setup_postgres(_setup_args())
    assert result == 0
    out = capsys.readouterr().out
    assert "already existed" in out  # database was already there
    assert "created" in out  # role was created
    assert ".env now points at PostgreSQL" in out
    assert "postgresql+psycopg://cryptopulse:***@localhost:5432/cryptopulse" in out
    assert "python main.py run --source api" in out
    # Neither password ever appears in the printed output.
    assert ADMIN_PASSWORD not in out
    assert APP_PASSWORD not in out
    assert calls["init_db"] is True
    assert calls["env_url"].startswith("postgresql+psycopg://cryptopulse:")


def test_cli_setup_postgres_connection_failure_is_friendly(monkeypatch, capsys):
    def _failing_setup(**kwargs):
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(main_module, "setup_postgres", _failing_setup)
    result = main_module.cmd_setup_postgres(_setup_args())
    assert result == 1
    captured = capsys.readouterr()
    assert "could not connect to PostgreSQL" in captured.err
    assert "running" in captured.err
    assert ADMIN_PASSWORD not in captured.err
    assert APP_PASSWORD not in captured.err
    assert "Traceback" not in captured.err


def test_cli_setup_postgres_empty_app_password_is_rejected(capsys):
    result = main_module.cmd_setup_postgres(_setup_args(app_password=""))
    assert result == 1
    assert "needs a password" in capsys.readouterr().err
