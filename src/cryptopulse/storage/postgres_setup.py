"""One-command PostgreSQL setup for CryptoPulse.

Creates the application role and database (only if they do not already
exist) and writes ``DATABASE_URL`` into the project's ``.env`` file, so
users never have to type a ``psql`` command or change PATH.

This is only for people who already have PostgreSQL installed.
CryptoPulse works out of the box on SQLite and nobody needs to
download or install PostgreSQL to run it.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Optional
from urllib.parse import quote, urlparse, urlunparse

import psycopg
from psycopg import sql

MAINTENANCE_DB = "postgres"

# Matches a DATABASE_URL line, commented out or not.
_DATABASE_URL_RE = re.compile(r"^\s*#?\s*DATABASE_URL\s*=.*$", re.MULTILINE)


def build_database_url(
    host: str, port: int, app_user: str, app_password: str, db_name: str
) -> str:
    """Build a SQLAlchemy PostgreSQL URL (password URL-encoded)."""
    password = quote(app_password, safe="")
    return f"postgresql+psycopg://{app_user}:{password}@{host}:{port}/{db_name}"


def mask_database_url(url: str) -> str:
    """Return ``url`` with the password replaced by ``***`` for display."""
    try:
        parsed = urlparse(url)
        if parsed.password is None:
            return url
        netloc = parsed.hostname or ""
        if parsed.username:
            netloc = f"{parsed.username}:***@{netloc}"
        if parsed.port:
            netloc = f"{netloc}:{parsed.port}"
        return urlunparse(parsed._replace(netloc=netloc))
    except Exception:
        return "postgresql+psycopg://***"


def setup_postgres(
    host: str = "localhost",
    port: int = 5432,
    admin_user: str = "postgres",
    admin_password: Optional[str] = None,
    app_user: str = "cryptopulse",
    app_password: Optional[str] = None,
    db_name: str = "cryptopulse",
    connect=None,
) -> dict:
    """Create the application role and database if they do not exist.

    Connects to the ``postgres`` maintenance database as the admin user.
    Idempotent: an existing role or database is left alone and reported
    as already existing, never an error. Names are passed through
    ``psycopg.sql.Identifier`` and the password through
    ``psycopg.sql.Literal`` — never formatted into SQL strings.

    Returns ``{"role_created": bool, "db_created": bool}`` plus the
    connection details used. Raises ``psycopg.OperationalError`` when
    the server cannot be reached or the admin login fails.
    """
    if app_password is None or app_password == "":
        raise ValueError("The database user needs a password.")
    connect_fn = connect or psycopg.connect
    conn = connect_fn(
        host=host,
        port=port,
        user=admin_user,
        password=admin_password,
        dbname=MAINTENANCE_DB,
        autocommit=True,
    )
    try:
        role_created = _ensure_role(conn, app_user, app_password)
        db_created = _ensure_database(conn, db_name, app_user)
    finally:
        conn.close()
    return {
        "role_created": role_created,
        "db_created": db_created,
        "host": host,
        "port": port,
        "app_user": app_user,
        "db_name": db_name,
    }


def _ensure_role(conn, app_user: str, app_password: str) -> bool:
    """Create the login role if missing. Returns True if created."""
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (app_user,))
        if cur.fetchone() is not None:
            return False
        cur.execute(
            sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                sql.Identifier(app_user), sql.Literal(app_password)
            )
        )
    return True


def _ensure_database(conn, db_name: str, app_user: str) -> bool:
    """Create the database (owned by the app role) if missing."""
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (db_name,))
        if cur.fetchone() is not None:
            return False
        cur.execute(
            sql.SQL("CREATE DATABASE {} OWNER {}").format(
                sql.Identifier(db_name), sql.Identifier(app_user)
            )
        )
    return True


def write_database_url_to_env(project_root: str | Path, url: str) -> Path:
    """Write ``DATABASE_URL`` into ``<project_root>/.env``.

    Replaces the existing ``DATABASE_URL`` line when one is present
    (even a commented-out one); otherwise appends it. Every other line
    is preserved exactly. Creates ``.env`` when it does not exist.
    """
    env_path = Path(project_root) / ".env"
    new_line = f"DATABASE_URL={url}"
    if not env_path.exists():
        env_path.write_text(new_line + "\n", encoding="utf-8")
        return env_path

    lines = env_path.read_text(encoding="utf-8").splitlines()
    replaced = False
    kept: list[str] = []
    for line in lines:
        if _DATABASE_URL_RE.match(line):
            if not replaced:
                kept.append(new_line)
                replaced = True
            # Drop any further DATABASE_URL lines: one key, one value.
            continue
        kept.append(line)
    if not replaced:
        kept.append(new_line)
    env_path.write_text("\n".join(kept) + "\n", encoding="utf-8")
    return env_path


__all__ = [
    "build_database_url",
    "mask_database_url",
    "setup_postgres",
    "write_database_url_to_env",
]
