#!/usr/bin/env python3
"""CryptoPulse command-line interface (thin wrapper over src/cryptopulse).

Subcommands: init-db, setup-postgres, run, extract, transform, validate,
load, generate-messy, report, schedule.

Exit codes: 0 = SUCCESS, 2 = PARTIAL_SUCCESS, 1 = FAILED / error.
"""

from __future__ import annotations

import argparse
import getpass
import json
import os
import sys
import time
from pathlib import Path

# Allow running from the project root without an installed package.
sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

import psycopg  # noqa: E402
from cryptopulse import __version__  # noqa: E402
from cryptopulse.monitoring.logging_config import get_logger, setup_logging  # noqa: E402
from cryptopulse.storage.database import (  # noqa: E402
    create_engine_for,
    init_db,
    resolve_database_url,
)
from cryptopulse.storage.postgres_setup import (  # noqa: E402
    build_database_url,
    mask_database_url,
    setup_postgres,
    write_database_url_to_env,
)
from cryptopulse.utils import safe_json_dumps  # noqa: E402

EXIT_SUCCESS = 0
EXIT_FAILED = 1
EXIT_PARTIAL = 2

_STATUS_EXIT = {"SUCCESS": EXIT_SUCCESS, "PARTIAL_SUCCESS": EXIT_PARTIAL, "FAILED": EXIT_FAILED}


def _split_coins(value):
    if not value:
        return None
    return [c.strip() for c in value.split(",") if c.strip()]


def _add_common(parser):
    parser.add_argument("--config", default=None, help="Path to config file")
    parser.add_argument("--database-url", default=None,
                        help="Database URL (overrides DATABASE_URL env var)")
    parser.add_argument("--log-level", default="INFO", help="Log level (default INFO)")


def _add_run_opts(parser):
    parser.add_argument("--source", default="api", choices=["api", "synthetic", "file"],
                        help="Data source (default api)")
    parser.add_argument("--coins", default=None,
                        help="Comma-separated CoinGecko ids, e.g. bitcoin,ethereum")
    parser.add_argument("--currency", default="usd", help="Quote currency (default usd)")
    parser.add_argument("--batch-size", type=int, default=100,
                        help="Records per load batch (default 100)")
    parser.add_argument("--dry-run", action="store_true",
                        help="Run every step but commit nothing to the database")
    parser.add_argument("--input", default=None,
                        help="Input JSON file (required for --source file/synthetic)")


def _make_runner(args):
    from cryptopulse.pipeline.runner import PipelineRunner

    return PipelineRunner(config_path=args.config, database_url=args.database_url)


def _setup_for(args, runner=None):
    """Configure logging from settings (or project defaults)."""
    try:
        settings = (runner.settings if runner is not None else None)
    except Exception:
        settings = None
    if settings is not None:
        setup_logging(settings.logs_dir, level=args.log_level)
    else:
        setup_logging(Path(__file__).resolve().parent / "logs", level=args.log_level)


def _resolve_cli_database_url(args):
    """Database URL for a CLI command, matching the pipeline runner.

    Precedence: --database-url flag, then the configured value (shell
    environment variable, then the project's .env file), then the
    default SQLite file. The runner loads .env through load_config(),
    but resolve_database_url() alone never reads .env — so commands
    that used it directly (report, init-db) silently looked at SQLite
    while the pipeline wrote to PostgreSQL, and `report` said "No
    pipeline runs found" even though runs existed.
    """
    if args.database_url:
        return resolve_database_url(args.database_url)
    from cryptopulse.config import load_config

    return resolve_database_url(load_config().database_url)


def cmd_init_db(args):
    url = _resolve_cli_database_url(args)
    _setup_for(args)
    log = get_logger(__name__)
    log.info("Initialising database %s", url.split("@")[-1] if "@" in url else url)
    engine = create_engine_for(url)
    init_db(engine)
    print(f"Database initialised: {url}")
    return EXIT_SUCCESS


def cmd_setup_postgres(args):
    """One-command PostgreSQL setup: no psql, no PATH change.

    Asks for the two passwords when they are not given as flags,
    creates the application role and database (skipping ones that
    already exist), writes DATABASE_URL into .env, then creates the
    tables in the new database.
    """
    try:
        admin_password = args.admin_password
        if admin_password is None:
            admin_password = getpass.getpass(
                f"PostgreSQL admin password (user '{args.admin_user}'): "
            )
        app_password = args.app_password
        if app_password is None:
            app_password = getpass.getpass(
                f"Password for the new database user '{args.app_user}': "
            )
    except (EOFError, KeyboardInterrupt):
        print("error: could not read a password (no terminal?). Pass "
              "--admin-password and --app-password instead.", file=sys.stderr)
        return EXIT_FAILED
    if not app_password:
        print("error: the database user needs a password. Run the command "
              "again and type one at the prompt.", file=sys.stderr)
        return EXIT_FAILED

    project_root = Path(__file__).resolve().parent
    try:
        result = setup_postgres(
            host=args.host,
            port=args.port,
            admin_user=args.admin_user,
            admin_password=admin_password,
            app_user=args.app_user,
            app_password=app_password,
            db_name=args.db_name,
        )
    except psycopg.OperationalError:
        print("error: could not connect to PostgreSQL "
              f"at {args.host}:{args.port} as user '{args.admin_user}'.",
              file=sys.stderr)
        print("Check that PostgreSQL is installed and running, that the "
              "host and port are right, and that the admin password is "
              "correct.", file=sys.stderr)
        return EXIT_FAILED
    except (psycopg.Error, ValueError) as exc:
        print(f"error: PostgreSQL setup failed: {exc}", file=sys.stderr)
        return EXIT_FAILED

    url = build_database_url(
        args.host, args.port, args.app_user, app_password, args.db_name
    )
    write_database_url_to_env(project_root, url)
    try:
        engine = create_engine_for(url)
        init_db(engine)
    except Exception as exc:  # noqa: BLE001 - report, do not traceback
        print("error: the user and database are ready, but creating the "
              f"tables failed: {exc}", file=sys.stderr)
        return EXIT_FAILED

    role_state = "created" if result["role_created"] else "already existed"
    db_state = "created" if result["db_created"] else "already existed"
    print("PostgreSQL setup done.")
    print(f"  Database user '{args.app_user}': {role_state}")
    print(f"  Database '{args.db_name}': {db_state}")
    print(f"  .env now points at PostgreSQL: {mask_database_url(url)}")
    print("  Tables created.")
    print("Next step: python main.py run --source api")
    return EXIT_SUCCESS


def cmd_run(args):
    runner = _make_runner(args)
    _setup_for(args, runner)
    summary = runner.run(
        source=args.source,
        coins=_split_coins(args.coins),
        currency=args.currency,
        batch_size=args.batch_size,
        dry_run=args.dry_run,
        input_file=args.input,
    )
    print(f"run_id: {summary.run_id}")
    print(f"status: {summary.status}")
    print(f"duration_seconds: {summary.duration_seconds:.2f}")
    print(f"counts: {safe_json_dumps(summary.counts)}")
    print(f"message: {summary.message}")
    return _STATUS_EXIT.get(summary.status, EXIT_FAILED)


def cmd_extract(args):
    runner = _make_runner(args)
    _setup_for(args, runner)
    result = runner.extract_only(coins=_split_coins(args.coins), currency=args.currency)
    print(f"run_id: {result['run_id']}")
    print(f"records: {result['record_count']}")
    print(f"raw_file: {result['raw_file']}")
    return EXIT_SUCCESS


def cmd_transform(args):
    runner = _make_runner(args)
    _setup_for(args, runner)
    result = runner.transform_only(
        coins=_split_coins(args.coins), currency=args.currency,
        source=args.source, input_file=args.input,
    )
    print(safe_json_dumps(result["records"], indent=2))
    print(f"records: {len(result['records'])}  transform_errors: {len(result['errors'])}",
          file=sys.stderr)
    return EXIT_SUCCESS


def cmd_validate(args):
    runner = _make_runner(args)
    _setup_for(args, runner)
    result = runner.validate_only(
        coins=_split_coins(args.coins), currency=args.currency,
        source=args.source, input_file=args.input,
    )
    counts = result["counts"]
    print("Quality summary:")
    for key, value in counts.items():
        print(f"  {key}: {value}")
    if result["rejected"]:
        print("Rejected:")
        for item in result["rejected"]:
            record = item["record"]
            msgs = "; ".join(
                f.get("message", "") for f in item["failures"] if isinstance(f, dict)
            )
            print(f"  {record.get('coin_id')}: {msgs}")
    return EXIT_SUCCESS


def cmd_load(args):
    runner = _make_runner(args)
    _setup_for(args, runner)
    if args.input:
        summary = runner.run(
            source="file", currency=args.currency, batch_size=args.batch_size,
            dry_run=args.dry_run, input_file=args.input,
        )
    else:
        summary = runner.load_latest_raw(
            currency=args.currency, batch_size=args.batch_size, dry_run=args.dry_run,
        )
    print(f"run_id: {summary.run_id}")
    print(f"status: {summary.status}")
    print(f"counts: {safe_json_dumps(summary.counts)}")
    print(f"message: {summary.message}")
    return _STATUS_EXIT.get(summary.status, EXIT_FAILED)


def cmd_generate_messy(args):
    # The generator is built by a separate worker to this contract:
    #   generate_messy(count, corruption_pct, types, seed, output_dir) -> Path
    #   generate_clean_baseline(count, seed, output_dir) -> Path
    try:
        from cryptopulse.generator.messy import (
            generate_clean_baseline,
            generate_messy,
        )
    except ImportError as exc:
        print(f"error: generator module not available yet: {exc}", file=sys.stderr)
        print("The generate-messy subcommand needs src/cryptopulse/generator/messy.py "
              "(generate_messy / generate_clean_baseline).", file=sys.stderr)
        return EXIT_FAILED
    runner = _make_runner(args)
    _setup_for(args, runner)
    settings = runner.settings
    output_dir = Path(args.output) if args.output else settings.synthetic_dir
    types = _split_coins(args.types) if args.types else None
    if args.clean:
        path = generate_clean_baseline(
            count=args.count, seed=args.seed, output_dir=output_dir,
        )
    else:
        path = generate_messy(
            count=args.count,
            corruption_pct=args.corruption_pct,
            types=types,
            seed=args.seed,
            output_dir=output_dir,
        )
    print(f"generated: {path}")
    return EXIT_SUCCESS


def cmd_report(args):
    _setup_for(args)
    url = _resolve_cli_database_url(args)
    engine = create_engine_for(url)
    init_db(engine)
    from sqlalchemy import desc

    from cryptopulse.storage.models import DataQualityResult, PipelineRun
    from cryptopulse.storage.database import session_factory

    session = session_factory(engine)()
    try:
        if args.run_id:
            run = session.get(PipelineRun, args.run_id)
            if run is None:
                print(f"No run found with run_id {args.run_id}", file=sys.stderr)
                return EXIT_FAILED
            print(f"run_id: {run.run_id}")
            print(f"status: {run.status}")
            print(f"source: {run.source}")
            print(f"started_at: {run.started_at}")
            print(f"finished_at: {run.finished_at}")
            print(f"duration_seconds: {run.duration_seconds}")
            print(f"coins: {run.coins}")
            print(f"extracted: {run.records_extracted}")
            print(f"transformed: {run.records_transformed}")
            print(f"accepted: {run.records_accepted}")
            print(f"rejected: {run.records_rejected}")
            print(f"duplicates: {run.duplicates}")
            print(f"inserted: {run.records_inserted}")
            if run.error_message:
                print(f"error_message: {run.error_message}")
            quality = (
                session.query(DataQualityResult)
                .filter_by(run_id=run.run_id)
                .order_by(DataQualityResult.rule_id)
                .all()
            )
            if quality:
                print("quality:")
                for row in quality:
                    print(f"  {row.rule_id}: checked={row.checked_count} "
                          f"failed={row.failed_count} warned={row.warned_count}")
            # Latest quality report file for this run, if present.
            reports_dir = Path(__file__).resolve().parent / "reports"
            report_file = reports_dir / f"{run.run_id}_quality.json"
            if report_file.exists():
                data = json.loads(report_file.read_text(encoding="utf-8"))
                print(f"quality_report: {report_file}")
                print(f"  counts: {safe_json_dumps(data.get('counts', {}))}")
                print(f"  message: {data.get('message')}")
            return _STATUS_EXIT.get(run.status, EXIT_FAILED)

        runs = (
            session.query(PipelineRun)
            .order_by(desc(PipelineRun.started_at))
            .limit(args.last)
            .all()
        )
        if not runs:
            print("No pipeline runs found.")
            return EXIT_SUCCESS
        print(f"Recent runs (last {len(runs)}):")
        for run in runs:
            print(
                f"  {run.run_id} | {run.status} | {run.source} | "
                f"started {run.started_at} | extracted={run.records_extracted} "
                f"inserted={run.records_inserted} rejected={run.records_rejected} "
                f"duplicates={run.duplicates}"
            )
        # Latest quality report summary.
        latest = runs[0]
        reports_dir = Path(__file__).resolve().parent / "reports"
        report_file = reports_dir / f"{latest.run_id}_quality.json"
        if report_file.exists():
            data = json.loads(report_file.read_text(encoding="utf-8"))
            print(f"Latest quality report ({latest.run_id}):")
            print(f"  counts: {safe_json_dumps(data.get('counts', {}))}")
            print(f"  message: {data.get('message')}")
        return EXIT_SUCCESS
    finally:
        session.close()


def cmd_schedule(args):
    import schedule

    runner = _make_runner(args)
    _setup_for(args, runner)
    settings = runner.settings
    interval = settings.schedule_interval_minutes
    logs_dir = Path(settings.logs_dir)
    logs_dir.mkdir(parents=True, exist_ok=True)
    lock_path = logs_dir / "cryptopulse.lock"

    # Lock file: prevents overlapping runs. A stale lock (PID not alive)
    # may be replaced.
    if lock_path.exists():
        try:
            old_pid = int(lock_path.read_text(encoding="utf-8").strip())
            os.kill(old_pid, 0)  # raises if the process is gone
            print(f"Another scheduler is already running (PID {old_pid}). Exiting.",
                  file=sys.stderr)
            return EXIT_FAILED
        except (ValueError, ProcessLookupError, PermissionError, OSError):
            print(f"Removing stale lock file (PID not alive): {lock_path}")
            lock_path.unlink(missing_ok=True)
    lock_path.write_text(str(os.getpid()), encoding="utf-8")
    log = get_logger(__name__)

    def _job():
        log.info("Scheduled run starting (every %d minutes).", interval)
        try:
            summary = runner.run(source="api")
            log.info("Scheduled run finished: status=%s run_id=%s counts=%s",
                     summary.status, summary.run_id, summary.counts)
        except Exception as exc:
            log.error("Scheduled run failed: %s: %s", type(exc).__name__, exc)

    print(f"Scheduler started: run every {interval} minutes. "
          f"Lock file: {lock_path} (PID {os.getpid()}). Press Ctrl+C to stop.")
    log.info("Scheduler started, interval=%d minutes, pid=%d.", interval, os.getpid())
    schedule.every(interval).minutes.do(_job)
    try:
        _job()  # run once immediately, then on schedule
        while True:
            schedule.run_pending()
            time.sleep(1)
    except KeyboardInterrupt:
        print("Scheduler stopped.")
        log.info("Scheduler stopped.")
        return EXIT_SUCCESS
    finally:
        try:
            lock_path.unlink(missing_ok=True)
        except OSError:
            pass


def build_parser():
    parser = argparse.ArgumentParser(
        prog="cryptopulse",
        description="CryptoPulse — cryptocurrency data engineering platform.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init-db", help="Create all database tables")
    _add_common(p)
    p.set_defaults(func=cmd_init_db)

    p = sub.add_parser(
        "setup-postgres",
        help="Set up PostgreSQL: create user + database, write .env, "
             "create tables (no psql needed)",
    )
    p.add_argument("--host", default="localhost",
                   help="PostgreSQL host (default localhost)")
    p.add_argument("--port", type=int, default=5432,
                   help="PostgreSQL port (default 5432)")
    p.add_argument("--admin-user", default="postgres",
                   help="Admin user (default postgres)")
    p.add_argument("--app-user", default="cryptopulse",
                   help="Database user to create (default cryptopulse)")
    p.add_argument("--db-name", default="cryptopulse",
                   help="Database to create (default cryptopulse)")
    p.add_argument("--admin-password", default=None,
                   help="Admin password (asked interactively if omitted)")
    p.add_argument("--app-password", default=None,
                   help="Password for the new database user "
                        "(asked interactively if omitted)")
    p.set_defaults(func=cmd_setup_postgres)

    p = sub.add_parser("run", help="Run the full ETL pipeline")
    _add_common(p)
    _add_run_opts(p)
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("extract", help="Fetch from the API and preserve the raw response only")
    _add_common(p)
    p.add_argument("--coins", default=None, help="Comma-separated CoinGecko ids")
    p.add_argument("--currency", default="usd", help="Quote currency (default usd)")
    p.set_defaults(func=cmd_extract)

    p = sub.add_parser("transform", help="Fetch + transform; print normalized records (no DB write)")
    _add_common(p)
    _add_run_opts(p)
    p.set_defaults(func=cmd_transform)

    p = sub.add_parser("validate", help="Fetch + transform + validate; print quality summary (no DB write)")
    _add_common(p)
    _add_run_opts(p)
    p.set_defaults(func=cmd_validate)

    p = sub.add_parser("load", help="Load the latest raw JSON file (or --input) through transform/validate/load")
    _add_common(p)
    p.add_argument("--currency", default="usd", help="Quote currency (default usd)")
    p.add_argument("--batch-size", type=int, default=100, help="Records per load batch")
    p.add_argument("--dry-run", action="store_true", help="Simulate the load, commit nothing")
    p.add_argument("--input", default=None, help="Raw JSON file to load (default: latest in data/raw/)")
    p.set_defaults(func=cmd_load)

    p = sub.add_parser("generate-messy", help="Generate synthetic messy (or clean baseline) data")
    _add_common(p)
    p.add_argument("--count", type=int, default=100, help="Records to generate (default 100)")
    p.add_argument("--corruption-pct", type=float, default=0.2,
                   help="Fraction of records to corrupt, 0-1 (default 0.2)")
    p.add_argument("--seed", type=int, default=None, help="Random seed for reproducibility")
    p.add_argument("--types", default=None,
                   help="Comma-separated corruption types to apply")
    p.add_argument("--output", default=None, help="Output directory (default data/synthetic/)")
    p.add_argument("--clean", action="store_true",
                   help="Generate a clean baseline instead of messy data")
    p.set_defaults(func=cmd_generate_messy)

    p = sub.add_parser("report", help="List recent runs / show one run and its quality report")
    _add_common(p)
    p.add_argument("--last", type=int, default=10, help="Runs to list (default 10)")
    p.add_argument("--run-id", default=None, help="Show detail for one run id")
    p.set_defaults(func=cmd_report)

    p = sub.add_parser("schedule", help="Run the pipeline every schedule_interval_minutes")
    _add_common(p)
    p.set_defaults(func=cmd_schedule)

    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except FileNotFoundError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_FAILED
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_FAILED
    except Exception as exc:  # unexpected: log and exit 1
        try:
            log = get_logger(__name__)
            log.error("Command failed: %s: %s", type(exc).__name__, exc)
        except Exception:
            pass
        print(f"error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_FAILED


if __name__ == "__main__":
    sys.exit(main())
