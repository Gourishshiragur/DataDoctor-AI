"""
dbx_enterprise/connection.py
------------------------------
Real Databricks SQL Warehouse connector, implementing the SAME interface as
storage/db.py so pipeline modules can call either transparently:

    write_table(layer, name, df)
    read_table(layer, name)
    table_exists(layer, name)
    list_tables(layer)

Mode-aware: every function accepts an optional `mode` ("demo" or "enterprise"). Demo
Mode is meant to point at your own Databricks Free Edition workspace; Enterprise Mode
at a customer's paid/production workspace. They're separate credential slots in
Settings (settings["databricks"]["demo"] vs settings["databricks"]["enterprise"]) so
switching modes never mixes the two up. If `mode` isn't passed, the currently active
mode is used.

Requires `databricks-sql-connector` (see requirements.txt — commented out by default
since Demo Mode doesn't strictly need it if you're using local DuckDB). Import is done
lazily so the whole app still runs fine without the package installed.
"""

from __future__ import annotations

from typing import List, Optional

import pandas as pd

from config.settings import current_mode, get_databricks_config, load_settings


def _get_connection(mode=None, settings=None):
    """
    Create a secure Databricks SQL connection.

    Credentials are loaded from application settings.
    Never print or log access tokens.
    """
    from databricks import sql

    settings = settings if settings is not None else load_settings()
    mode = mode or current_mode(settings)
    cfg = get_databricks_config(settings, mode)

    raw_host = str(cfg.get("workspace_url", "")).strip()
    raw_host = raw_host.lstrip("$").strip()

    if raw_host.startswith("https://"):
        server_hostname = raw_host[len("https://"):]
    elif raw_host.startswith("http://"):
        server_hostname = raw_host[len("http://"):]
    else:
        server_hostname = raw_host

    server_hostname = server_hostname.rstrip("/").strip()

    if not server_hostname:
        raise ValueError("Databricks workspace host is not configured.")

    if not cfg.get("token"):
        raise ValueError("Databricks access token is not configured.")

    if not cfg.get("http_path"):
        raise ValueError("Databricks SQL HTTP path is not configured.")

    return sql.connect(
        server_hostname=server_hostname,
        http_path=cfg["http_path"],
        access_token=cfg["token"],
    )


def _qualified(
    layer: str,
    name: str,
    mode: Optional[str] = None,
    run_id: Optional[str] = None,
) -> str:
    settings = load_settings()
    mode = mode or current_mode(settings)
    cfg = get_databricks_config(settings, mode)
    catalog = cfg.get("catalog", "main")
    schema = cfg.get("schema", "default")

    def safe_identifier(value):
        cleaned = "".join(
            ch if ch.isalnum() or ch == "_" else "_"
            for ch in str(value or "")
        ).strip("_")

        if not cleaned:
            raise ValueError("Empty table identifier.")

        if cleaned[0].isdigit():
            cleaned = "t_" + cleaned

        return cleaned

    safe_layer = safe_identifier(layer)
    safe_name = safe_identifier(name)

    if run_id:
        safe_name = f"{safe_name}__run_{safe_identifier(run_id)}"

    return f"{catalog}.{schema}.{safe_layer}__{safe_name}"


def write_table(
    layer: str,
    name: str,
    df: pd.DataFrame,
    mode: Optional[str] = None,
    run_id: Optional[str] = None,
) -> str:
    """Writes via a staging approach: creates table from an inline VALUES statement.
    For large data, prefer the native Databricks Job path (see dbx_enterprise/jobs.py)
    which uses a proper Spark DataFrame writer instead."""
    table = _qualified(layer, name, mode, run_id)
    conn = _get_connection(mode)
    try:
        cur = conn.cursor()
        cols_def = ", ".join(f"`{c}` STRING" for c in df.columns)
        cur.execute(f"CREATE TABLE IF NOT EXISTS {table} ({cols_def}) USING DELTA")
        cur.execute(f"TRUNCATE TABLE {table}")
        if len(df) > 0:
            values = ",".join(
                "("
                + ",".join(
                    "NULL" if pd.isna(v) else "'" + str(v).replace("'", "''") + "'"
                    for v in row
                )
                + ")"
                for row in df.itertuples(index=False)
            )
            cur.execute(f"INSERT INTO {table} VALUES {values}")
        cur.close()
    finally:
        conn.close()
    return table


def read_table(
    layer: str,
    name: str,
    mode: Optional[str] = None,
    run_id: Optional[str] = None,
) -> pd.DataFrame:
    table = _qualified(layer, name, mode, run_id)
    conn = _get_connection(mode)
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT * FROM {table}")
        cols = [c[0] for c in cur.description]
        rows = cur.fetchall()
        cur.close()
        return pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()


def table_exists(
    layer: str,
    name: str,
    mode: Optional[str] = None,
    run_id: Optional[str] = None,
) -> bool:
    table = _qualified(layer, name, mode, run_id)
    conn = _get_connection(mode)
    try:
        cur = conn.cursor()
        try:
            cur.execute(f"DESCRIBE TABLE {table}")
            cur.fetchall()
            return True
        except Exception:
            return False
        finally:
            cur.close()
    finally:
        conn.close()


def list_tables(layer: Optional[str] = None, mode: Optional[str] = None) -> List[str]:
    settings = load_settings()
    mode = mode or current_mode(settings)
    cfg = get_databricks_config(settings, mode)
    conn = _get_connection(mode)
    try:
        cur = conn.cursor()
        cur.execute(
            f"SHOW TABLES IN {cfg.get('catalog','main')}.{cfg.get('schema','default')}"
        )
        rows = cur.fetchall()
        cur.close()
        names = [r[1] for r in rows]
        names = [n for n in names if "__run_" not in n]
        if layer:
            prefix = f"{layer}__"
            return [n[len(prefix) :] for n in names if n.startswith(prefix)]
        return names
    finally:
        conn.close()


def run_sql(query: str, mode: Optional[str] = None) -> pd.DataFrame:
    conn = _get_connection(mode)
    try:
        cur = conn.cursor()
        cur.execute(query)
        cols = [c[0] for c in cur.description]
        rows = cur.fetchall()
        cur.close()
        return pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()


def execute_ddl(statement: str, mode: Optional[str] = None) -> None:
    """For DDL statements with no result set (CREATE VOLUME, CREATE SCHEMA, etc.) —
    run_sql assumes a result set and breaks on these."""
    conn = _get_connection(mode)
    try:
        cur = conn.cursor()
        cur.execute(statement)
        cur.close()
    finally:
        conn.close()


def test_connection(mode: Optional[str] = None, settings=None) -> tuple[bool, str]:
    conn = None

    try:
        conn = _get_connection(mode, settings=settings)
        cur = conn.cursor()

        try:
            cur.execute("SELECT current_user()")
            result = cur.fetchone()
            user = result[0] if result else "Unknown"
        finally:
            cur.close()

        return True, f"Connected successfully as {user}"

    except Exception as exc:
        error = str(exc).lower()

        if "invalid access token" in error or "unauthorized" in error:
            return False, "Authentication failed: access token is invalid or expired. Update your Databricks token in Settings."

        if "http path" in error:
            return False, "Invalid SQL Warehouse HTTP Path. Check your Databricks Settings."

        if "workspace" in error or "hostname" in error:
            return False, "Could not reach the Databricks workspace. Check the workspace URL."

        if "timeout" in error:
            return False, "Databricks connection timed out. Please try again."

        return False, f"Databricks connection failed ({type(exc).__name__}). Check your configuration."

    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


