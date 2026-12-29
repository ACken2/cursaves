"""Read-only agent-host-daemon inspection, lifecycle, and reconciliation."""

from __future__ import annotations

import json
import os
import platform
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable, Optional

from . import cas, db, paths


def _coerce_ms(value) -> int:
    if value is None or isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return value if value >= 0 else 0
    if isinstance(value, float):
        if value != value:
            return 0
        n = int(value)
        return n if n >= 0 else 0
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return 0
        try:
            n = int(float(text)) if any(ch in text for ch in ".eE") else int(text)
        except (TypeError, ValueError, OverflowError):
            return 0
        return n if n >= 0 else 0
    return 0


def _connect_ro(db_path: Path) -> Optional[sqlite3.Connection]:
    """Open a SQLite DB read-only. Returns None on missing/locked/error."""
    path = Path(db_path)
    if not path.exists():
        return None
    conn: Optional[sqlite3.Connection] = None
    try:
        conn = sqlite3.connect(
            f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=5.0
        )
        conn.execute("PRAGMA query_only = ON")
        return conn
    except sqlite3.Error:
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass
        return None


def _decode_sql_value(val) -> Optional[str]:
    if val is None:
        return None
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    if isinstance(val, str):
        return val
    return str(val)


def _session_dir_for(composer_id: str, session_dir: Optional[Path] = None) -> Optional[Path]:
    if session_dir is not None:
        path = Path(session_dir)
        return path if path.is_dir() else None
    return paths.find_daemon_session_dir(composer_id)


def read_session_meta(
    composer_id: str, session_dir: Optional[Path] = None
) -> Optional[dict]:
    """Parse sessions/<cid>/meta.json, or None if missing/invalid."""
    resolved = _session_dir_for(composer_id, session_dir)
    if resolved is None:
        return None
    meta_path = resolved / "meta.json"
    if not meta_path.exists():
        return None
    try:
        data = json.loads(meta_path.read_text())
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return None
    return data if isinstance(data, dict) else None


def get_daemon_session_updated_at_ms(composer_id: str) -> int:
    """Return coerced updatedAtMs from session meta.json, or 0."""
    meta = read_session_meta(composer_id)
    if not meta:
        return 0
    return _coerce_ms(meta.get("updatedAtMs"))


def _read_session_kv(
    session_dir: Path, key: str, tables: tuple[str, ...] = ("ItemTable", "cursorDiskKV")
) -> Optional[str]:
    db_path = session_dir / "session.sqlite"
    conn = _connect_ro(db_path)
    if conn is None:
        return None
    try:
        for table in tables:
            try:
                row = conn.execute(
                    f"SELECT value FROM {table} WHERE key = ?", (key,)
                ).fetchone()
            except sqlite3.Error:
                continue
            if row is not None:
                return _decode_sql_value(row[0])
        return None
    finally:
        conn.close()


def read_session_legacy_migration(
    composer_id: str, session_dir: Optional[Path] = None
) -> Optional[dict]:
    """Read agentHost:legacyMigration JSON from session.sqlite."""
    resolved = _session_dir_for(composer_id, session_dir)
    if resolved is None:
        return None
    raw = _read_session_kv(resolved, "agentHost:legacyMigration")
    if raw is None:
        return None
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return None
    return data if isinstance(data, dict) else None


def is_session_anchors_zero(
    composer_id: str, session_dir: Optional[Path] = None
) -> bool:
    """Return True iff legacyMigration is a dict with anchors == 0."""
    migration = read_session_legacy_migration(composer_id, session_dir=session_dir)
    return isinstance(migration, dict) and migration.get("anchors") == 0


def get_session_blob(
    composer_id: str, blob_id: str, session_dir: Optional[Path] = None
) -> Optional[bytes]:
    """Read one agentKv:blob:<hex> value from session.sqlite."""
    resolved = _session_dir_for(composer_id, session_dir)
    if resolved is None:
        return None
    conn = _connect_ro(resolved / "session.sqlite")
    if conn is None:
        return None
    try:
        row = conn.execute(
            "SELECT value FROM cursorDiskKV WHERE key = ?",
            (f"agentKv:blob:{blob_id}",),
        ).fetchone()
        if row is None:
            return None
        val = row[0]
        if isinstance(val, bytes):
            return val
        if isinstance(val, str):
            return val.encode("utf-8")
        return None
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def _read_session_blobs_strict(
    composer_id: str, session_dir: Optional[Path] = None
) -> Optional[dict[str, bytes]]:
    """Read session blobs, returning None when session.sqlite is unreadable."""
    resolved = _session_dir_for(composer_id, session_dir)
    if resolved is None:
        return {}
    db_path = resolved / "session.sqlite"
    if not db_path.exists():
        return {}
    conn = _connect_ro(db_path)
    if conn is None:
        return None
    blobs: dict[str, bytes] = {}
    try:
        rows = conn.execute(
            "SELECT key, value FROM cursorDiskKV WHERE key >= ? AND key < ?",
            ("agentKv:blob:", "agentKv:blob;"),
        ).fetchall()
        prefix = "agentKv:blob:"
        for key, value in rows:
            decoded_key = _decode_sql_value(key) or ""
            if not decoded_key.startswith(prefix):
                continue
            blob_id = decoded_key[len(prefix) :]
            if isinstance(value, bytes):
                blobs[blob_id] = value
            elif isinstance(value, str):
                blobs[blob_id] = value.encode("utf-8")
        return blobs
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def read_session_blobs(
    composer_id: str, session_dir: Optional[Path] = None
) -> dict[str, bytes]:
    """Read all agentKv:blob:* rows from session.sqlite."""
    blobs = _read_session_blobs_strict(composer_id, session_dir=session_dir)
    return {} if blobs is None else blobs


def session_has_local_only_turns(
    composer_id: str,
    vscdb_bubbles: dict[str, dict],
    session_dir: Optional[Path] = None,
) -> bool:
    """Return True if session.sqlite holds user turns absent from vscdb bubbles."""
    bubbles = vscdb_bubbles if isinstance(vscdb_bubbles, dict) else {}
    session_blobs = _read_session_blobs_strict(composer_id, session_dir=session_dir)
    if session_blobs is None:
        return True
    user_messages = cas.extract_user_messages_from_blobs(session_blobs)
    user_texts = []
    for bubble in bubbles.values():
        if isinstance(bubble, dict) and bubble.get("type") == 1:
            text = bubble.get("text") or ""
            if isinstance(text, str) and text:
                user_texts.append(text)
    for message_id, text in user_messages:
        if message_id in bubbles:
            continue
        if text and any(text in existing or existing in text for existing in user_texts):
            continue
        if text:
            return True
        if message_id not in bubbles:
            return True
    return False


def list_daemon_sessions(
    daemon_roots: Optional[list[Path]] = None,
) -> list[tuple[Path, str, Path]]:
    """Return (daemon_root, composer_id, session_dir) for every session directory."""
    roots = daemon_roots if daemon_roots is not None else paths.find_active_agent_daemon_roots()
    found: list[tuple[Path, str, Path]] = []
    for root in roots:
        sessions = Path(root) / "sessions"
        if not sessions.is_dir():
            continue
        try:
            entries = list(sessions.iterdir())
        except OSError:
            continue
        for entry in entries:
            safe_dir = paths.resolve_safe_daemon_session_dir(Path(root), entry.name)
            if safe_dir is not None:
                found.append((Path(root), entry.name, safe_dir))
    return found


def _load_vscdb_bubbles(cdb: db.CursorDB, composer_id: str) -> dict[str, dict]:
    bubbles: dict[str, dict] = {}
    prefix = f"bubbleId:{composer_id}:"
    for key in cdb.list_keys(prefix):
        val = cdb.get_json(key)
        if isinstance(val, dict):
            bubbles[key[len(prefix) :]] = val
    return bubbles


def audit_daemon_sessions(
    cdb: db.CursorDB, daemon_roots: Optional[list[Path]] = None
) -> dict:
    """Read-only summary of daemon sessions versus local state.vscdb blobs."""
    roots = daemon_roots if daemon_roots is not None else paths.find_active_agent_daemon_roots()
    sessions = list_daemon_sessions(roots)
    host_native = 0
    migrated_anchored = 0
    anchors_zero = 0
    healable_cids: list[str] = []
    incomplete_cids: list[str] = []
    local_only_cids: list[str] = []

    for _root, composer_id, session_dir in sessions:
        meta = read_session_meta(composer_id, session_dir=session_dir) or {}
        origin = meta.get("origin")
        if origin == "host-native":
            host_native += 1
        migration = read_session_legacy_migration(composer_id, session_dir=session_dir)
        anchors = migration.get("anchors") if isinstance(migration, dict) else None
        if origin == "migrated-from-renderer-cas" and isinstance(anchors, int) and anchors > 0:
            migrated_anchored += 1
        if anchors == 0:
            anchors_zero += 1
            local_bubbles = _load_vscdb_bubbles(cdb, composer_id)
            if session_has_local_only_turns(
                composer_id, local_bubbles, session_dir=session_dir
            ):
                local_only_cids.append(composer_id)
                continue
            conv_data = cdb.get_json(f"composerData:{composer_id}")
            if not isinstance(conv_data, dict):
                incomplete_cids.append(composer_id)
                continue
            # Healable only when the local vscdb closure is complete.
            vscdb_status = cas.check_blob_closure_complete(
                conv_data,
                lambda bid, _cdb=cdb: _cdb.get_item_binary(
                    f"agentKv:blob:{bid}", table="cursorDiskKV"
                ),
            )
            if vscdb_status.is_complete:
                healable_cids.append(composer_id)
            else:
                incomplete_cids.append(composer_id)

    return {
        "roots": [str(root) for root in roots],
        "total_sessions": len(sessions),
        "host_native": host_native,
        "migrated_anchored": migrated_anchored,
        "anchors_zero": anchors_zero,
        "anchors_zero_healable": len(healable_cids),
        "anchors_zero_incomplete": len(incomplete_cids),
        "anchors_zero_local_only": len(local_only_cids),
        "healable_cids": healable_cids,
        "incomplete_cids": incomplete_cids,
        "local_only_cids": local_only_cids,
    }


def _read_daemon_pids(daemon_root: Path) -> set[int]:
    pids: set[int] = set()
    pid_path = paths.get_daemon_pid_path(daemon_root)
    if pid_path.exists():
        try:
            text = pid_path.read_text().strip()
        except OSError:
            text = ""
        if text:
            token = text.split()[0]
            try:
                pid = int(token)
            except ValueError:
                pid = 0
            if pid > 1:
                pids.add(pid)
    json_path = paths.get_daemon_json_path(daemon_root)
    if json_path.exists():
        try:
            data = json.loads(json_path.read_text())
        except (OSError, json.JSONDecodeError, UnicodeDecodeError):
            data = None
        if isinstance(data, dict) and "pid" in data:
            try:
                pid = int(data["pid"])
            except (TypeError, ValueError):
                pid = 0
            if pid > 1:
                pids.add(pid)
    return pids


def _get_process_cmdline(pid: int) -> Optional[str]:
    proc_cmdline = Path(f"/proc/{pid}/cmdline")
    if proc_cmdline.exists():
        try:
            raw = proc_cmdline.read_bytes()
        except OSError:
            raw = b""
        if raw:
            parts = [p.decode("utf-8", errors="replace") for p in raw.split(b"\x00") if p]
            if parts:
                return " ".join(parts)
    try:
        result = subprocess.run(
            ["ps", "-p", str(pid), "-o", "args="],
            capture_output=True,
            text=True,
        )
    except FileNotFoundError:
        return None
    if result.returncode != 0:
        return None
    line = (result.stdout or "").strip()
    return line or None


def _linux_comm(pid: int) -> Optional[str]:
    comm_path = Path(f"/proc/{pid}/comm")
    if not comm_path.exists():
        return None
    try:
        return comm_path.read_text().strip()
    except OSError:
        return None


def _get_process_argv(pid: int) -> Optional[list[str]]:
    proc_cmdline = Path(f"/proc/{pid}/cmdline")
    if proc_cmdline.exists():
        try:
            raw = proc_cmdline.read_bytes()
        except OSError:
            raw = b""
        if raw:
            parts = [p.decode("utf-8", errors="replace") for p in raw.split(b"\x00") if p]
            if parts:
                return parts
    cmdline = _get_process_cmdline(pid)
    if not cmdline:
        return None
    return cmdline.split()


def _is_pid_agent_daemon(pid: int) -> bool:
    comm = _linux_comm(pid) if platform.system() == "Linux" else None
    if comm == "grok-agents":
        return True
    argv = _get_process_argv(pid)
    if not argv:
        return False
    argv0 = argv[0]
    args = argv[1:]
    if os.path.basename(argv0).lower() == "grok-agents":
        return True
    is_helper_node = argv0.endswith("/resources/helpers/node") or (
        os.path.basename(argv0).lower() == "node"
    )
    if not is_helper_node:
        return False
    markers = (
        "daemon.cjs",
        "agent-harness.cjs",
        "agent-host-daemon/dist/",
        "agent-host-daemon/versions/",
    )
    return any(any(marker in arg for marker in markers) for arg in args)


def is_agent_daemon_running(daemon_root: Path) -> bool:
    for pid in _read_daemon_pids(daemon_root):
        if _is_pid_agent_daemon(pid):
            return True
    return False


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def stop_agent_daemon(daemon_root: Path, timeout_s: float = 5.0) -> bool:
    """SIGTERM validated daemon PIDs and wait up to timeout_s. Never SIGKILL."""
    pids = [
        pid
        for pid in _read_daemon_pids(daemon_root)
        if pid > 1 and _is_pid_agent_daemon(pid)
    ]
    if not pids:
        return True
    for pid in pids:
        if pid <= 1:
            continue
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            continue
        except OSError:
            continue
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        alive = [
            pid
            for pid in pids
            if _pid_alive(pid) and _is_pid_agent_daemon(pid)
        ]
        if not alive:
            return True
        time.sleep(0.1)
    alive = [pid for pid in pids if _pid_alive(pid) and _is_pid_agent_daemon(pid)]
    return not alive


@dataclass
class DaemonReconcileResult:
    evicted: list[str] = field(default_factory=list)
    failed_cids: list[str] = field(default_factory=list)
    skipped_cursor_running: bool = False
    skipped_daemon_alive: bool = False
    data_db_backed_up: bool = False
    errors: list[str] = field(default_factory=list)


def _data_db_keys_for_cid(conn: sqlite3.Connection, composer_id: str, purge_all_keys: bool) -> list[tuple[str, str]]:
    keys = [("ItemTable", f"agentHostDaemon:execConfig:{composer_id}")]
    if purge_all_keys:
        keys.append(("ItemTable", f"agentHostDaemon:blobEncryptionKey:{composer_id}"))
        keys.append(("cursorDiskKV", f"requestedModel:{composer_id}"))
        keys.append(("cursorDiskKV", f"agentHostDaemon:requestedModel:{composer_id}"))
    found: list[tuple[str, str]] = []
    for table, key in keys:
        try:
            row = conn.execute(
                f"SELECT 1 FROM {table} WHERE key = ?", (key,)
            ).fetchone()
        except sqlite3.Error:
            continue
        if row is not None:
            found.append((table, key))
    return found


def _matching_cids_for_root(
    daemon_root: Path, composer_ids: list[str], purge_all_keys: bool
) -> list[str]:
    matched: list[str] = []
    data_db = paths.get_daemon_data_db_path(daemon_root)
    conn = _connect_ro(data_db)
    try:
        for cid in composer_ids:
            if not paths.is_valid_session_id(cid):
                continue
            has_session = (
                paths.resolve_safe_daemon_session_dir(daemon_root, cid) is not None
            )
            has_keys = False
            if conn is not None:
                has_keys = bool(
                    _data_db_keys_for_cid(conn, cid, purge_all_keys=purge_all_keys)
                )
            if has_session or has_keys:
                matched.append(cid)
    finally:
        if conn is not None:
            conn.close()
    return matched


def reconcile_daemon_sessions(
    composer_ids: Iterable[str],
    *,
    daemon_roots: Optional[list[Path]] = None,
    is_cursor_open: Optional[Callable[[], bool]] = None,
    purge_all_keys: bool = False,
) -> DaemonReconcileResult:
    """Evict matching daemon sessions after validating Cursor and daemon PIDs."""
    result = DaemonReconcileResult()
    unique_ids: list[str] = []
    seen: set[str] = set()
    for cid in composer_ids:
        if not cid or cid in seen:
            continue
        seen.add(cid)
        if not paths.is_valid_session_id(cid):
            result.errors.append(f"invalid session id: {cid}")
            if cid not in result.failed_cids:
                result.failed_cids.append(cid)
            continue
        unique_ids.append(cid)
    roots = daemon_roots if daemon_roots is not None else paths.find_active_agent_daemon_roots()
    if not unique_ids or not roots:
        return result

    matches_by_root: dict[Path, list[str]] = {}
    all_matched: list[str] = []
    for root in roots:
        matched = _matching_cids_for_root(Path(root), unique_ids, purge_all_keys)
        if matched:
            matches_by_root[Path(root)] = matched
            for cid in matched:
                if cid not in all_matched:
                    all_matched.append(cid)
    if not all_matched:
        return result

    cursor_check = is_cursor_open
    if cursor_check is None:
        from .importer import is_cursor_running

        cursor_check = is_cursor_running
    if cursor_check():
        print(
            "WARNING: Cursor is running. Close Cursor before reconciling daemon sessions.",
            file=sys.stderr,
        )
        result.failed_cids = list(all_matched)
        result.skipped_cursor_running = True
        return result

    for root, matched in matches_by_root.items():
        if not stop_agent_daemon(root):
            print(
                f"WARNING: agent-host-daemon at {root} did not exit; skipping session eviction.",
                file=sys.stderr,
            )
            result.skipped_daemon_alive = True
            for cid in matched:
                if cid not in result.failed_cids:
                    result.failed_cids.append(cid)
            continue

        data_db = paths.get_daemon_data_db_path(root)
        keys_to_delete: list[tuple[str, str]] = []
        conn_ro = _connect_ro(data_db)
        if conn_ro is not None:
            try:
                for cid in matched:
                    keys_to_delete.extend(
                        _data_db_keys_for_cid(conn_ro, cid, purge_all_keys)
                    )
            finally:
                conn_ro.close()

        if keys_to_delete and data_db.exists():
            db.backup_db(data_db)
            result.data_db_backed_up = True
            try:
                write_conn = sqlite3.connect(str(data_db), isolation_level=None)
                try:
                    for table, key in keys_to_delete:
                        write_conn.execute(
                            f"DELETE FROM {table} WHERE key = ?", (key,)
                        )
                finally:
                    write_conn.close()
            except sqlite3.Error as exc:
                result.errors.append(str(exc))
                for cid in matched:
                    if cid not in result.failed_cids:
                        result.failed_cids.append(cid)
                continue

        for cid in matched:
            sessions_root = root / "sessions"
            candidate = sessions_root / cid
            if candidate.exists() or candidate.is_symlink():
                safe_dir = paths.resolve_safe_daemon_session_dir(root, cid)
                if (
                    safe_dir is None
                    or safe_dir.is_symlink()
                    or safe_dir.resolve().parent != sessions_root.resolve()
                ):
                    result.errors.append(f"unsafe session path: {cid}")
                    if cid not in result.failed_cids:
                        result.failed_cids.append(cid)
                    continue
                try:
                    shutil.rmtree(safe_dir)
                except OSError as exc:
                    result.errors.append(f"{cid}: {exc}")
                    if cid not in result.failed_cids:
                        result.failed_cids.append(cid)
                    continue
            if cid not in result.evicted and cid not in result.failed_cids:
                result.evicted.append(cid)
    return result
