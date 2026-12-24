"""Safe SQLite reader/writer for Cursor's state.vscdb databases."""

import atexit
import json
import os
import shutil
import signal
import sqlite3
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Callable, Optional


_active_tmp_dirs: set[Path] = set()
_active_tmp_dirs_lock = threading.Lock()
_cleanup_install_lock = threading.Lock()
_cleanup_handlers_installed: bool = False
_prev_sig_handlers: dict[int, Any] = {}


def _cleanup_active_tmp_dirs() -> None:
    """Remove every tracked cursaves temp directory."""
    acquired = _active_tmp_dirs_lock.acquire(blocking=False)
    try:
        dirs = list(_active_tmp_dirs)
        if acquired:
            _active_tmp_dirs.clear()
    finally:
        if acquired:
            _active_tmp_dirs_lock.release()
    for d in dirs:
        shutil.rmtree(d, ignore_errors=True)


def _register_tmp_dir(tmp_dir: Path) -> None:
    """Track a temp directory and install cleanup handlers once."""
    _install_cleanup_handlers()
    with _active_tmp_dirs_lock:
        _active_tmp_dirs.add(Path(tmp_dir))


def _unregister_tmp_dir(tmp_dir: Path) -> None:
    """Stop tracking a temp directory."""
    with _active_tmp_dirs_lock:
        _active_tmp_dirs.discard(Path(tmp_dir))


def _handle_termination_signal(signum, frame) -> None:
    """Clean temp dirs, then chain to the previous signal handler."""
    _cleanup_active_tmp_dirs()
    prev = _prev_sig_handlers.get(signum)
    if callable(prev):
        prev(signum, frame)
    elif prev == signal.SIG_DFL:
        signal.signal(signum, signal.SIG_DFL)
        os.kill(os.getpid(), signum)


def _install_cleanup_handlers() -> None:
    """Register atexit cleanup and chain SIGTERM/SIGINT on the main thread."""
    global _cleanup_handlers_installed
    if _cleanup_handlers_installed:
        return
    with _cleanup_install_lock:
        if _cleanup_handlers_installed:
            return
        atexit.register(_cleanup_active_tmp_dirs)
        if threading.current_thread() is threading.main_thread():
            for signum in (signal.SIGTERM, signal.SIGINT):
                try:
                    current = signal.getsignal(signum)
                except (ValueError, OSError, AttributeError):
                    continue
                if current == signal.SIG_IGN or current is _handle_termination_signal:
                    continue
                _prev_sig_handlers[signum] = current
                try:
                    signal.signal(signum, _handle_termination_signal)
                except (ValueError, OSError):
                    _prev_sig_handlers.pop(signum, None)
        _cleanup_handlers_installed = True


def _decode_sqlite_text(val: Any) -> Optional[str]:
    """Decode a SQLite TEXT/BLOB value to str, or None if it cannot be decoded."""
    if val is None:
        return None
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    if isinstance(val, str):
        return val
    return str(val)


def _prefix_range_bounds(prefix: str) -> tuple[str, Optional[str]]:
    """Return BINARY range bounds for keys that start with ``prefix``.

    ``upper`` is None when every character in ``prefix`` is U+10FFFF; callers
    then use ``key < X''`` as the exclusive upper bound so all matching TEXT
    keys are included and BLOB keys are excluded.
    """
    if prefix == "":
        raise ValueError("prefix must be non-empty")
    i = len(prefix) - 1
    while i >= 0 and prefix[i] == "\U0010ffff":
        i -= 1
    if i < 0:
        return (prefix, None)
    next_cp = ord(prefix[i]) + 1
    if 0xD800 <= next_cp <= 0xDFFF:
        next_cp = 0xE000
    return (prefix, prefix[:i] + chr(next_cp))


def _prefix_range_clause(prefix: str) -> tuple[str, tuple[str, ...]]:
    """Return a SQL WHERE clause and bound parameters for a prefix match."""
    lower, upper = _prefix_range_bounds(prefix)
    if upper is not None:
        return ("key >= ? AND key < ?", (lower, upper))
    return ("key >= ? AND key < X''", (lower,))


def is_subagent_composer(composer_id: str, composer_data: Optional[dict] = None) -> bool:
    """Return True when a composer should be classified as a subagent.

    Matches Cursor 3.32+/3.35+ composerHeaders.isSubagent:
    0 if isBestOfNSubcomposer is truthy; else 1 if composerId starts with
    "task-" or subagentInfo.parentComposerId is truthy; else 0.
    """
    data = composer_data if isinstance(composer_data, dict) else {}
    if data.get("isBestOfNSubcomposer"):
        return False
    if composer_id.startswith("task-"):
        return True
    parent_id = (data.get("subagentInfo") or {}).get("parentComposerId")
    return bool(parent_id)


def extract_conversation_headers(
    composer_data: Optional[dict],
    conv_headers: Optional[dict[str, Any]] = None,
) -> list[dict]:
    """Combine fullConversationHeadersOnly and sharded composerConvHeaders.

    Keeps only dict items. When both sources are non-empty, deduplicates by
    bubbleId while preserving first-seen order and keeping dicts without
    bubbleId.
    """
    full: list[dict] = []
    if isinstance(composer_data, dict):
        raw_full = composer_data.get("fullConversationHeadersOnly") or []
        if isinstance(raw_full, list):
            full = [h for h in raw_full if isinstance(h, dict)]

    sharded: list[dict] = []
    if isinstance(conv_headers, dict):
        for suffix in sorted(conv_headers.keys()):
            chunk = conv_headers[suffix]
            if isinstance(chunk, list):
                sharded.extend(h for h in chunk if isinstance(h, dict))

    if full and sharded:
        seen: set[str] = set()
        combined: list[dict] = []
        for header in full + sharded:
            bubble_id = header.get("bubbleId")
            if bubble_id:
                if bubble_id in seen:
                    continue
                seen.add(bubble_id)
            combined.append(header)
        return combined
    if full:
        return full
    return sharded


def get_conversation_message_count(
    composer_data: Optional[dict],
    conv_headers: Optional[dict[str, Any]] = None,
) -> int:
    """Return the unified conversation header count."""
    return len(extract_conversation_headers(composer_data, conv_headers))


def get_conversation_header_bubble_ids(
    composer_data: Optional[dict],
    conv_headers: Optional[dict[str, Any]] = None,
) -> set[str]:
    """Return bubble IDs present in the unified conversation headers."""
    return {
        h["bubbleId"]
        for h in extract_conversation_headers(composer_data, conv_headers)
        if h.get("bubbleId")
    }


def _composer_header_row_values(header_entry: dict) -> Optional[tuple]:
    """Map a header dict to the 10 composerHeaders column values."""
    composer_id = header_entry.get("composerId")
    if not composer_id:
        return None

    workspace_id = (header_entry.get("workspaceIdentifier") or {}).get("id")
    created_at = header_entry.get("createdAt")
    last_updated_at = header_entry.get("lastUpdatedAt")
    is_archived = 1 if header_entry.get("isArchived") else 0
    is_subagent = 0 if header_entry.get("isBestOfNSubcomposer") else (
        1 if is_subagent_composer(composer_id, header_entry) else 0
    )
    base = last_updated_at if last_updated_at is not None else (
        created_at if created_at is not None else 0
    )
    if is_archived == 1:
        recency = max(base, header_entry.get("archivedAt") or 0)
    else:
        recency = base
    checkpoint_at = header_entry.get("conversationCheckpointLastUpdatedAt")
    subagent_type_name = (header_entry.get("subagentInfo") or {}).get("subagentTypeName") or ""
    value = json.dumps(header_entry, separators=(",", ":"))
    return (
        composer_id,
        workspace_id,
        created_at,
        last_updated_at,
        is_archived,
        is_subagent,
        recency,
        checkpoint_at,
        subagent_type_name,
        value,
    )


class CursorDB:
    """Safe interface to a Cursor state.vscdb database.

    All reads are performed on a temporary copy of the database to avoid
    locking conflicts with a running Cursor instance. Writes operate on
    the original file and require Cursor to be closed.

    When ``direct_read_only`` is True, reads first try a live SQLite
    ``mode=ro`` connection and fall back to a temp copy on lock errors.
    """

    def __init__(self, db_path: Path, direct_read_only: bool = False):
        self.db_path = db_path
        self.direct_read_only = direct_read_only
        self._using_direct_read = False
        self._tmp_path: Optional[Path] = None
        self._conn: Optional[sqlite3.Connection] = None
        self._write_conn: Optional[sqlite3.Connection] = None

    @property
    def is_direct_read(self) -> bool:
        return self._using_direct_read

    def release_read_conn(self) -> None:
        """Close the read connection and remove any temp copy."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None
        self._using_direct_read = False
        if self._tmp_path is not None:
            tmp_dir = self._tmp_path.parent
            shutil.rmtree(tmp_dir, ignore_errors=True)
            _unregister_tmp_dir(tmp_dir)
            self._tmp_path = None

    def _open_direct_read_conn(self) -> sqlite3.Connection:
        """Open a live read-only SQLite connection to the original DB."""
        uri = Path(self.db_path).resolve().as_uri() + "?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=5.0)
        try:
            conn.execute("PRAGMA query_only = ON")
            conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        except Exception:
            conn.close()
            raise
        return conn

    def _open_temp_read_copy(self) -> sqlite3.Connection:
        """Copy the database to a temp file and open a read connection."""
        tmp_dir = tempfile.mkdtemp(prefix="cursaves-")
        tmp_path = Path(tmp_dir)
        _register_tmp_dir(tmp_path)
        try:
            tmp_db = tmp_path / "state.vscdb"
            shutil.copy2(self.db_path, tmp_db)

            # Also copy WAL and SHM if they exist (needed for recent writes)
            for suffix in ("-wal", "-shm"):
                wal_file = self.db_path.parent / (self.db_path.name + suffix)
                if wal_file.exists():
                    shutil.copy2(wal_file, tmp_path / (tmp_db.name + suffix))

            self._tmp_path = tmp_db
            self._conn = sqlite3.connect(str(tmp_db))
            # Checkpoint WAL into main db for consistent reads
            try:
                self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.OperationalError:
                pass  # Not in WAL mode, that's fine
            return self._conn
        except Exception:
            if self._tmp_path is None:
                shutil.rmtree(tmp_path, ignore_errors=True)
                _unregister_tmp_dir(tmp_path)
            raise

    def _ensure_read_copy(self) -> sqlite3.Connection:
        """Return a read connection, preferring direct RO when enabled."""
        if self._conn is not None:
            return self._conn

        if not self.db_path.exists():
            raise FileNotFoundError(f"Database not found: {self.db_path}")

        if self.direct_read_only:
            conn: Optional[sqlite3.Connection] = None
            try:
                conn = self._open_direct_read_conn()
                self._conn = conn
                self._using_direct_read = True
                return conn
            except sqlite3.OperationalError:
                if conn is not None:
                    try:
                        conn.close()
                    except sqlite3.Error:
                        pass
                self._using_direct_read = False
                self.direct_read_only = False

        return self._open_temp_read_copy()

    def _run_read(self, fn: Callable[[sqlite3.Connection], Any]) -> Any:
        """Run a read against the current connection, with one lock fallback."""
        try:
            return fn(self._ensure_read_copy())
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            if (
                self._using_direct_read
                and "no such table" not in msg
                and "no such column" not in msg
            ):
                if self._conn is not None:
                    self._conn.close()
                    self._conn = None
                self._using_direct_read = False
                self.direct_read_only = False
                return fn(self._ensure_read_copy())
            raise

    def close(self):
        """Close connections and clean up temp files."""
        self.release_read_conn()
        if self._write_conn:
            self._write_conn.close()
            self._write_conn = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    # ── Read operations (on temp copy) ──────────────────────────────

    def get_item(self, key: str, table: str = "ItemTable") -> Optional[str]:
        """Get a value from the key-value store."""
        def _read(conn: sqlite3.Connection) -> Optional[str]:
            row = conn.execute(
                f"SELECT value FROM {table} WHERE key = ?", (key,)
            ).fetchone()
            if row is None:
                return None
            val = row[0]
            if isinstance(val, bytes):
                return val.decode("utf-8", errors="replace")
            return val

        try:
            return self._run_read(_read)
        except sqlite3.OperationalError:
            return None

    def get_item_binary(self, key: str, table: str = "ItemTable") -> Optional[bytes]:
        """Get a raw binary value from the key-value store."""
        def _read(conn: sqlite3.Connection) -> Optional[bytes]:
            row = conn.execute(
                f"SELECT value FROM {table} WHERE key = ?", (key,)
            ).fetchone()
            if row is None:
                return None
            val = row[0]
            if isinstance(val, str):
                return val.encode("utf-8")
            return val

        try:
            return self._run_read(_read)
        except sqlite3.OperationalError:
            return None

    def get_disk_kv(self, key: str) -> Optional[str]:
        """Get a value from the cursorDiskKV table."""
        return self.get_item(key, table="cursorDiskKV")

    def list_keys(self, prefix: str = "", table: str = "cursorDiskKV") -> list[str]:
        """List all keys in a table, optionally filtered by prefix."""
        def _read(conn: sqlite3.Connection) -> list[str]:
            if prefix:
                where_clause, params = _prefix_range_clause(prefix)
                rows = conn.execute(
                    f"SELECT key FROM {table} WHERE {where_clause} ORDER BY key ASC",
                    params,
                ).fetchall()
            else:
                rows = conn.execute(
                    f"SELECT key FROM {table} ORDER BY key ASC"
                ).fetchall()
            return [r[0] for r in rows]

        try:
            return self._run_read(_read)
        except sqlite3.OperationalError:
            return []

    def has_key_prefix(self, prefix: str, table: str = "cursorDiskKV") -> bool:
        """Return True if any key in ``table`` starts with ``prefix``."""
        def _read(conn: sqlite3.Connection) -> bool:
            if prefix:
                where_clause, params = _prefix_range_clause(prefix)
                row = conn.execute(
                    f"SELECT 1 FROM {table} WHERE {where_clause} LIMIT 1",
                    params,
                ).fetchone()
            else:
                row = conn.execute(
                    f"SELECT 1 FROM {table} LIMIT 1"
                ).fetchone()
            return row is not None

        try:
            return self._run_read(_read)
        except sqlite3.OperationalError:
            return False

    def count_keys_by_chat_prefix(
        self, key_type: str, table: str = "cursorDiskKV"
    ) -> dict[str, int]:
        """Count keys grouped by chat ID for a given key type prefix.

        For example, key_type="bubbleId" counts all keys like
        "bubbleId:<uuid>:..." and returns {<uuid>: count, ...}.

        Uses a single SQL query — efficient even on large databases.
        """
        def _read(conn: sqlite3.Connection) -> dict[str, int]:
            result: dict[str, int] = {}
            prefix = key_type + ":"
            where_clause, params = _prefix_range_clause(prefix)
            rows = conn.execute(
                f"""SELECT SUBSTR(key, {len(prefix) + 1}, 36) AS cid, COUNT(*)
                    FROM {table}
                    WHERE {where_clause}
                    GROUP BY cid""",
                params,
            ).fetchall()
            for cid, count in rows:
                if cid and len(cid) == 36:
                    result[cid] = count
            return result

        try:
            return self._run_read(_read)
        except sqlite3.OperationalError:
            return {}

    def get_json(self, key: str, table: str = "cursorDiskKV") -> Optional[Any]:
        """Get and parse a JSON value."""
        raw = self.get_item(key, table=table)
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return None

    def has_table(self, table_name: str) -> bool:
        """Return True if the named table exists in the database."""
        def _read(conn: sqlite3.Connection) -> bool:
            row = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
                (table_name,),
            ).fetchone()
            return row is not None

        try:
            return self._run_read(_read)
        except sqlite3.OperationalError:
            return False

    def get_composer_headers(self, include_subagents: bool = False) -> list[dict]:
        """Read composer header entries from the composerHeaders table.

        When include_subagents is False, rows with COALESCE(isSubagent, 0) = 0
        are returned. Results are ordered by recency DESC, composerId ASC.
        Malformed or non-dict JSON values are skipped.
        """
        def _read(conn: sqlite3.Connection) -> list:
            if include_subagents:
                return conn.execute(
                    "SELECT composerId, workspaceId, value FROM composerHeaders "
                    "ORDER BY recency DESC, composerId ASC"
                ).fetchall()
            return conn.execute(
                "SELECT composerId, workspaceId, value FROM composerHeaders "
                "WHERE COALESCE(isSubagent, 0) = 0 "
                "ORDER BY recency DESC, composerId ASC"
            ).fetchall()

        try:
            rows = self._run_read(_read)
        except sqlite3.OperationalError:
            return []

        headers: list[dict] = []
        for composer_id, workspace_id, value in rows:
            raw = _decode_sqlite_text(value)
            if raw is None:
                continue
            try:
                entry = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(entry, dict):
                continue
            entry.setdefault("composerId", composer_id)
            if workspace_id:
                wi = entry.get("workspaceIdentifier")
                if not isinstance(wi, dict):
                    entry["workspaceIdentifier"] = {"id": workspace_id}
                elif not wi.get("id"):
                    wi["id"] = workspace_id
            headers.append(entry)
        return headers

    def get_subagent_composer_ids(self) -> set[str]:
        """Return composer IDs marked isSubagent=1 in composerHeaders."""
        if not self.has_table("composerHeaders"):
            return set()

        def _read(conn: sqlite3.Connection) -> set[str]:
            rows = conn.execute(
                "SELECT composerId FROM composerHeaders "
                "WHERE COALESCE(isSubagent, 0) = 1"
            ).fetchall()
            return {row[0] for row in rows if row[0]}

        try:
            return self._run_read(_read)
        except sqlite3.OperationalError:
            return set()

    def get_conv_header_chunks(self, composer_id: str) -> dict[str, list[dict]]:
        """Read sharded composerConvHeaders chunks for one composer.

        Returns {chunk_suffix: parsed_list} for each valid JSON list value.
        """
        prefix = f"composerConvHeaders:{composer_id}:"
        result: dict[str, list[dict]] = {}

        def _read(conn: sqlite3.Connection) -> list:
            where_clause, params = _prefix_range_clause(prefix)
            return conn.execute(
                f"SELECT key, value FROM cursorDiskKV WHERE {where_clause} ORDER BY key ASC",
                params,
            ).fetchall()

        try:
            rows = self._run_read(_read)
        except sqlite3.OperationalError:
            return {}

        for key, value in rows:
            raw = _decode_sqlite_text(value)
            if raw is None:
                continue
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(parsed, list):
                continue
            suffix = key[len(prefix):] if isinstance(key, str) and key.startswith(prefix) else None
            if suffix is None:
                decoded_key = _decode_sqlite_text(key)
                if not decoded_key or not decoded_key.startswith(prefix):
                    continue
                suffix = decoded_key[len(prefix):]
            result[suffix] = parsed
        return result

    def get_all_conv_header_counts(self) -> dict[str, int]:
        """Sum composerConvHeaders list lengths grouped by composer ID."""
        counts: dict[str, int] = {}

        def _read(conn: sqlite3.Connection) -> list:
            where_clause, params = _prefix_range_clause("composerConvHeaders:")
            return conn.execute(
                f"SELECT key, value FROM cursorDiskKV WHERE {where_clause}",
                params,
            ).fetchall()

        try:
            rows = self._run_read(_read)
        except sqlite3.OperationalError:
            return {}

        for key, value in rows:
            decoded_key = _decode_sqlite_text(key)
            if not decoded_key or decoded_key.count(":") < 2:
                continue
            composer_id = decoded_key.split(":", 1)[1].rsplit(":", 1)[0]
            if not composer_id:
                continue
            raw = _decode_sqlite_text(value)
            if raw is None:
                continue
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(parsed, list):
                continue
            counts[composer_id] = counts.get(composer_id, 0) + len(parsed)
        return counts

    # ── Write operations (on original file) ─────────────────────────

    def _get_write_conn(self) -> sqlite3.Connection:
        """Get or create a connection for write operations on the ORIGINAL database."""
        if self._write_conn is None:
            self._write_conn = sqlite3.connect(str(self.db_path), isolation_level=None)
        return self._write_conn

    def write_item(self, key: str, value: str, table: str = "ItemTable"):
        """Write a value to the key-value store on the ORIGINAL database.

        This operates directly on the original file, not the temp copy.
        Caller must ensure Cursor is not running.
        """
        conn = self._get_write_conn()
        conn.execute(
            f"INSERT OR REPLACE INTO {table} (key, value) VALUES (?, ?)",
            (key, value),
        )
        conn.commit()

    def write_disk_kv(self, key: str, value: str):
        """Write a value to cursorDiskKV on the ORIGINAL database."""
        self.write_item(key, value, table="cursorDiskKV")

    def write_json(self, key: str, data: Any, table: str = "cursorDiskKV"):
        """Write a JSON value to the ORIGINAL database."""
        self.write_item(key, json.dumps(data, separators=(",", ":")), table=table)

    def write_batch(self, items: list[tuple[str, str]], table: str = "cursorDiskKV"):
        """Write multiple key-value pairs in a single transaction.

        Much faster than calling write_item() in a loop -- uses one
        connection and one transaction for all items.
        """
        conn = self._get_write_conn()
        conn.execute("BEGIN")
        try:
            conn.executemany(
                f"INSERT OR REPLACE INTO {table} (key, value) VALUES (?, ?)",
                items,
            )
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def write_json_batch(self, items: list[tuple[str, Any]], table: str = "cursorDiskKV"):
        """Write multiple JSON key-value pairs in a single transaction."""
        serialized = [
            (key, json.dumps(data, separators=(",", ":")))
            for key, data in items
        ]
        self.write_batch(serialized, table=table)

    def delete_keys(self, keys: list[str], table: str = "cursorDiskKV") -> int:
        """Delete multiple keys in a single transaction on the ORIGINAL database.

        Returns the number of rows deleted.
        """
        if not keys:
            return 0
        conn = self._get_write_conn()
        conn.execute("BEGIN")
        try:
            total = 0
            for batch_start in range(0, len(keys), 500):
                batch = keys[batch_start:batch_start + 500]
                placeholders = ",".join("?" for _ in batch)
                cur = conn.execute(
                    f"DELETE FROM {table} WHERE key IN ({placeholders})", batch
                )
                total += cur.rowcount
            conn.execute("COMMIT")
            return total
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def delete_keys_by_prefix(self, prefix: str, table: str = "cursorDiskKV") -> int:
        """Delete all keys matching a prefix on the ORIGINAL database.

        Returns the number of rows deleted.
        """
        conn = self._get_write_conn()
        if prefix:
            where_clause, params = _prefix_range_clause(prefix)
            cur = conn.execute(
                f"DELETE FROM {table} WHERE {where_clause}",
                params,
            )
        else:
            cur = conn.execute(f"DELETE FROM {table}")
        conn.commit()
        return cur.rowcount

    def _bump_composer_headers_version(self, conn: sqlite3.Connection) -> None:
        """Bump ItemTable composer.composerHeaders.version as a change signal."""
        try:
            conn.execute(
                "INSERT OR REPLACE INTO ItemTable (key, value) VALUES (?, ?)",
                (
                    "composer.composerHeaders.version",
                    f"{int(time.time() * 1000)}-1",
                ),
            )
        except sqlite3.OperationalError:
            pass

    def upsert_composer_header(self, header_entry: dict, *, bump_version: bool = True) -> None:
        """Insert or update a single composerHeaders row."""
        self.upsert_composer_headers_batch([header_entry], bump_version=bump_version)

    def upsert_composer_headers_batch(
        self, header_entries: list[dict], *, bump_version: bool = True
    ) -> None:
        """Insert or update composerHeaders rows in one transaction."""
        rows = []
        for entry in header_entries:
            if not isinstance(entry, dict):
                continue
            values = _composer_header_row_values(entry)
            if values is not None:
                rows.append(values)
        if not rows:
            return

        conn = self._get_write_conn()
        conn.execute("BEGIN")
        try:
            conn.executemany(
                """
                INSERT INTO composerHeaders (
                    composerId, workspaceId, createdAt, lastUpdatedAt, isArchived,
                    isSubagent, recency, checkpointAt, subagentTypeName, value
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(composerId) DO UPDATE SET
                    workspaceId = excluded.workspaceId,
                    createdAt = excluded.createdAt,
                    lastUpdatedAt = excluded.lastUpdatedAt,
                    isArchived = excluded.isArchived,
                    isSubagent = excluded.isSubagent,
                    recency = excluded.recency,
                    checkpointAt = excluded.checkpointAt,
                    subagentTypeName = excluded.subagentTypeName,
                    value = excluded.value
                """,
                rows,
            )
            if bump_version:
                self._bump_composer_headers_version(conn)
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def delete_composer_header(self, composer_id: str, *, bump_version: bool = True) -> int:
        """Delete a single composerHeaders row. Returns the number of rows deleted."""
        return self.delete_composer_headers([composer_id], bump_version=bump_version)

    def delete_composer_headers(
        self, composer_ids: list[str], *, bump_version: bool = True
    ) -> int:
        """Delete composerHeaders rows in batches of 500. Returns total deleted."""
        if not composer_ids:
            return 0
        conn = self._get_write_conn()
        conn.execute("BEGIN")
        try:
            total = 0
            for batch_start in range(0, len(composer_ids), 500):
                batch = composer_ids[batch_start:batch_start + 500]
                placeholders = ",".join("?" for _ in batch)
                cur = conn.execute(
                    f"DELETE FROM composerHeaders WHERE composerId IN ({placeholders})",
                    batch,
                )
                total += cur.rowcount
            if total > 0 and bump_version:
                self._bump_composer_headers_version(conn)
            conn.execute("COMMIT")
            return total
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise



def backup_db(db_path: Path, keep: int = 2) -> Path:
    """Create a timestamped backup of a database file.

    Keeps only the most recent `keep` backups (default 2) and deletes
    older ones to prevent unbounded disk usage. The global DB can be
    multi-GB, so even a handful of stale backups can fill a disk.

    Returns the path to the new backup.
    """
    from datetime import datetime

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_path = db_path.parent / f"{db_path.stem}.backup_{timestamp}{db_path.suffix}"
    shutil.copy2(db_path, backup_path)

    for suffix in ("-wal", "-shm"):
        wal = db_path.parent / (db_path.name + suffix)
        if wal.exists():
            shutil.copy2(wal, db_path.parent / (backup_path.name + suffix))

    # Clean up old backups, keeping only the newest `keep`
    pattern = f"{db_path.stem}.backup_*{db_path.suffix}"
    old_backups = sorted(
        db_path.parent.glob(pattern),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    for stale in old_backups[keep:]:
        stale.unlink(missing_ok=True)
        for suffix in ("-wal", "-shm"):
            sidecar = stale.parent / (stale.name + suffix)
            sidecar.unlink(missing_ok=True)

    return backup_path
