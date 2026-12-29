"""Import operations -- writes to Cursor's databases with safety checks."""

import contextlib
import gzip
import hashlib
import json
import os
import platform
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

from . import cas, daemon, db, paths


def _coerce_timestamp_ms(value: Any) -> int:
    """Convert int/float/numeric str timestamps to a non-negative int.

    Returns 0 for None or non-numeric values.
    """
    if value is None or isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return value if value >= 0 else 0
    if isinstance(value, float):
        if value != value:  # NaN
            return 0
        n = int(value)
        return n if n >= 0 else 0
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return 0
        try:
            if any(ch in text for ch in ".eE"):
                n = int(float(text))
            else:
                n = int(text)
        except (TypeError, ValueError, OverflowError):
            return 0
        return n if n >= 0 else 0
    return 0


def _parse_iso_to_epoch_ms(ts_str: Optional[str]) -> int:
    """Parse an ISO-8601 timestamp to epoch milliseconds.

    Trailing ``Z`` and explicit offsets are accepted. Naive timestamps are
    treated as UTC. Returns 0 on empty or malformed input.
    """
    if not ts_str or not isinstance(ts_str, str):
        return 0
    text = ts_str.strip()
    if not text:
        return 0
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except (TypeError, ValueError):
        return 0
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    try:
        return int(dt.timestamp() * 1000)
    except (OSError, OverflowError, ValueError):
        return 0


def _snapshot_archive_exists(project_snap_dir: Path, composer_id: str) -> bool:
    """Return True if a snapshot archive exists for composer_id."""
    return (
        (project_snap_dir / f"{composer_id}.json.gz").exists()
        or (project_snap_dir / f"{composer_id}.json.gz.00").exists()
        or (project_snap_dir / f"{composer_id}.json").exists()
    )


def _get_shard_paths(base_path: Path) -> list[Path]:
    """Return ordered shard paths for a sharded snapshot, or empty list."""
    shards = sorted(base_path.parent.glob(f"{base_path.name}.*"))
    return [s for s in shards if s.suffix.lstrip(".").isdigit()]


def read_snapshot_file(path: Path) -> dict:
    """Read a snapshot file (supports .json, .json.gz, and sharded .json.gz.NN)."""
    if path.suffix == ".gz":
        # Check for shards first
        shards = _get_shard_paths(path)
        if shards and not path.exists():
            compressed = b"".join(s.read_bytes() for s in shards)
            raw = gzip.decompress(compressed)
            return json.loads(raw)
        with gzip.open(path, "rt", encoding="utf-8") as f:
            return json.load(f)
    else:
        return json.loads(path.read_text())


def list_snapshot_files(directory: Path) -> list[Path]:
    """List all logical snapshot files in a directory.

    Returns one Path per snapshot. For sharded snapshots (*.json.gz.00, .01, ...),
    returns the base path (*.json.gz) even though that file doesn't exist on disk.
    Excludes .meta.json sidecar files.
    """
    files = set()
    for f in directory.glob("*.json"):
        if not f.name.endswith(".meta.json"):
            files.add(f)
    files.update(directory.glob("*.json.gz"))

    # Detect sharded snapshots: *.json.gz.00 indicates a sharded set
    for f in directory.glob("*.json.gz.00"):
        base = f.parent / f.name[:-3]  # strip ".00"
        files.add(base)

    # Remove individual shard files from the set (they're represented by the base)
    files = {f for f in files if not (f.suffix.lstrip(".").isdigit() and ".json.gz." in f.name)}

    return sorted(files)


def read_snapshot_meta(snapshot_path: Path) -> dict:
    """Read snapshot metadata from the sidecar .meta.json file.

    Falls back to reading the full snapshot if no sidecar exists.
    Returns a dict with: composerId, name, messageCount, exportedAt,
    sourceMachine, sourceProjectPath, projectIdentifier.
    """
    # Try sidecar first (instant)
    stem = snapshot_path.stem
    if stem.endswith(".json"):
        stem = stem[:-5]
    meta_path = snapshot_path.parent / f"{stem}.meta.json"
    if meta_path.exists():
        try:
            return json.loads(meta_path.read_text())
        except (json.JSONDecodeError, OSError):
            pass

    # Fallback: read full snapshot (slow for large files)
    try:
        data = read_snapshot_file(snapshot_path)
        cd = data.get("composerData", {})
        return {
            "composerId": data.get("composerId"),
            "name": cd.get("name"),
            "messageCount": db.get_conversation_message_count(cd, data.get("convHeaders")),
            "exportedAt": data.get("exportedAt"),
            "sourceMachine": data.get("sourceMachine"),
            "sourceHost": data.get("sourceHost"),
            "sourceProjectPath": data.get("sourceProjectPath"),
            "projectIdentifier": data.get("projectIdentifier"),
            "version": data.get("version"),
        }
    except Exception:
        return {
            "composerId": stem,
            "name": None,
            "messageCount": 0,
            "exportedAt": None,
            "sourceMachine": None,
            "sourceProjectPath": None,
        }


_CURSOR_UI_REJECT_ARGS = frozenset({"--version", "--status", "--help", "-v", "-h"})
_CURSOR_UI_JS_MARKERS = (
    "/resources/app/",
    "extensionHostProcess",
    "bootstrap-fork",
)
_MACOS_CURSOR_EXEC = "Cursor.app/Contents/MacOS/Cursor"


def _split_cursor_cmdline(cmdline: str) -> tuple[str, list[str]]:
    """Split a process command line into argv0 and remaining args."""
    text = (cmdline or "").strip()
    if not text:
        return "", []
    marker_at = text.find(_MACOS_CURSOR_EXEC)
    if marker_at >= 0:
        argv0 = text[: marker_at + len(_MACOS_CURSOR_EXEC)]
        rest = text[marker_at + len(_MACOS_CURSOR_EXEC) :].strip()
        return argv0, rest.split() if rest else []
    if text[0] in {'"', "'"}:
        quote = text[0]
        end = text.find(quote, 1)
        if end > 0:
            argv0 = text[1:end]
            rest = text[end + 1 :].strip()
            return argv0, rest.split() if rest else []
    parts = text.split()
    return parts[0], parts[1:]


def _is_cursor_ui_cmdline(cmdline: str) -> bool:
    """Return True when cmdline is the main Cursor UI process.

    Parses argv0 and args separately so workspace paths such as
    ``.../cursaves`` or names containing ``Helper`` are never treated as
    helper-process markers.
    """
    text = (cmdline or "").strip()
    argv0, args = _split_cursor_cmdline(cmdline)
    if not argv0:
        return False

    helper_at = text.find("Cursor Helper.app")
    ui_at = text.find(_MACOS_CURSOR_EXEC)
    if helper_at >= 0 and (ui_at < 0 or helper_at < ui_at):
        return False
    if "Contents/Frameworks/" in argv0 or "Cursor Helper.app" in argv0:
        return False

    is_ui = False
    if _MACOS_CURSOR_EXEC in argv0:
        if "Contents/Frameworks/" in argv0 or "Cursor Helper.app" in argv0:
            return False
        is_ui = True
    else:
        base = os.path.basename(argv0).lower()
        if base == "cursor" or (base.startswith("cursor") and base.endswith(".appimage")):
            is_ui = True
    if not is_ui:
        return False

    for arg in args:
        if arg.startswith("--type="):
            return False
        if arg in _CURSOR_UI_REJECT_ARGS:
            return False
        if any(marker in arg for marker in _CURSOR_UI_JS_MARKERS):
            return False
    return True


def is_cursor_running() -> bool:
    """Check if the main Cursor UI process is running on macOS or Linux."""
    try:
        result = subprocess.run(
            ["ps", "-axo", "args"],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            return False
        for line in result.stdout.splitlines():
            if _is_cursor_ui_cmdline(line):
                return True
        return False
    except FileNotFoundError:
        return False


_SKIP_REWRITE_KEYS = frozenset({"conversationState"})


def rewrite_paths(data: Any, old_prefix: str, new_prefix: str) -> Any:
    """Recursively rewrite absolute paths in conversation data.

    Replaces old_prefix with new_prefix in all string values that
    look like file paths.  Skips binary/encoded fields like
    ``conversationState`` (base64-encoded protobuf) that should
    never be modified.
    """
    if isinstance(data, str):
        if old_prefix in data:
            return data.replace(old_prefix, new_prefix)
        return data
    elif isinstance(data, dict):
        return {
            k: (v if k in _SKIP_REWRITE_KEYS else rewrite_paths(v, old_prefix, new_prefix))
            for k, v in data.items()
        }
    elif isinstance(data, list):
        return [rewrite_paths(item, old_prefix, new_prefix) for item in data]
    else:
        return data


def find_or_create_workspace(project_path: str, local_only: bool = False) -> Path:
    """Find an existing workspace dir for the project, or create a new one.

    On Linux, prefers the deterministic MD5 workspace id derived from the
    project path and inode when that directory already exists.

    When local_only is True, only file:// workspaces are considered so SSH
    vscode-remote:// workspaces sharing the same path string are ignored.

    Returns the workspace directory path.
    """
    norm_path = os.path.normpath(project_path)
    expected_ws_id = None
    if platform.system() == "Linux":
        try:
            st = os.stat(norm_path)
            expected_ws_id = hashlib.md5(
                (norm_path + str(st.st_ino)).encode("utf-8")
            ).hexdigest()
        except OSError:
            expected_ws_id = None

    existing = paths.find_workspace_dirs_for_project(
        project_path, local_only=local_only
    )
    if existing:
        if expected_ws_id:
            for ws_dir in existing:
                if ws_dir.name == expected_ws_id:
                    return ws_dir
        return existing[0]

    # Create a new workspace directory
    ws_storage = paths.get_workspace_storage_dir()
    ws_id = expected_ws_id or uuid.uuid4().hex
    ws_dir = ws_storage / ws_id
    ws_dir.mkdir(parents=True, exist_ok=True)

    # Create workspace.json
    folder_uri = "file://" + norm_path
    ws_json = ws_dir / "workspace.json"
    ws_json.write_text(json.dumps({"folder": folder_uri}))

    # Create an empty state.vscdb
    _init_workspace_db(ws_dir / "state.vscdb")

    return ws_dir


def _init_workspace_db(db_path: Path):
    """Create a minimal state.vscdb with the required tables."""
    import sqlite3

    conn = sqlite3.connect(str(db_path))
    conn.execute("CREATE TABLE IF NOT EXISTS ItemTable (key TEXT UNIQUE, value BLOB)")
    conn.execute("CREATE TABLE IF NOT EXISTS cursorDiskKV (key TEXT UNIQUE, value BLOB)")
    conn.commit()
    conn.close()


def _load_local_bubble_map(
    composer_id: str,
    local_keys: list[str],
    cdb: db.CursorDB,
) -> dict[str, dict]:
    prefix_len = len(f"bubbleId:{composer_id}:")
    bubbles: dict[str, dict] = {}
    for key in local_keys:
        val = cdb.get_json(key)
        if isinstance(val, dict):
            bubbles[key[prefix_len:]] = val
    return bubbles


def _apply_daemon_conflict_protection(
    composer_id: str,
    result: str,
    local_bubble_map: dict[str, dict],
    incoming_last_updated_at: Optional[int],
) -> str:
    if result not in ("identical", "incoming_newer"):
        return result
    if daemon.is_session_anchors_zero(composer_id):
        return result
    meta = daemon.read_session_meta(composer_id)
    if not meta:
        return result
    if daemon.session_has_local_only_turns(composer_id, local_bubble_map):
        return "local_ahead" if result == "identical" else "diverged"
    if (
        result == "identical"
        and incoming_last_updated_at
        and int(meta.get("updatedAtMs") or 0) > int(incoming_last_updated_at) + 2000
    ):
        return "local_ahead"
    return result


def _check_conflict(
    global_db_path: Path,
    composer_id: str,
    incoming_bubble_ids: set[str],
    incoming_header_ids: Optional[set[str]] = None,
    _cdb: Optional[db.CursorDB] = None,
    direct_read_only: bool = False,
    incoming_last_updated_at: Optional[int] = None,
) -> str:
    """Compare local chat state against incoming snapshot.

    Compares both bubble IDs and conversation header IDs to determine
    the relationship. This is necessary because bubbles can exist locally
    (from a previous import) without being listed in the composerData
    headers, making bubble-only comparison misleading.

    Returns one of:
      "new"            - chat doesn't exist locally
      "identical"      - same messages in both
      "incoming_newer" - incoming has content the local doesn't
      "local_ahead"    - local has all incoming content plus more
      "diverged"       - both have content the other doesn't
    """
    if not global_db_path.exists():
        return "new"

    local_bubble_map: dict[str, dict] = {}
    if _cdb is not None:
        local_keys = _cdb.list_keys(f"bubbleId:{composer_id}:")
        local_data = _cdb.get_json(f"composerData:{composer_id}")
        local_conv_headers = _cdb.get_conv_header_chunks(composer_id)
        local_bubble_map = _load_local_bubble_map(composer_id, local_keys, _cdb)
    else:
        with db.CursorDB(global_db_path, direct_read_only=direct_read_only) as cdb:
            local_keys = cdb.list_keys(f"bubbleId:{composer_id}:")
            local_data = cdb.get_json(f"composerData:{composer_id}")
            local_conv_headers = cdb.get_conv_header_chunks(composer_id)
            local_bubble_map = _load_local_bubble_map(composer_id, local_keys, cdb)

    if not local_keys or not isinstance(local_data, dict):
        return "new"

    if not incoming_bubble_ids:
        return "local_ahead"

    prefix_len = len(f"bubbleId:{composer_id}:")
    local_bubble_ids = {k[prefix_len:] for k in local_keys}

    local_only_bubbles = local_bubble_ids - incoming_bubble_ids
    incoming_only_bubbles = incoming_bubble_ids - local_bubble_ids

    # Also compare headers if provided
    local_header_ids = db.get_conversation_header_bubble_ids(local_data, local_conv_headers)
    incoming_only_headers = set()
    if incoming_header_ids:
        incoming_only_headers = incoming_header_ids - local_header_ids

    has_local_only = bool(local_only_bubbles)
    has_incoming_only = bool(incoming_only_bubbles) or bool(incoming_only_headers)

    if not has_local_only and not has_incoming_only:
        result = "identical"
    elif has_local_only and has_incoming_only:
        result = "diverged"
    elif has_local_only:
        result = "local_ahead"
    else:
        result = "incoming_newer"
    return _apply_daemon_conflict_protection(
        composer_id, result, local_bubble_map, incoming_last_updated_at
    )


def _load_pull_state() -> dict:
    """Load the pull verification ledger, or a fresh empty state."""
    empty = {"version": 1, "verified": {}}
    state_path = paths.get_pull_state_path()
    if not state_path.exists():
        return empty
    try:
        data = json.loads(state_path.read_text())
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return empty
    if not isinstance(data, dict) or not isinstance(data.get("verified"), dict):
        return empty
    return data


def _save_pull_state(state: dict) -> None:
    """Atomically persist the pull verification ledger. Failures are ignored."""
    state_path = paths.get_pull_state_path()
    tmp_path = None
    try:
        state_path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=state_path.parent,
            prefix=".pull_state.",
            suffix=".tmp",
            delete=False,
        ) as f:
            tmp_path = Path(f.name)
            json.dump(state, f, separators=(",", ":"))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, state_path)
    except Exception:
        if tmp_path is not None:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


def _read_sidecar_meta(sf: Path) -> Optional[dict]:
    """Read ``{cid}.meta.json`` without decompressing the snapshot archive."""
    cid = _extract_composer_id_from_snapshot_path(sf)
    meta_path = sf.parent / f"{cid}.meta.json"
    if not meta_path.exists():
        return None
    try:
        meta = json.loads(meta_path.read_text())
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return None
    return meta if isinstance(meta, dict) else None


def _compute_snapshot_fingerprint(sf: Path) -> Optional[dict]:
    """Return a size/mtime/hash fingerprint for a snapshot and its sidecar."""
    cid = _extract_composer_id_from_snapshot_path(sf)
    meta_path = sf.parent / f"{cid}.meta.json"
    try:
        meta_bytes = meta_path.read_bytes()
        meta_stat = meta_path.stat()
    except OSError:
        return None
    if not meta_bytes:
        return None

    if sf.exists():
        archive_paths = [sf]
    else:
        archive_paths = _get_shard_paths(sf)
    if not archive_paths:
        return None

    archives = []
    try:
        for path in archive_paths:
            st = path.stat()
            if st.st_size == 0:
                return None
            archives.append([path.name, st.st_size, st.st_mtime_ns])
    except OSError:
        return None

    return {
        "metaSha256": hashlib.sha256(meta_bytes).hexdigest(),
        "metaSize": meta_stat.st_size,
        "metaMtimeNs": meta_stat.st_mtime_ns,
        "archives": archives,
    }


def _is_snapshot_verified_in_ledger(
    sf: Path, ws_dir: Path, pull_state: Optional[dict]
) -> bool:
    """Return True when the ledger fingerprint matches the current snapshot."""
    if not isinstance(pull_state, dict):
        return False
    verified = pull_state.get("verified")
    if not isinstance(verified, dict):
        return False
    fingerprint = _compute_snapshot_fingerprint(sf)
    if fingerprint is None:
        return False
    cid = _extract_composer_id_from_snapshot_path(sf)
    return verified.get(f"{ws_dir.name}:{cid}") == fingerprint


def _read_workspace_registration_state(
    ws_dir: Path, direct_read_only: bool = False
) -> tuple[Optional[dict], set[str]]:
    """Read workspace ItemTable registration once.

    Returns ``(composer_data_dict_or_None, composer_ids)``.
    """
    ws_db_path = ws_dir / "state.vscdb"
    if not ws_db_path.exists():
        return None, set()

    ids: set[str] = set()
    composer_data: Optional[dict] = None
    try:
        with db.CursorDB(ws_db_path, direct_read_only=direct_read_only) as cdb:
            data = cdb.get_json("composer.composerData", table="ItemTable")
            if isinstance(data, dict):
                composer_data = data
                for c in data.get("allComposers", []) or []:
                    if isinstance(c, dict):
                        cid = c.get("composerId")
                        if cid:
                            ids.add(cid)
                for cid in data.get("selectedComposerIds", []) or []:
                    if cid:
                        ids.add(cid)
                for cid in data.get("lastFocusedComposerIds", []) or []:
                    if cid:
                        ids.add(cid)
            for key in cdb.list_keys(
                "workbench.panel.composerChatViewPane.", table="ItemTable"
            ):
                pane = cdb.get_json(key, table="ItemTable")
                if isinstance(pane, dict):
                    for view_key in pane:
                        if ".view." in view_key:
                            cid = view_key.rsplit(".", 1)[-1]
                            if cid:
                                ids.add(cid)
    except Exception:
        return None, set()
    return composer_data, ids


def _release_direct_read(cdb: Optional[db.CursorDB]) -> None:
    """Release a live read-only handle before backups or writes."""
    if cdb is not None and cdb.is_direct_read:
        cdb.release_read_conn()


def _probe_has_headers_table(
    global_db_path: Path,
    _cdb: Optional[db.CursorDB],
    direct_read_only: bool,
) -> bool:
    """Return whether the global DB has a composerHeaders table."""
    if _cdb is not None:
        return _cdb.has_table("composerHeaders")
    if not global_db_path.exists():
        return False
    with db.CursorDB(global_db_path, direct_read_only=direct_read_only) as cdb:
        return cdb.has_table("composerHeaders")


def _incoming_snapshot_updated_at(composer_data: dict) -> Optional[int]:
    updated = max(
        _coerce_timestamp_ms(composer_data.get("lastUpdatedAt")),
        _coerce_timestamp_ms(composer_data.get("conversationCheckpointLastUpdatedAt")),
    )
    return updated if updated > 0 else None


def _strip_daemon_sync(composer_data: Optional[dict]) -> bool:
    if isinstance(composer_data, dict) and "daemonSync" in composer_data:
        composer_data.pop("daemonSync", None)
        return True
    return False


def _queue_daemon_reconcile(
    composer_id: str,
    _reconcile_cids: Optional[list[str]],
    _reconcile_daemon: bool,
) -> None:
    if _reconcile_cids is not None:
        if composer_id not in _reconcile_cids:
            _reconcile_cids.append(composer_id)
        return
    if _reconcile_daemon:
        daemon.reconcile_daemon_sessions([composer_id])


def _decode_agent_blob_map(agent_blobs: dict) -> dict[str, bytes]:
    import base64

    decoded: dict[str, bytes] = {}
    if not isinstance(agent_blobs, dict):
        return decoded
    for bid, bdata in agent_blobs.items():
        try:
            decoded[bid] = base64.b64decode(bdata)
        except Exception:
            continue
    return decoded


def _vscdb_blob_lookup(cdb: db.CursorDB) -> Callable[[str], Optional[bytes]]:
    def _get_blob(blob_id: str) -> Optional[bytes]:
        return cdb.get_item_binary(f"agentKv:blob:{blob_id}", table="cursorDiskKV")

    return _get_blob


def _vscdb_and_session_blob_lookup(
    cdb: db.CursorDB, composer_id: str
) -> Callable[[str], Optional[bytes]]:
    session_blobs: Optional[dict[str, bytes]] = None

    def _get_blob(blob_id: str) -> Optional[bytes]:
        nonlocal session_blobs
        val = cdb.get_item_binary(f"agentKv:blob:{blob_id}", table="cursorDiskKV")
        if val is not None:
            return val
        if session_blobs is None:
            session_blobs = daemon.read_session_blobs(composer_id)
        return session_blobs.get(blob_id)

    return _get_blob


def import_snapshot(
    snapshot_path: Path,
    target_project_path: str,
    target_workspace_dir: Optional[Path] = None,
    skip_backup: bool = False,
    _on_before_mutate: Optional[Callable[[Path], None]] = None,
    _cdb: Optional[db.CursorDB] = None,
    _direct_read_only: bool = False,
    _reconcile_cids: Optional[list[str]] = None,
    _reconcile_daemon: bool = True,
) -> bool:
    """Import a conversation snapshot into Cursor's databases.

    Args:
        snapshot_path: Path to the .json snapshot file.
        target_project_path: The project path on this machine.
        target_workspace_dir: Optional workspace directory to import into.
            If not provided, uses find_or_create_workspace() to find/create one.
        skip_backup: If True, skip creating DB backups (caller handles it).

    Returns True on success, False on failure.
    """
    # Load snapshot
    try:
        snapshot = read_snapshot_file(snapshot_path)
    except (json.JSONDecodeError, OSError, gzip.BadGzipFile) as e:
        print(f"Error reading snapshot: {e}", file=sys.stderr)
        return False

    if snapshot.get("version") not in (1, 2, 3):
        print(f"Error: Unsupported snapshot version: {snapshot.get('version')}", file=sys.stderr)
        return False

    composer_id = snapshot["composerId"]
    source_path = snapshot.get("sourceProjectPath", "")
    target_path = os.path.normpath(target_project_path)

    composer_data = snapshot["composerData"]
    raw_conv_headers = snapshot.get("convHeaders")
    conv_headers = raw_conv_headers if isinstance(raw_conv_headers, dict) else {}
    headers = db.extract_conversation_headers(composer_data, conv_headers)

    # Skip empty conversations (new-but-never-used chats)
    if not headers and not composer_data.get("name"):
        print(f"  Skipping empty conversation {composer_id[:12]}...")
        return True  # Not an error, just nothing to import

    # Rewrite paths if the project is at a different location
    if source_path and source_path != target_path:
        print(f"  Rewriting paths: {source_path} -> {target_path}")
        composer_data = rewrite_paths(composer_data, source_path, target_path)
        if conv_headers:
            conv_headers = rewrite_paths(conv_headers, source_path, target_path)

    content_blobs = snapshot.get("contentBlobs", {})
    message_contexts = snapshot.get("messageContexts", {})
    bubble_entries = snapshot.get("bubbleEntries", {})
    checkpoints = snapshot.get("checkpoints", {})
    agent_blobs = snapshot.get("agentBlobs", {})

    # ── Conflict check ──────────────────────────────────────────────
    global_db_path = paths.get_global_db_path()
    incoming_bubble_ids = set(bubble_entries.keys())
    incoming_header_ids = db.get_conversation_header_bubble_ids(composer_data, conv_headers)
    conflict = _check_conflict(
        global_db_path, composer_id, incoming_bubble_ids, incoming_header_ids,
        _cdb=_cdb,
        direct_read_only=_direct_read_only,
        incoming_last_updated_at=_incoming_snapshot_updated_at(composer_data),
    )
    chat_name = composer_data.get("name", "Untitled")
    source_label = snapshot.get("sourceHost") or snapshot.get("sourceMachine") or "remote"
    snap_count = db.get_conversation_message_count(composer_data, conv_headers)
    sidecar_meta = _read_sidecar_meta(snapshot_path)
    meta_last_updated_at = (
        sidecar_meta.get("lastUpdatedAt") if isinstance(sidecar_meta, dict) else None
    )

    if conflict == "local_ahead":
        if _cdb is not None:
            ld = _cdb.get_json(f"composerData:{composer_id}")
            local_count = db.get_conversation_message_count(
                ld, _cdb.get_conv_header_chunks(composer_id)
            )
        else:
            with db.CursorDB(global_db_path, direct_read_only=_direct_read_only) as cdb:
                ld = cdb.get_json(f"composerData:{composer_id}")
                local_count = db.get_conversation_message_count(
                    ld, cdb.get_conv_header_chunks(composer_id)
                )
        print(
            f"  Skipped: \"{chat_name}\" — local has {local_count} msgs, "
            f"snapshot has {snap_count} (local is newer, nothing to import)"
        )
        return True

    if conflict == "identical":
        ws_dir = (
            target_workspace_dir
            if target_workspace_dir is not None
            else find_or_create_workspace(target_path)
        )
        has_headers_table = _probe_has_headers_table(
            global_db_path, _cdb, _direct_read_only
        )
        ws_composer_data, ws_itemtable_ids = _read_workspace_registration_state(
            ws_dir, direct_read_only=_direct_read_only
        )
        if has_headers_table:
            in_global = any(
                h.get("composerId") == composer_id
                for h in paths._build_global_headers_map(_cdb=_cdb).get(ws_dir.name, [])
            )
            ws_ok = isinstance(ws_composer_data, dict) and (
                "allComposers" not in ws_composer_data or composer_id in ws_itemtable_ids
            )
            is_registered = in_global and ws_ok
        else:
            is_registered = isinstance(ws_composer_data, dict) and (
                composer_id in paths.get_workspace_composer_ids(
                    ws_dir / "state.vscdb",
                    _cdb=_cdb,
                    direct_read_only=_direct_read_only,
                )
            )

        local_composer = None
        local_bubble_map: dict[str, dict] = {}
        missing_blobs: dict[str, str] = {}
        read_handle = _cdb
        owned_read = False
        if read_handle is None and global_db_path.exists():
            read_handle = db.CursorDB(
                global_db_path, direct_read_only=_direct_read_only
            )
            owned_read = True
        try:
            if read_handle is not None:
                local_composer = read_handle.get_json(f"composerData:{composer_id}")
                local_keys = read_handle.list_keys(f"bubbleId:{composer_id}:")
                local_bubble_map = _load_local_bubble_map(
                    composer_id, local_keys, read_handle
                )
                for bid, bdata in (agent_blobs or {}).items():
                    if (
                        read_handle.get_item_binary(
                            f"agentKv:blob:{bid}", table="cursorDiskKV"
                        )
                        is None
                    ):
                        missing_blobs[bid] = bdata
            if not isinstance(local_composer, dict):
                local_composer = composer_data if isinstance(composer_data, dict) else {}

            anchors_zero = daemon.is_session_anchors_zero(composer_id)
            can_heal_daemon = False
            if anchors_zero and read_handle is not None:
                decoded_missing = _decode_agent_blob_map(missing_blobs)

                def _lookup_with_missing(blob_id: str) -> Optional[bytes]:
                    if blob_id in decoded_missing:
                        return decoded_missing[blob_id]
                    return read_handle.get_item_binary(
                        f"agentKv:blob:{blob_id}", table="cursorDiskKV"
                    )

                status = cas.check_blob_closure_complete(
                    local_composer, _lookup_with_missing
                )
                can_heal_daemon = status.is_complete and not daemon.session_has_local_only_turns(
                    composer_id, local_bubble_map
                )
        finally:
            if owned_read and read_handle is not None:
                read_handle.close()

        already_registered = is_registered
        has_daemon_sync = isinstance(local_composer, dict) and "daemonSync" in local_composer
        needs_vscdb_write = (
            bool(missing_blobs)
            or not already_registered
            or (can_heal_daemon and has_daemon_sync)
        )
        if already_registered and not missing_blobs and not can_heal_daemon:
            print(f"  Skipped: \"{chat_name}\" — already up to date ({snap_count} msgs)")
            return True

        if needs_vscdb_write:
            local_data = local_composer if isinstance(local_composer, dict) else composer_data
            _release_direct_read(_cdb)

            if not skip_backup:
                if global_db_path.exists():
                    backup_path = db.backup_db(global_db_path)
                    print(f"  Backed up global DB to {backup_path.name}")
                ws_db_path = ws_dir / "state.vscdb"
                if ws_db_path.exists():
                    backup_path = db.backup_db(ws_db_path)
                    print(f"  Backed up workspace DB to {backup_path.name}")

            if _on_before_mutate is not None:
                _on_before_mutate(ws_dir)

            write_cdb = db.CursorDB(global_db_path)
            try:
                if missing_blobs:
                    import base64

                    write_cdb.write_batch(
                        [
                            (f"agentKv:blob:{bid}", base64.b64decode(bdata))
                            for bid, bdata in missing_blobs.items()
                        ]
                    )
                composer_changed = False
                if can_heal_daemon and _strip_daemon_sync(local_data):
                    composer_changed = True
                if not already_registered and isinstance(local_data, dict):
                    local_data["workspaceIdentifier"] = _build_workspace_identifier(ws_dir)
                    composer_changed = True
                if composer_changed and isinstance(local_data, dict):
                    write_cdb.write_json(f"composerData:{composer_id}", local_data)
            finally:
                write_cdb.close()

            if not already_registered:
                _register_in_workspace(
                    composer_id,
                    local_data or composer_data,
                    ws_dir,
                    global_has_headers_table=has_headers_table,
                    direct_read_only=True,
                    meta_last_updated_at=meta_last_updated_at,
                )
                print(
                    f"  Re-registered: \"{chat_name}\" in workspace {ws_dir.name} "
                    f"({snap_count} msgs)"
                )
            elif missing_blobs:
                print(
                    f"  Backfilled {len(missing_blobs)} blob(s) for \"{chat_name}\""
                )
            else:
                print(f"  Skipped: \"{chat_name}\" — already up to date ({snap_count} msgs)")
        elif can_heal_daemon:
            print(f"  Skipped: \"{chat_name}\" — already up to date ({snap_count} msgs)")

        if can_heal_daemon:
            _queue_daemon_reconcile(composer_id, _reconcile_cids, _reconcile_daemon)
        return True

    if conflict == "new":
        print(f"  New chat: \"{chat_name}\" ({snap_count} msgs from {source_label})")

    if conflict == "incoming_newer":
        if _cdb is not None:
            ld = _cdb.get_json(f"composerData:{composer_id}")
            local_count = db.get_conversation_message_count(
                ld, _cdb.get_conv_header_chunks(composer_id)
            )
        else:
            with db.CursorDB(global_db_path, direct_read_only=_direct_read_only) as cdb:
                ld = cdb.get_json(f"composerData:{composer_id}")
                local_count = db.get_conversation_message_count(
                    ld, cdb.get_conv_header_chunks(composer_id)
                )
        print(
            f"  Updating: \"{chat_name}\" — local has {local_count} msgs, "
            f"snapshot has {snap_count} from {source_label}"
        )

    original_conflict = conflict
    if conflict == "diverged":
        # Both local and incoming have unique messages — they've branched.
        # Keep the local version untouched and import the incoming snapshot
        # as a separate conversation with a new ID and a renamed title.
        new_id = str(uuid.uuid4())
        new_name = f"{chat_name} (from {source_label})"
        composer_data["composerId"] = new_id
        composer_data["name"] = new_name
        composer_id = new_id
        print(
            f"  Diverged: \"{chat_name}\" — local and {source_label} both have unique messages"
        )
        print(
            f"            Importing as separate chat: \"{new_name}\""
        )

    # Resolve workspace before writing composerData so workspaceIdentifier is set.
    if target_workspace_dir is not None:
        ws_dir = target_workspace_dir
    else:
        ws_dir = find_or_create_workspace(target_path)
    composer_data["workspaceIdentifier"] = _build_workspace_identifier(ws_dir)
    _strip_daemon_sync(composer_data)

    has_headers_table = _probe_has_headers_table(
        global_db_path, _cdb, _direct_read_only
    )
    _release_direct_read(_cdb)

    if _on_before_mutate is not None:
        _on_before_mutate(ws_dir)

    # ── Step 1: Backup global DB ────────────────────────────────────
    if not skip_backup and global_db_path.exists():
        backup_path = db.backup_db(global_db_path)
        print(f"  Backed up global DB to {backup_path.name}")

    # ── Step 2: Write conversation data to global DB ────────────────
    global_cdb = db.CursorDB(global_db_path)
    try:
        # Write the main conversation data
        global_cdb.write_json(f"composerData:{composer_id}", composer_data)

        if conflict in ("new", "incoming_newer"):
            global_cdb.delete_keys_by_prefix(f"composerConvHeaders:{composer_id}:")
        if conflict == "new":
            global_cdb.delete_keys_by_prefix(f"bubbleId:{composer_id}:")
        if conv_headers:
            global_cdb.write_json_batch([
                (f"composerConvHeaders:{composer_id}:{suffix}", chunk)
                for suffix, chunk in conv_headers.items()
            ])

        # Write content blobs
        if content_blobs:
            global_cdb.write_batch(
                [(f"composer.content.{h}", v) for h, v in content_blobs.items()]
            )

        # Write message contexts (batch)
        if message_contexts:
            global_cdb.write_json_batch([
                (f"messageRequestContext:{composer_id}:{msg_key}", context)
                for msg_key, context in message_contexts.items()
            ])

        # Write bubble entries in a single transaction (can be 50K+ entries)
        if bubble_entries:
            if source_path and source_path != target_path:
                bubble_entries = {
                    bid: rewrite_paths(bdata, source_path, target_path)
                    for bid, bdata in bubble_entries.items()
                }
            global_cdb.write_json_batch([
                (f"bubbleId:{composer_id}:{bubble_id}", bubble_data)
                for bubble_id, bubble_data in bubble_entries.items()
            ])

        # Write checkpoint data (workspace state snapshots for agent continuation)
        if checkpoints:
            if source_path and source_path != target_path:
                checkpoints = {
                    cp_id: rewrite_paths(cp_data, source_path, target_path)
                    for cp_id, cp_data in checkpoints.items()
                }
            global_cdb.write_json_batch([
                (f"checkpointId:{composer_id}:{cp_id}", cp_data)
                for cp_id, cp_data in checkpoints.items()
            ])

        # Write agent state blobs (encrypted context for conversation continuation)
        if agent_blobs:
            import base64
            global_cdb.write_batch([
                (f"agentKv:blob:{bid}", base64.b64decode(bdata))
                for bid, bdata in agent_blobs.items()
            ])
    finally:
        global_cdb.close()

    # ── Step 3: Register conversation in workspace DB ───────────────
    ws_db_path = ws_dir / "state.vscdb"

    if not skip_backup and ws_db_path.exists():
        backup_path = db.backup_db(ws_db_path)
        print(f"  Backed up workspace DB to {backup_path.name}")

    _register_in_workspace(
        composer_id,
        composer_data,
        ws_dir,
        global_has_headers_table=has_headers_table,
        direct_read_only=True,
        meta_last_updated_at=meta_last_updated_at,
    )

    # ── Step 4: Verify writes ─────────────────────────────────────────
    verify_cdb = db.CursorDB(global_db_path, direct_read_only=True)
    try:
        written = verify_cdb.get_json(f"composerData:{composer_id}")
        if not written:
            print("  WARNING: composerData not found in global DB after write!", file=sys.stderr)
            return False
        if bubble_entries:
            sample_key = next(iter(bubble_entries))
            sample = verify_cdb.get_json(f"bubbleId:{composer_id}:{sample_key}")
            if not sample:
                print("  WARNING: bubble entries not found in global DB after write!", file=sys.stderr)
                return False

        final_name = composer_data.get("name", chat_name)
        final_msgs = db.get_conversation_message_count(composer_data, conv_headers)
        if conflict == "new":
            print(f"  Imported: \"{final_name}\" ({final_msgs} msgs, {len(bubble_entries)} bubbles)")
        elif conflict == "diverged":
            print(f"  Copied: \"{final_name}\" ({final_msgs} msgs) — original \"{chat_name}\" left unchanged")
        elif conflict == "incoming_newer":
            print(f"  Updated: \"{final_name}\" → {final_msgs} msgs")
        else:
            print(f"  Done: \"{final_name}\" ({final_msgs} msgs)")
    finally:
        verify_cdb.close()

    if original_conflict in ("new", "incoming_newer"):
        _queue_daemon_reconcile(composer_id, _reconcile_cids, _reconcile_daemon)

    return True


def get_sync_status_for_snapshot(
    composer_id: str,
    snapshot_msg_count: int,
    _cdb: "Optional[db.CursorDB]" = None,
) -> str:
    """Lightweight sync status check using only message counts.

    Compares the local header count against the snapshot's messageCount
    from the .meta.json sidecar (no decompression needed).

    Pass an open CursorDB via _cdb to avoid re-copying the global DB.

    Returns one of:
      "not_local"     - conversation doesn't exist in local DB
      "up_to_date"    - same message count
      "local_ahead"   - local has more messages than snapshot
      "behind"        - snapshot has more messages than local
    """
    if _cdb is not None:
        local_data = _cdb.get_json(f"composerData:{composer_id}")
        local_conv = _cdb.get_conv_header_chunks(composer_id)
    else:
        global_db_path = paths.get_global_db_path()
        if not global_db_path.exists():
            return "not_local"
        with db.CursorDB(global_db_path) as cdb:
            local_data = cdb.get_json(f"composerData:{composer_id}")
            local_conv = cdb.get_conv_header_chunks(composer_id)

    if not local_data:
        return "not_local"

    local_count = db.get_conversation_message_count(local_data, local_conv)

    if local_count == snapshot_msg_count:
        return "up_to_date"
    elif local_count > snapshot_msg_count:
        return "local_ahead"
    else:
        return "behind"


def get_push_status_for_conversation(
    composer_id: str,
    project_identifier: str,
    _cdb: "Optional[db.CursorDB]" = None,
) -> str:
    """Check whether a local conversation has been pushed and if the snapshot is current.

    Pass an open CursorDB via _cdb to avoid re-copying the global DB.

    Returns one of:
      "never_pushed"  - no snapshot exists for this conversation
      "up_to_date"    - snapshot matches local message count
      "local_ahead"   - local has more messages than the snapshot
      "behind"        - snapshot has more messages (pushed from elsewhere)
    """
    snapshots_dir = paths.get_snapshots_dir()
    project_dir = snapshots_dir / project_identifier
    if not project_dir.exists():
        return "never_pushed"

    meta_path = project_dir / f"{composer_id}.meta.json"
    if not meta_path.exists():
        return "never_pushed"

    try:
        meta = json.loads(meta_path.read_text())
    except (json.JSONDecodeError, OSError):
        return "never_pushed"

    snapshot_count = meta.get("messageCount", 0)

    if _cdb is not None:
        local_data = _cdb.get_json(f"composerData:{composer_id}")
        local_conv = _cdb.get_conv_header_chunks(composer_id)
    else:
        global_db_path = paths.get_global_db_path()
        with db.CursorDB(global_db_path) as cdb:
            local_data = cdb.get_json(f"composerData:{composer_id}")
            local_conv = cdb.get_conv_header_chunks(composer_id)

    if not local_data:
        return "never_pushed"

    local_count = db.get_conversation_message_count(local_data, local_conv)

    if local_count == snapshot_count:
        return "up_to_date"
    elif local_count > snapshot_count:
        return "local_ahead"
    else:
        return "behind"


_SYNC_STATUS_LABELS = {
    "not_local": "new",
    "up_to_date": "synced",
    "local_ahead": "ahead",
    "behind": "behind",
    "never_pushed": "not pushed",
}


def format_sync_status(status: str) -> str:
    """Return a short human-readable label for a sync status."""
    return _SYNC_STATUS_LABELS.get(status, status)


def list_snapshot_projects(snapshots_dir: Optional[Path] = None) -> list[dict]:
    """List all project directories in the snapshots store.

    Returns list of dicts with: name, path, count, source_paths (set of
    sourceProjectPath values found in snapshots), sources (set of
    sourceMachine values).
    """
    if snapshots_dir is None:
        snapshots_dir = paths.get_snapshots_dir()

    if not snapshots_dir.exists():
        return []

    projects = []
    for project_dir in sorted(snapshots_dir.iterdir()):
        if not project_dir.is_dir():
            continue
        snapshot_files = list_snapshot_files(project_dir)
        if not snapshot_files:
            continue

        source_paths = set()
        source_machines = set()
        latest_export = None
        for sf in snapshot_files:
            meta = read_snapshot_meta(sf)
            sp = meta.get("sourceProjectPath", "")
            if sp:
                source_paths.add(sp)
            sm = meta.get("sourceMachine", "")
            if sm:
                source_machines.add(sm)
            exported_at = meta.get("exportedAt", "")
            if exported_at and (latest_export is None or exported_at > latest_export):
                latest_export = exported_at

        projects.append({
            "name": project_dir.name,
            "path": project_dir,
            "count": len(snapshot_files),
            "source_paths": source_paths,
            "sources": source_machines,
            "latest_export": latest_export,
        })

    return projects


def find_snapshot_dir_for_project(
    target_project_path: str,
    snapshots_dir: Optional[Path] = None,
) -> Optional[Path]:
    """Find the snapshot directory matching a project path.

    Tries in order:
    1. Exact match by project identifier (git remote URL based)
    2. Basename match (for SSH workspaces where git -C fails locally)
    3. Scan snapshot metadata for matching sourceProjectPath basenames

    Returns the snapshot directory path, or None.
    """
    if snapshots_dir is None:
        snapshots_dir = paths.get_snapshots_dir()

    # 1. Exact match by project identifier
    project_id = paths.get_project_identifier(target_project_path)
    exact = snapshots_dir / project_id
    if exact.exists() and list_snapshot_files(exact):
        return exact

    # 2. Basename match (covers SSH workspace push → local pull)
    basename = os.path.basename(os.path.normpath(target_project_path))
    basename_dir = snapshots_dir / basename
    if basename_dir.exists() and basename_dir != exact and list_snapshot_files(basename_dir):
        return basename_dir

    # 3. Scan snapshot dirs for matching source path basenames
    # This handles the case where the project was pushed from a different
    # machine with a different directory structure but same repo
    for project_dir in snapshots_dir.iterdir():
        if not project_dir.is_dir() or project_dir == exact or project_dir == basename_dir:
            continue
        # Check first snapshot file for a matching source path basename
        for sf in list_snapshot_files(project_dir):
            try:
                data = read_snapshot_file(sf)
                source_path = data.get("sourceProjectPath", "")
                if source_path and os.path.basename(os.path.normpath(source_path)) == basename:
                    return project_dir
            except (json.JSONDecodeError, OSError, gzip.BadGzipFile):
                pass
            break  # Only need to check one file per directory

    return None


def import_from_snapshot_dir(
    snapshot_dir: Path,
    target_project_path: str,
    force: bool = False,
    target_workspace_dir: Optional[Path] = None,
) -> tuple[int, int]:
    """Import all snapshots from a specific snapshot directory.

    Args:
        snapshot_dir: Directory containing snapshot files.
        target_project_path: The project path on this machine.
        force: Suppress Cursor-running warning.
        target_workspace_dir: Optional workspace directory to import into.

    Returns (success_count, failure_count).
    """
    success, failure, _repos = _import_specs(
        [(snapshot_dir, target_project_path, target_workspace_dir)],
        force=force,
        local_only=False,
    )
    return success, failure


def import_all_snapshots(
    target_project_path: str,
    snapshots_dir: Optional[Path] = None,
    force: bool = False,
    target_workspace_dir: Optional[Path] = None,
) -> tuple[int, int]:
    """Import all snapshots for a project.

    Args:
        target_project_path: The project path on this machine.
        snapshots_dir: Directory containing snapshot subdirectories.
        force: Suppress Cursor-running warning.
        target_workspace_dir: Optional workspace directory to import into.

    Returns (success_count, failure_count).
    """
    if not force and is_cursor_running():
        print(
            "WARNING: Cursor is running. Close Cursor FIRST (Cmd+Q / quit),\n"
            "then import, then reopen Cursor. If you import while Cursor is\n"
            "running, Cursor will overwrite the sidebar registration on exit\n"
            "and the imported chats will disappear.\n"
            "Use --force to import anyway (not recommended).\n",
            file=sys.stderr,
        )
        return 0, 0

    if snapshots_dir is None:
        snapshots_dir = paths.get_snapshots_dir()

    project_snapshots = find_snapshot_dir_for_project(target_project_path, snapshots_dir)

    if not project_snapshots:
        project_id = paths.get_project_identifier(target_project_path)
        print(f"No snapshots found for project '{project_id}'", file=sys.stderr)
        print(f"Run 'cursaves snapshots' to see available snapshot projects.", file=sys.stderr)
        return 0, 0

    project_id = paths.get_project_identifier(target_project_path)
    if project_snapshots.name != project_id:
        print(
            f"Note: Matched snapshots at {project_snapshots.name}/ "
            f"(looked for {project_id})",
            file=sys.stderr,
        )

    return import_from_snapshot_dir(
        project_snapshots, target_project_path, force=force,
        target_workspace_dir=target_workspace_dir,
    )


def evaluate_conversation_dirty(
    composer_id: str,
    project_snap_dir: Path,
    global_cdb: db.CursorDB,
    conv_header: Optional[dict] = None,
    now_ms: Optional[int] = None,
) -> tuple[bool, str]:
    """Return whether a local conversation needs to be exported.

    Reasons: missing_local, empty_draft, new, corrupt_meta, behind,
    local_ahead, updated, up_to_date.
    """
    local_data = global_cdb.get_json(f"composerData:{composer_id}")
    local_conv = global_cdb.get_conv_header_chunks(composer_id)
    if not isinstance(local_data, dict):
        return (False, "missing_local")

    header = conv_header if isinstance(conv_header, dict) else {}
    local_count = db.get_conversation_message_count(local_data, local_conv)
    name = (local_data.get("name") or header.get("name") or "").strip()

    if local_count == 0 and not name:
        return (False, "empty_draft")

    meta_path = project_snap_dir / f"{composer_id}.meta.json"
    if not meta_path.exists() or not _snapshot_archive_exists(project_snap_dir, composer_id):
        return (True, "new")

    try:
        meta = json.loads(meta_path.read_text())
    except (OSError, json.JSONDecodeError):
        return (True, "corrupt_meta")
    if not isinstance(meta, dict):
        return (True, "corrupt_meta")

    raw_count = meta.get("messageCount")
    if isinstance(raw_count, bool) or not isinstance(raw_count, int) or raw_count < 0:
        return (True, "corrupt_meta")
    snap_count = raw_count
    if local_count < snap_count:
        return (False, "behind")
    if local_count > snap_count:
        return (True, "local_ahead")

    local_updated_ms = max(
        _coerce_timestamp_ms(header.get("lastUpdatedAt")),
        _coerce_timestamp_ms(header.get("conversationCheckpointLastUpdatedAt")),
        _coerce_timestamp_ms(local_data.get("lastUpdatedAt")),
        _coerce_timestamp_ms(local_data.get("conversationCheckpointLastUpdatedAt")),
        daemon.get_daemon_session_updated_at_ms(composer_id),
    )

    def _up_to_date_or_blob_upgrade() -> tuple[bool, str]:
        if int(meta.get("blobClosureVersion") or 0) >= 2:
            return (False, "up_to_date")
        cs_bytes = cas.decode_conversation_state(local_data)
        if cs_bytes is None:
            return (False, "up_to_date")
        get_blob = _vscdb_and_session_blob_lookup(global_cdb, composer_id)
        status = cas.check_blob_closure_complete(local_data, get_blob)
        if not status.is_complete:
            return (False, "up_to_date")
        top_ids = cas.extract_top_level_blob_ids(cs_bytes)
        rec_blobs = cas.extract_recursive_agent_blobs(local_data, get_blob)
        if len(rec_blobs) > len(top_ids):
            return (True, "blob_closure_upgrade")
        return (False, "up_to_date")

    if "lastUpdatedAt" in meta:
        meta_last_updated = _coerce_timestamp_ms(meta.get("lastUpdatedAt"))
        if local_updated_ms > meta_last_updated:
            return (True, "updated")
        return _up_to_date_or_blob_upgrade()

    exported_ms = _parse_iso_to_epoch_ms(meta.get("exportedAt"))
    current_ms = int(time.time() * 1000) if now_ms is None else now_ms
    if (
        exported_ms > 0
        and local_updated_ms <= current_ms + 60_000
        and local_updated_ms > exported_ms + 2_000
    ):
        return (True, "updated")
    return _up_to_date_or_blob_upgrade()


def _extract_composer_id_from_snapshot_path(sf: Path) -> str:
    """Extract composer ID from a snapshot path (.json.gz.00, .json.gz, or .json)."""
    name = sf.name
    if name.endswith(".json.gz.00"):
        return name[: -len(".json.gz.00")]
    if name.endswith(".json.gz"):
        return name[: -len(".json.gz")]
    if name.endswith(".json"):
        return name[: -len(".json")]
    return sf.stem


def _can_fast_skip_snapshot(
    sf: Path,
    ws_dir: Path,
    read_cdb: db.CursorDB,
    *,
    pull_state: Optional[dict] = None,
    ws_reg_state: Optional[tuple[Optional[dict], set[str]]] = None,
) -> bool:
    """Return True when a snapshot can be skipped without decompression.

    Live SQLite registration and data checks always run, including when the
    pull-state ledger fingerprint matches.
    """
    cid = _extract_composer_id_from_snapshot_path(sf)
    meta = _read_sidecar_meta(sf)
    if not isinstance(meta, dict):
        return False
    message_count = meta.get("messageCount")
    if not isinstance(message_count, int) or isinstance(message_count, bool) or message_count < 0:
        return False
    meta_count = message_count

    if ws_reg_state is None:
        ws_composer_data, ws_itemtable_ids = _read_workspace_registration_state(
            ws_dir, direct_read_only=read_cdb.direct_read_only
        )
    else:
        ws_composer_data, ws_itemtable_ids = ws_reg_state

    if not isinstance(ws_composer_data, dict):
        return False

    conv_header: dict = {}
    headers_for_ws = paths._build_global_headers_map(_cdb=read_cdb).get(ws_dir.name, [])
    matched = None
    for h in headers_for_ws:
        if h.get("composerId") == cid:
            matched = h
            break

    if read_cdb.has_table("composerHeaders"):
        if matched is None:
            return False
        conv_header = matched
        if "allComposers" in ws_composer_data and cid not in ws_itemtable_ids:
            return False
    else:
        in_headers = matched is not None
        if cid not in ws_itemtable_ids and not in_headers:
            return False
        if "allComposers" in ws_composer_data and cid not in ws_itemtable_ids:
            return False
        conv_header = matched if isinstance(matched, dict) else {}

    local_data = read_cdb.get_json(f"composerData:{cid}")
    if not isinstance(local_data, dict):
        return False
    if not (meta_count == 0 or read_cdb.has_key_prefix(f"bubbleId:{cid}:")):
        return False

    local_count = db.get_conversation_message_count(
        local_data, read_cdb.get_conv_header_chunks(cid)
    )

    # Path 1: verified ledger match. Must run before any daemon meta.json
    # stat() or session.sqlite open so steady-state pulls stay O(1).
    if _is_snapshot_verified_in_ledger(sf, ws_dir, pull_state) and local_count >= meta_count:
        return True

    if int(meta.get("blobClosureVersion") or 0) >= 2:
        return False
    if daemon.is_session_anchors_zero(cid):
        return False

    local_updated_ms = max(
        _coerce_timestamp_ms(conv_header.get("lastUpdatedAt")),
        _coerce_timestamp_ms(conv_header.get("conversationCheckpointLastUpdatedAt")),
        _coerce_timestamp_ms(local_data.get("lastUpdatedAt")),
        _coerce_timestamp_ms(local_data.get("conversationCheckpointLastUpdatedAt")),
        daemon.get_daemon_session_updated_at_ms(cid),
    )

    same_machine = meta.get("sourceMachine") == paths.get_machine_id()
    if same_machine and local_count >= meta_count:
        if "lastUpdatedAt" in meta and local_updated_ms >= _coerce_timestamp_ms(
            meta.get("lastUpdatedAt")
        ):
            return True
        if "lastUpdatedAt" not in meta:
            exported_ms = _parse_iso_to_epoch_ms(meta.get("exportedAt"))
            if exported_ms > 0 and local_updated_ms <= exported_ms + 2_000:
                return True

    if (
        "lastUpdatedAt" in meta
        and _coerce_timestamp_ms(meta.get("lastUpdatedAt")) > 0
        and local_count >= meta_count
        and local_updated_ms >= _coerce_timestamp_ms(meta.get("lastUpdatedAt"))
    ):
        return True

    return False


def _import_specs(
    project_specs: list[tuple[Path, str, Optional[Path]]],
    *,
    force: bool = False,
    local_only: bool = False,
) -> tuple[int, int, int]:
    """Import snapshots for one or more projects with shared DB reads.

    Returns (success_count, failure_count, repos_processed).
    """
    cursor_running = is_cursor_running()
    if not force and cursor_running:
        print(
            "WARNING: Cursor is running. Close Cursor FIRST (Cmd+Q / quit),\n"
            "then import, then reopen Cursor. If you import while Cursor is\n"
            "running, Cursor will overwrite the sidebar registration on exit\n"
            "and the imported chats will disappear.\n"
            "Use --force to import anyway (not recommended).\n",
            file=sys.stderr,
        )
        return 0, 0, 0

    use_direct_read = (not force) and (not cursor_running)
    pull_state = _load_pull_state()
    pull_state_dirty = False

    global_db_path = paths.get_global_db_path()
    global_backed_up = False
    backed_up_workspaces: set[Path] = set()
    mutated_cids: set[str] = set()
    total_success = 0
    total_failure = 0
    repos_processed = 0
    read_cdb: Optional[db.CursorDB] = None
    reconcile_cids: list[str] = []
    reconcile_ledger_keys: dict[str, str] = {}

    def _make_before_mutate(cid: str):
        def _ensure_backups(ws_dir: Path) -> None:
            nonlocal global_backed_up
            if read_cdb is not None and read_cdb.is_direct_read:
                read_cdb.release_read_conn()
            mutated_cids.add(cid)
            if not global_backed_up and global_db_path.exists():
                backup_path = db.backup_db(global_db_path)
                print(f"Backed up global DB to {backup_path.name}")
                global_backed_up = True
            if ws_dir not in backed_up_workspaces:
                ws_db_path = ws_dir / "state.vscdb"
                if ws_db_path.exists():
                    backup_path = db.backup_db(ws_db_path)
                    print(f"Backed up workspace DB to {backup_path.name}")
                backed_up_workspaces.add(ws_dir)

        return _ensure_backups

    try:
        with contextlib.ExitStack() as stack:
            if global_db_path.exists():
                read_cdb = stack.enter_context(
                    db.CursorDB(global_db_path, direct_read_only=use_direct_read)
                )

            for snapshot_dir, target_project_path, explicit_ws_dir in project_specs:
                snapshot_files = list_snapshot_files(snapshot_dir)
                if not snapshot_files:
                    continue
                repos_processed += 1
                ws_dir = (
                    explicit_ws_dir
                    if explicit_ws_dir is not None
                    else find_or_create_workspace(
                        os.path.normpath(target_project_path),
                        local_only=local_only,
                    )
                )
                ws_reg_state = _read_workspace_registration_state(
                    ws_dir, direct_read_only=use_direct_read
                )

                for sf in snapshot_files:
                    cid = _extract_composer_id_from_snapshot_path(sf)
                    if (
                        read_cdb is not None
                        and cid not in mutated_cids
                        and _can_fast_skip_snapshot(
                            sf,
                            ws_dir,
                            read_cdb,
                            pull_state=pull_state,
                            ws_reg_state=ws_reg_state,
                        )
                    ):
                        print(f"  Skipped: {sf.name} — already up to date")
                        total_success += 1
                        continue

                    if cid in mutated_cids:
                        paths.invalidate_headers_cache()

                    queued_before = len(reconcile_cids)
                    ok = import_snapshot(
                        sf,
                        target_project_path,
                        target_workspace_dir=ws_dir,
                        skip_backup=True,
                        _on_before_mutate=_make_before_mutate(cid),
                        _cdb=(
                            read_cdb
                            if (read_cdb is not None and cid not in mutated_cids)
                            else None
                        ),
                        _direct_read_only=use_direct_read,
                        _reconcile_cids=reconcile_cids,
                        _reconcile_daemon=False,
                    )
                    if ok:
                        total_success += 1
                        if cid in mutated_cids:
                            ws_reg_state = _read_workspace_registration_state(
                                ws_dir, direct_read_only=use_direct_read
                            )
                        fingerprint = _compute_snapshot_fingerprint(sf)
                        ledger_key = f"{ws_dir.name}:{cid}"
                        if fingerprint is not None:
                            verified = pull_state.setdefault("verified", {})
                            if not isinstance(verified, dict):
                                verified = {}
                                pull_state["verified"] = verified
                            verified[ledger_key] = fingerprint
                            pull_state_dirty = True
                        for queued_cid in reconcile_cids[queued_before:]:
                            reconcile_ledger_keys[queued_cid] = ledger_key
                    else:
                        total_failure += 1
    finally:
        if mutated_cids:
            paths.invalidate_headers_cache()
        if reconcile_cids:
            reconcile_res = daemon.reconcile_daemon_sessions(reconcile_cids)
            verified = pull_state.get("verified")
            if isinstance(verified, dict):
                for failed_cid in reconcile_res.failed_cids:
                    ledger_key = reconcile_ledger_keys.get(failed_cid)
                    if ledger_key and ledger_key in verified:
                        verified.pop(ledger_key, None)
                        pull_state_dirty = True
        if pull_state_dirty:
            _save_pull_state(pull_state)

    return total_success, total_failure, repos_processed


def import_projects_batch(
    project_specs: list[tuple[Path, str]],
    force: bool = False,
    local_only: bool = False,
) -> tuple[int, int, int]:
    """Import snapshots for multiple projects with one shared global DB read.

    Returns (success_count, failure_count, repos_processed).
    """
    return _import_specs(
        [(sdir, path, None) for sdir, path in project_specs],
        force=force,
        local_only=local_only,
    )


# ── Local workspace copy ───────────────────────────────────────────────


def _build_composer_header_entry(
    composer_id: str,
    composer_data: dict,
    *,
    meta_last_updated_at: Optional[int] = None,
) -> dict:
    """Build a composer header entry suitable for both allComposers and
    composer.composerHeaders."""
    sub_ids = (
        composer_data.get("subagentComposerIds")
        or composer_data.get("subComposerIds")
        or []
    )
    entry = {
        "type": "head",
        "composerId": composer_id,
        "createdAt": composer_data.get("createdAt", 0),
        "unifiedMode": composer_data.get("unifiedMode", "agent"),
        "forceMode": composer_data.get("forceMode", ""),
        "hasUnreadMessages": False,
        "totalLinesAdded": composer_data.get("totalLinesAdded", 0),
        "totalLinesRemoved": composer_data.get("totalLinesRemoved", 0),
        "filesChangedCount": composer_data.get("filesChangedCount", 0),
        "subtitle": composer_data.get("subtitle", ""),
        "isArchived": bool(composer_data.get("isArchived", False)),
        "isDraft": False,
        "isWorktree": False,
        "isSpec": False,
        "isBestOfNSubcomposer": bool(composer_data.get("isBestOfNSubcomposer", False)),
        "numSubComposers": len(sub_ids),
        "referencedPlans": [],
        "name": composer_data.get("name", "Imported conversation"),
    }
    effective_ts = max(
        _coerce_timestamp_ms(composer_data.get("lastUpdatedAt")),
        _coerce_timestamp_ms(meta_last_updated_at),
    )
    if effective_ts > 0:
        entry["lastUpdatedAt"] = effective_ts
    elif composer_data.get("lastUpdatedAt") is not None:
        entry["lastUpdatedAt"] = composer_data.get("lastUpdatedAt")
    if "conversationCheckpointLastUpdatedAt" in composer_data:
        entry["conversationCheckpointLastUpdatedAt"] = composer_data.get(
            "conversationCheckpointLastUpdatedAt"
        )
    if "subagentInfo" in composer_data:
        entry["subagentInfo"] = composer_data.get("subagentInfo")
    if "archivedAt" in composer_data:
        entry["archivedAt"] = composer_data.get("archivedAt")
    return entry


def _build_workspace_identifier(ws_dir: Path) -> dict:
    """Build a workspaceIdentifier dict from a workspace directory.

    Reads workspace.json to get the folder URI and constructs the
    identifier format used by Cursor 3.0's composer.composerHeaders.
    """
    import json as _json
    ws_json = ws_dir / "workspace.json"
    ws_hash = ws_dir.name
    if not ws_json.exists():
        return {"id": ws_hash}

    try:
        data = _json.loads(ws_json.read_text())
    except Exception:
        return {"id": ws_hash}

    folder_uri = data.get("folder", data.get("workspace", ""))
    if not folder_uri:
        return {"id": ws_hash}

    uri_obj: dict = {"$mid": 1}
    if folder_uri.startswith("file://"):
        fs_path = folder_uri[len("file://"):].replace("%20", " ")
        uri_obj["fsPath"] = fs_path
        uri_obj["path"] = fs_path
        uri_obj["external"] = folder_uri
        uri_obj["scheme"] = "file"
    elif folder_uri.startswith("vscode-remote://"):
        parts = folder_uri.split("/", 3)
        authority = parts[2] if len(parts) > 2 else ""
        fs_path = "/" + parts[3] if len(parts) > 3 else "/"
        uri_obj["fsPath"] = fs_path
        uri_obj["path"] = fs_path
        uri_obj["external"] = folder_uri
        uri_obj["scheme"] = "vscode-remote"
        uri_obj["authority"] = authority
    else:
        return {"id": ws_hash}

    return {"id": ws_hash, "uri": uri_obj}


def _register_in_global_headers(
    composer_id: str,
    composer_data: dict,
    ws_dir: Path,
    *,
    has_headers_table: Optional[bool] = None,
    direct_read_only: bool = False,
    meta_last_updated_at: Optional[int] = None,
) -> None:
    """Register a conversation in the global composer.composerHeaders index.

    This is the Cursor 3.0+ central index that maps chats to workspaces.
    Safe to call on any Cursor version — creates the index if absent.
    """
    global_db_path = paths.get_global_db_path()
    global_cdb = db.CursorDB(global_db_path, direct_read_only=direct_read_only)
    try:
        entry = _build_composer_header_entry(
            composer_id,
            composer_data,
            meta_last_updated_at=meta_last_updated_at,
        )
        entry["workspaceIdentifier"] = _build_workspace_identifier(ws_dir)

        if has_headers_table is None:
            has_headers_table = global_cdb.has_table("composerHeaders")

        if has_headers_table:
            if global_cdb.is_direct_read:
                global_cdb.release_read_conn()
            global_cdb.upsert_composer_header(entry, bump_version=True)
            paths.invalidate_headers_cache()
            return

        headers = global_cdb.get_json("composer.composerHeaders", table="ItemTable")
        if headers is None:
            headers = {"allComposers": []}

        all_composers = headers.get("allComposers", [])
        updated = False
        for existing in all_composers:
            if existing.get("composerId") == composer_id:
                existing["workspaceIdentifier"] = entry["workspaceIdentifier"]
                existing["name"] = entry.get("name")
                if "lastUpdatedAt" in entry:
                    existing["lastUpdatedAt"] = entry["lastUpdatedAt"]
                updated = True
                break
        if not updated:
            all_composers.append(entry)
        headers["allComposers"] = all_composers
        if global_cdb.is_direct_read:
            global_cdb.release_read_conn()
        global_cdb.write_json("composer.composerHeaders", headers, table="ItemTable")
        paths.invalidate_headers_cache()
    finally:
        global_cdb.close()


def _register_in_workspace(
    composer_id: str,
    composer_data: dict,
    ws_dir: Path,
    *,
    global_has_headers_table: Optional[bool] = None,
    direct_read_only: bool = False,
    meta_last_updated_at: Optional[int] = None,
) -> bool:
    """Register a conversation in a workspace's sidebar.

    The conversation data must already exist in the global DB.
    Handles both Cursor 2.x (allComposers) and 3.0+ schemas.

    For Cursor 3.0+, writes to the global composer.composerHeaders
    index (the authoritative source) and the workspace's
    selectedComposerIds.
    """
    ws_db_path = ws_dir / "state.vscdb"
    ws_cdb = db.CursorDB(ws_db_path, direct_read_only=direct_read_only)
    try:
        existing = ws_cdb.get_json("composer.composerData", table="ItemTable")
        if existing is None:
            existing = {"selectedComposerIds": []}

        is_migrated = "allComposers" not in existing

        if not is_migrated:
            # Cursor 2.x: write to allComposers
            all_composers = existing.get("allComposers", [])
            existing_ids = {c.get("composerId") for c in all_composers}

            if composer_id not in existing_ids:
                entry = _build_composer_header_entry(
                    composer_id,
                    composer_data,
                    meta_last_updated_at=meta_last_updated_at,
                )
                all_composers.append(entry)
                existing["allComposers"] = all_composers

        # Both schemas: add to selectedComposerIds
        selected = existing.get("selectedComposerIds", [])
        if composer_id not in selected:
            selected.append(composer_id)
            existing["selectedComposerIds"] = selected

        if "lastFocusedComposerIds" in existing:
            focused = existing["lastFocusedComposerIds"]
            if composer_id not in focused:
                focused.append(composer_id)

        existing.setdefault("hasMigratedComposerData", True)
        existing.setdefault("hasMigratedMultipleComposers", True)

        if ws_cdb.is_direct_read:
            ws_cdb.release_read_conn()
        ws_cdb.write_json("composer.composerData", existing, table="ItemTable")

        global_has_table = global_has_headers_table
        if global_has_table is None:
            global_db_path = paths.get_global_db_path()
            global_has_table = False
            if global_db_path.exists():
                with db.CursorDB(
                    global_db_path, direct_read_only=direct_read_only
                ) as global_cdb:
                    global_has_table = global_cdb.has_table("composerHeaders")

        # Cursor 3.0+: register in the global headers index
        if is_migrated or global_has_table:
            _register_in_global_headers(
                composer_id,
                composer_data,
                ws_dir,
                has_headers_table=global_has_table,
                direct_read_only=direct_read_only,
                meta_last_updated_at=meta_last_updated_at,
            )

        return True
    finally:
        ws_cdb.close()


def copy_between_workspaces(
    composer_ids: list[str],
    source_ws_dir: Path,
    target_ws_dir: Path,
    source_path: str,
    target_path: str,
    force: bool = False,
) -> tuple[int, int]:
    """Deep copy conversations between workspaces on the same machine.

    Creates independent copies with new composerIds and rewrites file
    paths from source to target workspace.

    Returns (success_count, failure_count).
    """
    if not force and is_cursor_running():
        print(
            "WARNING: Cursor is running. Close Cursor FIRST (Cmd+Q / quit),\n"
            "then run this command, then reopen Cursor.\n"
            "Use --force to override (not recommended).\n",
            file=sys.stderr,
        )
        return 0, 0

    global_db_path = paths.get_global_db_path()
    source_norm = os.path.normpath(source_path)
    target_norm = os.path.normpath(target_path)
    needs_rewrite = source_norm != target_norm
    success = 0
    failure = 0

    # Read target workspace's existing chats for conflict detection
    target_db_path = target_ws_dir / "state.vscdb"
    target_names = {}
    if target_db_path.exists():
        target_ids = paths.get_workspace_composer_ids(target_db_path)
        if target_ids:
            with db.CursorDB(paths.get_global_db_path()) as gcdb:
                for cid in target_ids:
                    cd = gcdb.get_json(f"composerData:{cid}")
                    if cd:
                        target_names[cid] = cd.get("name", "Untitled")

    # Read source data and write copies
    read_cdb = db.CursorDB(global_db_path)
    write_cdb = db.CursorDB(global_db_path)
    try:
        for old_id in composer_ids:
            composer_data = read_cdb.get_json(f"composerData:{old_id}")
            if not composer_data:
                print(f"  {old_id[:12]}... not found in global DB", file=sys.stderr)
                failure += 1
                continue

            name = composer_data.get("name", "Untitled")

            # Check for same-name conflict in target
            existing_same_name = [n for n in target_names.values() if n == name]
            if existing_same_name:
                print(f"  Note: target already has a chat named \"{name}\"")

            # Deep copy: new ID, rewrite paths, duplicate all data
            new_id = str(uuid.uuid4())

            # Copy and transform composerData
            new_data = json.loads(json.dumps(composer_data))
            new_data["composerId"] = new_id
            if needs_rewrite:
                new_data = rewrite_paths(new_data, source_norm, target_norm)
            new_data["workspaceIdentifier"] = _build_workspace_identifier(target_ws_dir)
            write_cdb.write_json(f"composerData:{new_id}", new_data)

            conv_headers = read_cdb.get_conv_header_chunks(old_id)
            if conv_headers:
                if needs_rewrite:
                    conv_headers = rewrite_paths(conv_headers, source_norm, target_norm)
                write_cdb.write_json_batch([
                    (f"composerConvHeaders:{new_id}:{suffix}", chunk)
                    for suffix, chunk in conv_headers.items()
                ])

            # Copy bubble entries
            bubble_keys = read_cdb.list_keys(f"bubbleId:{old_id}:")
            if bubble_keys:
                bubble_items = []
                for key in bubble_keys:
                    bubble_id = key[len(f"bubbleId:{old_id}:"):]
                    val = read_cdb.get_json(key)
                    if val:
                        if needs_rewrite:
                            val = rewrite_paths(val, source_norm, target_norm)
                        bubble_items.append((f"bubbleId:{new_id}:{bubble_id}", val))
                if bubble_items:
                    write_cdb.write_json_batch(bubble_items)

            # Copy message contexts
            ctx_keys = read_cdb.list_keys(f"messageRequestContext:{old_id}:")
            if ctx_keys:
                ctx_items = []
                for key in ctx_keys:
                    msg_key = key[len(f"messageRequestContext:{old_id}:"):]
                    val = read_cdb.get_json(key)
                    if val:
                        ctx_items.append((f"messageRequestContext:{new_id}:{msg_key}", val))
                if ctx_items:
                    write_cdb.write_json_batch(ctx_items)

            # Copy checkpoint data
            cp_keys = read_cdb.list_keys(f"checkpointId:{old_id}:")
            if cp_keys:
                cp_items = []
                for key in cp_keys:
                    cp_id = key[len(f"checkpointId:{old_id}:"):]
                    val = read_cdb.get_json(key)
                    if val:
                        if needs_rewrite:
                            val = rewrite_paths(val, source_norm, target_norm)
                        cp_items.append((f"checkpointId:{new_id}:{cp_id}", val))
                if cp_items:
                    write_cdb.write_json_batch(cp_items)

            # Register in target workspace
            if _register_in_workspace(new_id, new_data, target_ws_dir):
                if needs_rewrite:
                    print(f"  Copied: {name} (paths rewritten)")
                else:
                    print(f"  Copied: {name}")
                target_names[new_id] = name
                success += 1
            else:
                print(f"  Failed: {name}", file=sys.stderr)
                failure += 1
    finally:
        read_cdb.close()
        write_cdb.close()

    return success, failure


# ── Blob repair ──────────────────────────────────────────────────────────


def _nested_blob_ids_from_bytes(blob: bytes) -> set[str]:
    found: set[str] = set()
    try:
        fields = cas._parse_protobuf_fields(blob)
    except ValueError:
        return found
    for _field_no, wire_type, value in fields:
        if wire_type == 2 and isinstance(value, (bytes, bytearray)) and len(value) == 32:
            found.add(bytes(value).hex())
    return found


def repair_missing_blobs(verbose: bool = False) -> tuple[int, int]:
    """Scan all conversations for missing agentKv blobs and backfill from snapshots.

    Returns (conversations_repaired, blobs_restored).
    """
    import base64

    global_db_path = paths.get_global_db_path()
    if not global_db_path.exists():
        return 0, 0

    snapshots_dir = paths.get_snapshots_dir()
    if not snapshots_dir.exists():
        return 0, 0

    missing_map: dict[str, set[str]] = {}
    present_ids: set[str] = set()
    direct_ro = not is_cursor_running()

    # Phase 1: typed completeness scan. Offline repair uses a live read-only
    # handle so the 1.8 GB global DB is not copied to /tmp.
    cdb = db.CursorDB(global_db_path, direct_read_only=direct_ro)
    try:
        all_keys = cdb.list_keys("composerData:")
        get_blob = _vscdb_blob_lookup(cdb)
        for key in all_keys:
            cd = cdb.get_json(key)
            if not cd:
                continue
            status = cas.check_blob_closure_complete(cd, get_blob)
            if status.missing_ids:
                cid = key.split(":", 1)[1]
                missing_map[cid] = set(status.missing_ids)
        for bid_key in cdb.list_keys("agentKv:blob:"):
            present_ids.add(bid_key.split(":", 2)[-1])
    finally:
        cdb.close()

    if not missing_map:
        if verbose:
            print("  No conversations with missing blobs.")
        return 0, 0

    all_missing_ids: set[str] = set()
    for missing in missing_map.values():
        all_missing_ids |= missing

    if verbose:
        print(
            f"  {len(missing_map)} conversation(s) with "
            f"{len(all_missing_ids)} unique missing blob(s)"
        )

    restored_blobs: dict[str, bytes] = {}
    candidate_ids = set(all_missing_ids)
    consumed_snapshots: set[Path] = set()

    def _unresolved() -> set[str]:
        return all_missing_ids - set(restored_blobs.keys()) - present_ids

    def _unresolved_candidates() -> set[str]:
        return candidate_ids - set(restored_blobs.keys()) - present_ids

    snapshot_files: list[Path] = []
    for project_dir in snapshots_dir.iterdir():
        if project_dir.is_dir():
            snapshot_files.extend(list_snapshot_files(project_dir))

    progressed = True
    while progressed and _unresolved_candidates():
        progressed = False
        for sf in snapshot_files:
            if sf in consumed_snapshots:
                continue
            meta = read_snapshot_meta(sf)
            if meta.get("version", 1) < 3:
                continue
            composer_id = meta.get("composerId") or _extract_composer_id_from_snapshot_path(sf)
            try:
                snap = read_snapshot_file(sf)
            except Exception:
                continue
            snap_blobs = snap.get("agentBlobs") or {}
            if not snap_blobs:
                continue
            matches = composer_id in missing_map or any(
                bid in candidate_ids for bid in snap_blobs
            )
            if not matches:
                continue
            if verbose:
                print(f"  Scanning: {sf.name}")
            newly_restored: dict[str, bytes] = {}
            for bid, b64val in snap_blobs.items():
                if bid in present_ids or bid in restored_blobs:
                    continue
                try:
                    newly_restored[bid] = base64.b64decode(b64val)
                except Exception:
                    continue
            if newly_restored:
                restored_blobs.update(newly_restored)
                consumed_snapshots.add(sf)
                progressed = True
                for blob in newly_restored.values():
                    for nested_id in _nested_blob_ids_from_bytes(blob):
                        if nested_id not in present_ids:
                            candidate_ids.add(nested_id)
                if verbose:
                    print(f"    Restored candidate blob(s) from {sf.name}")

    if not restored_blobs:
        if verbose:
            print(
                f"  No matching blobs found in snapshots "
                f"({len(_unresolved())} still missing)"
            )
        return 0, 0

    backup_path = db.backup_db(global_db_path)
    if verbose:
        print(f"  Backed up global DB to {backup_path.name}")

    with db.CursorDB(global_db_path) as write_cdb:
        write_cdb.write_batch(
            [(f"agentKv:blob:{bid}", val) for bid, val in restored_blobs.items()]
        )

    conversations_fixed = 0
    restored_ids = set(restored_blobs.keys())
    for cid, missing in missing_map.items():
        if missing & restored_ids:
            conversations_fixed += 1

    remaining = len(_unresolved())
    if verbose and remaining > 0:
        print(
            f"  {remaining} blob(s) not found in any snapshot "
            f"(from conversations not yet pushed)"
        )

    return conversations_fixed, len(restored_blobs)


def repair_daemon_sessions(verbose: bool = False) -> dict:
    """Evict healable anchors:0 daemon sessions and strip stale daemonSync."""
    result = {
        "evicted": [],
        "incomplete": [],
        "local_only": [],
        "skipped_cursor_running": False,
        "skipped_daemon_alive": False,
    }
    global_db_path = paths.get_global_db_path()
    if not global_db_path.exists():
        return result

    with db.CursorDB(global_db_path, direct_read_only=True) as cdb:
        audit = daemon.audit_daemon_sessions(cdb)

    result["incomplete"] = list(audit.get("incomplete_cids") or [])
    result["local_only"] = list(audit.get("local_only_cids") or [])
    healable = list(audit.get("healable_cids") or [])
    if not healable:
        if verbose:
            print("  No healable anchors: 0 daemon sessions.")
        return result

    reconcile_res = daemon.reconcile_daemon_sessions(healable)
    result["evicted"] = list(reconcile_res.evicted)
    result["skipped_cursor_running"] = reconcile_res.skipped_cursor_running
    result["skipped_daemon_alive"] = reconcile_res.skipped_daemon_alive

    if not result["evicted"]:
        return result

    backed_up = False
    write_cdb = db.CursorDB(global_db_path)
    try:
        for cid in result["evicted"]:
            local_data = write_cdb.get_json(f"composerData:{cid}")
            if not isinstance(local_data, dict) or "daemonSync" not in local_data:
                continue
            if not backed_up:
                backup_path = db.backup_db(global_db_path)
                if verbose:
                    print(f"  Backed up global DB to {backup_path.name}")
                backed_up = True
            _strip_daemon_sync(local_data)
            write_cdb.write_json(f"composerData:{cid}", local_data)
    finally:
        write_cdb.close()

    if verbose:
        print(f"  Evicted {len(result['evicted'])} healable daemon session(s).")
    return result


# ── Doctor: audit and recover orphaned chats ─────────────────────────


def doctor_audit() -> dict:
    """Audit all chats in the global DB against workspace registrations.

    Returns a dict with:
      storage: dict with size info
      total: total composerData entries
      registered: count registered in at least one workspace
      orphaned: list of dicts for orphaned chats with content
      empty: count of empty/stub chats
      workspaces: list of workspace summary dicts
    """
    global_db_path = paths.get_global_db_path()
    ws_storage = paths.get_workspace_storage_dir()

    # --- Storage info ---
    storage = {}
    gdb_stat = global_db_path.stat()
    storage["global_db_mb"] = gdb_stat.st_size / (1024 * 1024)
    wal_path = global_db_path.parent / (global_db_path.name + "-wal")
    if wal_path.exists():
        storage["wal_mb"] = wal_path.stat().st_size / (1024 * 1024)
    ws_total = sum(
        f.stat().st_size for f in ws_storage.rglob("*") if f.is_file()
    ) if ws_storage.exists() else 0
    storage["workspace_storage_mb"] = ws_total / (1024 * 1024)

    # --- Build registration map from all workspaces ---
    # Supports both Cursor 2.x (allComposers) and 3.0+ (selectedComposerIds
    # + composerChatViewPane) schemas.
    registered_ids: dict[str, list[dict]] = {}  # composerId -> [workspace info]
    workspace_summaries = []

    all_ws = paths.list_all_workspaces()
    for ws in all_ws:
        ws_db_path = ws["workspace_dir"] / "state.vscdb"
        if not ws_db_path.exists():
            continue

        ws_composer_ids = paths.get_workspace_composer_ids(ws_db_path)
        if not ws_composer_ids:
            continue

        ws_label = os.path.basename(ws["path"])
        if ws["host"]:
            ws_label += f" ({ws['host']})"

        workspace_summaries.append({
            "label": ws_label,
            "path": ws["path"],
            "host": ws.get("host"),
            "workspace_dir": ws["workspace_dir"],
            "chat_count": len(ws_composer_ids),
        })

        for cid in ws_composer_ids:
            if cid not in registered_ids:
                registered_ids[cid] = []
            registered_ids[cid].append({
                "label": ws_label,
                "workspace_dir": ws["workspace_dir"],
            })

    # --- Build workspace-by-path map for orphan matching ---
    ws_by_path: dict[str, list[dict]] = {}
    for ws in all_ws:
        p = ws["path"]
        if p not in ws_by_path:
            ws_by_path[p] = []
        ws_by_path[p].append(ws)

    # --- Scan global DB ---
    orphaned = []
    registered_count = 0
    empty_count = 0

    with db.CursorDB(global_db_path) as cdb:
        all_keys = cdb.list_keys("composerData:")
        conv_counts = cdb.get_all_conv_header_counts()
        subagent_ids = cdb.get_subagent_composer_ids()
        for key in all_keys:
            cid = key.split(":", 1)[1]
            cd = cdb.get_json(key)
            if not cd:
                continue

            if cid in subagent_ids or db.is_subagent_composer(cid, cd):
                continue

            name = cd.get("name") or ""
            full = cd.get("fullConversationHeadersOnly") or []
            if full and conv_counts.get(cid):
                msgs = db.get_conversation_message_count(
                    cd, cdb.get_conv_header_chunks(cid)
                )
            else:
                msgs = len(full) or conv_counts.get(cid, 0)

            if cid in registered_ids:
                registered_count += 1
            elif msgs == 0 and not name:
                empty_count += 1
            else:
                best_ws = _find_best_workspace(cid, cd, cdb, ws_by_path)
                ws_label = None
                if best_ws:
                    ws_label = os.path.basename(best_ws["path"])
                    if best_ws.get("host"):
                        ws_label += f" ({best_ws['host']})"

                orphaned.append({
                    "composerId": cid,
                    "name": name or "Untitled",
                    "messageCount": msgs,
                    "createdAt": cd.get("createdAt", 0),
                    "lastUpdatedAt": cd.get("lastUpdatedAt") or cd.get("createdAt") or 0,
                    "likelyWorkspace": ws_label,
                })

    orphaned.sort(key=lambda x: x["messageCount"], reverse=True)

    daemon_audit = {
        "roots": [],
        "total_sessions": 0,
        "host_native": 0,
        "migrated_anchored": 0,
        "anchors_zero": 0,
        "anchors_zero_healable": 0,
        "anchors_zero_incomplete": 0,
        "anchors_zero_local_only": 0,
        "healable_cids": [],
        "incomplete_cids": [],
        "local_only_cids": [],
    }
    if global_db_path.exists():
        with db.CursorDB(global_db_path, direct_read_only=True) as daemon_cdb:
            daemon_audit = daemon.audit_daemon_sessions(daemon_cdb)

    return {
        "storage": storage,
        "total": len(all_keys),
        "registered": registered_count,
        "orphaned": orphaned,
        "empty": empty_count,
        "workspaces": workspace_summaries,
        "daemon": daemon_audit,
    }


def doctor_recover(
    composer_ids: Optional[list[str]] = None,
    force: bool = False,
) -> tuple[int, int]:
    """Re-register orphaned chats in the most appropriate workspace.

    For each orphaned chat, finds the best workspace by scanning all
    workspaces for matching project paths (using bubble entry file
    references and composerData context).

    Args:
        composer_ids: Specific IDs to recover, or None for all orphaned.
        force: Skip the Cursor-running check.

    Returns (recovered, failed).
    """
    if not force and is_cursor_running():
        print(
            "WARNING: Cursor is running. Close Cursor FIRST (Cmd+Q / quit),\n"
            "then run this command, then reopen Cursor.\n"
            "Use --force to override (not recommended).\n",
            file=sys.stderr,
        )
        return 0, 0

    global_db_path = paths.get_global_db_path()
    all_ws = paths.list_all_workspaces()

    # Build map: workspace path -> best workspace dir (newest first, already sorted)
    ws_by_path: dict[str, list[dict]] = {}
    for ws in all_ws:
        p = ws["path"]
        if p not in ws_by_path:
            ws_by_path[p] = []
        ws_by_path[p].append(ws)

    # Get the audit to find orphaned chats
    audit = doctor_audit()
    orphaned = audit["orphaned"]
    if composer_ids:
        orphaned = [o for o in orphaned if o["composerId"] in composer_ids]

    if not orphaned:
        print("No orphaned chats to recover.")
        return 0, 0

    recovered = 0
    failed = 0

    with db.CursorDB(global_db_path) as cdb:
        for chat in orphaned:
            cid = chat["composerId"]
            cd = cdb.get_json(f"composerData:{cid}")
            if not cd:
                failed += 1
                continue

            name = chat["name"]
            target_ws = _find_best_workspace(cid, cd, cdb, ws_by_path)

            if not target_ws:
                print(f"  No workspace found for: \"{name}\" ({cid[:12]}...)")
                failed += 1
                continue

            ws_dir = target_ws["workspace_dir"]
            ws_label = os.path.basename(target_ws["path"])
            if target_ws.get("host"):
                ws_label += f" ({target_ws['host']})"

            if _register_in_workspace(cid, cd, ws_dir):
                print(f"  Recovered: \"{name}\" → {ws_label}")
                recovered += 1
            else:
                print(f"  Failed: \"{name}\"")
                failed += 1

    return recovered, failed


def _find_best_workspace(
    composer_id: str,
    composer_data: dict,
    cdb: "db.CursorDB",
    ws_by_path: dict[str, list[dict]],
) -> Optional[dict]:
    """Find the best workspace to register an orphaned chat in.

    Strategy:
    1. Check bubble entries for file paths that match a workspace
    2. Check composerData context for workspace path hints
    3. Check selectedComposerIds in workspace DBs (ghost references)
    """
    # Strategy 1: scan a few bubble entries for file paths
    bubble_keys = cdb.list_keys(f"bubbleId:{composer_id}:")
    file_paths_seen: dict[str, int] = {}  # workspace path -> count

    for key in bubble_keys[:20]:
        val = cdb.get_item(key, table="cursorDiskKV")
        if not val:
            continue
        for ws_path in ws_by_path:
            if ws_path in val and len(ws_path) > 5:
                file_paths_seen[ws_path] = file_paths_seen.get(ws_path, 0) + 1

    if file_paths_seen:
        best_path = max(file_paths_seen, key=file_paths_seen.get)
        return ws_by_path[best_path][0]

    # Strategy 2: check composerData for path references
    cd_str = json.dumps(composer_data)
    for ws_path in ws_by_path:
        if ws_path in cd_str and len(ws_path) > 5:
            return ws_by_path[ws_path][0]

    # Strategy 3: check workspace DBs for ghost selectedComposerIds
    for ws_path, ws_list in ws_by_path.items():
        for ws in ws_list:
            ws_db_path = ws["workspace_dir"] / "state.vscdb"
            if not ws_db_path.exists():
                continue
            try:
                with db.CursorDB(ws_db_path) as ws_cdb:
                    data = ws_cdb.get_json("composer.composerData", table="ItemTable")
                    if data:
                        selected = data.get("selectedComposerIds", [])
                        if composer_id in selected:
                            return ws
            except Exception:
                continue

    return None


# ── Migration ─────────────────────────────────────────────────────────


def migrate_to_global_headers(
    dry_run: bool = False,
    force: bool = False,
) -> tuple[int, int]:
    """Migrate old chats into the Cursor 3.0 global composer.composerHeaders index.

    Scans all workspaces for chats that exist in the old format (allComposers,
    pane entries, selectedComposerIds) but are missing from the central
    composer.composerHeaders index. Adds them with the correct
    workspaceIdentifier so Cursor 3.0 can discover them natively.

    Args:
        dry_run: If True, only report what would be migrated without writing.
        force: Skip the Cursor-running check.

    Returns (migrated_count, already_present_count).
    """
    if not dry_run and not force and is_cursor_running():
        print(
            "WARNING: Cursor is running. Close Cursor FIRST (Cmd+Q / quit),\n"
            "then run this command, then reopen Cursor.\n"
            "Use --force to override (not recommended).\n",
            file=sys.stderr,
        )
        return 0, 0

    global_db_path = paths.get_global_db_path()
    if not global_db_path.exists():
        print("Global DB not found.", file=sys.stderr)
        return 0, 0

    # Read the current global headers
    global_cdb = db.CursorDB(global_db_path)
    try:
        use_table = global_cdb.has_table("composerHeaders")
        if use_table:
            existing_headers = global_cdb.get_composer_headers(include_subagents=True)
            headers = {"allComposers": existing_headers}
        else:
            headers = global_cdb.get_json("composer.composerHeaders", table="ItemTable")
            if headers is None:
                headers = {"allComposers": []}
    finally:
        global_cdb.close()

    existing_ids = {
        c.get("composerId") for c in headers.get("allComposers", [])
    }

    # Scan all workspaces for chats not in the global index
    all_ws = paths.list_all_workspaces()
    to_migrate: list[tuple] = []  # (entry_or_None, cid, ws_dir, ws_identifier)
    already_present = 0

    for ws in all_ws:
        ws_dir = ws["workspace_dir"]
        ws_db_path = ws_dir / "state.vscdb"
        if not ws_db_path.exists():
            continue

        local_ids: set[str] = set()
        local_metadata: dict[str, dict] = {}

        try:
            with db.CursorDB(ws_db_path) as cdb:
                data = cdb.get_json("composer.composerData", table="ItemTable")
                if not data:
                    continue

                for c in data.get("allComposers", []):
                    cid = c.get("composerId")
                    if cid:
                        local_ids.add(cid)
                        local_metadata[cid] = c

                for cid in data.get("selectedComposerIds", []):
                    if cid:
                        local_ids.add(cid)
                for cid in data.get("lastFocusedComposerIds", []):
                    if cid:
                        local_ids.add(cid)

                for key in cdb.list_keys(
                    "workbench.panel.composerChatViewPane.", table="ItemTable"
                ):
                    pane = cdb.get_json(key, table="ItemTable")
                    if isinstance(pane, dict):
                        for view_key in pane:
                            if ".view." in view_key:
                                cid = view_key.rsplit(".", 1)[-1]
                                if cid:
                                    local_ids.add(cid)
        except Exception:
            continue

        ws_identifier = _build_workspace_identifier(ws_dir)
        for cid in local_ids:
            if cid in existing_ids:
                already_present += 1
                continue

            entry = None
            if cid in local_metadata:
                entry = _build_composer_header_entry(cid, local_metadata[cid])

            to_migrate.append((entry, cid, ws_dir, ws_identifier))
            existing_ids.add(cid)

    if not to_migrate:
        print(f"All chats already in global index ({already_present} checked).")
        return 0, already_present

    # Fetch metadata from global DB for entries that need it, skip empty stubs
    final_entries: list[dict] = []
    with db.CursorDB(global_db_path) as read_cdb:
        conv_counts = read_cdb.get_all_conv_header_counts()
        for entry, cid, ws_dir, ws_identifier in to_migrate:
            if entry is None:
                cd = read_cdb.get_json(f"composerData:{cid}")
                if not cd:
                    continue
                full = cd.get("fullConversationHeadersOnly") or []
                msgs = len(full) or conv_counts.get(cid, 0)
                if msgs == 0 and not cd.get("name"):
                    continue
                entry = _build_composer_header_entry(cid, cd)

            entry["workspaceIdentifier"] = ws_identifier

            ws_label = os.path.basename(
                ws_identifier.get("uri", {}).get("fsPath", ws_dir.name)
            )
            name = entry.get("name", "")[:40] or "(unnamed)"

            if dry_run:
                print(f"  Would migrate: {cid[:12]}... \"{name}\" → {ws_label}")

            final_entries.append(entry)

    if not final_entries:
        print(f"No chats to migrate ({already_present} already present).")
        return 0, already_present

    if dry_run:
        print(f"\n{len(final_entries)} chat(s) would be migrated "
              f"({already_present} already present).")
        return len(final_entries), already_present

    backup_path = db.backup_db(global_db_path)
    print(f"Backed up global DB to {backup_path.name}")

    write_cdb = db.CursorDB(global_db_path)
    try:
        if use_table:
            write_cdb.upsert_composer_headers_batch(final_entries, bump_version=True)
        else:
            headers["allComposers"].extend(final_entries)
            write_cdb.write_json("composer.composerHeaders", headers, table="ItemTable")
    finally:
        write_cdb.close()
    paths.invalidate_headers_cache()

    print(f"Migrated {len(final_entries)} chat(s) to global index.")
    print("Restart Cursor to see them in the sidebar.")
    return len(final_entries), already_present


# ── Purge ─────────────────────────────────────────────────────────────


def list_all_chats_with_sizes() -> list[dict]:
    """List every chat in Cursor's global DB with approximate size info.

    Returns a list of dicts with:
      composerId, name, messageCount, keyCount, workspace_label, workspace_dir
    Sorted by keyCount descending (largest first).
    """
    global_db_path = paths.get_global_db_path()
    if not global_db_path.exists():
        return []

    # Build workspace mapping from global headers + old allComposers
    headers_map = paths._build_global_headers_map()
    ws_by_hash: dict[str, dict] = {}
    for ws in paths.list_all_workspaces():
        ws_by_hash[ws["workspace_dir"].name] = ws

    # Map composerId -> workspace label using global headers
    cid_to_ws: dict[str, str] = {}
    cid_to_ws_dir: dict[str, str] = {}
    for ws_hash, entries in headers_map.items():
        ws = ws_by_hash.get(ws_hash)
        if ws:
            label = os.path.basename(ws["path"])
            host = ws.get("host")
            if host:
                label += f" ({host})"
        else:
            label = ws_hash[:12]
        for e in entries:
            cid = e.get("composerId", "")
            cid_to_ws[cid] = label
            if ws:
                cid_to_ws_dir[cid] = str(ws["workspace_dir"])

    # Also build from old allComposers in workspace DBs
    for ws in ws_by_hash.values():
        ws_db = ws["workspace_dir"] / "state.vscdb"
        if not ws_db.exists():
            continue
        try:
            with db.CursorDB(ws_db) as cdb:
                data = cdb.get_json("composer.composerData", table="ItemTable")
                if data:
                    for c in data.get("allComposers", []):
                        cid = c.get("composerId", "")
                        if cid and cid not in cid_to_ws:
                            label = os.path.basename(ws["path"])
                            host = ws.get("host")
                            if host:
                                label += f" ({host})"
                            cid_to_ws[cid] = label
                            cid_to_ws_dir[cid] = str(ws["workspace_dir"])
        except Exception:
            continue

    # Scan global DB for all chats — use efficient grouped counting
    results = []
    with db.CursorDB(global_db_path) as gcdb:
        # Two efficient grouped queries instead of N individual ones
        print("  Counting bubble entries...")
        bubble_counts = gcdb.count_keys_by_chat_prefix("bubbleId")
        print("  Counting checkpoint entries...")
        checkpoint_counts = gcdb.count_keys_by_chat_prefix("checkpointId")
        conv_counts = gcdb.get_all_conv_header_counts()

        print("  Reading chat metadata...")
        all_cd_keys = gcdb.list_keys("composerData:")

        for key in all_cd_keys:
            cid = key.split(":", 1)[1]
            cd = gcdb.get_json(key)
            if not cd:
                continue
            full = cd.get("fullConversationHeadersOnly") or []
            if full and conv_counts.get(cid):
                msgs = db.get_conversation_message_count(
                    cd, gcdb.get_conv_header_chunks(cid)
                )
            else:
                msgs = len(full) or conv_counts.get(cid, 0)
            name = cd.get("name", "")
            bubble_count = bubble_counts.get(cid, 0)
            checkpoint_count = checkpoint_counts.get(cid, 0)
            key_count = 1 + bubble_count + checkpoint_count

            results.append({
                "composerId": cid,
                "name": name,
                "messageCount": msgs,
                "keyCount": key_count,
                "bubbleCount": bubble_count,
                "checkpointCount": checkpoint_count,
                "workspace_label": cid_to_ws.get(cid, "unknown"),
                "workspace_dir": cid_to_ws_dir.get(cid, ""),
            })

    results.sort(key=lambda x: x["keyCount"], reverse=True)
    return results


def purge_chats(
    composer_ids: list[str],
    force: bool = False,
) -> tuple[int, int]:
    """Delete chats and all their data from Cursor's databases.

    Removes from the global DB: composerData, bubbleId, checkpointId,
    and messageRequestContext entries. Also removes from
    composer.composerHeaders (3.0+) and workspace allComposers (2.x).

    Args:
        composer_ids: List of composer IDs to delete.
        force: Skip the Cursor-running check.

    Returns (deleted_count, keys_removed).
    """
    if not force and is_cursor_running():
        print(
            "WARNING: Cursor is running. Close Cursor FIRST (Cmd+Q / quit),\n"
            "then run this command, then reopen Cursor.\n"
            "Use --force to override (not recommended).\n",
            file=sys.stderr,
        )
        return 0, 0

    if not composer_ids:
        return 0, 0

    global_db_path = paths.get_global_db_path()
    if not global_db_path.exists():
        return 0, 0

    backup_path = db.backup_db(global_db_path)
    print(f"  Backed up global DB to {backup_path.name}")

    cid_set = set(composer_ids)
    total_keys = 0

    # Delete from global DB (cursorDiskKV)
    write_cdb = db.CursorDB(global_db_path)
    try:
        for cid in composer_ids:
            keys_deleted = 0
            keys_deleted += write_cdb.delete_keys([f"composerData:{cid}"])
            keys_deleted += write_cdb.delete_keys_by_prefix(f"bubbleId:{cid}:")
            keys_deleted += write_cdb.delete_keys_by_prefix(f"checkpointId:{cid}:")
            keys_deleted += write_cdb.delete_keys_by_prefix(f"messageRequestContext:{cid}:")
            keys_deleted += write_cdb.delete_keys_by_prefix(f"composerConvHeaders:{cid}:")
            total_keys += keys_deleted

        if write_cdb.has_table("composerHeaders"):
            write_cdb.delete_composer_headers(composer_ids, bump_version=True)

        # Remove from composer.composerHeaders (global DB, ItemTable)
        headers = write_cdb.get_json("composer.composerHeaders", table="ItemTable")
        if headers and "allComposers" in headers:
            before = len(headers["allComposers"])
            headers["allComposers"] = [
                c for c in headers["allComposers"]
                if c.get("composerId") not in cid_set
            ]
            if len(headers["allComposers"]) < before:
                write_cdb.write_json(
                    "composer.composerHeaders", headers, table="ItemTable"
                )
    finally:
        write_cdb.close()

    paths.invalidate_headers_cache()

    # Remove from workspace DBs (allComposers + selectedComposerIds)
    for ws in paths.list_all_workspaces():
        ws_db_path = ws["workspace_dir"] / "state.vscdb"
        if not ws_db_path.exists():
            continue
        try:
            ws_cdb = db.CursorDB(ws_db_path)
            try:
                data = ws_cdb.get_json("composer.composerData", table="ItemTable")
                if not data:
                    continue
                changed = False

                if "allComposers" in data:
                    before = len(data["allComposers"])
                    data["allComposers"] = [
                        c for c in data["allComposers"]
                        if c.get("composerId") not in cid_set
                    ]
                    if len(data["allComposers"]) < before:
                        changed = True

                for list_key in ("selectedComposerIds", "lastFocusedComposerIds"):
                    if list_key in data:
                        before = len(data[list_key])
                        data[list_key] = [
                            c for c in data[list_key] if c not in cid_set
                        ]
                        if len(data[list_key]) < before:
                            changed = True

                if changed:
                    ws_cdb.write_json(
                        "composer.composerData", data, table="ItemTable"
                    )
            finally:
                ws_cdb.close()
        except Exception:
            continue

    daemon.reconcile_daemon_sessions(composer_ids, purge_all_keys=True)
    return len(composer_ids), total_keys
