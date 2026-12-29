"""Tests for agent-host-daemon CAS export, import, repair, and doctor."""

from __future__ import annotations

import base64
import gzip
import hashlib
import io
import json
import os
import signal
import sqlite3
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from cursor_saves import cas, cli, daemon, db, export, importer, paths


COMPOSER_HEADERS_DDL = """
CREATE TABLE composerHeaders (
    composerId TEXT PRIMARY KEY,
    workspaceId TEXT,
    createdAt INTEGER,
    lastUpdatedAt INTEGER,
    isArchived INTEGER,
    isSubagent INTEGER,
    recency INTEGER,
    checkpointAt INTEGER,
    subagentTypeName TEXT,
    value TEXT
);
"""


def _connect(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    conn.execute("CREATE TABLE IF NOT EXISTS ItemTable (key TEXT UNIQUE, value BLOB)")
    conn.execute("CREATE TABLE IF NOT EXISTS cursorDiskKV (key TEXT UNIQUE, value BLOB)")
    return conn


def create_cursor_335_db(db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = _connect(db_path)
    conn.executescript(COMPOSER_HEADERS_DDL)
    conn.execute(
        "INSERT OR REPLACE INTO cursorDiskKV (key, value) VALUES (?, ?)",
        ("composer.composerHeaders.migratedToTable", "1"),
    )
    conn.commit()
    conn.close()


def create_workspace_db(db_path: Path, selected_ids: list[str] | None = None) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = _connect(db_path)
    payload = {
        "selectedComposerIds": list(selected_ids or []),
        "hasMigratedComposerData": True,
        "hasMigratedMultipleComposers": True,
    }
    conn.execute(
        "INSERT OR REPLACE INTO ItemTable (key, value) VALUES (?, ?)",
        ("composer.composerData", json.dumps(payload, separators=(",", ":"))),
    )
    conn.commit()
    conn.close()


def put_kv(db_path: Path, key: str, value, table: str = "cursorDiskKV") -> None:
    conn = sqlite3.connect(str(db_path))
    raw = value if isinstance(value, (str, bytes)) else json.dumps(value, separators=(",", ":"))
    conn.execute(
        f"INSERT OR REPLACE INTO {table} (key, value) VALUES (?, ?)",
        (key, raw),
    )
    conn.commit()
    conn.close()


def get_kv(db_path: Path, key: str, table: str = "cursorDiskKV"):
    conn = sqlite3.connect(str(db_path))
    row = conn.execute(f"SELECT value FROM {table} WHERE key = ?", (key,)).fetchone()
    conn.close()
    if row is None:
        return None
    val = row[0]
    if isinstance(val, bytes):
        try:
            return json.loads(val.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return val
    try:
        return json.loads(val)
    except (json.JSONDecodeError, TypeError):
        return val


def insert_composer_header_row(db_path: Path, composer_id: str, workspace_id: str, entry: dict) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        INSERT OR REPLACE INTO composerHeaders (
            composerId, workspaceId, createdAt, lastUpdatedAt, isArchived,
            isSubagent, recency, checkpointAt, subagentTypeName, value
        ) VALUES (?, ?, ?, ?, 0, 0, ?, NULL, '', ?)
        """,
        (
            composer_id,
            workspace_id,
            entry.get("createdAt"),
            entry.get("lastUpdatedAt"),
            entry.get("lastUpdatedAt") or 0,
            json.dumps(entry, separators=(",", ":")),
        ),
    )
    conn.commit()
    conn.close()


def linux_workspace_id(project_path: str) -> str:
    norm_path = os.path.normpath(project_path)
    st = os.stat(norm_path)
    return hashlib.md5((norm_path + str(st.st_ino)).encode("utf-8")).hexdigest()


def make_workspace(ws_storage: Path, ws_id: str, project_path: str, selected_ids=None) -> Path:
    ws_dir = ws_storage / ws_id
    ws_dir.mkdir(parents=True, exist_ok=True)
    (ws_dir / "workspace.json").write_text(
        json.dumps({"folder": "file://" + os.path.normpath(project_path)})
    )
    create_workspace_db(ws_dir / "state.vscdb", selected_ids=selected_ids)
    return ws_dir


def header_chunk(bubble_ids: list[str]) -> list[dict]:
    return [
        {"bubbleId": bid, "type": 1, "createdAt": 1000 + i}
        for i, bid in enumerate(bubble_ids)
    ]


def _varint(value: int) -> bytes:
    out = bytearray()
    while value > 0x7F:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value & 0x7F)
    return bytes(out)


def pb_bytes(field_no: int, payload: bytes) -> bytes:
    return _varint((field_no << 3) | 2) + _varint(len(payload)) + payload


def blob_id(seed: int) -> bytes:
    return bytes([seed & 0xFF]) * 32


def encode_state(raw: bytes) -> str:
    return "~" + base64.b64encode(raw).decode("ascii")


class NestedCasFixture:
    def __init__(self) -> None:
        self.prompt = blob_id(1)
        self.turn = blob_id(2)
        self.agent = blob_id(3)
        self.user = blob_id(4)
        self.nested_state = blob_id(5)
        self.leaf = blob_id(6)
        self.step = blob_id(7)
        self.truncated = blob_id(8)
        self.original_step = blob_id(9)
        self.decoy = blob_id(10)
        self.user_uuid = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

        self.blobs = {
            self.prompt.hex(): b'{"text":"hello"}',
            self.leaf.hex(): b'{"leaf":true}',
            self.nested_state.hex(): pb_bytes(1, self.leaf),
            self.user.hex(): (
                pb_bytes(1, b"hello from user")
                + pb_bytes(2, self.user_uuid.encode("ascii"))
                + pb_bytes(10, self.nested_state)
                + pb_bytes(3, self.decoy)
            ),
            self.original_step.hex(): pb_bytes(1, b"original-step"),
            self.step.hex(): (
                pb_bytes(1, b"user-github-search_pull_requests")
                + pb_bytes(2, pb_bytes(34, pb_bytes(1, self.original_step)))
            ),
            self.agent.hex(): pb_bytes(1, self.user) + pb_bytes(2, self.step),
            self.turn.hex(): pb_bytes(1, self.agent),
        }
        self.state_bytes = pb_bytes(1, self.prompt) + pb_bytes(8, self.turn)
        self.conversation_state = encode_state(self.state_bytes)

    def lookup(self, blob_hex: str):
        return self.blobs.get(blob_hex)


def create_session_sqlite(session_dir: Path, *, anchors=None, blobs=None, extra_item=None) -> None:
    session_dir.mkdir(parents=True, exist_ok=True)
    db_path = session_dir / "session.sqlite"
    conn = _connect(db_path)
    if anchors is not None:
        conn.execute(
            "INSERT OR REPLACE INTO ItemTable (key, value) VALUES (?, ?)",
            ("agentHost:legacyMigration", json.dumps({"anchors": anchors})),
        )
    if extra_item:
        for key, value in extra_item.items():
            conn.execute(
                "INSERT OR REPLACE INTO ItemTable (key, value) VALUES (?, ?)",
                (key, value),
            )
    for blob_hex, payload in (blobs or {}).items():
        conn.execute(
            "INSERT OR REPLACE INTO cursorDiskKV (key, value) VALUES (?, ?)",
            (f"agentKv:blob:{blob_hex}", payload),
        )
    conn.commit()
    conn.close()


def create_data_sqlite(daemon_root: Path, keys: list[tuple[str, str, str]]) -> None:
    db_path = daemon_root / "data.sqlite"
    conn = _connect(db_path)
    for table, key, value in keys:
        conn.execute(
            f"INSERT OR REPLACE INTO {table} (key, value) VALUES (?, ?)",
            (key, value),
        )
    conn.commit()
    conn.close()


class AgentHostDaemonTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.user_dir = self.root / "Cursor" / "User"
        self.global_db = self.user_dir / "globalStorage" / "state.vscdb"
        self.ws_storage = self.user_dir / "workspaceStorage"
        self.ws_storage.mkdir(parents=True)
        self.snapshots_dir = self.root / "snapshots"
        self.snapshots_dir.mkdir()
        self.project_dir = self.root / "project"
        self.project_dir.mkdir()
        self.project_path = str(self.project_dir)
        self.pull_state_path = self.root / "config" / "pull_state.json"
        self.daemon_root = self.root / "agent-host-daemon"
        self.daemon_root.mkdir()
        (self.daemon_root / "sessions").mkdir()
        self.ws_id = linux_workspace_id(self.project_path)
        self.ws_dir = make_workspace(self.ws_storage, self.ws_id, self.project_path)
        create_cursor_335_db(self.global_db)

        self._patches = [
            patch.object(paths, "get_global_db_path", return_value=self.global_db),
            patch.object(paths, "get_workspace_storage_dir", return_value=self.ws_storage),
            patch.object(paths, "get_snapshots_dir", return_value=self.snapshots_dir),
            patch.object(paths, "get_pull_state_path", return_value=self.pull_state_path),
            patch.object(paths, "get_machine_id", return_value="test-machine"),
            patch.object(paths, "get_agent_daemon_roots", return_value=[self.daemon_root]),
            patch.object(importer, "is_cursor_running", return_value=False),
            patch.object(cli, "is_cursor_running", return_value=False),
        ]
        for item in self._patches:
            item.start()
        paths.invalidate_headers_cache()

    def tearDown(self):
        paths.invalidate_headers_cache()
        for item in self._patches:
            item.stop()
        self._tmp.cleanup()

    def _seed_chat(self, composer_id: str, fixture: NestedCasFixture, *, last_updated_at=1_700_000_000_000, daemon_sync=False, omit_blobs=None):
        omit = set(omit_blobs or [])
        bubble_id = "b1"
        composer_data = {
            "composerId": composer_id,
            "name": "Daemon chat",
            "createdAt": 1_699_000_000_000,
            "lastUpdatedAt": last_updated_at,
            "fullConversationHeadersOnly": [{"bubbleId": bubble_id, "type": 1}],
            "unifiedMode": "agent",
            "conversationState": fixture.conversation_state,
            "workspaceIdentifier": {"id": self.ws_id},
        }
        if daemon_sync:
            composer_data["daemonSync"] = {"daemon": "daemon", "host": ""}
        put_kv(self.global_db, f"composerData:{composer_id}", composer_data)
        put_kv(
            self.global_db,
            f"bubbleId:{composer_id}:{bubble_id}",
            {"text": "hello from user", "bubbleId": bubble_id, "type": 1},
        )
        put_kv(
            self.global_db,
            f"composerConvHeaders:{composer_id}:000000",
            header_chunk([bubble_id]),
        )
        for blob_hex, payload in fixture.blobs.items():
            if blob_hex not in omit:
                put_kv(self.global_db, f"agentKv:blob:{blob_hex}", payload)
        entry = {
            "composerId": composer_id,
            "name": "Daemon chat",
            "createdAt": 1_699_000_000_000,
            "lastUpdatedAt": last_updated_at,
            "workspaceIdentifier": {"id": self.ws_id},
        }
        insert_composer_header_row(self.global_db, composer_id, self.ws_id, entry)
        create_workspace_db(self.ws_dir / "state.vscdb", selected_ids=[composer_id])
        return composer_data

    def _write_session(self, composer_id: str, *, origin: str, updated_at_ms: int, anchors=None, blobs=None):
        session_dir = self.daemon_root / "sessions" / composer_id
        session_dir.mkdir(parents=True, exist_ok=True)
        (session_dir / "meta.json").write_text(
            json.dumps(
                {
                    "composerId": composer_id,
                    "origin": origin,
                    "updatedAtMs": updated_at_ms,
                }
            )
        )
        create_session_sqlite(session_dir, anchors=anchors, blobs=blobs)
        return session_dir

    def _write_snapshot(self, composer_id: str, snapshot: dict, meta: dict) -> Path:
        project_id = paths.get_project_identifier(self.project_path)
        project_dir = self.snapshots_dir / project_id
        project_dir.mkdir(parents=True, exist_ok=True)
        raw = json.dumps(snapshot, ensure_ascii=False).encode("utf-8")
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
            gz.write(raw)
        snap_path = project_dir / f"{composer_id}.json.gz"
        snap_path.write_bytes(buf.getvalue())
        (project_dir / f"{composer_id}.meta.json").write_text(json.dumps(meta, indent=2))
        return snap_path


class TestCursorUiCmdline(AgentHostDaemonTestCase):
    def test_linux_and_macos_cursor_ui_detection(self):
        positives = [
            "/usr/share/cursor/cursor",
            "/usr/share/cursor/cursor /var/mnt/Storage/Git/Active-Projects/cursaves",
            "/opt/Cursor/cursor",
            "Cursor-3.36.4.AppImage",
            "/Applications/Cursor.app/Contents/MacOS/Cursor",
        ]
        for cmdline in positives:
            self.assertTrue(importer._is_cursor_ui_cmdline(cmdline), cmdline)
        self.assertTrue(
            importer._is_cursor_ui_cmdline(
                "/usr/share/cursor/cursor /var/mnt/Storage/Git/Active-Projects/cursaves"
            )
        )
        negatives = [
            "/usr/share/cursor/cursor --type=renderer",
            "/usr/share/cursor/cursor --type=zygote",
            "grok-agents",
            "/usr/share/cursor/resources/app/resources/helpers/node",
            "agent-host-daemon",
            "cursorsandbox",
            "chrome_crashpad_handler",
            "/Applications/Cursor.app/Contents/Frameworks/Cursor Helper.app/Contents/MacOS/Cursor Helper",
            "python3 -m cursor_saves.cli pull",
        ]
        for cmdline in negatives:
            self.assertFalse(importer._is_cursor_ui_cmdline(cmdline), cmdline)


class TestDaemonPidAndReconcile(AgentHostDaemonTestCase):
    def test_pid_validation_and_safe_reconcile_skips(self):
        cid = "11111111-1111-1111-1111-111111111111"
        session_dir = self._write_session(
            cid, origin="migrated-from-renderer-cas", updated_at_ms=10, anchors=0
        )
        (self.daemon_root / "molten-daemon.pid").write_text("4242 uuid/1\n")
        (self.daemon_root / "daemon.json").write_text(json.dumps({"pid": 4242}))

        with patch.object(daemon, "_linux_comm", return_value=None), patch.object(
            daemon, "_get_process_argv", return_value=["python3", "recycled.py"]
        ):
            self.assertFalse(daemon._is_pid_agent_daemon(4242))
        with patch.object(daemon, "_linux_comm", return_value=None), patch.object(
            daemon, "_get_process_argv", return_value=["/usr/bin/grok-agents"]
        ):
            self.assertTrue(daemon._is_pid_agent_daemon(4242))

        killed = []

        def fake_kill(pid, sig):
            killed.append((pid, sig))

        with patch.object(daemon, "_is_pid_agent_daemon", side_effect=lambda pid: pid == 4242), patch.object(
            daemon.os, "kill", side_effect=fake_kill
        ), patch.object(daemon, "_pid_alive", return_value=False):
            self.assertTrue(daemon.stop_agent_daemon(self.daemon_root, timeout_s=0.2))
        self.assertEqual(killed, [(4242, signal.SIGTERM)])

        result = daemon.reconcile_daemon_sessions(
            [cid],
            daemon_roots=[self.daemon_root],
            is_cursor_open=lambda: True,
        )
        self.assertTrue(result.skipped_cursor_running)
        self.assertIn(cid, result.failed_cids)
        self.assertTrue(session_dir.is_dir())

        with patch.object(daemon, "stop_agent_daemon", return_value=False):
            result = daemon.reconcile_daemon_sessions(
                [cid],
                daemon_roots=[self.daemon_root],
                is_cursor_open=lambda: False,
            )
        self.assertTrue(result.skipped_daemon_alive)
        self.assertIn(cid, result.failed_cids)
        self.assertTrue(session_dir.is_dir())

        empty = daemon.reconcile_daemon_sessions(
            ["missing-cid"],
            daemon_roots=[self.daemon_root],
            is_cursor_open=lambda: False,
        )
        self.assertEqual(empty.evicted, [])
        self.assertIn("missing-cid", empty.failed_cids)
        self.assertTrue(any("invalid session id" in err for err in empty.errors))


class TestRecursiveCasAndExport(AgentHostDaemonTestCase):
    def test_recursive_export_session_fallback_and_completeness(self):
        fixture = NestedCasFixture()
        cid = "22222222-2222-2222-2222-222222222222"
        omitted = {fixture.leaf.hex()}
        self._seed_chat(cid, fixture, last_updated_at=1_700_000_000_000, omit_blobs=omitted)
        self._write_session(
            cid,
            origin="host-native",
            updated_at_ms=1_700_000_900_000,
            blobs={fixture.leaf.hex(): fixture.blobs[fixture.leaf.hex()]},
        )

        lookup = fixture.lookup
        status = cas.check_blob_closure_complete(
            {"conversationState": fixture.conversation_state}, lookup
        )
        self.assertTrue(status.is_complete)
        rec = cas.extract_recursive_agent_blobs(
            {"conversationState": fixture.conversation_state}, lookup
        )
        self.assertEqual(set(rec), set(fixture.blobs) - {fixture.decoy.hex()})

        missing_user = dict(fixture.blobs)
        missing_user.pop(fixture.user.hex())
        status_missing_user = cas.check_blob_closure_complete(
            {"conversationState": fixture.conversation_state},
            missing_user.get,
        )
        self.assertFalse(status_missing_user.is_complete)
        self.assertTrue(status_missing_user.lacks_turn_or_user)
        self.assertIn(fixture.user.hex(), status_missing_user.missing_ids)

        missing_nested = dict(fixture.blobs)
        missing_nested.pop(fixture.nested_state.hex())
        status_nested = cas.check_blob_closure_complete(
            {"conversationState": fixture.conversation_state},
            missing_nested.get,
        )
        self.assertIn(fixture.nested_state.hex(), status_nested.missing_ids)

        ascii_step = b"user-github-search_pull_requests".hex()
        self.assertNotIn(ascii_step, status.missing_ids)
        self.assertNotIn(ascii_step, rec)

        missing_original = dict(fixture.blobs)
        missing_original.pop(fixture.original_step.hex())
        status_original = cas.check_blob_closure_complete(
            {"conversationState": fixture.conversation_state},
            missing_original.get,
        )
        self.assertIn(fixture.original_step.hex(), status_original.missing_ids)
        self.assertNotIn(ascii_step, status_original.missing_ids)
        self.assertNotIn(fixture.decoy.hex(), status_original.missing_ids)
        self.assertTrue(status.is_complete)

        snapshot = export.export_conversation(self.project_path, cid)
        self.assertIsNotNone(snapshot)
        for blob_hex in fixture.blobs:
            if blob_hex == fixture.decoy.hex():
                continue
            self.assertIn(blob_hex, snapshot["agentBlobs"])
        saved = export.save_snapshot(snapshot, self.snapshots_dir)
        meta = json.loads((saved.parent / f"{cid}.meta.json").read_text())
        self.assertEqual(meta["blobClosureVersion"], 2)
        self.assertEqual(meta["agentBlobCount"], len(snapshot["agentBlobs"]))
        self.assertEqual(meta["lastUpdatedAt"], 1_700_000_900_000)


class TestDirtyUpgradeAndTimestamps(AgentHostDaemonTestCase):
    def test_legacy_upgrade_gate_and_host_native_parity(self):
        fixture = NestedCasFixture()
        cid = "33333333-3333-3333-3333-333333333333"
        self._seed_chat(cid, fixture, last_updated_at=1_700_000_000_000)
        project_dir = self.snapshots_dir / paths.get_project_identifier(self.project_path)
        project_dir.mkdir(parents=True, exist_ok=True)
        (project_dir / f"{cid}.json.gz").write_bytes(b"placeholder")
        meta = {
            "composerId": cid,
            "messageCount": 1,
            "lastUpdatedAt": 1_700_000_000_000,
            "exportedAt": "2026-01-01T00:00:00+00:00",
        }
        (project_dir / f"{cid}.meta.json").write_text(json.dumps(meta))

        with db.CursorDB(self.global_db) as cdb:
            dirty, reason = importer.evaluate_conversation_dirty(cid, project_dir, cdb)
        self.assertTrue(dirty)
        self.assertEqual(reason, "blob_closure_upgrade")

        put_kv(
            self.global_db,
            f"agentKv:blob:{fixture.leaf.hex()}",
            None,
        )
        conn = sqlite3.connect(str(self.global_db))
        conn.execute(
            "DELETE FROM cursorDiskKV WHERE key = ?",
            (f"agentKv:blob:{fixture.leaf.hex()}",),
        )
        conn.commit()
        conn.close()
        with db.CursorDB(self.global_db) as cdb:
            dirty, reason = importer.evaluate_conversation_dirty(cid, project_dir, cdb)
        self.assertFalse(dirty)
        self.assertEqual(reason, "up_to_date")

        put_kv(self.global_db, f"agentKv:blob:{fixture.leaf.hex()}", fixture.blobs[fixture.leaf.hex()])
        meta["blobClosureVersion"] = 2
        (project_dir / f"{cid}.meta.json").write_text(json.dumps(meta))
        with patch.object(cas, "check_blob_closure_complete", side_effect=AssertionError("traversed")):
            with db.CursorDB(self.global_db) as cdb:
                dirty, reason = importer.evaluate_conversation_dirty(cid, project_dir, cdb)
        self.assertFalse(dirty)
        self.assertEqual(reason, "up_to_date")

        host_id = "34343434-3434-3434-3434-343434343434"
        self._seed_chat(host_id, fixture, last_updated_at=None)
        self._write_session(
            host_id,
            origin="host-native",
            updated_at_ms=1_700_000_800_000,
        )
        host_dir = project_dir
        (host_dir / f"{host_id}.json.gz").write_bytes(b"placeholder")
        (host_dir / f"{host_id}.meta.json").write_text(
            json.dumps(
                {
                    "composerId": host_id,
                    "messageCount": 1,
                    "lastUpdatedAt": 1_700_000_000_000,
                    "blobClosureVersion": 2,
                }
            )
        )
        with db.CursorDB(self.global_db) as cdb:
            dirty, reason = importer.evaluate_conversation_dirty(host_id, host_dir, cdb)
        self.assertTrue(dirty)
        self.assertEqual(reason, "updated")

        snapshot = export.export_conversation(self.project_path, host_id)
        saved = export.save_snapshot(snapshot, self.snapshots_dir)
        saved_meta = json.loads((saved.parent / f"{host_id}.meta.json").read_text())
        self.assertEqual(saved_meta["lastUpdatedAt"], 1_700_000_800_000)
        with db.CursorDB(self.global_db) as cdb:
            dirty, reason = importer.evaluate_conversation_dirty(
                host_id, saved.parent, cdb
            )
        self.assertFalse(dirty)
        self.assertEqual(reason, "up_to_date")


class TestDaemonAwareConflict(AgentHostDaemonTestCase):
    def test_conflict_protects_host_native_and_allows_anchors_zero_heal(self):
        fixture = NestedCasFixture()
        cid = "44444444-4444-4444-4444-444444444444"
        self._seed_chat(cid, fixture)
        self._write_session(
            cid,
            origin="host-native",
            updated_at_ms=1_700_000_010_000,
        )
        result = importer._check_conflict(
            self.global_db,
            cid,
            {"b1"},
            incoming_header_ids={"b1"},
            incoming_last_updated_at=1_700_000_000_000,
        )
        self.assertEqual(result, "local_ahead")
        self.assertTrue((self.daemon_root / "sessions" / cid).is_dir())

        local_id = "45454545-4545-4545-4545-454545454545"
        self._seed_chat(local_id, fixture)
        extra_uuid = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
        extra_user = blob_id(20)
        self._write_session(
            local_id,
            origin="host-native",
            updated_at_ms=1_700_000_000_000,
            blobs={
                extra_user.hex(): pb_bytes(1, b"local only turn")
                + pb_bytes(2, extra_uuid.encode("ascii"))
            },
        )
        result = importer._check_conflict(
            self.global_db,
            local_id,
            {"b1"},
            incoming_header_ids={"b1"},
            incoming_last_updated_at=1_700_000_000_000,
        )
        self.assertEqual(result, "local_ahead")

        heal_id = "46464646-4646-4646-4646-464646464646"
        self._seed_chat(heal_id, fixture)
        self._write_session(
            heal_id,
            origin="migrated-from-renderer-cas",
            updated_at_ms=1_700_000_050_000,
            anchors=0,
        )
        result = importer._check_conflict(
            self.global_db,
            heal_id,
            {"b1"},
            incoming_header_ids={"b1"},
            incoming_last_updated_at=1_700_000_000_000,
        )
        self.assertEqual(result, "identical")


class TestPullBackfillAndLedger(AgentHostDaemonTestCase):
    def test_pull_backfill_evict_rollback_and_path1_fast_skip(self):
        fixture = NestedCasFixture()
        cid = "55555555-5555-5555-5555-555555555555"
        omitted = {fixture.leaf.hex(), fixture.nested_state.hex()}
        self._seed_chat(cid, fixture, daemon_sync=True, omit_blobs=omitted)
        self._write_session(
            cid,
            origin="migrated-from-renderer-cas",
            updated_at_ms=1_700_000_000_000,
            anchors=0,
        )
        create_data_sqlite(
            self.daemon_root,
            [("ItemTable", f"agentHostDaemon:execConfig:{cid}", "{}")],
        )
        snapshot = {
            "version": 3,
            "exportedAt": "2026-01-01T00:00:00+00:00",
            "sourceMachine": "remote-machine",
            "sourceProjectPath": self.project_path,
            "projectIdentifier": paths.get_project_identifier(self.project_path),
            "composerId": cid,
            "composerData": {
                "composerId": cid,
                "name": "Daemon chat",
                "createdAt": 1_699_000_000_000,
                "lastUpdatedAt": 1_700_000_000_000,
                "fullConversationHeadersOnly": [{"bubbleId": "b1", "type": 1}],
                "conversationState": fixture.conversation_state,
                "daemonSync": {"daemon": "daemon", "host": ""},
            },
            "bubbleEntries": {"b1": {"text": "hello from user", "bubbleId": "b1", "type": 1}},
            "checkpoints": {},
            "contentBlobs": {},
            "messageContexts": {},
            "convHeaders": {"000000": header_chunk(["b1"])},
            "agentBlobs": {
                blob_hex: base64.b64encode(payload).decode("ascii")
                for blob_hex, payload in fixture.blobs.items()
                if blob_hex != fixture.decoy.hex()
            },
        }
        meta = {
            "composerId": cid,
            "name": "Daemon chat",
            "messageCount": 1,
            "exportedAt": snapshot["exportedAt"],
            "sourceMachine": "remote-machine",
            "version": 3,
            "lastUpdatedAt": 1_700_000_000_000,
            "blobClosureVersion": 2,
            "agentBlobCount": len(snapshot["agentBlobs"]),
        }
        self._write_snapshot(cid, snapshot, meta)

        stop_calls = {"n": 0}
        backup_calls = {"n": 0}
        orig_stop = daemon.stop_agent_daemon
        orig_backup = db.backup_db

        def counting_stop(*args, **kwargs):
            stop_calls["n"] += 1
            return orig_stop(*args, **kwargs)

        def counting_backup(path, keep=2):
            if Path(path).name == "data.sqlite":
                backup_calls["n"] += 1
            return orig_backup(path, keep=keep)

        with patch.object(daemon, "stop_agent_daemon", side_effect=counting_stop), patch.object(
            db, "backup_db", side_effect=counting_backup
        ), patch("sys.stdout"), patch("sys.stderr"):
            success, failure, _repos = importer.import_projects_batch(
                [(self.snapshots_dir / paths.get_project_identifier(self.project_path), self.project_path)],
                force=False,
            )
        self.assertEqual(failure, 0)
        self.assertGreaterEqual(success, 1)
        self.assertIsNotNone(get_kv(self.global_db, f"agentKv:blob:{fixture.leaf.hex()}"))
        local = get_kv(self.global_db, f"composerData:{cid}")
        self.assertNotIn("daemonSync", local)
        self.assertFalse((self.daemon_root / "sessions" / cid).exists())
        self.assertIsNone(
            get_kv(self.daemon_root / "data.sqlite", f"agentHostDaemon:execConfig:{cid}", table="ItemTable")
        )
        self.assertEqual(stop_calls["n"], 1)
        self.assertEqual(backup_calls["n"], 1)
        state = json.loads(self.pull_state_path.read_text())
        self.assertTrue(state.get("verified"))

        snap_path = (
            self.snapshots_dir
            / paths.get_project_identifier(self.project_path)
            / f"{cid}.json.gz"
        )
        with db.CursorDB(self.global_db) as read_cdb, patch.object(
            daemon, "get_daemon_session_updated_at_ms", side_effect=AssertionError("stat")
        ), patch.object(
            daemon, "is_session_anchors_zero", side_effect=AssertionError("sqlite")
        ), patch.object(
            daemon, "read_session_meta", side_effect=AssertionError("meta")
        ):
            skipped = importer._can_fast_skip_snapshot(
                snap_path,
                self.ws_dir,
                read_cdb,
                pull_state=state,
                ws_reg_state=({"selectedComposerIds": [cid]}, {cid}),
            )
        self.assertTrue(skipped)

        fail_id = "56565656-5656-5656-5656-565656565656"
        self._seed_chat(fail_id, fixture, daemon_sync=True)
        self._write_session(
            fail_id,
            origin="migrated-from-renderer-cas",
            updated_at_ms=1_700_000_000_000,
            anchors=0,
        )
        fail_snap = dict(snapshot)
        fail_snap["composerId"] = fail_id
        fail_snap["composerData"] = dict(snapshot["composerData"])
        fail_snap["composerData"]["composerId"] = fail_id
        fail_meta = dict(meta)
        fail_meta["composerId"] = fail_id
        self._write_snapshot(fail_id, fail_snap, fail_meta)
        self.pull_state_path.write_text('{"version":1,"verified":{}}')

        fake_result = daemon.DaemonReconcileResult(
            failed_cids=[fail_id],
            skipped_cursor_running=True,
        )
        with patch.object(daemon, "reconcile_daemon_sessions", return_value=fake_result), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            importer.import_projects_batch(
                [(self.snapshots_dir / paths.get_project_identifier(self.project_path), self.project_path)],
                force=True,
            )
        rolled = json.loads(self.pull_state_path.read_text())
        verified = rolled.get("verified") or {}
        self.assertFalse(any(fail_id in key for key in verified))

        diverged_id = "57575757-5757-5757-5757-575757575757"
        self._seed_chat(diverged_id, fixture)
        put_kv(
            self.global_db,
            f"bubbleId:{diverged_id}:local-only",
            {"text": "local", "bubbleId": "local-only", "type": 1},
        )
        self._write_session(
            diverged_id,
            origin="host-native",
            updated_at_ms=1_700_000_000_000,
        )
        div_snap = dict(snapshot)
        div_snap["composerId"] = diverged_id
        div_snap["composerData"] = dict(snapshot["composerData"])
        div_snap["composerData"]["composerId"] = diverged_id
        div_snap["composerData"]["fullConversationHeadersOnly"] = [
            {"bubbleId": "b1", "type": 1},
            {"bubbleId": "remote-only", "type": 1},
        ]
        div_snap["bubbleEntries"] = {
            "b1": {"text": "hello from user", "bubbleId": "b1", "type": 1},
            "remote-only": {"text": "remote", "bubbleId": "remote-only", "type": 1},
        }
        div_snap["convHeaders"] = {"000000": header_chunk(["b1", "remote-only"])}
        div_meta = dict(meta)
        div_meta["composerId"] = diverged_id
        div_meta["messageCount"] = 2
        snap_path = self._write_snapshot(diverged_id, div_snap, div_meta)
        with patch("sys.stdout"), patch("sys.stderr"):
            self.assertTrue(
                importer.import_snapshot(
                    snap_path, self.project_path, target_workspace_dir=self.ws_dir
                )
            )
        self.assertTrue((self.daemon_root / "sessions" / diverged_id).is_dir())
        self.assertIsNotNone(get_kv(self.global_db, f"composerData:{diverged_id}"))


class TestRepairAndDoctor(AgentHostDaemonTestCase):
    def test_single_pass_repair_and_readonly_doctor(self):
        fixture = NestedCasFixture()
        cid = "66666666-6666-6666-6666-666666666666"
        omitted = {
            fixture.agent.hex(),
            fixture.user.hex(),
            fixture.nested_state.hex(),
            fixture.leaf.hex(),
        }
        self._seed_chat(cid, fixture, daemon_sync=True, omit_blobs=omitted)
        self._write_session(
            cid,
            origin="migrated-from-renderer-cas",
            updated_at_ms=1_700_000_000_000,
            anchors=0,
        )
        snapshot = {
            "version": 3,
            "exportedAt": "2026-01-01T00:00:00+00:00",
            "sourceMachine": "remote-machine",
            "sourceProjectPath": self.project_path,
            "projectIdentifier": paths.get_project_identifier(self.project_path),
            "composerId": cid,
            "composerData": {
                "composerId": cid,
                "name": "Daemon chat",
                "conversationState": fixture.conversation_state,
            },
            "agentBlobs": {
                blob_hex: base64.b64encode(payload).decode("ascii")
                for blob_hex, payload in fixture.blobs.items()
                if blob_hex != fixture.decoy.hex()
            },
            "bubbleEntries": {},
        }
        meta = {
            "composerId": cid,
            "version": 3,
            "messageCount": 1,
            "blobClosureVersion": 2,
        }
        self._write_snapshot(cid, snapshot, meta)

        with patch("sys.stdout"):
            fixed, restored = importer.repair_missing_blobs(verbose=False)
            daemon_res = importer.repair_daemon_sessions(verbose=False)
        self.assertGreaterEqual(fixed, 1)
        self.assertGreaterEqual(restored, 4)
        for blob_hex in omitted:
            self.assertIsNotNone(get_kv(self.global_db, f"agentKv:blob:{blob_hex}"))
        self.assertIn(cid, daemon_res["evicted"])
        self.assertFalse((self.daemon_root / "sessions" / cid).exists())
        local = get_kv(self.global_db, f"composerData:{cid}")
        self.assertNotIn("daemonSync", local)

        local_only_id = "68686868-6868-6868-6868-686868686868"
        self._seed_chat(local_only_id, fixture)
        extra_uuid = "cccccccc-cccc-cccc-cccc-cccccccccccc"
        self._write_session(
            local_only_id,
            origin="migrated-from-renderer-cas",
            updated_at_ms=1,
            anchors=0,
            blobs={
                blob_id(21).hex(): pb_bytes(1, b"session only")
                + pb_bytes(2, extra_uuid.encode("ascii"))
            },
        )
        host_id = "69696969-6969-6969-6969-696969696969"
        self._seed_chat(host_id, fixture)
        self._write_session(host_id, origin="host-native", updated_at_ms=2)
        anchored_id = "70707070-7070-7070-7070-707070707070"
        self._seed_chat(anchored_id, fixture)
        self._write_session(
            anchored_id,
            origin="migrated-from-renderer-cas",
            updated_at_ms=3,
            anchors=2,
        )
        incomplete_id = "67676767-6767-6767-6767-676767676767"
        self._seed_chat(
            incomplete_id,
            fixture,
            omit_blobs={fixture.leaf.hex(), fixture.nested_state.hex()},
        )
        conn = sqlite3.connect(str(self.global_db))
        conn.execute(
            "DELETE FROM cursorDiskKV WHERE key IN (?, ?)",
            (
                f"agentKv:blob:{fixture.leaf.hex()}",
                f"agentKv:blob:{fixture.nested_state.hex()}",
            ),
        )
        conn.commit()
        conn.close()
        self._write_session(
            incomplete_id,
            origin="migrated-from-renderer-cas",
            updated_at_ms=1,
            anchors=0,
        )

        before = {
            path: path.stat().st_mtime_ns
            for path in self.daemon_root.rglob("*")
            if path.is_file()
        }
        audit = importer.doctor_audit()
        after = {
            path: path.stat().st_mtime_ns
            for path in self.daemon_root.rglob("*")
            if path.is_file()
        }
        self.assertEqual(before, after)
        daemon_audit = audit["daemon"]
        self.assertGreaterEqual(daemon_audit["host_native"], 1)
        self.assertGreaterEqual(daemon_audit["migrated_anchored"], 1)
        self.assertGreaterEqual(daemon_audit["anchors_zero_incomplete"], 1)
        self.assertIn(incomplete_id, daemon_audit["incomplete_cids"])
        self.assertIn(local_only_id, daemon_audit["local_only_cids"])
        self.assertTrue((self.daemon_root / "sessions" / incomplete_id).is_dir())
        self.assertTrue((self.daemon_root / "sessions" / local_only_id).is_dir())


class TestNoDaemonParity(AgentHostDaemonTestCase):
    def test_missing_daemon_roots_keep_legacy_behavior(self):
        missing = self.root / "no-daemon-here"
        with patch.object(paths, "get_agent_daemon_roots", return_value=[missing]):
            self.assertEqual(paths.find_active_agent_daemon_roots(), [])
            self.assertIsNone(paths.find_daemon_session_dir("anything"))
            fixture = NestedCasFixture()
            cid = "77777777-7777-7777-7777-777777777777"
            self._seed_chat(cid, fixture)
            snapshot = export.export_conversation(self.project_path, cid)
            self.assertIsNotNone(snapshot)
            saved = export.save_snapshot(snapshot, self.snapshots_dir)
            self.assertTrue(saved.exists())
            with db.CursorDB(self.global_db) as cdb:
                dirty, reason = importer.evaluate_conversation_dirty(
                    cid, saved.parent, cdb
                )
            self.assertFalse(dirty)
            self.assertEqual(reason, "up_to_date")
            audit = importer.doctor_audit()
            self.assertEqual(audit["daemon"]["roots"], [])
            with patch("sys.stdout"):
                fixed, restored = importer.repair_missing_blobs()
            self.assertEqual((fixed, restored), (0, 0))
            result = daemon.reconcile_daemon_sessions([cid], daemon_roots=[])
            self.assertEqual(result.evicted, [])
            deleted, _keys = importer.purge_chats([cid], force=True)
            self.assertEqual(deleted, 1)


def _chain_blob_id(n: int) -> bytes:
    return n.to_bytes(32, "big")


class ChainedTurnFixture:
    """15-turn UserMessage field-10 chain: 60+ blob hops across the closure."""

    def __init__(self, turns: int = 15) -> None:
        self.turns = turns
        self.blobs: dict[str, bytes] = {}
        self.user_ids: list[str] = []
        prompt = _chain_blob_id(1)
        self.blobs[prompt.hex()] = b'{"text":"chain-prompt"}'
        next_state = None
        for i in range(turns, 0, -1):
            turn = _chain_blob_id(10 + i * 4)
            agent = _chain_blob_id(11 + i * 4)
            user = _chain_blob_id(12 + i * 4)
            state = _chain_blob_id(13 + i * 4)
            user_uuid = f"{i:08d}-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
            self.user_ids.append(user_uuid)
            user_payload = (
                pb_bytes(1, f"turn-{i}".encode("ascii"))
                + pb_bytes(2, user_uuid.encode("ascii"))
            )
            if next_state is not None:
                user_payload += pb_bytes(10, next_state)
            self.blobs[user.hex()] = user_payload
            self.blobs[agent.hex()] = pb_bytes(1, user)
            self.blobs[turn.hex()] = pb_bytes(1, agent)
            if i > 1:
                state_payload = pb_bytes(1, prompt) + pb_bytes(8, turn)
                self.blobs[state.hex()] = state_payload
                next_state = state
        first_turn = _chain_blob_id(10 + 1 * 4)
        self.state_bytes = pb_bytes(1, prompt) + pb_bytes(8, first_turn)
        self.conversation_state = encode_state(self.state_bytes)
        self.prompt = prompt

    def lookup(self, blob_hex: str):
        return self.blobs.get(blob_hex)


class TestReviewCasWorklist(AgentHostDaemonTestCase):
    def test_fifteen_turn_chain_traverses_past_old_depth_cutoff(self):
        fixture = ChainedTurnFixture(turns=15)
        conv = {"conversationState": fixture.conversation_state}
        extracted = cas.extract_recursive_agent_blobs(conv, fixture.lookup)
        self.assertEqual(set(extracted), set(fixture.blobs))
        self.assertGreaterEqual(len(extracted), 60)
        status = cas.check_blob_closure_complete(conv, fixture.lookup)
        self.assertTrue(status.is_complete)
        self.assertFalse(status.truncated)
        self.assertEqual(status.missing, 0)
        self.assertEqual(status.reachable, len(fixture.blobs))

    def test_max_blobs_sets_truncated_and_incomplete(self):
        fixture = ChainedTurnFixture(turns=15)
        conv = {"conversationState": fixture.conversation_state}
        extracted = cas.extract_recursive_agent_blobs(
            conv, fixture.lookup, max_blobs=3
        )
        self.assertEqual(len(extracted), 3)
        status = cas.check_blob_closure_complete(
            conv, fixture.lookup, max_blobs=3
        )
        self.assertTrue(status.truncated)
        self.assertFalse(status.is_complete)


class TestReviewPathTraversal(AgentHostDaemonTestCase):
    def test_rejects_traversal_ids_and_session_symlinks(self):
        victim = self.root / "victim"
        victim.mkdir()
        marker = victim / "keep.txt"
        marker.write_text("untouched")
        self.assertIsNone(
            paths.resolve_safe_daemon_session_dir(self.daemon_root, "../../../victim")
        )
        self.assertIsNone(
            paths.resolve_safe_daemon_session_dir(self.daemon_root, "/tmp/victim")
        )
        self.assertFalse(paths.is_valid_session_id("../../../victim"))
        self.assertFalse(paths.is_valid_session_id("/tmp/victim"))

        symlink_cid = "88888888-8888-8888-8888-888888888888"
        symlink_path = self.daemon_root / "sessions" / symlink_cid
        symlink_path.symlink_to(victim)
        self.assertIsNone(
            paths.resolve_safe_daemon_session_dir(self.daemon_root, symlink_cid)
        )

        stopped = []

        def fake_stop(root, timeout_s=5.0):
            stopped.append(root)
            return True

        with patch.object(daemon, "stop_agent_daemon", side_effect=fake_stop):
            result = daemon.reconcile_daemon_sessions(
                ["../../../victim", "/tmp/victim", symlink_cid],
                daemon_roots=[self.daemon_root],
                is_cursor_open=lambda: False,
            )
        self.assertEqual(stopped, [])
        self.assertEqual(result.evicted, [])
        self.assertIn("../../../victim", result.failed_cids)
        self.assertIn("/tmp/victim", result.failed_cids)
        self.assertTrue(marker.exists())
        self.assertEqual(marker.read_text(), "untouched")
        self.assertTrue(victim.is_dir())
        self.assertTrue(symlink_path.is_symlink())


class TestReviewUnreadableSessionSqlite(AgentHostDaemonTestCase):
    def test_corrupt_session_sqlite_fails_closed_and_skips_eviction(self):
        fixture = NestedCasFixture()
        cid = "99999999-9999-9999-9999-999999999999"
        self._seed_chat(cid, fixture, daemon_sync=True)
        session_dir = self._write_session(
            cid,
            origin="migrated-from-renderer-cas",
            updated_at_ms=1_700_000_000_000,
            anchors=0,
        )
        (session_dir / "session.sqlite").write_bytes(b"this is not a sqlite database")
        self.assertIsNone(
            daemon._read_session_blobs_strict(cid, session_dir=session_dir)
        )
        self.assertEqual(daemon.read_session_blobs(cid, session_dir=session_dir), {})
        self.assertTrue(
            daemon.session_has_local_only_turns(cid, {}, session_dir=session_dir)
        )

        with patch("sys.stdout"):
            daemon_res = importer.repair_daemon_sessions(verbose=False)
        self.assertNotIn(cid, daemon_res["evicted"])
        self.assertTrue(session_dir.is_dir())

        snapshot = {
            "version": 3,
            "exportedAt": "2026-01-01T00:00:00+00:00",
            "sourceMachine": "remote-machine",
            "sourceProjectPath": self.project_path,
            "projectIdentifier": paths.get_project_identifier(self.project_path),
            "composerId": cid,
            "composerData": {
                "composerId": cid,
                "name": "Daemon chat",
                "conversationState": fixture.conversation_state,
                "fullConversationHeadersOnly": [{"bubbleId": "b1", "type": 1}],
            },
            "agentBlobs": {
                blob_hex: base64.b64encode(payload).decode("ascii")
                for blob_hex, payload in fixture.blobs.items()
            },
            "bubbleEntries": {
                "b1": {"text": "hello from user", "bubbleId": "b1", "type": 1}
            },
        }
        meta = {
            "composerId": cid,
            "version": 3,
            "messageCount": 1,
            "blobClosureVersion": 2,
        }
        snap_path = self._write_snapshot(cid, snapshot, meta)
        with patch("sys.stdout"), patch("sys.stderr"):
            self.assertTrue(
                importer.import_snapshot(
                    snap_path, self.project_path, target_workspace_dir=self.ws_dir
                )
            )
        self.assertTrue(session_dir.is_dir())


class TestReviewLowSeverityHardening(AgentHostDaemonTestCase):
    def test_pid_le_one_is_ignored(self):
        (self.daemon_root / "molten-daemon.pid").write_text("1\n")
        (self.daemon_root / "daemon.json").write_text(json.dumps({"pid": 0}))
        self.assertEqual(daemon._read_daemon_pids(self.daemon_root), set())
        (self.daemon_root / "molten-daemon.pid").write_text("-5\n")
        (self.daemon_root / "daemon.json").write_text(json.dumps({"pid": 1}))
        self.assertEqual(daemon._read_daemon_pids(self.daemon_root), set())

        killed = []

        def fake_kill(pid, sig):
            killed.append((pid, sig))

        with patch.object(daemon, "_read_daemon_pids", return_value={0, 1, -3}), patch.object(
            daemon, "_is_pid_agent_daemon", return_value=True
        ), patch.object(daemon.os, "kill", side_effect=fake_kill):
            self.assertTrue(daemon.stop_agent_daemon(self.daemon_root, timeout_s=0.1))
        self.assertEqual(killed, [])

    def test_connect_ro_quotes_special_paths_and_closes_on_pragma_error(self):
        weird_dir = self.root / "weird?dir#name with spaces"
        weird_dir.mkdir()
        db_path = weird_dir / "session.sqlite"
        conn = sqlite3.connect(str(db_path))
        conn.execute("CREATE TABLE ItemTable (key TEXT UNIQUE, value BLOB)")
        conn.commit()
        conn.close()
        opened = daemon._connect_ro(db_path)
        self.assertIsNotNone(opened)
        opened.close()

        closed = []

        class FakeConn:
            def execute(self, _sql):
                raise sqlite3.Error("pragma failed")

            def close(self):
                closed.append(True)

        with patch.object(daemon.sqlite3, "connect", return_value=FakeConn()):
            self.assertIsNone(daemon._connect_ro(db_path))
        self.assertEqual(closed, [True])

    def test_pid_cmdline_matching_is_anchored(self):
        with patch.object(daemon, "_linux_comm", return_value=None), patch.object(
            daemon,
            "_get_process_argv",
            return_value=[
                "tail",
                "-f",
                "/home/user/.grok/agent-host-daemon/daemon.log",
            ],
        ):
            self.assertFalse(daemon._is_pid_agent_daemon(77))
        with patch.object(daemon, "_linux_comm", return_value="grok-agents"):
            self.assertTrue(daemon._is_pid_agent_daemon(77))
        with patch.object(daemon, "_linux_comm", return_value=None), patch.object(
            daemon,
            "_get_process_argv",
            return_value=[
                "/usr/share/cursor/resources/app/resources/helpers/node",
                "/usr/share/cursor/resources/app/extensions/cursor-agent-host/dist/agent-host-daemon/dist/bin/daemon.cjs",
            ],
        ):
            self.assertTrue(daemon._is_pid_agent_daemon(77))


if __name__ == "__main__":
    unittest.main()
