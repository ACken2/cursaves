"""Tests for --incremental push and --git-root batch push/pull."""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import signal
import sqlite3
import subprocess
import tempfile
import time
import unittest
from argparse import Namespace
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

from cursor_saves import cli, db, export, importer, paths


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
        val = val.decode("utf-8")
    try:
        return json.loads(val)
    except (json.JSONDecodeError, TypeError):
        return val


def insert_composer_header_row(
    db_path: Path,
    composer_id: str,
    workspace_id: str,
    entry: dict,
    *,
    created_at=None,
    last_updated_at=None,
) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        INSERT OR REPLACE INTO composerHeaders (
            composerId, workspaceId, createdAt, lastUpdatedAt, isArchived,
            isSubagent, recency, checkpointAt, subagentTypeName, value
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            composer_id,
            workspace_id,
            created_at,
            last_updated_at,
            0,
            0,
            last_updated_at or created_at or 0,
            None,
            "",
            json.dumps(entry, separators=(",", ":")),
        ),
    )
    conn.commit()
    conn.close()


def fetch_composer_header_row(db_path: Path, composer_id: str) -> dict | None:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    row = conn.execute(
        "SELECT * FROM composerHeaders WHERE composerId = ?", (composer_id,)
    ).fetchone()
    conn.close()
    return dict(row) if row else None


def linux_workspace_id(project_path: str) -> str:
    norm_path = os.path.normpath(project_path)
    st = os.stat(norm_path)
    return hashlib.md5((norm_path + str(st.st_ino)).encode("utf-8")).hexdigest()


def make_workspace(
    ws_storage: Path,
    ws_id: str,
    project_path: str,
    selected_ids=None,
    folder_uri: str | None = None,
) -> Path:
    ws_dir = ws_storage / ws_id
    ws_dir.mkdir(parents=True, exist_ok=True)
    uri = folder_uri or ("file://" + os.path.normpath(project_path))
    (ws_dir / "workspace.json").write_text(json.dumps({"folder": uri}))
    create_workspace_db(ws_dir / "state.vscdb", selected_ids=selected_ids)
    return ws_dir


def header_chunk(bubble_ids: list[str]) -> list[dict]:
    return [
        {"bubbleId": bid, "type": 1, "createdAt": 1000 + i}
        for i, bid in enumerate(bubble_ids)
    ]


def init_git_repo(path: Path, remote: str | None = None, git_as_file: bool = False) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    if git_as_file:
        (path / ".git").write_text("gitdir: /tmp/fake-worktree\n")
        return path
    subprocess.run(
        ["git", "init", "-b", "main"],
        cwd=str(path),
        capture_output=True,
        check=True,
    )
    if remote:
        subprocess.run(
            ["git", "remote", "add", "origin", remote],
            cwd=str(path),
            capture_output=True,
            check=True,
        )
    return path


def list_cursaves_tmp_dirs() -> set[str]:
    tmp = Path(tempfile.gettempdir())
    return {p.name for p in tmp.glob("cursaves-*") if p.is_dir()}


def snapshot_archive_state(project_dir: Path) -> dict[str, tuple[int, bytes]]:
    state = {}
    if not project_dir.exists():
        return state
    for path in sorted(project_dir.iterdir()):
        if path.is_file() and not path.name.endswith(".meta.json"):
            state[path.name] = (path.stat().st_mtime_ns, path.read_bytes())
    return state


class FakeBackend:
    def __init__(self, has_remote: bool = True):
        self._has_remote = has_remote
        self.pull_calls = 0
        self.push_calls = 0
        self.pull_hook = None

    def has_remote(self) -> bool:
        return self._has_remote

    def pull(self, snapshots_dir: Path) -> bool:
        self.pull_calls += 1
        if self.pull_hook is not None:
            self.pull_hook(snapshots_dir)
        return True

    def push(self, snapshots_dir: Path) -> bool:
        self.push_calls += 1
        return True

    def is_initialized(self) -> bool:
        return True


class IncrementalGitRootTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.user_dir = self.root / "Cursor" / "User"
        self.global_db = self.user_dir / "globalStorage" / "state.vscdb"
        self.ws_storage = self.user_dir / "workspaceStorage"
        self.ws_storage.mkdir(parents=True)
        self.sync_dir = self.root / "cursaves-sync"
        self.snapshots_dir = self.sync_dir / "snapshots"
        self.snapshots_dir.mkdir(parents=True)
        self.project_dir = self.root / "project"
        self.project_dir.mkdir()
        self.project_path = str(self.project_dir)
        self.backend = FakeBackend(has_remote=True)
        self.machine_id = "test-machine"
        self.pull_state_path = self.root / "config" / "pull_state.json"

        self._patches = [
            patch.object(paths, "get_global_db_path", return_value=self.global_db),
            patch.object(paths, "get_workspace_storage_dir", return_value=self.ws_storage),
            patch.object(paths, "get_snapshots_dir", return_value=self.snapshots_dir),
            patch.object(paths, "get_sync_dir", return_value=self.sync_dir),
            patch.object(paths, "is_sync_repo_initialized", return_value=True),
            patch.object(paths, "get_machine_id", return_value=self.machine_id),
            patch.object(paths, "get_pull_state_path", return_value=self.pull_state_path),
            patch.object(cli, "get_backend", return_value=self.backend),
        ]
        for p in self._patches:
            p.start()
        paths.invalidate_headers_cache()
        create_cursor_335_db(self.global_db)

    def tearDown(self):
        paths.invalidate_headers_cache()
        for p in self._patches:
            p.stop()
        self._tmp.cleanup()

    def _push_args(self, **overrides) -> Namespace:
        data = dict(
            git_root=None,
            max_depth=None,
            ahead=False,
            incremental=False,
            select=False,
            all_chats=True,
            project=self.project_path,
            workspace=None,
        )
        data.update(overrides)
        return Namespace(**data)

    def _pull_args(self, **overrides) -> Namespace:
        data = dict(
            git_root=None,
            max_depth=None,
            select=False,
            force=True,
            reload=False,
            project=self.project_path,
            workspace=None,
        )
        data.update(overrides)
        return Namespace(**data)

    def _seed_chat(
        self,
        composer_id: str,
        ws_id: str,
        project_path: str,
        *,
        name: str = "Chat",
        bubble_ids: list[str] | None = None,
        last_updated_at: int | None = 1_700_000_000_000,
        checkpoint_at: int | None = None,
        created_at: int = 1_699_000_000_000,
    ) -> Path:
        bubble_ids = bubble_ids if bubble_ids is not None else ["b1", "b2"]
        ws_dir = self.ws_storage / ws_id
        if not ws_dir.exists():
            make_workspace(
                self.ws_storage, ws_id, project_path, selected_ids=[composer_id]
            )
        else:
            ws_db = ws_dir / "state.vscdb"
            data = get_kv(ws_db, "composer.composerData", table="ItemTable") or {
                "selectedComposerIds": [],
                "hasMigratedComposerData": True,
                "hasMigratedMultipleComposers": True,
            }
            selected = list(data.get("selectedComposerIds") or [])
            if composer_id not in selected:
                selected.append(composer_id)
            data["selectedComposerIds"] = selected
            put_kv(ws_db, "composer.composerData", data, table="ItemTable")

        entry = {
            "composerId": composer_id,
            "name": name,
            "createdAt": created_at,
            "workspaceIdentifier": {"id": ws_id},
        }
        if last_updated_at is not None:
            entry["lastUpdatedAt"] = last_updated_at
        if checkpoint_at is not None:
            entry["conversationCheckpointLastUpdatedAt"] = checkpoint_at
        insert_composer_header_row(
            self.global_db,
            composer_id,
            ws_id,
            entry,
            created_at=created_at,
            last_updated_at=last_updated_at,
        )
        composer_data = {
            "composerId": composer_id,
            "name": name,
            "createdAt": created_at,
            "fullConversationHeadersOnly": [
                {"bubbleId": bid, "type": 1} for bid in bubble_ids
            ],
            "unifiedMode": "agent",
        }
        if last_updated_at is not None:
            composer_data["lastUpdatedAt"] = last_updated_at
        if checkpoint_at is not None:
            composer_data["conversationCheckpointLastUpdatedAt"] = checkpoint_at
        put_kv(self.global_db, f"composerData:{composer_id}", composer_data)
        if bubble_ids:
            put_kv(
                self.global_db,
                f"composerConvHeaders:{composer_id}:000000",
                header_chunk(bubble_ids),
            )
            for bid in bubble_ids:
                put_kv(
                    self.global_db,
                    f"bubbleId:{composer_id}:{bid}",
                    {"bubbleId": bid, "text": f"msg {bid}"},
                )
        paths.invalidate_headers_cache()
        return self.ws_storage / ws_id

    def _export_chat(self, project_path: str, composer_id: str, header_ts: int | None = None):
        snapshot = export.export_conversation(project_path, composer_id)
        self.assertIsNotNone(snapshot)
        return export.save_snapshot(
            snapshot, self.snapshots_dir, header_last_updated_at=header_ts
        )

    def _project_snap_dir(self, project_path: str) -> Path:
        return self.snapshots_dir / paths.get_project_identifier(project_path)

    def _count_global_opens(self):
        opens = []
        orig_init = db.CursorDB.__init__

        def counting_init(cdb_self, db_path, *args, **kwargs):
            opens.append(Path(db_path))
            orig_init(cdb_self, db_path, *args, **kwargs)

        return opens, counting_init

    def _write_snapshot_files(
        self,
        project_id: str,
        composer_id: str,
        snapshot: dict,
        meta: dict,
    ) -> Path:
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


class TestFindGitReposAndHeadersCache(IncrementalGitRootTestCase):
    def test_find_git_repos_bounds_hidden_symlink_and_gitfile(self):
        git_root = self.root / "repos"
        depth1 = init_git_repo(git_root / "repo-a")
        depth2 = init_git_repo(git_root / "group" / "repo-b")
        gitfile_repo = init_git_repo(git_root / "repo-file", git_as_file=True)
        init_git_repo(git_root / "group" / "nested" / "repo-deep")
        hidden = git_root / ".hidden" / "secret-repo"
        init_git_repo(hidden)
        target = self.root / "outside-repo"
        init_git_repo(target)
        (git_root / "link-repo").symlink_to(target)

        found = paths.find_git_repos(git_root, max_depth=2)
        found_set = {p.resolve() for p in found}
        self.assertIn(depth1.resolve(), found_set)
        self.assertIn(depth2.resolve(), found_set)
        self.assertIn(gitfile_repo.resolve(), found_set)
        self.assertNotIn((git_root / "group" / "nested" / "repo-deep").resolve(), found_set)
        self.assertNotIn(hidden.resolve(), found_set)
        self.assertNotIn((git_root / "link-repo").resolve(), found_set)
        self.assertEqual(found, sorted(found, key=lambda p: str(p)))

        with self.assertRaises(ValueError):
            paths.find_git_repos(git_root, max_depth=-1)
        self.assertEqual(paths.find_git_repos(self.root / "missing"), [])

    def test_local_only_skips_ssh_workspace(self):
        ws_local = make_workspace(self.ws_storage, "wslocal000000000000000000000001", self.project_path)
        make_workspace(
            self.ws_storage,
            "wsssh00000000000000000000000001",
            self.project_path,
            folder_uri=f"vscode-remote://ssh-remote%2Bcore{os.path.normpath(self.project_path)}",
        )
        all_matches = paths.find_workspace_dirs_for_project(self.project_path)
        local_matches = paths.find_workspace_dirs_for_project(
            self.project_path, local_only=True
        )
        self.assertEqual(len(all_matches), 2)
        self.assertEqual(local_matches, [ws_local])

    def test_headers_map_checks_cache_before_cdb(self):
        ws_id = "wscache000000000000000000000001"
        chat_id = "11111111-1111-1111-1111-111111111111"
        self._seed_chat(chat_id, ws_id, self.project_path)
        paths.invalidate_headers_cache()

        calls = {"n": 0}
        orig = paths.get_global_composer_headers

        def wrapped(*args, **kwargs):
            calls["n"] += 1
            return orig(*args, **kwargs)

        with db.CursorDB(self.global_db) as cdb:
            with patch.object(paths, "get_global_composer_headers", side_effect=wrapped):
                first = paths._build_global_headers_map(_cdb=cdb)
                second = paths._build_global_headers_map(_cdb=cdb)
        self.assertEqual(calls["n"], 1)
        self.assertIs(first, second)
        self.assertIn(chat_id, {h.get("composerId") for h in first.get(ws_id, [])})


class TestBackwardsCompatiblePush(IncrementalGitRootTestCase):
    def test_push_all_without_incremental_always_reexports(self):
        ws_id = "wscompat00000000000000000000001"
        chat_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
        self._seed_chat(chat_id, ws_id, self.project_path)
        self._export_chat(self.project_path, chat_id)
        snap_dir = self._project_snap_dir(self.project_path)
        before = snapshot_archive_state(snap_dir)
        time.sleep(0.02)

        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(self._push_args(all_chats=True, incremental=False))

        after = snapshot_archive_state(snap_dir)
        self.assertTrue(after)
        self.assertNotEqual(before[f"{chat_id}.json.gz"][1], after[f"{chat_id}.json.gz"][1])
        self.assertGreaterEqual(self.backend.pull_calls, 1)


class TestIdleFastPath(IncrementalGitRootTestCase):
    def _prepare_idle_project(self):
        ws_id = "wsidle0000000000000000000000001"
        chat_id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
        draft_id = "cccccccc-cccc-cccc-cccc-cccccccccccc"
        ws_dir = self._seed_chat(chat_id, ws_id, self.project_path, last_updated_at=1_700_000_000_100)
        self._seed_chat(
            draft_id,
            ws_id,
            self.project_path,
            name="",
            bubble_ids=[],
            last_updated_at=None,
        )
        self._export_chat(self.project_path, chat_id, header_ts=1_700_000_000_100)
        return chat_id, draft_id, ws_dir

    def test_single_project_idle_skips_rewrite_and_leaks_no_temp_dirs(self):
        chat_id, _draft_id, _ws = self._prepare_idle_project()
        snap_dir = self._project_snap_dir(self.project_path)
        before = snapshot_archive_state(snap_dir)
        tmp_before = list_cursaves_tmp_dirs()
        opens, counting_init = self._count_global_opens()

        with patch.object(db.CursorDB, "__init__", counting_init), patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(self._push_args(incremental=True, all_chats=True))

        after = snapshot_archive_state(snap_dir)
        self.assertEqual(before, after)
        self.assertEqual(self.backend.pull_calls, 0)
        self.assertEqual(self.backend.push_calls, 0)
        global_opens = [p for p in opens if Path(p) == self.global_db]
        self.assertLessEqual(len(global_opens), 1)
        self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())
        meta = json.loads((snap_dir / f"{chat_id}.meta.json").read_text())
        self.assertIn("lastUpdatedAt", meta)

    def test_git_root_idle_skips_rewrite_and_leaks_no_temp_dirs(self):
        git_root = self.root / "gitroot-idle"
        repo = init_git_repo(git_root / "idle-repo")
        repo_path = str(repo)
        ws_id = "wsidlegit0000000000000000000001"
        chat_id = "dddddddd-dddd-dddd-dddd-dddddddddddd"
        self._seed_chat(chat_id, ws_id, repo_path, last_updated_at=1_700_000_000_200)
        self._export_chat(repo_path, chat_id, header_ts=1_700_000_000_200)
        snap_dir = self._project_snap_dir(repo_path)
        before = snapshot_archive_state(snap_dir)
        tmp_before = list_cursaves_tmp_dirs()
        opens, counting_init = self._count_global_opens()

        with patch.object(db.CursorDB, "__init__", counting_init), patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(
                self._push_args(
                    incremental=True,
                    all_chats=True,
                    git_root=str(git_root),
                    project=None,
                )
            )

        self.assertEqual(before, snapshot_archive_state(snap_dir))
        self.assertEqual(self.backend.pull_calls, 0)
        self.assertEqual(self.backend.push_calls, 0)
        global_opens = [p for p in opens if Path(p) == self.global_db]
        self.assertLessEqual(len(global_opens), 1)
        self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())


class TestIncrementalDirtyTriggers(IncrementalGitRootTestCase):
    def test_never_pushed_and_missing_archive_and_local_ahead(self):
        ws_id = "wsdirty000000000000000000000001"
        new_id = "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"
        missing_id = "ffffffff-ffff-ffff-ffff-ffffffffffff"
        ahead_id = "12121212-1212-1212-1212-121212121212"
        self._seed_chat(new_id, ws_id, self.project_path, name="New chat")
        self._seed_chat(missing_id, ws_id, self.project_path, name="Missing archive")
        self._export_chat(self.project_path, missing_id)
        snap_dir = self._project_snap_dir(self.project_path)
        (snap_dir / f"{missing_id}.json.gz").unlink()

        self._seed_chat(
            ahead_id,
            ws_id,
            self.project_path,
            name="Ahead chat",
            bubble_ids=["b1"],
        )
        self._export_chat(self.project_path, ahead_id)
        self._seed_chat(
            ahead_id,
            ws_id,
            self.project_path,
            name="Ahead chat",
            bubble_ids=["b1", "b2"],
            last_updated_at=1_700_000_000_300,
        )

        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(self._push_args(incremental=True, all_chats=True))

        self.assertTrue((snap_dir / f"{new_id}.json.gz").exists())
        self.assertTrue((snap_dir / f"{missing_id}.json.gz").exists())
        meta = json.loads((snap_dir / f"{ahead_id}.meta.json").read_text())
        self.assertEqual(meta["messageCount"], 2)
        self.assertEqual(self.backend.push_calls, 1)

    def test_timestamp_update_and_header_newer_than_composer_data(self):
        ws_id = "wsupdate00000000000000000000001"
        chat_id = "13131313-1313-1313-1313-131313131313"
        self._seed_chat(
            chat_id,
            ws_id,
            self.project_path,
            last_updated_at=1_700_000_000_000,
        )
        self._export_chat(self.project_path, chat_id, header_ts=1_700_000_000_000)

        # conv_header.lastUpdatedAt newer than composerData.lastUpdatedAt
        self._seed_chat(
            chat_id,
            ws_id,
            self.project_path,
            last_updated_at=1_700_000_000_000,
        )
        entry = {
            "composerId": chat_id,
            "name": "Chat",
            "createdAt": 1_699_000_000_000,
            "lastUpdatedAt": 1_700_000_500_000,
            "workspaceIdentifier": {"id": ws_id},
        }
        insert_composer_header_row(
            self.global_db,
            chat_id,
            ws_id,
            entry,
            created_at=1_699_000_000_000,
            last_updated_at=1_700_000_500_000,
        )
        paths.invalidate_headers_cache()

        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(self._push_args(incremental=True, all_chats=True))

        snap_dir = self._project_snap_dir(self.project_path)
        meta = json.loads((snap_dir / f"{chat_id}.meta.json").read_text())
        self.assertEqual(meta["lastUpdatedAt"], 1_700_000_500_000)
        before = snapshot_archive_state(snap_dir)
        self.backend.pull_calls = 0
        self.backend.push_calls = 0

        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(self._push_args(incremental=True, all_chats=True))

        self.assertEqual(before, snapshot_archive_state(snap_dir))
        self.assertEqual(self.backend.pull_calls, 0)
        self.assertEqual(self.backend.push_calls, 0)

    def test_last_updated_none_detects_immediate_update(self):
        ws_id = "wsnullts00000000000000000000001"
        chat_id = "14141414-1414-1414-1414-141414141414"
        self._seed_chat(
            chat_id,
            ws_id,
            self.project_path,
            last_updated_at=None,
        )
        self._export_chat(self.project_path, chat_id)
        snap_dir = self._project_snap_dir(self.project_path)
        meta_path = snap_dir / f"{chat_id}.meta.json"
        meta = json.loads(meta_path.read_text())
        self.assertIn("lastUpdatedAt", meta)
        self.assertIsNone(meta["lastUpdatedAt"])

        now_ms = int(time.time() * 1000)
        self._seed_chat(
            chat_id,
            ws_id,
            self.project_path,
            last_updated_at=now_ms,
        )
        with db.CursorDB(self.global_db) as cdb:
            dirty, reason = importer.evaluate_conversation_dirty(
                chat_id, snap_dir, cdb, conv_header={"lastUpdatedAt": now_ms, "name": "Chat"}
            )
        self.assertTrue(dirty)
        self.assertEqual(reason, "updated")

        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(self._push_args(incremental=True, all_chats=True))
        meta_after = json.loads(meta_path.read_text())
        self.assertEqual(meta_after["lastUpdatedAt"], now_ms)

    def test_legacy_meta_uses_exported_at_fallback(self):
        ws_id = "wslegacy00000000000000000000001"
        chat_id = "15151515-1515-1515-1515-151515151515"
        exported_ms = 1_700_000_000_000
        local_updated = exported_ms + 5_000
        self._seed_chat(
            chat_id,
            ws_id,
            self.project_path,
            last_updated_at=local_updated,
        )
        self._export_chat(self.project_path, chat_id, header_ts=local_updated)
        snap_dir = self._project_snap_dir(self.project_path)
        meta_path = snap_dir / f"{chat_id}.meta.json"
        meta = json.loads(meta_path.read_text())
        meta.pop("lastUpdatedAt", None)
        meta["exportedAt"] = datetime.fromtimestamp(
            exported_ms / 1000, tz=timezone.utc
        ).isoformat()
        meta_path.write_text(json.dumps(meta, indent=2))

        with db.CursorDB(self.global_db) as cdb:
            dirty, reason = importer.evaluate_conversation_dirty(
                chat_id,
                snap_dir,
                cdb,
                conv_header={"lastUpdatedAt": local_updated, "name": "Chat"},
                now_ms=local_updated + 1_000,
            )
        self.assertTrue(dirty)
        self.assertEqual(reason, "updated")

        # Too soon after export: not dirty
        self._seed_chat(
            chat_id,
            ws_id,
            self.project_path,
            last_updated_at=exported_ms + 500,
        )
        with db.CursorDB(self.global_db) as cdb:
            dirty_soon, reason_soon = importer.evaluate_conversation_dirty(
                chat_id,
                snap_dir,
                cdb,
                conv_header={"lastUpdatedAt": exported_ms + 500, "name": "Chat"},
                now_ms=exported_ms + 1_000,
            )
        self.assertFalse(dirty_soon)
        self.assertEqual(reason_soon, "up_to_date")

    def test_corrupt_message_count_treated_as_corrupt_meta(self):
        ws_id = "wscorrupt0000000000000000000001"
        chat_id = "15161516-1516-1516-1516-151615161516"
        self._seed_chat(chat_id, ws_id, self.project_path, name="Corrupt meta chat")
        self._export_chat(self.project_path, chat_id)
        snap_dir = self._project_snap_dir(self.project_path)
        meta_path = snap_dir / f"{chat_id}.meta.json"
        orig_meta = json.loads(meta_path.read_text())

        for bad_count in ("abc", ["x"], True, False, -1, None):
            bad_meta = dict(orig_meta)
            bad_meta["messageCount"] = bad_count
            meta_path.write_text(json.dumps(bad_meta, indent=2))
            with db.CursorDB(self.global_db) as cdb:
                dirty, reason = importer.evaluate_conversation_dirty(
                    chat_id, snap_dir, cdb, conv_header={"name": "Corrupt meta chat"}
                )
            self.assertTrue(dirty, f"Expected dirty for messageCount={bad_count!r}")
            self.assertEqual(reason, "corrupt_meta", f"Expected corrupt_meta for {bad_count!r}")

        # Verify cmd_push --incremental repairs corrupt meta without crashing.
        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(self._push_args(incremental=True, all_chats=True))
        repaired = json.loads(meta_path.read_text())
        self.assertEqual(repaired["messageCount"], 2)
        self.assertEqual(self.backend.push_calls, 1)


class TestBehindRemoteSafety(IncrementalGitRootTestCase):
    def test_local_behind_is_not_exported(self):
        ws_id = "wsbehind00000000000000000000001"
        chat_id = "16161616-1616-1616-1616-161616161616"
        self._seed_chat(
            chat_id,
            ws_id,
            self.project_path,
            bubble_ids=["b1"],
            last_updated_at=1_700_000_000_000,
        )
        self._export_chat(self.project_path, chat_id)
        snap_dir = self._project_snap_dir(self.project_path)
        meta_path = snap_dir / f"{chat_id}.meta.json"
        meta = json.loads(meta_path.read_text())
        meta["messageCount"] = 5
        meta_path.write_text(json.dumps(meta, indent=2))
        before = snapshot_archive_state(snap_dir)

        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(self._push_args(incremental=True, all_chats=True))

        self.assertEqual(before, snapshot_archive_state(snap_dir))
        self.assertEqual(self.backend.push_calls, 0)

    def test_post_pull_recheck_skips_when_remote_is_newer(self):
        ws_id = "wspostpull000000000000000000001"
        chat_id = "17171717-1717-1717-1717-171717171717"
        self._seed_chat(
            chat_id,
            ws_id,
            self.project_path,
            bubble_ids=["b1"],
            last_updated_at=1_700_000_000_000,
        )
        self._export_chat(self.project_path, chat_id)
        snap_dir = self._project_snap_dir(self.project_path)

        # Make local dirty so pull happens.
        self._seed_chat(
            chat_id,
            ws_id,
            self.project_path,
            bubble_ids=["b1", "b2"],
            last_updated_at=1_700_000_100_000,
        )

        def pull_hook(_snapshots_dir):
            meta_path = snap_dir / f"{chat_id}.meta.json"
            meta = json.loads(meta_path.read_text())
            meta["messageCount"] = 9
            meta["lastUpdatedAt"] = 1_700_000_200_000
            meta_path.write_text(json.dumps(meta, indent=2))

        self.backend.pull_hook = pull_hook
        before_gz = (snap_dir / f"{chat_id}.json.gz").read_bytes()

        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(self._push_args(incremental=True, all_chats=True))

        self.assertEqual(self.backend.pull_calls, 1)
        self.assertEqual(self.backend.push_calls, 0)
        self.assertEqual((snap_dir / f"{chat_id}.json.gz").read_bytes(), before_gz)


class TestGitRootBatchPush(IncrementalGitRootTestCase):
    def test_multi_repo_single_push_ignores_ssh_and_depth(self):
        git_root = self.root / "batch-root"
        repo_a = init_git_repo(git_root / "repo-a", remote="git@github.com:acme/repo-a.git")
        repo_b = init_git_repo(git_root / "group" / "repo-b", remote="git@github.com:acme/repo-b.git")
        repo_c = init_git_repo(git_root / "repo-c", remote="git@github.com:acme/repo-c.git")
        init_git_repo(git_root / "group" / "nested" / "repo-deep")
        hidden = git_root / ".hidden" / "secret"
        init_git_repo(hidden)
        outside = self.root / "outside"
        init_git_repo(outside)
        (git_root / "link").symlink_to(outside)

        chat_a = "18181818-1818-1818-1818-181818181818"
        chat_b = "19191919-1919-1919-1919-191919191919"
        chat_c = "20202020-2020-2020-2020-202020202020"
        self._seed_chat(chat_a, "wsrepoa000000000000000000000001", str(repo_a), name="A")
        self._seed_chat(chat_b, "wsrepob000000000000000000000001", str(repo_b), name="B")
        self._seed_chat(
            chat_c,
            "wsrepoc000000000000000000000001",
            str(repo_c),
            name="C",
            last_updated_at=1_700_000_000_000,
        )
        self._export_chat(str(repo_c), chat_c, header_ts=1_700_000_000_000)
        snap_c = self._project_snap_dir(str(repo_c))
        before_c = snapshot_archive_state(snap_c)

        chat_ssh = "20212021-2021-2021-2021-202120212021"
        make_workspace(
            self.ws_storage,
            "wssshrepoa000000000000000000001",
            str(repo_a),
            folder_uri=f"vscode-remote://ssh-remote%2Bcore{os.path.normpath(str(repo_a))}",
        )
        self._seed_chat(
            chat_ssh,
            "wssshrepoa000000000000000000001",
            str(repo_a),
            name="SSH-only dirty chat",
        )

        opens, counting_init = self._count_global_opens()
        header_calls = {"n": 0}
        orig = paths.get_global_composer_headers

        def wrapped(*args, **kwargs):
            header_calls["n"] += 1
            return orig(*args, **kwargs)

        with patch.object(db.CursorDB, "__init__", counting_init), patch.object(
            paths, "get_global_composer_headers", side_effect=wrapped
        ), patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_push(
                self._push_args(
                    git_root=str(git_root),
                    max_depth=2,
                    incremental=True,
                    all_chats=True,
                    project=None,
                )
            )

        snap_a = self._project_snap_dir(str(repo_a))
        snap_b = self._project_snap_dir(str(repo_b))
        self.assertTrue((snap_a / f"{chat_a}.json.gz").exists())
        self.assertFalse((snap_a / f"{chat_ssh}.json.gz").exists())
        self.assertTrue((snap_b / f"{chat_b}.json.gz").exists())
        self.assertEqual(snapshot_archive_state(snap_c), before_c)
        self.assertEqual(self.backend.push_calls, 1)
        global_opens = [p for p in opens if Path(p) == self.global_db]
        self.assertEqual(len(global_opens), 1)
        self.assertEqual(header_calls["n"], 1)
        self.assertFalse((self.snapshots_dir / "repo-deep").exists())


class TestGitRootBatchPull(IncrementalGitRootTestCase):
    def _snapshot_for(
        self,
        composer_id: str,
        project_path: str,
        *,
        name: str = "Imported",
        bubble_ids: list[str] | None = None,
        last_updated_at: int = 1_700_000_000_000,
        source_machine: str = "remote-machine",
    ) -> tuple[dict, dict]:
        bubble_ids = bubble_ids or ["b1", "b2"]
        snapshot = {
            "version": 3,
            "exportedAt": "2026-01-01T00:00:00+00:00",
            "sourceMachine": source_machine,
            "sourceProjectPath": os.path.normpath(project_path),
            "projectIdentifier": paths.get_project_identifier(project_path),
            "composerId": composer_id,
            "composerData": {
                "composerId": composer_id,
                "name": name,
                "createdAt": 1_699_000_000_000,
                "lastUpdatedAt": last_updated_at,
                "fullConversationHeadersOnly": [
                    {"bubbleId": bid, "type": 1} for bid in bubble_ids
                ],
                "unifiedMode": "agent",
            },
            "contentBlobs": {},
            "bubbleEntries": {
                bid: {"text": f"msg {bid}", "bubbleId": bid} for bid in bubble_ids
            },
            "checkpoints": {},
            "agentBlobs": {},
            "messageContexts": {},
            "convHeaders": {"000000": header_chunk(bubble_ids)},
        }
        meta = {
            "composerId": composer_id,
            "name": name,
            "messageCount": len(bubble_ids),
            "exportedAt": snapshot["exportedAt"],
            "sourceMachine": source_machine,
            "sourceProjectPath": snapshot["sourceProjectPath"],
            "projectIdentifier": snapshot["projectIdentifier"],
            "version": 3,
            "shardCount": None,
            "lastUpdatedAt": last_updated_at,
        }
        return snapshot, meta

    def test_cold_start_duplicate_skip_md5_backup_and_cursor_guard(self):
        git_root = self.root / "pull-root"
        remote = "git@github.com:acme/shared.git"
        repo1 = init_git_repo(git_root / "checkout-one", remote=remote)
        repo2 = init_git_repo(git_root / "checkout-two", remote=remote)
        repo3 = init_git_repo(
            git_root / "other-repo", remote="git@github.com:acme/other.git"
        )
        repo_empty = init_git_repo(
            git_root / "no-snaps", remote="git@github.com:acme/nosnaps.git"
        )

        chat_shared = "21212121-2121-2121-2121-212121212121"
        chat_other = "22222222-2222-2222-2222-222222222222"
        snap, meta = self._snapshot_for(chat_shared, str(repo1), name="Shared")
        self._write_snapshot_files(meta["projectIdentifier"], chat_shared, snap, meta)
        snap_o, meta_o = self._snapshot_for(chat_other, str(repo3), name="Other")
        self._write_snapshot_files(meta_o["projectIdentifier"], chat_other, snap_o, meta_o)

        backups = []
        orig_backup = db.backup_db

        def tracking_backup(db_path, keep=2):
            backups.append(Path(db_path))
            return orig_backup(db_path, keep=keep)

        err = io.StringIO()
        with patch.object(cli, "is_cursor_running", return_value=True), patch.object(
            importer, "is_cursor_running", return_value=True
        ), patch("sys.stdout"), patch("sys.stderr", err):
            cli.cmd_pull(
                self._pull_args(
                    git_root=str(git_root),
                    max_depth=2,
                    force=False,
                    project=None,
                )
            )
        self.assertIsNone(get_kv(self.global_db, f"composerData:{chat_shared}"))
        self.assertIn("Cursor is running", err.getvalue())

        err = io.StringIO()
        with patch.object(db, "backup_db", side_effect=tracking_backup), patch(
            "sys.stdout"
        ), patch("sys.stderr", err):
            cli.cmd_pull(
                self._pull_args(
                    git_root=str(git_root),
                    max_depth=2,
                    force=True,
                    project=None,
                )
            )

        self.assertEqual(self.backend.pull_calls, 1)
        self.assertIsNotNone(get_kv(self.global_db, f"composerData:{chat_shared}"))
        self.assertIsNotNone(get_kv(self.global_db, f"composerData:{chat_other}"))
        row = fetch_composer_header_row(self.global_db, chat_shared)
        self.assertIsNotNone(row)
        expected_ws = linux_workspace_id(str(repo1))
        self.assertEqual(row["workspaceId"], expected_ws)
        self.assertTrue((self.ws_storage / expected_ws).is_dir())
        self.assertTrue((self.ws_storage / linux_workspace_id(str(repo3))).is_dir())
        self.assertFalse((self.ws_storage / linux_workspace_id(str(repo2))).is_dir())
        self.assertIn("Skipping duplicate checkout", err.getvalue())
        global_backups = [p for p in backups if p == self.global_db]
        self.assertEqual(len(global_backups), 1)
        self.assertFalse(
            (self.snapshots_dir / paths.get_project_identifier(str(repo_empty))).exists()
        )

    def test_warm_noop_fast_skip_and_diverged_remote(self):
        git_root = self.root / "pull-warm"
        repo = init_git_repo(
            git_root / "warm-repo", remote="git@github.com:acme/warm.git"
        )
        chat_id = "23232323-2323-2323-2323-232323232323"
        snap, meta = self._snapshot_for(
            chat_id,
            str(repo),
            name="Warm",
            last_updated_at=1_700_000_000_000,
            source_machine="remote-machine",
        )
        self._write_snapshot_files(meta["projectIdentifier"], chat_id, snap, meta)

        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=True, project=None)
            )
        self.assertIsNotNone(fetch_composer_header_row(self.global_db, chat_id))

        backups_before = list(self.global_db.parent.glob("state.backup_*"))
        opens, counting_init = self._count_global_opens()
        with patch.object(db.CursorDB, "__init__", counting_init), patch.object(
            importer, "read_snapshot_file", side_effect=AssertionError("decompressed")
        ), patch.object(db, "backup_db", side_effect=AssertionError("backup")), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=True, project=None)
            )
        global_opens = [p for p in opens if Path(p) == self.global_db]
        self.assertEqual(len(global_opens), 1)
        self.assertEqual(
            list(self.global_db.parent.glob("state.backup_*")), backups_before
        )

        # Same-count diverged remote snapshot with a different lastUpdatedAt.
        diverged_snap, diverged_meta = self._snapshot_for(
            chat_id,
            str(repo),
            name="Warm",
            bubble_ids=["b1", "remote-only"],
            last_updated_at=1_700_000_999_000,
            source_machine="other-remote",
        )
        self._write_snapshot_files(
            diverged_meta["projectIdentifier"], chat_id, diverged_snap, diverged_meta
        )
        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=True, project=None)
            )

        conn = sqlite3.connect(str(self.global_db))
        header_ids = [
            r[0] for r in conn.execute("SELECT composerId FROM composerHeaders").fetchall()
        ]
        conn.close()
        self.assertIn(chat_id, header_ids)
        self.assertGreaterEqual(len(header_ids), 2)
        self.assertIsNotNone(get_kv(self.global_db, f"composerData:{chat_id}"))

    def test_git_root_pull_ignores_ssh_workspace_and_creates_local_md5(self):
        git_root = self.root / "pull-ssh-isolation"
        repo = init_git_repo(
            git_root / "ssh-conflict-repo", remote="git@github.com:acme/ssh-conflict.git"
        )
        repo_path = str(repo)
        ssh_ws_id = "wssshonly0000000000000000000001"
        ssh_ws_dir = make_workspace(
            self.ws_storage,
            ssh_ws_id,
            repo_path,
            folder_uri=f"vscode-remote://ssh-remote%2Bcore{os.path.normpath(repo_path)}",
        )
        chat_id = "24242424-2424-2424-2424-242424242424"
        snap, meta = self._snapshot_for(chat_id, repo_path, name="Local target")
        self._write_snapshot_files(meta["projectIdentifier"], chat_id, snap, meta)

        with patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=True, project=None)
            )

        expected_local_ws = linux_workspace_id(repo_path)
        self.assertTrue((self.ws_storage / expected_local_ws).is_dir())
        row = fetch_composer_header_row(self.global_db, chat_id)
        self.assertIsNotNone(row)
        self.assertEqual(row["workspaceId"], expected_local_ws)
        self.assertNotEqual(row["workspaceId"], ssh_ws_id)
        ssh_ws_data = get_kv(
            ssh_ws_dir / "state.vscdb", "composer.composerData", table="ItemTable"
        )
        self.assertNotIn(chat_id, ssh_ws_data.get("selectedComposerIds", []))


class TestCliFlagValidation(IncrementalGitRootTestCase):
    def _assert_exit(self, args, is_push: bool):
        err = io.StringIO()
        with patch("sys.stderr", err):
            with self.assertRaises(SystemExit) as cm:
                cli._validate_git_root_args(args, is_push=is_push)
        self.assertEqual(cm.exception.code, 1)
        self.assertTrue(err.getvalue().strip())

    def test_invalid_flag_combinations_exit_1(self):
        git_root = self.root / "exists-dir"
        git_root.mkdir()
        self._assert_exit(
            self._push_args(git_root=str(git_root), project=self.project_path),
            True,
        )
        self._assert_exit(
            self._push_args(git_root=str(git_root), project=None, workspace="1"),
            True,
        )
        self._assert_exit(
            self._push_args(git_root=str(git_root), project=None, select=True),
            True,
        )
        self._assert_exit(
            self._push_args(git_root=str(git_root), project=None, ahead=True),
            True,
        )
        self._assert_exit(
            self._push_args(git_root=str(git_root), project=None, max_depth=-1),
            True,
        )
        self._assert_exit(
            self._push_args(git_root=None, max_depth=2, project=self.project_path),
            True,
        )
        self._assert_exit(
            self._push_args(git_root=str(self.root / "missing-root"), project=None),
            True,
        )

        with patch("sys.stderr"):
            with self.assertRaises(SystemExit) as cm:
                cli.cmd_push(
                    self._push_args(git_root=str(git_root), project=self.project_path)
                )
        self.assertEqual(cm.exception.code, 1)

        with patch("sys.stderr"):
            with self.assertRaises(SystemExit) as cm:
                cli.cmd_pull(
                    self._pull_args(git_root=str(git_root), project=self.project_path)
                )
        self.assertEqual(cm.exception.code, 1)

        with patch("sys.stderr"):
            with self.assertRaises(SystemExit) as cm:
                cli.cmd_pull(
                    self._pull_args(git_root=None, max_depth=2, project=self.project_path)
                )
        self.assertEqual(cm.exception.code, 1)

        # Ensure -i is not bound on push (long-flag --incremental only)
        with patch("sys.argv", ["cursaves", "push", "-i"]), patch("sys.stderr"):
            with self.assertRaises(SystemExit) as cm:
                cli.main()
        self.assertEqual(cm.exception.code, 2)


class TestDirectReadAndCleanup(IncrementalGitRootTestCase):
    def test_direct_read_only_avoids_temp_dirs_and_keeps_missing_table(self):
        tmp_before = list_cursaves_tmp_dirs()
        with db.CursorDB(self.global_db, direct_read_only=True) as cdb:
            self.assertTrue(cdb.has_table("composerHeaders"))
            self.assertTrue(cdb.is_direct_read)
            self.assertIsNone(cdb._tmp_path)
        self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())

        legacy = self.root / "legacy.vscdb"
        conn = _connect(legacy)
        conn.commit()
        conn.close()
        tmp_before = list_cursaves_tmp_dirs()
        with db.CursorDB(legacy, direct_read_only=True) as cdb:
            self.assertEqual(cdb.get_composer_headers(), [])
            self.assertTrue(cdb.is_direct_read)
            self.assertIsNone(cdb._tmp_path)
        self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())

    def test_direct_read_falls_back_on_lock_and_force_uses_temp_copy(self):
        tmp_before = list_cursaves_tmp_dirs()
        with patch.object(
            db.CursorDB,
            "_open_direct_read_conn",
            side_effect=sqlite3.OperationalError("database is locked"),
        ):
            with db.CursorDB(self.global_db, direct_read_only=True) as cdb:
                self.assertTrue(cdb.has_table("ItemTable"))
                self.assertFalse(cdb.is_direct_read)
                self.assertIsNotNone(cdb._tmp_path)
        self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())

        with db.CursorDB(self.global_db, direct_read_only=True) as cdb:
            self.assertTrue(cdb.has_table("composerHeaders"))
            self.assertTrue(cdb.is_direct_read)

            class LockedConn:
                def __init__(self, conn):
                    self._conn = conn

                def execute(self, *args, **kwargs):
                    raise sqlite3.OperationalError("database is locked")

                def close(self):
                    self._conn.close()

            cdb._conn = LockedConn(cdb._conn)
            self.assertTrue(cdb.has_table("composerHeaders"))
            self.assertFalse(cdb.is_direct_read)
            self.assertIsNotNone(cdb._tmp_path)

        seen_direct = []
        orig_init = db.CursorDB.__init__

        def tracking_init(cdb_self, db_path, *args, **kwargs):
            orig_init(cdb_self, db_path, *args, **kwargs)
            seen_direct.append(cdb_self.direct_read_only)

        git_root = self.root / "force-root"
        repo = init_git_repo(git_root / "force-repo", remote="git@github.com:acme/force.git")
        chat_id = "25252525-2525-2525-2525-252525252525"
        helper = TestPullFastSkipAndLedger()
        snap, meta = helper._remote_snapshot(chat_id, str(repo), include_meta_ts=True)
        self._write_snapshot_files(meta["projectIdentifier"], chat_id, snap, meta)
        with patch.object(db.CursorDB, "__init__", tracking_init), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=True, project=None)
            )
        self.assertTrue(seen_direct)
        self.assertIn(False, seen_direct)

    def test_atexit_and_signal_cleanup_chains_previous_handler(self):
        tmp_before = list_cursaves_tmp_dirs()
        cdb = db.CursorDB(self.global_db)
        try:
            self.assertTrue(cdb.has_table("composerHeaders"))
            created = list_cursaves_tmp_dirs() - tmp_before
            self.assertTrue(created)
            db._cleanup_active_tmp_dirs()
            self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())
        finally:
            cdb.close()

        prev_term = signal.getsignal(signal.SIGTERM)
        prev_int = signal.getsignal(signal.SIGINT)
        called = []

        def prev_handler(signum, frame):
            called.append(signum)

        db._cleanup_handlers_installed = False
        db._prev_sig_handlers.clear()
        signal.signal(signal.SIGTERM, prev_handler)
        signal.signal(signal.SIGINT, prev_handler)
        cdb = db.CursorDB(self.global_db)
        try:
            self.assertTrue(cdb.has_table("ItemTable"))
            created = list_cursaves_tmp_dirs() - tmp_before
            self.assertTrue(created)
            db._handle_termination_signal(signal.SIGTERM, None)
            self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())
            self.assertEqual(called, [signal.SIGTERM])
            db._handle_termination_signal(signal.SIGINT, None)
            self.assertEqual(called, [signal.SIGTERM, signal.SIGINT])
        finally:
            cdb.close()
            signal.signal(signal.SIGTERM, prev_term)
            signal.signal(signal.SIGINT, prev_int)
            db._cleanup_handlers_installed = False
            db._prev_sig_handlers.clear()


class TestPullFastSkipAndLedger(IncrementalGitRootTestCase):
    def _remote_snapshot(
        self,
        composer_id: str,
        project_path: str,
        *,
        name: str = "Remote",
        bubble_ids: list[str] | None = None,
        composer_ts: int | None = 1_700_000_000_000,
        meta_ts: int | None = 1_700_000_500_000,
        source_machine: str = "remote-machine",
        source_project_path: str | None = None,
        include_meta_ts: bool = True,
    ) -> tuple[dict, dict]:
        bubble_ids = bubble_ids or ["b1", "b2"]
        source_path = source_project_path or os.path.normpath(project_path)
        composer_data = {
            "composerId": composer_id,
            "name": name,
            "createdAt": 1_699_000_000_000,
            "fullConversationHeadersOnly": [
                {"bubbleId": bid, "type": 1} for bid in bubble_ids
            ],
            "unifiedMode": "agent",
        }
        if composer_ts is not None:
            composer_data["lastUpdatedAt"] = composer_ts
        snapshot = {
            "version": 3,
            "exportedAt": "2026-01-01T00:00:00+00:00",
            "sourceMachine": source_machine,
            "sourceProjectPath": source_path,
            "projectIdentifier": paths.get_project_identifier(project_path),
            "composerId": composer_id,
            "composerData": composer_data,
            "contentBlobs": {},
            "bubbleEntries": {
                bid: {"text": f"msg {bid}", "bubbleId": bid} for bid in bubble_ids
            },
            "checkpoints": {},
            "agentBlobs": {},
            "messageContexts": {},
            "convHeaders": {"000000": header_chunk(bubble_ids)},
        }
        meta = {
            "composerId": composer_id,
            "name": name,
            "messageCount": len(bubble_ids),
            "exportedAt": snapshot["exportedAt"],
            "sourceMachine": source_machine,
            "sourceProjectPath": source_path,
            "projectIdentifier": snapshot["projectIdentifier"],
            "version": 3,
            "shardCount": None,
        }
        if include_meta_ts:
            meta["lastUpdatedAt"] = meta_ts
        return snapshot, meta

    def test_meta_last_updated_propagates_and_stateless_fast_skip(self):
        git_root = self.root / "meta-ts-root"
        repo = init_git_repo(git_root / "meta-repo", remote="git@github.com:acme/meta.git")
        chat_id = "26262626-2626-2626-2626-262626262626"
        snap, meta = self._remote_snapshot(
            chat_id,
            str(repo),
            composer_ts=1_700_000_000_000,
            meta_ts=1_700_000_500_000,
            source_project_path="/remote/other/meta-repo",
        )
        self._write_snapshot_files(meta["projectIdentifier"], chat_id, snap, meta)

        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )

        row = fetch_composer_header_row(self.global_db, chat_id)
        self.assertIsNotNone(row)
        self.assertEqual(row["lastUpdatedAt"], 1_700_000_500_000)
        value = json.loads(row["value"])
        self.assertEqual(value["lastUpdatedAt"], 1_700_000_500_000)

        if self.pull_state_path.exists():
            self.pull_state_path.write_text('{"version":1,"verified":{}}')
        paths.invalidate_headers_cache()
        with patch.object(importer, "is_cursor_running", return_value=False), patch.object(
            importer, "read_snapshot_file", side_effect=AssertionError("decompressed")
        ), patch.object(db, "backup_db", side_effect=AssertionError("backup")), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )

        repair_id = "27272727-2727-2727-2727-272727272727"
        ws_id = linux_workspace_id(str(repo))
        self._seed_chat(
            repair_id,
            ws_id,
            str(repo),
            name="Repair ts",
            last_updated_at=1_700_000_000_000,
        )
        conn = sqlite3.connect(str(self.global_db))
        conn.execute("DELETE FROM composerHeaders WHERE composerId = ?", (repair_id,))
        conn.commit()
        conn.close()
        snap_r, meta_r = self._remote_snapshot(
            repair_id,
            str(repo),
            name="Repair ts",
            composer_ts=1_700_000_000_000,
            meta_ts=1_700_000_900_000,
        )
        self._write_snapshot_files(meta_r["projectIdentifier"], repair_id, snap_r, meta_r)
        paths.invalidate_headers_cache()
        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )
        repaired = fetch_composer_header_row(self.global_db, repair_id)
        self.assertIsNotNone(repaired)
        self.assertEqual(repaired["lastUpdatedAt"], 1_700_000_900_000)

    def test_cross_machine_local_ahead_fast_skip(self):
        git_root = self.root / "ahead-root"
        repo = init_git_repo(git_root / "ahead-repo", remote="git@github.com:acme/ahead.git")
        chat_id = "28282828-2828-2828-2828-282828282828"
        ws_id = linux_workspace_id(str(repo))
        make_workspace(self.ws_storage, ws_id, str(repo), selected_ids=[chat_id])
        self._seed_chat(
            chat_id,
            ws_id,
            str(repo),
            name="Ahead",
            bubble_ids=["b1", "b2", "b3"],
            last_updated_at=1_700_000_800_000,
        )
        snap, meta = self._remote_snapshot(
            chat_id,
            str(repo),
            name="Ahead",
            bubble_ids=["b1", "b2"],
            composer_ts=1_700_000_000_000,
            meta_ts=1_700_000_000_000,
            source_machine="other-host",
        )
        self._write_snapshot_files(meta["projectIdentifier"], chat_id, snap, meta)
        with patch.object(importer, "is_cursor_running", return_value=False), patch.object(
            importer, "read_snapshot_file", side_effect=AssertionError("decompressed")
        ), patch.object(db, "backup_db", side_effect=AssertionError("backup")), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )

    def test_legacy_ledger_fast_skip_invalidation_and_live_repair(self):
        git_root = self.root / "ledger-root"
        repo = init_git_repo(
            git_root / "ledger-repo", remote="git@github.com:acme/ledger.git"
        )
        chat_id = "29292929-2929-2929-2929-292929292929"
        snap, meta = self._remote_snapshot(
            chat_id,
            str(repo),
            include_meta_ts=False,
            composer_ts=1_700_000_000_000,
        )
        snap_path = self._write_snapshot_files(
            meta["projectIdentifier"], chat_id, snap, meta
        )
        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )
        self.assertTrue(self.pull_state_path.exists())
        state = json.loads(self.pull_state_path.read_text())
        self.assertEqual(state.get("version"), 1)
        self.assertTrue(state.get("verified"))

        with patch.object(importer, "is_cursor_running", return_value=False), patch.object(
            importer, "read_snapshot_file", side_effect=AssertionError("decompressed")
        ), patch.object(db, "backup_db", side_effect=AssertionError("backup")), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )

        self.pull_state_path.write_text("{not-json")
        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )
        self.assertIsNotNone(get_kv(self.global_db, f"composerData:{chat_id}"))

        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )
        meta_path = snap_path.parent / f"{chat_id}.meta.json"
        meta_obj = json.loads(meta_path.read_text())
        meta_obj["name"] = "Changed"
        meta_path.write_text(json.dumps(meta_obj, indent=2))
        with patch.object(importer, "is_cursor_running", return_value=False), patch.object(
            importer, "read_snapshot_file", wraps=importer.read_snapshot_file
        ) as reader, patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )
        self.assertTrue(reader.called)

        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )
        conn = sqlite3.connect(str(self.global_db))
        conn.execute("DELETE FROM composerHeaders WHERE composerId = ?", (chat_id,))
        conn.commit()
        conn.close()
        paths.invalidate_headers_cache()
        backups = []
        orig_backup = db.backup_db

        def tracking_backup(db_path, keep=2):
            backups.append(Path(db_path))
            return orig_backup(db_path, keep=keep)

        with patch.object(importer, "is_cursor_running", return_value=False), patch.object(
            db, "backup_db", side_effect=tracking_backup
        ), patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )
        self.assertIsNotNone(fetch_composer_header_row(self.global_db, chat_id))
        self.assertEqual(len([p for p in backups if p == self.global_db]), 1)

        conn = sqlite3.connect(str(self.global_db))
        conn.execute(
            "DELETE FROM cursorDiskKV WHERE key = ?", (f"composerData:{chat_id}",)
        )
        conn.commit()
        conn.close()
        paths.invalidate_headers_cache()
        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )
        self.assertIsNotNone(get_kv(self.global_db, f"composerData:{chat_id}"))

        put_kv(
            self.global_db,
            f"composerData:{chat_id}",
            {
                "composerId": chat_id,
                "name": "Remote",
                "createdAt": 1_699_000_000_000,
                "fullConversationHeadersOnly": [{"bubbleId": "b1", "type": 1}],
                "unifiedMode": "agent",
                "lastUpdatedAt": 1_700_000_000_000,
            },
        )
        conn = sqlite3.connect(str(self.global_db))
        conn.execute(
            "DELETE FROM cursorDiskKV WHERE key = ?",
            (f"bubbleId:{chat_id}:b2",),
        )
        conn.execute(
            "DELETE FROM cursorDiskKV WHERE key = ?",
            (f"composerConvHeaders:{chat_id}:000000",),
        )
        conn.commit()
        conn.close()
        put_kv(
            self.global_db,
            f"composerConvHeaders:{chat_id}:000000",
            header_chunk(["b1"]),
        )
        paths.invalidate_headers_cache()
        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )
        self.assertIsNotNone(get_kv(self.global_db, f"bubbleId:{chat_id}:b2"))

    def test_single_repo_pull_noop_lazy_backup_and_no_temp_copies(self):
        chat_id = "30303030-3030-3030-3030-303030303030"
        remote_path = "/remote/other/project"
        snap, meta = self._remote_snapshot(
            chat_id,
            self.project_path,
            source_project_path=remote_path,
            composer_ts=1_700_000_000_000,
            meta_ts=1_700_000_500_000,
        )
        self._write_snapshot_files(meta["projectIdentifier"], chat_id, snap, meta)

        tmp_before = list_cursaves_tmp_dirs()
        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(self._pull_args(force=False, project=self.project_path))
        self.assertIsNotNone(get_kv(self.global_db, f"composerData:{chat_id}"))
        written = get_kv(self.global_db, f"composerData:{chat_id}")
        self.assertEqual(written["name"], "Remote")
        self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())

        backups_before = list(self.global_db.parent.glob("state.backup_*"))
        with patch.object(importer, "is_cursor_running", return_value=False), patch.object(
            importer, "read_snapshot_file", side_effect=AssertionError("decompressed")
        ), patch.object(db, "backup_db", side_effect=AssertionError("backup")), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(self._pull_args(force=False, project=self.project_path))
        self.assertEqual(
            list(self.global_db.parent.glob("state.backup_*")), backups_before
        )
        self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())

        ws_id = linux_workspace_id(self.project_path)
        ws_dir = self.ws_storage / ws_id
        self.assertTrue(ws_dir.is_dir())
        with patch.object(importer, "is_cursor_running", return_value=False), patch.object(
            importer, "read_snapshot_file", side_effect=AssertionError("decompressed")
        ), patch.object(db, "backup_db", side_effect=AssertionError("backup")), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(
                    force=False, project=self.project_path, workspace=ws_id
                )
            )

        new_id = "31313131-3131-3131-3131-313131313131"
        snap2, meta2 = self._remote_snapshot(
            new_id,
            self.project_path,
            name="Second",
            source_project_path=remote_path,
        )
        self._write_snapshot_files(meta2["projectIdentifier"], new_id, snap2, meta2)
        backups = []
        orig_backup = db.backup_db

        def tracking_backup(db_path, keep=2):
            backups.append(Path(db_path))
            return orig_backup(db_path, keep=keep)

        temp_copies = []
        orig_temp = db.CursorDB._open_temp_read_copy

        def tracking_temp(cdb_self):
            temp_copies.append(Path(cdb_self.db_path))
            return orig_temp(cdb_self)

        with patch.object(importer, "is_cursor_running", return_value=False), patch.object(
            db, "backup_db", side_effect=tracking_backup
        ), patch.object(
            db.CursorDB, "_open_temp_read_copy", tracking_temp
        ), patch("sys.stdout"), patch("sys.stderr"):
            cli.cmd_pull(self._pull_args(force=False, project=self.project_path))
        self.assertIsNotNone(get_kv(self.global_db, f"composerData:{new_id}"))
        self.assertEqual(len([p for p in backups if p == self.global_db]), 1)
        self.assertEqual(temp_copies, [])
        self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())

    def test_partially_deleted_chat_purges_stale_chunks_and_bubbles(self):
        git_root = self.root / "partial-delete-root"
        repo = init_git_repo(
            git_root / "partial-repo", remote="git@github.com:acme/partial.git"
        )
        chat_id = "32323232-3232-3232-3232-323232323232"
        snap, meta = self._remote_snapshot(
            chat_id,
            str(repo),
            bubble_ids=["b1", "b2"],
            include_meta_ts=True,
        )
        self._write_snapshot_files(meta["projectIdentifier"], chat_id, snap, meta)
        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )

        # Simulate partial deletion: composerData removed, stale chunk and orphan bubble remain.
        conn = sqlite3.connect(str(self.global_db))
        conn.execute(
            "DELETE FROM cursorDiskKV WHERE key = ?", (f"composerData:{chat_id}",)
        )
        conn.commit()
        conn.close()
        put_kv(
            self.global_db,
            f"composerConvHeaders:{chat_id}:000099",
            header_chunk(["orphan-stale"]),
        )
        put_kv(
            self.global_db,
            f"bubbleId:{chat_id}:orphan-stale",
            {"bubbleId": "orphan-stale", "text": "phantom"},
        )
        paths.invalidate_headers_cache()

        with patch.object(importer, "is_cursor_running", return_value=False), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )

        self.assertIsNotNone(get_kv(self.global_db, f"composerData:{chat_id}"))
        self.assertIsNotNone(get_kv(self.global_db, f"bubbleId:{chat_id}:b1"))
        self.assertIsNotNone(get_kv(self.global_db, f"bubbleId:{chat_id}:b2"))
        self.assertIsNone(
            get_kv(self.global_db, f"composerConvHeaders:{chat_id}:000099")
        )
        self.assertIsNone(get_kv(self.global_db, f"bubbleId:{chat_id}:orphan-stale"))

        with patch.object(importer, "is_cursor_running", return_value=False), patch.object(
            importer, "read_snapshot_file", side_effect=AssertionError("decompressed")
        ), patch.object(db, "backup_db", side_effect=AssertionError("backup")), patch(
            "sys.stdout"
        ), patch("sys.stderr"):
            cli.cmd_pull(
                self._pull_args(git_root=str(git_root), force=False, project=None)
            )

    def test_empty_snapshot_or_meta_returns_none_fingerprint(self):
        snap_dir = self.snapshots_dir / "empty-fp-proj"
        snap_dir.mkdir(parents=True, exist_ok=True)
        cid = "33333333-3333-3333-3333-333333333333"
        sf = snap_dir / f"{cid}.json.gz"
        meta_path = snap_dir / f"{cid}.meta.json"

        meta_path.write_bytes(b"")
        sf.write_bytes(b"nonempty")
        self.assertIsNone(importer._compute_snapshot_fingerprint(sf))

        meta_path.write_text('{"composerId":"33333333-3333-3333-3333-333333333333"}')
        sf.write_bytes(b"")
        self.assertIsNone(importer._compute_snapshot_fingerprint(sf))


class TestIndexedPrefixQueries(IncrementalGitRootTestCase):
    TABLES = ("cursorDiskKV", "ItemTable")

    def _open_kv_db(self, db_path: Path) -> sqlite3.Connection:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(db_path))
        conn.execute("CREATE TABLE IF NOT EXISTS ItemTable (key TEXT UNIQUE, value BLOB)")
        conn.execute("CREATE TABLE IF NOT EXISTS cursorDiskKV (key TEXT UNIQUE, value BLOB)")
        return conn

    def _insert_key(self, db_path: Path, key, table: str = "cursorDiskKV") -> None:
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            f"INSERT OR REPLACE INTO {table} (key, value) VALUES (?, ?)",
            (key, b"v"),
        )
        conn.commit()
        conn.close()

    def _remaining_keys(self, db_path: Path, table: str = "cursorDiskKV") -> list:
        conn = sqlite3.connect(str(db_path))
        rows = [r[0] for r in conn.execute(f"SELECT key FROM {table} ORDER BY key ASC")]
        conn.close()
        return rows

    def _assert_indexed_plan(
        self,
        conn: sqlite3.Connection,
        sql: str,
        params: tuple = (),
        *,
        ordered: bool = False,
    ) -> None:
        details = [
            row[-1] for row in conn.execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()
        ]
        self.assertTrue(details, msg=sql)
        self.assertTrue(
            any("SEARCH" in detail and "USING " in detail for detail in details),
            msg=details,
        )
        self.assertFalse(any("SCAN" in detail for detail in details), msg=details)
        if ordered:
            self.assertFalse(
                any("USE TEMP B-TREE FOR ORDER BY" in detail for detail in details),
                msg=details,
            )

    def test_explain_query_plan_uses_key_index(self):
        conn = sqlite3.connect(":memory:")
        for table in self.TABLES:
            conn.execute(f"CREATE TABLE {table} (key TEXT UNIQUE, value BLOB)")

        ascii_prefix = "bubbleId:aaaaaaaa-1111-1111-1111-111111111111:"
        max_prefix = "\U0010ffff"
        ascii_clause, ascii_params = db._prefix_range_clause(ascii_prefix)
        max_clause, max_params = db._prefix_range_clause(max_prefix)
        count_prefix = "bubbleId:"
        count_clause, count_params = db._prefix_range_clause(count_prefix)
        chunk_prefix = "composerConvHeaders:aaaaaaaa-1111-1111-1111-111111111111:"
        chunk_clause, chunk_params = db._prefix_range_clause(chunk_prefix)
        all_clause, all_params = db._prefix_range_clause("composerConvHeaders:")

        for table in self.TABLES:
            self._assert_indexed_plan(
                conn,
                f"SELECT key FROM {table} WHERE {ascii_clause} ORDER BY key ASC",
                ascii_params,
                ordered=True,
            )
            self._assert_indexed_plan(
                conn,
                f"SELECT 1 FROM {table} WHERE {ascii_clause} LIMIT 1",
                ascii_params,
            )
            self._assert_indexed_plan(
                conn,
                f"SELECT key FROM {table} WHERE {max_clause} ORDER BY key ASC",
                max_params,
                ordered=True,
            )
            self._assert_indexed_plan(
                conn,
                f"SELECT 1 FROM {table} WHERE {max_clause} LIMIT 1",
                max_params,
            )
            self._assert_indexed_plan(
                conn,
                f"""SELECT SUBSTR(key, {len(count_prefix) + 1}, 36) AS cid, COUNT(*)
                    FROM {table}
                    WHERE {count_clause}
                    GROUP BY cid""",
                count_params,
            )
            self._assert_indexed_plan(
                conn,
                f"SELECT key, value FROM {table} WHERE {chunk_clause} ORDER BY key ASC",
                chunk_params,
                ordered=True,
            )
            self._assert_indexed_plan(
                conn,
                f"SELECT key, value FROM {table} WHERE {all_clause}",
                all_params,
            )
            self._assert_indexed_plan(
                conn,
                f"DELETE FROM {table} WHERE {ascii_clause}",
                ascii_params,
            )
            self._assert_indexed_plan(
                conn,
                f"DELETE FROM {table} WHERE {max_clause}",
                max_params,
            )
        conn.close()

    def test_prefix_range_bounds_unicode_and_empty(self):
        with self.assertRaises(ValueError):
            db._prefix_range_bounds("")
        self.assertEqual(db._prefix_range_bounds("abc:"), ("abc:", "abc;"))
        self.assertEqual(db._prefix_range_bounds("x\ud7ff"), ("x\ud7ff", "x\ue000"))
        self.assertEqual(
            db._prefix_range_bounds("x\ud7ff\U0010ffff"),
            ("x\ud7ff\U0010ffff", "x\ue000"),
        )
        self.assertEqual(db._prefix_range_bounds("a\U0010ffff"), ("a\U0010ffff", "b"))
        self.assertEqual(db._prefix_range_bounds("\U0010ffff"), ("\U0010ffff", None))
        self.assertEqual(
            db._prefix_range_bounds("\U0010ffff\U0010ffff"),
            ("\U0010ffff\U0010ffff", None),
        )
        self.assertEqual(
            db._prefix_range_clause("\U0010ffff"),
            ("key >= ? AND key < X''", ("\U0010ffff",)),
        )

    def test_ascii_adjacency_and_case_sensitivity(self):
        kv_db = self.root / "ascii.vscdb"
        conn = self._open_kv_db(kv_db)
        conn.commit()
        conn.close()
        for key in ("abc", "abc:1", "abc;", "bubbleId:a:1", "BUBBLEID:a:1"):
            self._insert_key(kv_db, key)

        with db.CursorDB(kv_db) as cdb:
            self.assertEqual(cdb.list_keys("abc:"), ["abc:1"])
            self.assertTrue(cdb.has_key_prefix("abc:"))
            self.assertNotIn("abc", cdb.list_keys("abc:"))
            self.assertNotIn("abc;", cdb.list_keys("abc:"))
            self.assertEqual(cdb.list_keys("bubbleId:a:"), ["bubbleId:a:1"])
            self.assertNotIn("BUBBLEID:a:1", cdb.list_keys("bubbleId:a:"))
            self.assertTrue(cdb.has_key_prefix("bubbleId:a:"))
            self.assertEqual(cdb.list_keys("BUBBLEID:a:"), ["BUBBLEID:a:1"])
            self.assertFalse(cdb.has_key_prefix("bubbleid:a:"))

    def test_surrogate_gap_bounds_bind_cleanly(self):
        kv_db = self.root / "surrogate.vscdb"
        conn = self._open_kv_db(kv_db)
        conn.commit()
        conn.close()
        match_a = "x\ud7ff-keep"
        match_b = "x\ud7ff\U0010ffff-keep"
        self._insert_key(kv_db, match_a)
        self._insert_key(kv_db, match_b)
        self._insert_key(kv_db, "x\ue000-skip")

        with db.CursorDB(kv_db) as cdb:
            self.assertEqual(cdb.list_keys("x\ud7ff"), [match_a, match_b])
            self.assertTrue(cdb.has_key_prefix("x\ud7ff"))
            self.assertEqual(cdb.list_keys("x\ud7ff\U0010ffff"), [match_b])
            self.assertTrue(cdb.has_key_prefix("x\ud7ff\U0010ffff"))

    def test_trailing_max_unicode_prefix(self):
        kv_db = self.root / "trailing-max.vscdb"
        conn = self._open_kv_db(kv_db)
        conn.commit()
        conn.close()
        self._insert_key(kv_db, "a\U0010ffff")
        self._insert_key(kv_db, "a\U0010ffffz")
        self._insert_key(kv_db, "b")

        with db.CursorDB(kv_db) as cdb:
            self.assertEqual(cdb.list_keys("a\U0010ffff"), ["a\U0010ffff", "a\U0010ffffz"])
            self.assertTrue(cdb.has_key_prefix("a\U0010ffff"))
            self.assertNotIn("b", cdb.list_keys("a\U0010ffff"))

    def test_all_max_unicode_prefix_excludes_blobs(self):
        kv_db = self.root / "all-max.vscdb"
        conn = self._open_kv_db(kv_db)
        conn.commit()
        conn.close()
        text_keys = [
            "\U0010ffff",
            "\U0010ffff-tail",
            "\U0010ffff\U0010ffff",
            "\U0010ffff\U0010ffff-tail",
        ]
        for key in text_keys:
            self._insert_key(kv_db, key)
        self._insert_key(kv_db, "ascii-skip")
        blob_keys = [b"", b"\x00", b"\xff"]
        for blob in blob_keys:
            self._insert_key(kv_db, blob)

        with db.CursorDB(kv_db) as cdb:
            listed = cdb.list_keys("\U0010ffff")
            self.assertEqual(
                listed,
                [
                    "\U0010ffff",
                    "\U0010ffff-tail",
                    "\U0010ffff\U0010ffff",
                    "\U0010ffff\U0010ffff-tail",
                ],
            )
            self.assertTrue(all(isinstance(key, str) for key in listed))
            self.assertTrue(cdb.has_key_prefix("\U0010ffff"))
            self.assertEqual(
                cdb.list_keys("\U0010ffff\U0010ffff"),
                ["\U0010ffff\U0010ffff", "\U0010ffff\U0010ffff-tail"],
            )
            deleted = cdb.delete_keys_by_prefix("\U0010ffff\U0010ffff")
            self.assertEqual(deleted, 2)

        remaining = self._remaining_keys(kv_db)
        self.assertIn("\U0010ffff", remaining)
        self.assertIn("\U0010ffff-tail", remaining)
        self.assertIn("ascii-skip", remaining)
        self.assertNotIn("\U0010ffff\U0010ffff", remaining)
        for blob in blob_keys:
            self.assertIn(blob, remaining)

        with db.CursorDB(kv_db) as cdb:
            deleted_all = cdb.delete_keys_by_prefix("\U0010ffff")
            self.assertEqual(deleted_all, 2)
            self.assertEqual(cdb.list_keys("\U0010ffff"), [])
            self.assertFalse(cdb.has_key_prefix("\U0010ffff"))
        remaining_after = self._remaining_keys(kv_db)
        self.assertNotIn("\U0010ffff", remaining_after)
        self.assertIn("ascii-skip", remaining_after)
        for blob in blob_keys:
            self.assertIn(blob, remaining_after)

    def test_literal_metacharacters_match_exactly(self):
        kv_db = self.root / "meta.vscdb"
        conn = self._open_kv_db(kv_db)
        conn.commit()
        conn.close()
        prefixes = ["%", "_", "\\", "*", "?", "[", "]"]
        for prefix in prefixes:
            keep = f"lit:{prefix}:keep"
            other = f"lit:X:other-{ord(prefix[0])}"
            self._insert_key(kv_db, keep)
            self._insert_key(kv_db, other)
            with db.CursorDB(kv_db) as cdb:
                self.assertEqual(cdb.list_keys(f"lit:{prefix}:"), [keep])
                self.assertTrue(cdb.has_key_prefix(f"lit:{prefix}:"))
                self.assertEqual(cdb.delete_keys_by_prefix(f"lit:{prefix}:"), 1)
            remaining = self._remaining_keys(kv_db)
            self.assertNotIn(keep, remaining)
            self.assertIn(other, remaining)

    def test_empty_prefix_and_ascending_order(self):
        empty_db = self.root / "empty-prefix.vscdb"
        conn = self._open_kv_db(empty_db)
        conn.commit()
        conn.close()

        with db.CursorDB(empty_db) as cdb:
            self.assertEqual(cdb.list_keys(""), [])
            self.assertEqual(cdb.list_keys("", table="ItemTable"), [])
            self.assertFalse(cdb.has_key_prefix(""))
            self.assertFalse(cdb.has_key_prefix("", table="ItemTable"))

        filled_db = self.root / "filled-prefix.vscdb"
        conn = self._open_kv_db(filled_db)
        conn.commit()
        conn.close()
        for table in self.TABLES:
            self._insert_key(filled_db, "zeta", table=table)
            self._insert_key(filled_db, "alpha", table=table)
            self._insert_key(filled_db, "mu", table=table)

        with db.CursorDB(filled_db) as cdb:
            for table in self.TABLES:
                self.assertEqual(
                    cdb.list_keys("", table=table),
                    ["alpha", "mu", "zeta"],
                )
                self.assertEqual(
                    cdb.list_keys("a", table=table),
                    ["alpha"],
                )
                self.assertTrue(cdb.has_key_prefix("", table=table))
                self.assertTrue(cdb.has_key_prefix("a", table=table))
                self.assertFalse(cdb.has_key_prefix("zzz", table=table))

    def test_has_key_prefix_missing_table_keeps_direct_read(self):
        legacy = self.root / "no-kv.vscdb"
        conn = sqlite3.connect(str(legacy))
        conn.execute("CREATE TABLE ItemTable (key TEXT UNIQUE, value BLOB)")
        conn.commit()
        conn.close()
        tmp_before = list_cursaves_tmp_dirs()
        with db.CursorDB(legacy, direct_read_only=True) as cdb:
            self.assertFalse(cdb.has_key_prefix("bubbleId:x:"))
            self.assertTrue(cdb.is_direct_read)
            self.assertIsNone(cdb._tmp_path)
        self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())

    def test_has_key_prefix_falls_back_on_lock(self):
        chat_id = "aaaaaaaa-1111-1111-1111-111111111111"
        put_kv(self.global_db, f"bubbleId:{chat_id}:b1", {"bubbleId": "b1"})
        tmp_before = list_cursaves_tmp_dirs()
        with db.CursorDB(self.global_db, direct_read_only=True) as cdb:
            self.assertTrue(cdb.has_key_prefix(f"bubbleId:{chat_id}:"))
            self.assertTrue(cdb.is_direct_read)

            class LockedConn:
                def __init__(self, conn):
                    self._conn = conn

                def execute(self, *args, **kwargs):
                    raise sqlite3.OperationalError("database is locked")

                def close(self):
                    self._conn.close()

            cdb._conn = LockedConn(cdb._conn)
            self.assertTrue(cdb.has_key_prefix(f"bubbleId:{chat_id}:"))
            self.assertFalse(cdb.has_key_prefix("missing-prefix:"))
            self.assertFalse(cdb.is_direct_read)
            self.assertIsNotNone(cdb._tmp_path)
        self.assertEqual(list_cursaves_tmp_dirs() - tmp_before, set())

    def test_sibling_prefix_helpers(self):
        kv_db = self.root / "siblings.vscdb"
        conn = self._open_kv_db(kv_db)
        conn.executescript(COMPOSER_HEADERS_DDL)
        conn.commit()
        conn.close()

        cid_keep = "aaaaaaaa-1111-1111-1111-111111111111"
        cid_wild = "bbbbbbbb-2222-2222-2222-222222222222"
        put_kv(kv_db, f"foo_bar:{cid_keep}:one", {"n": 1})
        put_kv(kv_db, f"foo_bar:{cid_keep}:two", {"n": 2})
        put_kv(kv_db, f"fooXbar:{cid_wild}:one", {"n": 3})
        put_kv(
            kv_db,
            f"composerConvHeaders:{cid_keep}:000002",
            [{"bubbleId": "c2"}],
        )
        put_kv(
            kv_db,
            f"composerConvHeaders:{cid_keep}:000000",
            [{"bubbleId": "c0"}],
        )
        put_kv(
            kv_db,
            f"composerConvHeaders:{cid_keep}:000001",
            [{"bubbleId": "c1a"}, {"bubbleId": "c1b"}],
        )
        put_kv(kv_db, "keep-me", {"ok": True})

        with db.CursorDB(kv_db) as cdb:
            counts = cdb.count_keys_by_chat_prefix("foo_bar")
            self.assertEqual(counts, {cid_keep: 2})
            self.assertNotIn(cid_wild, counts)

            chunks = cdb.get_conv_header_chunks(cid_keep)
            self.assertEqual(list(chunks.keys()), ["000000", "000001", "000002"])
            self.assertEqual(
                [h["bubbleId"] for h in chunks["000001"]],
                ["c1a", "c1b"],
            )
            self.assertEqual(cdb.get_all_conv_header_counts(), {cid_keep: 4})

            deleted = cdb.delete_keys_by_prefix(f"foo_bar:{cid_keep}:")
            self.assertEqual(deleted, 2)
            cdb.release_read_conn()
            self.assertEqual(cdb.list_keys(f"foo_bar:{cid_keep}:"), [])
            self.assertEqual(
                cdb.list_keys(f"fooXbar:{cid_wild}:"),
                [f"fooXbar:{cid_wild}:one"],
            )

            deleted_all = cdb.delete_keys_by_prefix("")
            self.assertGreaterEqual(deleted_all, 1)
            cdb.release_read_conn()
            self.assertEqual(cdb.list_keys(""), [])
            self.assertFalse(cdb.has_key_prefix(""))

    def test_fast_skip_uses_has_key_prefix(self):
        chat_id = "44444444-4444-4444-4444-444444444444"
        ws_id = "wsprefix000000000000000000000001"
        ws_dir = self._seed_chat(chat_id, ws_id, self.project_path)
        helper = TestPullFastSkipAndLedger()
        snap, meta = helper._remote_snapshot(
            chat_id,
            self.project_path,
            meta_ts=1_700_000_000_000,
            source_machine=self.machine_id,
        )
        snap_path = self._write_snapshot_files(
            meta["projectIdentifier"], chat_id, snap, meta
        )
        self.assertGreater(meta["messageCount"], 0)

        with db.CursorDB(self.global_db) as read_cdb:
            with patch.object(
                read_cdb, "has_key_prefix", wraps=read_cdb.has_key_prefix
            ) as has_mock, patch.object(
                read_cdb, "list_keys", wraps=read_cdb.list_keys
            ) as list_mock:
                skipped = importer._can_fast_skip_snapshot(
                    snap_path,
                    ws_dir,
                    read_cdb,
                    ws_reg_state=(
                        {"selectedComposerIds": [chat_id]},
                        {chat_id},
                    ),
                )
                self.assertTrue(skipped)
                has_mock.assert_called_with(f"bubbleId:{chat_id}:")
                list_mock.assert_not_called()

            read_cdb.delete_keys_by_prefix(f"bubbleId:{chat_id}:")
            read_cdb.release_read_conn()
            with patch.object(
                read_cdb, "has_key_prefix", wraps=read_cdb.has_key_prefix
            ) as has_mock, patch.object(
                read_cdb, "list_keys", wraps=read_cdb.list_keys
            ) as list_mock:
                skipped_without_bubbles = importer._can_fast_skip_snapshot(
                    snap_path,
                    ws_dir,
                    read_cdb,
                    ws_reg_state=(
                        {"selectedComposerIds": [chat_id]},
                        {chat_id},
                    ),
                )
                self.assertFalse(skipped_without_bubbles)
                has_mock.assert_called_with(f"bubbleId:{chat_id}:")
                list_mock.assert_not_called()


if __name__ == "__main__":
    unittest.main()
