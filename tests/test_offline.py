#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pan-cleaner 离线自查（不访问百度 API，不依赖第三方库）。

覆盖：
- 路径前缀边界、keeper 排序确定性
- plan 缺 md5 统计、plan CSV 结构校验
- keeper 失效检查、执行后状态核实（move/delete）
- scan 暂存表回滚、has_more 字符串兼容
- local 多根扫描与按根清理、local plan/apply 全链路
- baidu plan --vs-local 的 LOCAL_COVERED 生成与本地待删排除

运行：python3 -m unittest discover -s tests -v
"""

import builtins
import contextlib
import csv
import hashlib
import io
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

# 离线环境可能没装 requests；测试不访问网络，注入最小 stub 即可
if "requests" not in sys.modules:
    import types

    _requests = types.ModuleType("requests")

    class _RequestException(Exception):
        pass

    _requests.RequestException = _RequestException
    _requests.request = lambda *a, **k: None
    _requests.post = lambda *a, **k: None
    sys.modules["requests"] = _requests

from providers import baidu, local  # noqa: E402


def _md5(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


def _quiet(fn, *args, **kwargs):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        fn(*args, **kwargs)
    return buf.getvalue()


def _make_sqlite(path: Path, schema: str, rows=None):
    con = sqlite3.connect(path)
    con.executescript(schema)
    if rows:
        for sql, params in rows:
            con.execute(sql, params)
    con.commit()
    con.close()


class PathBoundaryTest(unittest.TestCase):
    def test_baidu_prefix(self):
        self.assertTrue(baidu._path_has_prefix("/work/a.mkv", "/work"))
        self.assertTrue(baidu._path_has_prefix("/work", "/work"))
        self.assertFalse(baidu._path_has_prefix("/workshop/a.mkv", "/work"))
        self.assertTrue(baidu._path_has_prefix("/anything", "/"))

    def test_local_prefix_windows(self):
        self.assertTrue(local._path_has_prefix(r"D:\Downloads\a.mkv", r"D:\Downloads"))
        self.assertFalse(local._path_has_prefix(r"D:\Downloads_old\a.mkv", r"D:\Downloads"))


class BaiduPlanTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self._saved = (baidu.DB_FILE, baidu.LOCAL_PLAN_FILE, baidu.FAILED_FILE,
                       baidu.JOURNAL_FILE, baidu.time.sleep)
        baidu.DB_FILE = self.dir / "baidu.db"
        baidu.LOCAL_PLAN_FILE = self.dir / "local_plan.csv"
        baidu.FAILED_FILE = self.dir / "failed.csv"
        baidu.JOURNAL_FILE = self.dir / "journal.jsonl"
        baidu.time.sleep = lambda *_: None

    def tearDown(self):
        (baidu.DB_FILE, baidu.LOCAL_PLAN_FILE, baidu.FAILED_FILE,
         baidu.JOURNAL_FILE, baidu.time.sleep) = self._saved
        self.tmp.cleanup()

    def _seed(self, rows, status="done"):
        con = baidu.db()
        con.execute("DELETE FROM files")
        con.execute("DELETE FROM scan_meta")
        for path, fs_id, size, md5, mtime in rows:
            con.execute(
                "INSERT INTO files VALUES (?,?,?,?,?,?,?)",
                (path, fs_id, size, md5, mtime, 0, 0),
            )
        con.execute("INSERT INTO scan_meta VALUES ('scan_status', ?)", (status,))
        con.commit()
        con.close()

    def _args(self, out, **kw):
        base = dict(strategy=None, out=str(out), min_size=0, keep_paths=None,
                    vs_local=False, local_db=None, allow_partial=False)
        base.update(kw)
        return Namespace(**base)

    def test_missing_md5_counted_and_keeper_deterministic(self):
        # 3 个同大小同 md5（同深度同 mtime）+ 1 个同大小但缺 md5
        self._seed([
            ("/b/x.mkv", 1, 100, "m1", 111),
            ("/a/x.mkv", 2, 100, "m1", 111),
            ("/c/x.mkv", 3, 100, "m1", 111),
            ("/d/no-md5.bin", 4, 100, "", 111),
        ])
        out1 = self.dir / "p1.csv"
        text = _quiet(baidu.cmd_plan, self._args(out1))
        self.assertIn("因缺 md5 无法判重: 1 个", text)
        self.assertIn("其中 1 个与其他文件同大小", text)

        def keep_path(p):
            with open(p, encoding="utf-8-sig") as fp:
                return [r["path"] for r in csv.DictReader(fp) if r["action"] == "KEEP"]

        k1 = keep_path(out1)
        out2 = self.dir / "p2.csv"
        _quiet(baidu.cmd_plan, self._args(out2))
        self.assertEqual(len(k1), 1)
        self.assertEqual(k1, keep_path(out2))
        self.assertEqual(k1[0], "/a/x.mkv")   # 最浅 + path 兜底

    def test_validate_plan_rejects_bad_csv(self):
        good = [
            dict(group_id="1", action="KEEP", path="/a", fs_id="1", size="10", md5="m", keeper_path="/a", dup_count="1"),
            dict(group_id="1", action="DUPLICATE", path="/b", fs_id="2", size="10", md5="m", keeper_path="/a", dup_count="1"),
        ]
        self.assertEqual(set(baidu._validate_plan(good)), {"1"})

        dup_path = list(good) + [dict(good[1])]
        with self.assertRaises(SystemExit):
            baidu._validate_plan(dup_path)

        two_keep = list(good) + [dict(good[0], path="/c", fs_id="3")]
        with self.assertRaises(SystemExit):
            baidu._validate_plan(two_keep)

        keeper_dup = list(good) + [dict(good[0], action="DUPLICATE", fs_id="9")]
        with self.assertRaises(SystemExit):
            baidu._validate_plan(keeper_dup)

    def test_verify_keepers(self):
        keepers = [dict(group_id="1", action="KEEP", path="/a", fs_id="1", size="10", md5="m")]
        with mock.patch.object(baidu, "_filemetas", return_value={}):
            self.assertEqual(baidu._verify_keepers(keepers, [])["1"], "keeper 已不存在")
        with mock.patch.object(baidu, "_filemetas", return_value={
            1: dict(fs_id=1, path="/_dedupe_trash/a", size=10, md5="m")}):
            self.assertIn("回收目录", baidu._verify_keepers(keepers, [])["1"])
        with mock.patch.object(baidu, "_filemetas", return_value={
            1: dict(fs_id=1, path="/a", size=10, md5="m")}):
            self.assertEqual(baidu._verify_keepers(keepers, []), {})


class ConfirmAppliedTest(unittest.TestCase):
    def setUp(self):
        self._sleep = baidu.time.sleep
        baidu.time.sleep = lambda *_: None

    def tearDown(self):
        baidu.time.sleep = self._sleep

    def test_move_confirmed(self):
        items = [dict(fs_id=1, path="/a", size=1)]
        with mock.patch.object(baidu, "_filemetas", return_value={
                1: dict(fs_id=1, path="/_dedupe_trash/a__fsid1")}):
            ok, bad = baidu._confirm_applied("move", items, [])
        self.assertEqual(len(ok), 1)
        self.assertEqual(bad, [])

    def test_delete_confirmed_and_failed(self):
        items = [dict(fs_id=1, path="/a", size=1)]
        with mock.patch.object(baidu, "_filemetas", return_value={}):
            ok, bad = baidu._confirm_applied("delete", items, [])
        self.assertEqual(len(ok), 1)

        with mock.patch.object(baidu, "_filemetas", return_value={
                1: dict(fs_id=1, path="/a")}):
            ok, bad = baidu._confirm_applied("delete", items, [])
        self.assertEqual(ok, [])
        self.assertEqual(len(bad), 1)


class BaiduScanTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self._saved = (baidu.DB_FILE, baidu.time.sleep, baidu._check_scope, baidu._listall)
        baidu.DB_FILE = self.dir / "baidu.db"
        baidu.time.sleep = lambda *_: None
        baidu._check_scope = lambda root: None

    def tearDown(self):
        (baidu.DB_FILE, baidu.time.sleep, baidu._check_scope, baidu._listall) = self._saved
        self.tmp.cleanup()

    def _seed_old_index(self):
        con = baidu.db()
        con.execute("INSERT INTO files VALUES ('/old.mkv', 9, 1, 'm', 1, 0, 0)")
        con.execute("INSERT OR REPLACE INTO scan_meta VALUES ('scan_status', 'done')")
        con.commit()
        con.close()

    def test_scan_failure_keeps_old_index(self):
        self._seed_old_index()

        def fail(*a, **kw):
            raise RuntimeError("network down")

        baidu._listall = fail
        with self.assertRaises(RuntimeError):
            _quiet(baidu.cmd_scan, Namespace(root="/"))
        con = sqlite3.connect(baidu.DB_FILE)
        rows = con.execute("SELECT path FROM files").fetchall()
        status = con.execute("SELECT value FROM scan_meta WHERE key='scan_status'").fetchone()
        con.close()
        self.assertEqual(rows, [("/old.mkv",)])
        self.assertEqual(status[0], "done")

    def test_scan_has_more_string_zero_and_counts(self):
        self._seed_old_index()
        calls = []

        def fake(path, start=0, limit=1000):
            calls.append(start)
            if start == 0:
                return {"list": [
                    dict(path="/a.mkv", fs_id=1, size=10, md5="m", isdir=0),
                    dict(path="/_dedupe_trash/old.mkv", fs_id=2, size=10, md5="m", isdir=0),
                ], "has_more": 1, "cursor": 100}
            return {"list": [dict(path="/dir", fs_id=3, size=0, md5="", isdir=1)],
                    "has_more": "0"}

        baidu._listall = fake
        text = _quiet(baidu.cmd_scan, Namespace(root="/"))
        self.assertEqual(calls, [0, 100])
        self.assertIn("接口返回 3 项", text)
        con = sqlite3.connect(baidu.DB_FILE)
        rows = con.execute("SELECT path FROM files ORDER BY path").fetchall()
        meta = dict(con.execute("SELECT key, value FROM scan_meta").fetchall())
        con.close()
        self.assertEqual([r[0] for r in rows], ["/a.mkv", "/dir"])
        self.assertEqual(meta["scan_status"], "done")
        self.assertEqual(meta["scan_file_count"], "1")
        self.assertEqual(meta["scan_trash_skipped"], "1")

    def test_custom_trash_root_filtered(self):
        con = baidu.db()
        con.execute("INSERT OR REPLACE INTO scan_meta VALUES ('trash_roots', ?)",
                    (json.dumps(["/backup/dup"]),))
        con.commit()
        con.close()

        def fake(path, start=0, limit=1000):
            return {"list": [
                dict(path="/backup/dup/a.mkv", fs_id=1, size=10, md5="m", isdir=0),
                dict(path="/backup/dup2/b.mkv", fs_id=2, size=10, md5="m", isdir=0),
                dict(path="/normal.mkv", fs_id=3, size=10, md5="m", isdir=0),
            ], "has_more": 0}

        baidu._listall = fake
        _quiet(baidu.cmd_scan, Namespace(root="/"))
        con = sqlite3.connect(baidu.DB_FILE)
        rows = {r[0] for r in con.execute("SELECT path FROM files")}
        con.close()
        self.assertIn("/normal.mkv", rows)
        self.assertIn("/backup/dup2/b.mkv", rows)
        self.assertNotIn("/backup/dup/a.mkv", rows)


class LocalProviderTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self._saved = (local.DB_FILE, local.JOURNAL_FILE, local.FAILED_FILE, local.PLAN_FILE)
        local.DB_FILE = self.dir / "local.db"
        local.JOURNAL_FILE = self.dir / "journal.jsonl"
        local.FAILED_FILE = self.dir / "failed.csv"
        local.PLAN_FILE = self.dir / "plan.csv"

    def tearDown(self):
        (local.DB_FILE, local.JOURNAL_FILE, local.FAILED_FILE, local.PLAN_FILE) = self._saved
        self.tmp.cleanup()

    def _write(self, path: Path, data: bytes):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path

    def test_multi_root_scan_keeps_other_root_rows(self):
        r1, r2 = self.dir / "r1", self.dir / "r2"
        self._write(r1 / "a.bin", b"A" * 100)
        self._write(r2 / "b.bin", b"B" * 100)

        _quiet(local.cmd_scan, Namespace(root=[str(r1), str(r2)], min_size=0))
        con = sqlite3.connect(local.DB_FILE)
        self.assertEqual(con.execute("SELECT COUNT(*) FROM files").fetchone()[0], 2)
        roots = json.loads(dict(con.execute("SELECT key,value FROM scan_meta").fetchall())["scan_roots"])
        con.close()
        self.assertEqual(len(roots), 2)

        # 删掉 r1 的旧文件并重扫 r1：r1 旧行应消失，r2 行保留
        (r1 / "a.bin").unlink()
        self._write(r1 / "new.bin", b"C" * 50)
        _quiet(local.cmd_scan, Namespace(root=[str(r1)], min_size=0))
        con = sqlite3.connect(local.DB_FILE)
        paths = {r[0] for r in con.execute("SELECT path FROM files")}
        con.close()
        self.assertIn(str(r2 / "b.bin"), paths)
        self.assertIn(str(r1 / "new.bin"), paths)
        self.assertNotIn(str(r1 / "a.bin"), paths)

    def test_plan_and_apply_move(self):
        root = self.dir / "root"
        f1 = self._write(root / "keep.bin", b"X" * 200)
        f2 = self._write(root / "sub" / "dup.bin", b"X" * 200)
        _quiet(local.cmd_scan, Namespace(root=[str(root)], min_size=0))
        _quiet(local.cmd_plan, Namespace(min_size=0, strategy="shallow", keep_paths="",
                                         out=str(local.PLAN_FILE), allow_partial=False))

        with open(local.PLAN_FILE, encoding="utf-8-sig") as fp:
            rows = list(csv.DictReader(fp))
        dups = [r for r in rows if r["action"] == "DUPLICATE"]
        self.assertEqual(len(dups), 1)
        self.assertEqual(dups[0]["path"], str(f2))   # 更深的路径被标记为重复

        _quiet(local.cmd_apply, Namespace(plan=str(local.PLAN_FILE), mode="move", move_to=None,
                                          dry_run=True, verify_md5=False))
        self.assertTrue(f2.exists())   # dry-run 不动文件

        with mock.patch.object(builtins, "input", lambda *_: "YES"):
            _quiet(local.cmd_apply, Namespace(plan=str(local.PLAN_FILE), mode="move", move_to=None,
                                             dry_run=False, verify_md5=False))
        self.assertTrue(f1.exists())
        self.assertFalse(f2.exists())
        trash = root / local.TRASH_DIRNAME
        self.assertTrue(any(trash.iterdir()))


class BaiduApplyTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self._saved = (baidu.DB_FILE, baidu.LOCAL_PLAN_FILE, baidu.FAILED_FILE,
                       baidu.JOURNAL_FILE, baidu.time.sleep, baidu._authorized_paths,
                       baidu._filemetas, baidu._filemanager, baidu._ensure_dir)
        baidu.DB_FILE = self.dir / "baidu.db"
        baidu.LOCAL_PLAN_FILE = self.dir / "no_local_plan.csv"
        baidu.FAILED_FILE = self.dir / "failed.csv"
        baidu.JOURNAL_FILE = self.dir / "journal.jsonl"
        baidu.time.sleep = lambda *_: None
        baidu._authorized_paths = lambda: []
        baidu._ensure_dir = lambda path: None

    def tearDown(self):
        (baidu.DB_FILE, baidu.LOCAL_PLAN_FILE, baidu.FAILED_FILE,
         baidu.JOURNAL_FILE, baidu.time.sleep, baidu._authorized_paths,
         baidu._filemetas, baidu._filemanager, baidu._ensure_dir) = self._saved
        self.tmp.cleanup()

    def _plan(self, path):
        with open(path, "w", newline="", encoding="utf-8-sig") as fp:
            w = csv.writer(fp)
            w.writerow(["group_id", "action", "path", "fs_id", "size", "md5",
                        "keeper_path", "dup_count", "local_path", "match"])
            w.writerow(["1", "KEEP", "/a.mkv", "1", "10", "m", "/a.mkv", "1", "", ""])
            w.writerow(["1", "DUPLICATE", "/b.mkv", "2", "10", "m", "/a.mkv", "1", "", ""])

    def _args(self, plan, mode="move", dry_run=False, allow_delete=False):
        return Namespace(plan=str(plan), mode=mode, move_to=None,
                         dry_run=dry_run, allow_delete_local_covered=allow_delete)

    def test_move_flow_and_rerun_idempotent(self):
        plan = self.dir / "plan.csv"
        self._plan(plan)
        state = {1: "/a.mkv", 2: "/b.mkv"}
        moved_calls = []

        def fake_metas(ids):
            return {i: dict(fs_id=i, path=state[i], size=10, md5="m")
                    for i in ids if i in state}

        def fake_manager(opera, items):
            moved_calls.append([it["fs_id"] for it in items])
            for it in items:
                state[it["fs_id"]] = "/_dedupe_trash/" + it["path"].lstrip("/")
            return list(items), []

        baidu._filemetas = fake_metas
        baidu._filemanager = fake_manager
        with mock.patch.object(builtins, "input", lambda *_: "YES"):
            _quiet(baidu.cmd_apply, self._args(plan))

        self.assertEqual(state[1], "/a.mkv")
        self.assertTrue(state[2].startswith("/_dedupe_trash/"))
        self.assertEqual(moved_calls, [[2]])
        self.assertIn('"fs_id": 2', baidu.JOURNAL_FILE.read_text(encoding="utf-8"))

        # 重跑：文件已在回收目录，不应再次执行
        with mock.patch.object(builtins, "input", lambda *_: "YES"):
            _quiet(baidu.cmd_apply, self._args(plan))
        self.assertEqual(moved_calls, [[2]])

    def test_keeper_missing_skips_whole_group(self):
        plan = self.dir / "plan.csv"
        self._plan(plan)
        state = {2: "/b.mkv"}   # keeper fs_id=1 已不存在
        called = []

        def fake_metas(ids):
            return {i: dict(fs_id=i, path=state[i], size=10, md5="m")
                    for i in ids if i in state}

        baidu._filemetas = fake_metas
        baidu._filemanager = lambda opera, items: called.append(items) or (items, [])
        # 不应走到确认输入；若走了会因 input 未打补丁而报错
        text = _quiet(baidu.cmd_apply, self._args(plan))
        self.assertIn("keeper 已失效", text)
        self.assertEqual(called, [])

    def test_dry_run_verifies_without_writing(self):
        plan = self.dir / "plan.csv"
        self._plan(plan)
        state = {1: "/a.mkv", 2: "/b.mkv"}
        calls = []

        def fake_metas(ids):
            calls.append(list(ids))
            return {i: dict(fs_id=i, path=state[i], size=10, md5="m") for i in ids}

        baidu._filemetas = fake_metas
        baidu._filemanager = lambda opera, items: self.fail("dry-run 不应调用 filemanager")
        text = _quiet(baidu.cmd_apply, self._args(plan, dry_run=True))
        self.assertIn("可执行 1 个", text)
        self.assertTrue(calls)                      # 确实做了 filemetas 核对
        self.assertFalse(baidu.JOURNAL_FILE.exists())
        self.assertFalse(baidu.FAILED_FILE.exists())

    def test_move_to_covering_scan_root_rejected(self):
        con = baidu.db()
        con.execute("INSERT OR REPLACE INTO scan_meta VALUES ('scan_root', '/work')")
        con.commit()
        con.close()
        plan = self.dir / "plan.csv"
        self._plan(plan)
        args = self._args(plan)
        args.move_to = "/work"
        with self.assertRaises(SystemExit):
            _quiet(baidu.cmd_apply, args)


class VsLocalTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self._saved = (baidu.DB_FILE, baidu.LOCAL_PLAN_FILE, baidu.FAILED_FILE,
                       baidu.JOURNAL_FILE, local.DB_FILE, local.JOURNAL_FILE,
                       local.FAILED_FILE, local.PLAN_FILE, baidu.time.sleep)
        baidu.DB_FILE = self.dir / "baidu.db"
        baidu.LOCAL_PLAN_FILE = self.dir / "local_plan.csv"
        baidu.FAILED_FILE = self.dir / "bf.csv"
        baidu.JOURNAL_FILE = self.dir / "bj.jsonl"
        local.DB_FILE = self.dir / "local.db"
        local.JOURNAL_FILE = self.dir / "lj.jsonl"
        local.FAILED_FILE = self.dir / "lf.csv"
        local.PLAN_FILE = self.dir / "lp.csv"
        baidu.time.sleep = lambda *_: None

    def tearDown(self):
        (baidu.DB_FILE, baidu.LOCAL_PLAN_FILE, baidu.FAILED_FILE,
         baidu.JOURNAL_FILE, local.DB_FILE, local.JOURNAL_FILE,
         local.FAILED_FILE, local.PLAN_FILE, baidu.time.sleep) = self._saved
        self.tmp.cleanup()

    def _seed_cloud(self, rows):
        con = baidu.db()
        con.execute("DELETE FROM files")
        for path, fs_id, size, md5 in rows:
            con.execute("INSERT INTO files VALUES (?,?,?,?,?,?,?)",
                        (path, fs_id, size, md5, 1, 0, 0))
        con.execute("INSERT OR REPLACE INTO scan_meta VALUES ('scan_status','done')")
        con.commit()
        con.close()

    def test_local_covered_plan(self):
        data = b"Z" * 300
        md5 = _md5(data)
        download = self.dir / "downloads"
        download.mkdir()
        (download / "movie.mkv").write_bytes(data)
        _quiet(local.cmd_scan, Namespace(root=[str(download)], min_size=0))

        self._seed_cloud([
            ("/cloud/movie.mkv", 1, 300, md5),
            ("/cloud/a.bin", 2, 50, "m1"),
            ("/cloud/b.bin", 3, 50, "m1"),
            ("/cloud/no-md5.bin", 4, 50, ""),
        ])

        out = self.dir / "plan.csv"
        text = _quiet(baidu.cmd_plan, Namespace(
            strategy=None, out=str(out), min_size=0, keep_paths=None,
            vs_local=True, local_db=str(local.DB_FILE), allow_partial=False))

        self.assertIn("命中 1 个云端文件", text)
        self.assertIn("因缺 md5 无法判重: 1 个", text)
        with open(out, encoding="utf-8-sig") as fp:
            rows = list(csv.DictReader(fp))
        lc = [r for r in rows if r["action"] == "LOCAL_COVERED"]
        self.assertEqual(len(lc), 1)
        self.assertEqual(lc[0]["path"], "/cloud/movie.mkv")
        self.assertEqual(lc[0]["local_path"], str(download / "movie.mkv"))
        self.assertEqual(lc[0]["match"], "size+md5")
        self.assertEqual(len([r for r in rows if r["action"] == "KEEP"]), 1)
        self.assertEqual(len([r for r in rows if r["action"] == "DUPLICATE"]), 1)

    def test_local_covered_excluded_by_local_plan(self):
        data = b"Y" * 100
        md5 = _md5(data)
        download = self.dir / "downloads"
        download.mkdir()
        target = download / "x.bin"
        target.write_bytes(data)
        _quiet(local.cmd_scan, Namespace(root=[str(download)], min_size=0))
        with open(baidu.LOCAL_PLAN_FILE, "w", newline="", encoding="utf-8-sig") as fp:
            w = csv.writer(fp)
            w.writerow(["group_id", "action", "path", "size", "md5", "mtime", "keeper_path", "dup_count"])
            w.writerow(["1", "DUPLICATE", str(target), "100", md5, "0", "/other", "1"])
        self._seed_cloud([("/cloud/x.bin", 1, 100, md5)])

        out = self.dir / "plan.csv"
        _quiet(baidu.cmd_plan, Namespace(
            strategy=None, out=str(out), min_size=0, keep_paths=None,
            vs_local=True, local_db=str(local.DB_FILE), allow_partial=False))
        with open(out, encoding="utf-8-sig") as fp:
            rows = list(csv.DictReader(fp))
        self.assertEqual([r for r in rows if r["action"] == "LOCAL_COVERED"], [])

    def test_delete_guard_and_local_verify(self):
        data = b"Q" * 10
        local_file = self.dir / "q.bin"
        local_file.write_bytes(data)
        item = dict(path="/cloud/q.bin", fs_id=1, size=10, md5=_md5(data),
                    local_path=str(local_file), local_covered=True)
        self.assertEqual(baidu._verify_local_copy(item, set())[0], True)
        self.assertEqual(baidu._verify_local_copy(item, {baidu._local_norm(str(local_file))})[0], False)
        self.assertEqual(baidu._verify_local_copy(dict(item, md5="bad"), set())[0], False)

        plan = self.dir / "p.csv"
        with open(plan, "w", newline="", encoding="utf-8-sig") as fp:
            w = csv.writer(fp)
            w.writerow(["group_id", "action", "path", "fs_id", "size", "md5",
                        "keeper_path", "dup_count", "local_path", "match"])
            w.writerow(["1", "LOCAL_COVERED", "/cloud/q.bin", "1", "10", _md5(data),
                        str(local_file), "1", str(local_file), "size+md5"])
        with self.assertRaises(SystemExit):
            _quiet(baidu.cmd_apply, Namespace(plan=str(plan), mode="delete", move_to=None,
                                             dry_run=True, allow_delete_local_covered=False))


if __name__ == "__main__":
    unittest.main()
