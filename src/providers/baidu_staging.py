#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""baidu_staging.py —— 手动版素材暂存 / 备份状态管理（离线可测）

设计边界：
- 只操作云端目录与本地状态库，不实现下载/上传 API；文件由用户用百度网盘客户端手动搬运。
- 所有云端读写都通过 RemoteBackend 协议注入，生产实现见 baidu.py 的 _BaiduStagingRemote，
  离线测试用 FakeRemote，因此本模块不依赖 requests、不访问网络。

目录约定（target 例如 /seestar/项目A）：
    <target>/待下载/...
    <target>/已下载/...
    <target>/_dedupe_trash/...          # 去重回收，不硬删
    /合格素材/<项目A>/...                # 合格素材备份区（独立根，不按年份）

状态机：
    待下载 --(本地 size+md5 匹配并移动云端文件)--> 已下载
    已下载 --(确认命令：本地存在且 size+md5 未变，删除云端)--> 已确认删除
    已下载 --(本地文件不存在)--> 已删（保留云端文件）
    待下载 --(去重/同结构树重复)--> 已去重（文件移到 _dedupe_trash）
"""

from __future__ import annotations

import csv
import hashlib
import os
import posixpath
import sqlite3
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

PENDING_DIRNAME = "待下载"
DOWNLOADED_DIRNAME = "已下载"
TRASH_DIRNAME = "_dedupe_trash"

STATUS_PENDING = "待下载"
STATUS_DOWNLOADED = "已下载"
STATUS_LOCAL_DELETED = "已删"
STATUS_CLOUD_DELETED = "已确认删除"
STATUS_DEDUPED = "已去重"

ALL_STATUSES = (
    STATUS_PENDING,
    STATUS_DOWNLOADED,
    STATUS_LOCAL_DELETED,
    STATUS_CLOUD_DELETED,
    STATUS_DEDUPED,
)

# 状态库放在 data/baidu/ 下，与既有 index.db 并列
if getattr(sys, "frozen", False):
    _HERE = Path(sys.executable).resolve().parent
else:
    _HERE = Path(__file__).resolve().parents[2]
STAGING_DB_FILE = _HERE / "data" / "baidu" / "staging.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS targets (
    target        TEXT PRIMARY KEY,
    pending_dir   TEXT NOT NULL,
    downloaded_dir TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    initialized_at INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS files (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    target      TEXT NOT NULL,
    cloud_path  TEXT NOT NULL,
    fs_id       INTEGER NOT NULL DEFAULT 0,
    size        INTEGER NOT NULL DEFAULT 0,
    md5         TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL,
    local_path  TEXT NOT NULL DEFAULT '',
    local_size  INTEGER NOT NULL DEFAULT 0,
    local_md5   TEXT NOT NULL DEFAULT '',
    confirmed   INTEGER NOT NULL DEFAULT 0,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    confirmed_at INTEGER NOT NULL DEFAULT 0,
    deleted_at  INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_staging_path ON files(target, cloud_path);
CREATE INDEX IF NOT EXISTS idx_staging_fsid ON files(target, fs_id);
CREATE INDEX IF NOT EXISTS idx_staging_status ON files(target, status);
CREATE INDEX IF NOT EXISTS idx_staging_hash ON files(target, size, md5);
CREATE TABLE IF NOT EXISTS journal (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ts         INTEGER NOT NULL,
    action     TEXT NOT NULL,
    target     TEXT NOT NULL DEFAULT '',
    cloud_path TEXT NOT NULL DEFAULT '',
    fs_id      INTEGER NOT NULL DEFAULT 0,
    detail     TEXT NOT NULL DEFAULT ''
);
"""


# --------------------------------------------------------------------------- #
# 路径工具（只用于网盘路径，本地路径交给 os.path）
# --------------------------------------------------------------------------- #

def norm_path(path: str) -> str:
    p = (path or "").strip().replace("\\", "/")
    if not p:
        return "/"
    return "/" + p.strip("/") if p.strip("/") else "/"


def join_path(*parts: str) -> str:
    clean = [str(p).strip("/") for p in parts if p is not None and str(p).strip("/")]
    return "/" + "/".join(clean) if clean else "/"


def is_under(path: str, root: str) -> bool:
    p, r = norm_path(path), norm_path(root)
    if r == "/":
        return True
    return p == r or p.startswith(r + "/")


def rel_path(path: str, root: str):
    p, r = norm_path(path), norm_path(root)
    if p == r:
        return ""
    if r == "/":
        return p.lstrip("/")
    if p.startswith(r + "/"):
        return p[len(r) + 1:]
    return None


def _is_trash(path: str) -> bool:
    return any(part == TRASH_DIRNAME for part in (path or "").split("/"))


def _depth(path: str, root: str) -> int:
    rel = rel_path(path, root)
    return 10 ** 6 if rel is None else (rel.count("/") if rel else 0)


def _basename(path: str) -> str:
    return posixpath.basename(norm_path(path))


def _md5_file(path: str) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fp:
        for block in iter(lambda: fp.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _trash_item(item: dict, root: str) -> dict:
    """把 item 安排到 root/_dedupe_trash 下，保留相对目录并加 fs_id 防重名。"""
    rel = rel_path(item["path"], root)
    if rel is None:
        rel = _basename(item["path"])
    return _trash_item_rel(item, root, rel)


def _trash_item_rel(item: dict, root: str, rel: str) -> dict:
    """按调用方给定的相对路径把文件移到 root/_dedupe_trash 下。"""
    parent = posixpath.dirname(rel)
    dest = join_path(root, TRASH_DIRNAME, parent)
    name = _basename(item["path"])
    tag = f"__fsid{item.get('fs_id') or 0}" if item.get("fs_id") else "__dup"
    return _move_item(item, dest, name + tag)


def _move_item(item: dict, dest: str, newname: str) -> dict:
    return {
        "path": norm_path(item["path"]),
        "fs_id": int(item.get("fs_id") or 0),
        "size": int(item.get("size") or 0),
        "md5": item.get("md5") or "",
        "dest": norm_path(dest),
        "newname": newname,
        "target_path": join_path(dest, newname),
    }


def _same_content(a, b) -> bool:
    amd5, bmd5 = (a.get("md5") or ""), (b.get("md5") or "")
    return (
        int(a.get("size") or 0) == int(b.get("size") or 0)
        and bool(amd5) and amd5 == bmd5
    )


class StagingError(RuntimeError):
    pass


# --------------------------------------------------------------------------- #
# SQLite 状态库
# --------------------------------------------------------------------------- #

class StagingStore:
    def __init__(self, db_path=None):
        self.db_path = Path(db_path or STAGING_DB_FILE)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.con = sqlite3.connect(str(self.db_path))
        self.con.row_factory = sqlite3.Row
        self.con.executescript(SCHEMA)
        self.con.commit()

    def close(self):
        try:
            self.con.close()
        except sqlite3.Error:
            pass

    def target_info(self, target: str) -> dict:
        """只读查询 target 配置；未登记时返回按约定推导的目录，不写库。"""
        target = norm_path(target)
        row = self.con.execute("SELECT * FROM targets WHERE target=?", (target,)).fetchone()
        if row:
            return {"target": target, "pending_dir": row["pending_dir"],
                    "downloaded_dir": row["downloaded_dir"],
                    "initialized_at": int(row["initialized_at"] or 0)}
        return {"target": target, "pending_dir": join_path(target, PENDING_DIRNAME),
                "downloaded_dir": join_path(target, DOWNLOADED_DIRNAME),
                "initialized_at": 0}

    def ensure_target(self, target: str) -> dict:
        target = norm_path(target)
        info = self.target_info(target)
        row = self.con.execute("SELECT target FROM targets WHERE target=?", (target,)).fetchone()
        if row is None:
            self.con.execute(
                "INSERT INTO targets(target,pending_dir,downloaded_dir,created_at,initialized_at) "
                "VALUES (?,?,?,?,0)",
                (target, info["pending_dir"], info["downloaded_dir"], int(time.time())),
            )
            self.con.commit()
        return {"target": target, "pending_dir": info["pending_dir"],
                "downloaded_dir": info["downloaded_dir"]}

    def mark_initialized(self, target: str) -> None:
        self.con.execute(
            "UPDATE targets SET initialized_at=? WHERE target=?",
            (int(time.time()), norm_path(target)),
        )
        self.con.commit()

    def targets(self) -> list:
        return [dict(r) for r in self.con.execute("SELECT * FROM targets ORDER BY target")]

    def get_file(self, target: str, fs_id=None, cloud_path=None):
        target = norm_path(target)
        if fs_id:
            row = self.con.execute(
                "SELECT * FROM files WHERE target=? AND fs_id=? ORDER BY id LIMIT 1",
                (target, int(fs_id)),
            ).fetchone()
            if row:
                return dict(row)
        if cloud_path:
            row = self.con.execute(
                "SELECT * FROM files WHERE target=? AND cloud_path=?",
                (target, norm_path(cloud_path)),
            ).fetchone()
            if row:
                return dict(row)
        return None

    def upsert_file(self, target: str, cloud_path: str, fs_id=0, size=0, md5="",
                    status=None, local_path=None, local_size=None, local_md5=None,
                    confirmed=None, confirmed_at=None, deleted_at=None) -> int:
        target = norm_path(target)
        cloud_path = norm_path(cloud_path)
        now = int(time.time())
        row = self.get_file(target, fs_id=fs_id, cloud_path=cloud_path)
        if row is None:
            cur = self.con.execute(
                "INSERT INTO files(target,cloud_path,fs_id,size,md5,status,local_path,"
                "local_size,local_md5,confirmed,created_at,updated_at,confirmed_at,deleted_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (target, cloud_path, int(fs_id or 0), int(size or 0), md5 or "",
                 status or STATUS_PENDING, local_path or "", int(local_size or 0),
                 local_md5 or "", int(confirmed or 0), now, now,
                 int(confirmed_at or 0), int(deleted_at or 0)),
            )
            self.con.commit()
            return int(cur.lastrowid)

        # 同一路径被另一行占用（例如去重后路径变化）：以 fs_id 命中的行为准，清理旧行
        other = self.con.execute(
            "SELECT id FROM files WHERE target=? AND cloud_path=? AND id<>?",
            (target, cloud_path, row["id"]),
        ).fetchone()
        if other:
            self.con.execute("DELETE FROM files WHERE id=?", (other["id"],))

        sets = ["cloud_path=?", "updated_at=?"]
        vals = [cloud_path, now]
        if fs_id:
            sets.append("fs_id=?")
            vals.append(int(fs_id))
        if size is not None:
            sets.append("size=?")
            vals.append(int(size or 0))
        if md5 is not None:
            sets.append("md5=?")
            vals.append(md5 or "")
        if status is not None:
            sets.append("status=?")
            vals.append(status)
        if local_path is not None:
            sets.append("local_path=?")
            vals.append(local_path)
        if local_size is not None:
            sets.append("local_size=?")
            vals.append(int(local_size or 0))
        if local_md5 is not None:
            sets.append("local_md5=?")
            vals.append(local_md5 or "")
        if confirmed is not None:
            sets.append("confirmed=?")
            vals.append(int(confirmed))
        if confirmed_at is not None:
            sets.append("confirmed_at=?")
            vals.append(int(confirmed_at))
        if deleted_at is not None:
            sets.append("deleted_at=?")
            vals.append(int(deleted_at))
        vals.append(row["id"])
        self.con.execute(f"UPDATE files SET {', '.join(sets)} WHERE id=?", vals)
        self.con.commit()
        return int(row["id"])

    def update_file(self, file_id: int, **fields) -> None:
        allowed = {"cloud_path", "fs_id", "size", "md5", "status", "local_path",
                   "local_size", "local_md5", "confirmed", "confirmed_at", "deleted_at"}
        sets, vals = [], []
        for k, v in fields.items():
            if k not in allowed:
                continue
            sets.append(f"{k}=?")
            vals.append(v)
        if not sets:
            return
        sets.append("updated_at=?")
        vals.append(int(time.time()))
        vals.append(int(file_id))
        self.con.execute(f"UPDATE files SET {', '.join(sets)} WHERE id=?", vals)
        self.con.commit()

    def list_files(self, target=None, statuses=None) -> list:
        sql = "SELECT * FROM files"
        where, vals = [], []
        if target:
            where.append("target=?")
            vals.append(norm_path(target))
        if statuses:
            where.append("status IN (%s)" % ",".join("?" for _ in statuses))
            vals.extend(statuses)
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY target, cloud_path"
        return [dict(r) for r in self.con.execute(sql, vals)]

    def count_by_status(self, target=None) -> dict:
        sql = "SELECT status, COUNT(*) n FROM files"
        vals = []
        if target:
            sql += " WHERE target=?"
            vals.append(norm_path(target))
        sql += " GROUP BY status"
        return {r["status"]: int(r["n"]) for r in self.con.execute(sql, vals)}

    def journal(self, action: str, target="", cloud_path="", fs_id=0, detail="") -> None:
        self.con.execute(
            "INSERT INTO journal(ts,action,target,cloud_path,fs_id,detail) VALUES (?,?,?,?,?,?)",
            (int(time.time()), action, norm_path(target) if target else "",
             norm_path(cloud_path) if cloud_path else "", int(fs_id or 0), detail),
        )
        self.con.commit()


# --------------------------------------------------------------------------- #
# RemoteBackend 协议（生产实现用 Xpan API，测试用内存 Fake）
# --------------------------------------------------------------------------- #

class RemoteBackend:
    """最小云端接口。实现方负责返回 listall 风格 dict（path/fs_id/size/md5/isdir）。"""

    def list_tree(self, root: str) -> list:
        raise NotImplementedError

    def filemetas(self, fs_ids: list) -> dict:
        raise NotImplementedError

    def ensure_dir(self, path: str) -> None:
        raise NotImplementedError

    def move_batch(self, items: list) -> tuple:
        """返回 (已确认项, [(失败项, 原因)])；每项需含 path/fs_id/dest/newname/target_path。"""
        raise NotImplementedError

    def delete_batch(self, items: list) -> tuple:
        """返回 (已确认项, [(失败项, 原因)])。"""
        raise NotImplementedError


# --------------------------------------------------------------------------- #
# 核心服务
# --------------------------------------------------------------------------- #

class StagingService:
    def __init__(self, backend: RemoteBackend, store: StagingStore, now=None):
        self.backend = backend
        self.store = store
        self.now = now or (lambda: int(time.time()))

    def close(self):
        self.store.close()

    # ---------------- 公共辅助 ----------------

    def _safe_list(self, root: str) -> list:
        try:
            return self.backend.list_tree(root) or []
        except Exception as e:
            # listall 对"不存在"和"越权"都报错；初始化时按空目录处理，后续操作会再暴露真实原因
            print(f"[staging] 无法列出 {root}（按空目录处理）: {str(e)[:160]}")
            return []

    def _files(self, root: str, items=None) -> list:
        items = self._safe_list(root) if items is None else items
        out = []
        for it in items:
            if int(it.get("isdir") or 0) == 1:
                continue
            p = norm_path(it.get("path") or "")
            if not p or _is_trash(p):
                continue
            out.append({
                "path": p,
                "fs_id": int(it.get("fs_id") or 0),
                "size": int(it.get("size") or 0),
                "md5": it.get("md5") or "",
            })
        return out

    def _fill_md5(self, files: list) -> tuple:
        """补齐缺 md5 的文件；返回 (补到的数量, 仍缺失数量)。"""
        missing = [f for f in files if not f["md5"] and f["fs_id"]]
        if not missing:
            return 0, sum(1 for f in files if not f["md5"])
        metas = self.backend.filemetas([f["fs_id"] for f in missing])
        fixed = 0
        for f in missing:
            meta = metas.get(f["fs_id"])
            if meta and meta.get("md5"):
                f["md5"] = meta["md5"]
                f["size"] = int(meta.get("size", f["size"]) or f["size"])
                fixed += 1
        return fixed, sum(1 for f in files if not f["md5"])

    def _dedupe_plan(self, files: list, root: str) -> list:
        groups = defaultdict(list)
        for f in files:
            if f.get("md5"):
                groups[(int(f.get("size") or 0), f["md5"])].append(f)
        plan = []
        for group in groups.values():
            if len(group) < 2:
                continue
            group.sort(key=lambda x: (_depth(x["path"], root), x["path"]))
            for dup in group[1:]:
                plan.append(_trash_item(dup, root))
        return plan

    def _identical_trees(self, items: list, root: str, files=None) -> list:
        """找出"同名 + 相对结构一致 + 内容一致"的重复目录树（用于报告/递归去重）。

        保守策略：只把完整重复的目录树认定为可合并；结构相同但内容有差异的目录只报告，
        不做自动搬运，避免把不同素材错误合并。
        """
        dirs, files_by_dir = {}, defaultdict(dict)
        for it in items:
            p = norm_path(it.get("path") or "")
            if not p or p == norm_path(root) or _is_trash(p):
                continue
            if int(it.get("isdir") or 0) == 1:
                dirs[p] = it
        for f in (self._files(root, items) if files is None else files):
            parent = posixpath.dirname(f["path"])
            files_by_dir[parent][_basename(f["path"])] = (
                int(f.get("size") or 0), f.get("md5") or ""
            )
        groups = defaultdict(list)
        for d in dirs:
            descendants = []
            prefix = d.rstrip("/") + "/"
            for fp, content in files_by_dir.items():
                if fp == d or fp.startswith(prefix):
                    sub = fp[len(prefix):] if fp != d else ""
                    for name, sig in content.items():
                        descendants.append((posixpath.join(sub, name) if sub else name, sig))
            if not descendants:
                continue
            groups[(_basename(d), tuple(sorted(descendants)))].append(d)
        return [g for g in groups.values() if len(g) > 1]

    def _ensure_dirs(self, items: list) -> None:
        for dest in sorted({it["dest"] for it in items}, key=lambda p: (p.count("/"), p)):
            self.backend.ensure_dir(dest)

    # ---------------- init ----------------

    def init_target(self, target: str, dry_run: bool = False) -> dict:
        target = norm_path(target)
        if target == "/":
            raise StagingError("target 不能是网盘根目录 /，请指定具体目录（如 /seestar/项目A）")
        info = self.store.target_info(target)
        pending, downloaded = info["pending_dir"], info["downloaded_dir"]
        first_time = not int(info.get("initialized_at") or 0)
        tree = self._safe_list(target)
        files = self._files(target, tree)
        existing = {f["path"]: f for f in files}

        moves, trashed, conflicts, ignored = [], [], [], []
        for f in sorted(files, key=lambda x: (x["path"].count("/"), x["path"])):
            if is_under(f["path"], pending) or is_under(f["path"], downloaded):
                continue
            if not first_time:
                ignored.append(f)
                continue
            rel = rel_path(f["path"], target)
            if rel is None:
                continue
            dest_dir = join_path(downloaded, posixpath.dirname(rel))
            dest_path = join_path(dest_dir, _basename(f["path"]))
            hit = existing.get(dest_path)
            if hit:
                if _same_content(hit, f):
                    trashed.append((f, dest_path))
                else:
                    conflicts.append((f, dest_path))
                continue
            moves.append(_move_item(f, dest_dir, _basename(f["path"])))

        print(f"[staging-init] target={target}")
        print(f"[staging-init] 待下载={pending}  已下载={downloaded}")
        print(f"[staging-init] 状态库中已有 {len(self.store.list_files(target))} 条文件记录")
        if first_time:
            print(f"[staging-init] 首次初始化：两个状态目录之外的已有素材文件 {len(moves)} 个"
                  f"将移入『已下载』")
        elif ignored:
            print(f"[staging-init] 已初始化过：状态目录之外的 {len(ignored)} 个文件不再自动移动"
                  f"（避免把新素材误判为已下载；请人工归位）")
        for it in moves[:50]:
            print(f"  MOVE {it['path']} -> {it['target_path']}")
        if len(moves) > 50:
            print(f"  ... 其余 {len(moves) - 50} 个省略")
        for f, dest in trashed:
            print(f"  TRASH {f['path']}（{dest} 已存在相同内容）")
        for f, dest in conflicts:
            print(f"  CONFLICT {f['path']} -> {dest} 已存在且内容不同，跳过（不覆盖）")

        if dry_run:
            print("[staging-init] dry-run：未创建目录、未移动文件、未写状态库\n")
            return {"target": target, "moves": moves, "trashed": trashed,
                    "conflicts": conflicts, "ignored": ignored, "dry_run": True}

        self.store.ensure_target(target)
        self.backend.ensure_dir(target)
        self.backend.ensure_dir(pending)
        self.backend.ensure_dir(downloaded)
        trash_items = [_trash_item(f, target) for f, _ in trashed]
        all_moves = list(moves) + trash_items
        for it in all_moves:
            self.backend.ensure_dir(it["dest"])

        confirmed, failed = self.backend.move_batch(all_moves) if all_moves else ([], [])
        moved_paths = {it["path"]: it for it in confirmed}
        for it in moves:
            if it["path"] in moved_paths:
                self.store.upsert_file(
                    target, it["target_path"], fs_id=it["fs_id"], size=it["size"],
                    md5=it["md5"], status=STATUS_DOWNLOADED, confirmed=1,
                    confirmed_at=self.now(),
                )
                self.store.journal("init-move-downloaded", target, it["target_path"],
                                   it["fs_id"], f"from={it['path']}")
        for it in trash_items:
            if it["path"] in moved_paths:
                self.store.upsert_file(
                    target, it["target_path"], fs_id=it["fs_id"], size=it["size"],
                    md5=it["md5"], status=STATUS_DEDUPED,
                )
                self.store.journal("init-dedupe-trash", target, it["target_path"],
                                   it["fs_id"], f"from={it['path']}")
        # 重新扫描两个状态目录，建立完整基线；init 阶段已存在素材默认视为已确认
        self._sync_tree(target, pending, downloaded, mark_confirmed=True)
        self.store.mark_initialized(target)
        print(f"[staging-init] 完成：移动 {len(confirmed)} 个，失败 {len(failed)} 个，"
              f"冲突跳过 {len(conflicts)} 个")
        for it, reason in failed:
            print(f"  FAILED {it['path']}: {reason}")
        print("[staging-init] 之后把新素材放到『待下载』，再跑 staging-scan / staging-match\n")
        return {"target": target, "moves": moves, "trashed": trashed,
                "conflicts": conflicts, "ignored": ignored,
                "confirmed": confirmed, "failed": failed, "dry_run": False}

    def _sync_tree(self, target: str, pending: str, downloaded: str,
                   mark_confirmed: bool = False) -> None:
        tree = self._safe_list(target)
        for f in self._files(target, tree):
            if is_under(f["path"], pending):
                status = STATUS_PENDING
            elif is_under(f["path"], downloaded):
                status = STATUS_DOWNLOADED
            else:
                continue
            old = self.store.get_file(target, fs_id=f["fs_id"], cloud_path=f["path"])
            if old and old["status"] == STATUS_CLOUD_DELETED:
                # 云端又出现了同 fs_id 文件（例如从回收站恢复）：回到对应状态
                status = STATUS_DOWNLOADED if is_under(f["path"], downloaded) else STATUS_PENDING
            if old and old["status"] == STATUS_LOCAL_DELETED and is_under(f["path"], downloaded):
                status = STATUS_LOCAL_DELETED   # 本地已删的事实不因重扫而丢失
            confirmed = 1 if (mark_confirmed and status == STATUS_DOWNLOADED) else None
            self.store.upsert_file(
                target, f["path"], fs_id=f["fs_id"], size=f["size"], md5=f["md5"],
                status=status, confirmed=confirmed,
                confirmed_at=(self.now() if confirmed and not (old and old["confirmed"]) else None),
            )

    # ---------------- scan / dedupe ----------------

    def scan_pending(self, target: str, dry_run: bool = False) -> dict:
        target = norm_path(target)
        info = self.store.target_info(target)
        pending = info["pending_dir"]
        tree = self._safe_list(pending)
        files = self._files(pending, tree)
        fixed, no_md5 = self._fill_md5(files)
        identical = self._identical_trees(tree, pending, files)
        plan = self._dedupe_plan(files, pending)

        print(f"[staging-scan] target={target}  待下载={pending}")
        print(f"[staging-scan] 扫描到文件 {len(files)} 个（本次补齐 md5 {fixed} 个，仍缺 md5 {no_md5} 个）")
        print(f"[staging-scan] 同结构且内容一致的重复目录树 {len(identical)} 组")
        by_hash = Counter((f["size"], f["md5"]) for f in files if f["md5"])
        dup_groups = sum(1 for n in by_hash.values() if n > 1)
        print(f"[staging-scan] size+md5 重复组 {dup_groups} 组，计划移入回收目录 {len(plan)} 个文件")
        for it in plan[:80]:
            print(f"  TRASH {it['path']} -> {it['target_path']}")
        if len(plan) > 80:
            print(f"  ... 其余 {len(plan) - 80} 个省略")
        if no_md5:
            print(f"[staging-scan] ⚠ {no_md5} 个文件缺 md5，无法参与判重（保持原样）")

        if dry_run:
            print("[staging-scan] dry-run：未移动文件、未写状态库\n")
            return {"files": files, "plan": plan, "identical": identical,
                    "no_md5": no_md5, "dry_run": True}

        self.store.ensure_target(target)
        # 先把待下载区全部登记为『待下载』（已存在的状态不降级）
        for f in files:
            old = self.store.get_file(target, fs_id=f["fs_id"], cloud_path=f["path"])
            if old and old["status"] in (STATUS_LOCAL_DELETED, STATUS_CLOUD_DELETED):
                continue
            self.store.upsert_file(
                target, f["path"], fs_id=f["fs_id"], size=f["size"], md5=f["md5"],
                status=STATUS_PENDING,
            )

        if plan:
            self.backend.ensure_dir(join_path(pending, TRASH_DIRNAME))
            self._ensure_dirs(plan)
            confirmed, failed = self.backend.move_batch(plan)
            for it in confirmed:
                self.store.upsert_file(
                    target, it["target_path"], fs_id=it["fs_id"], size=it["size"],
                    md5=it["md5"], status=STATUS_DEDUPED,
                )
                self.store.journal("dedupe-trash", target, it["target_path"],
                                   it["fs_id"], f"from={it['path']}")
            print(f"[staging-scan] 已移动 {len(confirmed)} 个重复文件到 {pending}/{TRASH_DIRNAME}"
                  f"，失败 {len(failed)} 个")
            for it, reason in failed:
                print(f"  FAILED {it['path']}: {reason}")
        else:
            confirmed, failed = [], []
        print("[staging-scan] 完成；可继续用 staging-match 匹配本地下载目录\n")
        return {"files": files, "plan": plan, "identical": identical,
                "no_md5": no_md5, "confirmed": confirmed, "failed": failed,
                "dry_run": False}

    # ---------------- 本地匹配 ----------------

    def _local_candidates(self, dirs: list, sizes: set) -> list:
        out = []
        for d in dirs:
            root = Path(d).expanduser()
            if not root.exists():
                print(f"[staging-match] 跳过不存在的本地目录 {root}")
                continue
            for dirpath, dirnames, filenames in os.walk(root):
                dirnames[:] = [n for n in dirnames if n != TRASH_DIRNAME]
                for name in filenames:
                    p = os.path.join(dirpath, name)
                    try:
                        st = os.stat(p)
                    except OSError:
                        continue
                    if not os.path.isfile(p) or st.st_size not in sizes:
                        continue
                    if any(part == TRASH_DIRNAME for part in Path(p).parts):
                        continue
                    out.append(p)
        out.sort(key=lambda p: (p.count(os.sep), p))
        return out

    def match_local(self, target: str, local_dirs: list, dry_run: bool = False) -> dict:
        target = norm_path(target)
        info = self.store.target_info(target)
        pending, downloaded = info["pending_dir"], info["downloaded_dir"]
        rows = [r for r in self.store.list_files(target, [STATUS_PENDING]) if r["status"] == STATUS_PENDING]
        pending_files = self._files(pending)
        remote_by_path = {f["path"]: f for f in pending_files}
        # 兼容"用户上传后直接跑 match、没先跑 scan"：把云端新增的待下载文件临时纳入本次匹配
        known = {r["cloud_path"] for r in rows}
        for f in pending_files:
            if f["path"] not in known:
                rows.append({
                    "id": 0, "target": target, "cloud_path": f["path"],
                    "fs_id": f["fs_id"], "size": f["size"], "md5": f["md5"],
                    "status": STATUS_PENDING, "local_path": "", "local_size": 0,
                    "local_md5": "", "confirmed": 0,
                })
        for r in rows:
            f = remote_by_path.get(r["cloud_path"])
            if f:
                if not r["md5"] and f["md5"]:
                    r["md5"] = f["md5"]
                r["size"] = f["size"] if f["size"] else r["size"]
        fixed, no_md5 = self._fill_md5(rows)
        sizes = {int(r["size"]) for r in rows if r["size"]}
        candidates = self._local_candidates(local_dirs, sizes)

        # 已下载区现有路径，用于判断目标是否已存在
        dl_files = {f["path"]: f for f in self._files(downloaded)}
        by_hash = defaultdict(list)
        # 文件名+大小 兜底表：百度网盘的 md5 是私有算法，与本地全文件 md5 不可能相等，
        # 纯 md5 匹配在真实云盘上永远为 0，因此缺 md5 或 md5 未命中的行按 (文件名, 大小) 兜底
        by_name_size = defaultdict(list)
        for r in rows:
            if r["md5"]:
                by_hash[(int(r["size"]), r["md5"])].append(r)
            by_name_size[(_basename(r["cloud_path"]).lower(), int(r["size"]))].append(r)
        for group in by_hash.values():
            group.sort(key=lambda r: (_depth(r["cloud_path"], pending), r["cloud_path"]))
        for group in by_name_size.values():
            group.sort(key=lambda r: (_depth(r["cloud_path"], pending), r["cloud_path"]))

        matched, conflicts, hashed = [], [], 0
        fallback_n = 0
        used_remote = set()
        for lp in candidates:
            try:
                size = os.path.getsize(lp)
                md5 = _md5_file(lp)
            except OSError:
                continue
            hashed += 1
            group = by_hash.get((size, md5)) or []
            how = "md5"
            if not group:
                group = by_name_size.get((os.path.basename(lp).lower(), size)) or []
                how = "文件名+大小"
            row = next((r for r in group if (r["id"] or ("new", r["cloud_path"])) not in used_remote), None)
            if row is None:
                continue
            used_remote.add(row["id"] or ("new", row["cloud_path"]))
            if how == "文件名+大小":
                fallback_n += 1
            rel = rel_path(row["cloud_path"], pending) or _basename(row["cloud_path"])
            dest_dir = join_path(downloaded, posixpath.dirname(rel))
            dest_path = join_path(dest_dir, _basename(row["cloud_path"]))
            hit = dl_files.get(dest_path)
            if hit:
                if _same_content(hit, {"size": size, "md5": md5}):
                    item = _trash_item({"path": row["cloud_path"], "fs_id": row["fs_id"],
                                        "size": size, "md5": md5}, pending)
                    matched.append({"row": row, "local_path": lp, "action": "trash",
                                    "item": item, "local_size": size, "local_md5": md5,
                                    "how": how})
                else:
                    conflicts.append((row, dest_path, "目标已存在且内容不同"))
                continue
            item = _move_item({"path": row["cloud_path"], "fs_id": row["fs_id"],
                               "size": size, "md5": md5}, dest_dir,
                              _basename(row["cloud_path"]))
            matched.append({"row": row, "local_path": lp, "action": "move",
                            "item": item, "local_size": size, "local_md5": md5,
                            "how": how})

        print(f"[staging-match] target={target}  本地目录={', '.join(local_dirs)}")
        print(f"[staging-match] 待匹配云端文件 {len(rows)} 个（本次补齐 md5 {fixed} 个，"
              f"缺 md5 {no_md5} 个按文件名+大小兜底）")
        print(f"[staging-match] 本地候选（大小命中）{len(candidates)} 个，实际计算 md5 {hashed} 个，"
              f"匹配成功 {len(matched)} 个（md5 {len(matched) - fallback_n}，"
              f"文件名+大小兜底 {fallback_n}）")
        for m in matched:
            act = "TRASH" if m["action"] == "trash" else "MOVE"
            print(f"  {act}[{m['how']}] {m['row']['cloud_path']} -> {m['item']['target_path']}"
                  f"  <= {m['local_path']}")
        for row, dest, reason in conflicts:
            print(f"  CONFLICT {row['cloud_path']} -> {dest}：{reason}，跳过")

        if dry_run:
            print("[staging-match] dry-run：未移动云端文件、未写状态库\n")
            return {"rows": rows, "matched": matched, "conflicts": conflicts,
                    "hashed": hashed, "no_md5": no_md5, "dry_run": True}

        self.store.ensure_target(target)
        moves = [m for m in matched if m["action"] == "move"]
        trash = [m for m in matched if m["action"] == "trash"]
        all_items = [m["item"] for m in matched]
        self._ensure_dirs(all_items)
        confirmed, failed = self.backend.move_batch(all_items) if all_items else ([], [])
        done = {it["path"]: it for it in confirmed}
        moved_n = 0
        for m in moves:
            if m["row"]["cloud_path"] not in done:
                continue
            if m["row"].get("id"):
                self.store.update_file(
                    m["row"]["id"], cloud_path=m["item"]["target_path"],
                    status=STATUS_DOWNLOADED, local_path=m["local_path"],
                    local_size=m["local_size"], local_md5=m["local_md5"],
                    confirmed=0,
                )
            else:
                self.store.upsert_file(
                    target, m["item"]["target_path"], fs_id=m["row"]["fs_id"],
                    size=m["item"]["size"], md5=m["item"]["md5"],
                    status=STATUS_DOWNLOADED, local_path=m["local_path"],
                    local_size=m["local_size"], local_md5=m["local_md5"],
                    confirmed=0,
                )
            self.store.journal("match-move-downloaded", target, m["item"]["target_path"],
                               m["row"]["fs_id"], f"local={m['local_path']}")
            moved_n += 1
        for m in trash:
            if m["row"]["cloud_path"] not in done:
                continue
            item = m["item"]
            self.store.upsert_file(
                target, item["target_path"], fs_id=m["row"]["fs_id"], size=item["size"],
                md5=item["md5"], status=STATUS_DEDUPED, local_path=m["local_path"],
                local_size=m["local_size"], local_md5=m["local_md5"],
            )
            self.store.journal("match-dedupe-trash", target, item["target_path"],
                               m["row"]["fs_id"], f"local={m['local_path']}")
        print(f"[staging-match] 完成：移动到已下载 {moved_n} 个，重复入回收 "
              f"{len(trash)} 个，失败 {len(failed)} 个")
        for it, reason in failed:
            print(f"  FAILED {it['path']}: {reason}")
        print("[staging-match] 本地确认无误后运行 staging-confirm 删除云端已下载副本\n")
        return {"rows": rows, "matched": matched, "conflicts": conflicts,
                "moved": moved_n, "failed": failed, "hashed": hashed,
                "no_md5": no_md5, "dry_run": False}

    # ---------------- 确认删除 ----------------

    def confirm_delete(self, target: str, dry_run: bool = False) -> dict:
        target = norm_path(target)
        rows = [r for r in self.store.list_files(target, [STATUS_DOWNLOADED])
                if r["status"] == STATUS_DOWNLOADED]
        missing, changed, ready, no_local, blocked = [], [], [], [], []
        for r in rows:
            if not r["local_path"]:
                no_local.append(r)
                continue
            lp = r["local_path"]
            try:
                if not os.path.isfile(lp):
                    raise OSError("not a file")
                size = os.path.getsize(lp)
                if int(size) != int(r["size"] or 0):
                    changed.append((r, "本地文件大小已变化"))
                    continue
                if _md5_file(lp) != (r["md5"] or ""):
                    changed.append((r, "本地文件 md5 已变化"))
                    continue
            except OSError:
                missing.append(r)
                continue
            if not r["fs_id"]:
                blocked.append((r, "缺少 fs_id，无法核对云端"))
                continue
            ready.append(r)

        # 云端存在性/路径复核：已不存在的视为上次已删成功（幂等）
        already = []
        if ready:
            metas = self.backend.filemetas([r["fs_id"] for r in ready if r["fs_id"]])
            kept = []
            for r in ready:
                meta = metas.get(r["fs_id"])
                if meta is None:
                    already.append(r)
                elif norm_path(meta.get("path") or "") != r["cloud_path"]:
                    blocked.append((r, f"云端路径已变为 {meta.get('path')}"))
                elif int(meta.get("size", 0) or 0) != int(r["size"] or 0):
                    blocked.append((r, "云端文件大小已变化"))
                elif r["md5"] and meta.get("md5") and meta["md5"] != r["md5"]:
                    blocked.append((r, "云端文件 md5 已变化"))
                else:
                    kept.append(r)
            ready = kept

        print(f"[staging-confirm] target={target}")
        print(f"[staging-confirm] 已下载记录 {len(rows)} 条：可删除 {len(ready)}，"
              f"本地已不存在 {len(missing)}，本地已变化 {len(changed)}，"
              f"缺本地路径 {len(no_local)}，云端已不存在 {len(already)}，云端异常 {len(blocked)}")
        for r in missing:
            print(f"  MARK-已删 {r['cloud_path']}（本地 {r['local_path']} 不存在，保留云端）")
        for r, reason in changed:
            print(f"  SKIP {r['cloud_path']}：{reason}（保留云端，请人工核对）")
        for r in ready:
            print(f"  DELETE {r['cloud_path']}  <= 本地 {r['local_path']} 校验通过")
        for r in no_local:
            print(f"  SKIP {r['cloud_path']}：未记录本地路径，需先跑 staging-match")
        for r, reason in blocked:
            print(f"  SKIP {r['cloud_path']}：{reason}")

        if dry_run:
            print("[staging-confirm] dry-run：未删除云端文件、未写状态库\n")
            return {"ready": ready, "missing": missing, "changed": changed,
                    "no_local": no_local, "already": already, "blocked": blocked,
                    "dry_run": True}

        for r in missing:
            self.store.update_file(r["id"], status=STATUS_LOCAL_DELETED)
            self.store.journal("confirm-local-missing", target, r["cloud_path"],
                               r["fs_id"], "本地文件不存在，保留云端")
        for r in already:
            self.store.update_file(r["id"], status=STATUS_CLOUD_DELETED,
                                   deleted_at=self.now())
            self.store.journal("confirm-already-deleted", target, r["cloud_path"], r["fs_id"])

        deleted = 0
        failed = []
        if ready:
            items = [{"path": r["cloud_path"], "fs_id": r["fs_id"],
                      "size": r["size"], "md5": r["md5"]} for r in ready]
            confirmed, failed = self.backend.delete_batch(items)
            done = {it["path"] for it in confirmed}
            by_path = {r["cloud_path"]: r for r in ready}
            for p in done:
                r = by_path[p]
                self.store.update_file(r["id"], status=STATUS_CLOUD_DELETED,
                                       deleted_at=self.now())
                self.store.journal("confirm-delete-cloud", target, p, r["fs_id"],
                                   f"local={r['local_path']}")
                deleted += 1
        print(f"[staging-confirm] 完成：删除云端 {deleted} 个，标记已删 {len(missing)} 个，"
              f"失败 {len(failed)} 个")
        for it, reason in failed:
            print(f"  FAILED {it['path']}: {reason}")
        print("[staging-confirm] 已删记录保留云端文件，不会自动删除\n")
        return {"ready": ready, "missing": missing, "changed": changed,
                "no_local": no_local, "already": already, "blocked": blocked,
                "deleted": deleted, "failed": failed, "dry_run": False}

    # ---------------- 本地同步 / 状态查看 ----------------

    def sync_status(self, target, check_local: bool = False) -> dict:
        targets = [norm_path(target)] if target else [t["target"] for t in self.store.targets()]
        marked = []
        if check_local:
            for t in targets:
                for r in self.store.list_files(t, [STATUS_DOWNLOADED]):
                    if r["status"] != STATUS_DOWNLOADED or not r["local_path"]:
                        continue
                    if not os.path.isfile(r["local_path"]):
                        self.store.update_file(r["id"], status=STATUS_LOCAL_DELETED)
                        self.store.journal("sync-local-missing", t, r["cloud_path"],
                                           r["fs_id"], f"local={r['local_path']}")
                        marked.append(r)
        result = []
        for t in targets:
            info = self.store.target_info(t)
            counts = self.store.count_by_status(t)
            result.append({"target": t, **info, "counts": counts,
                           "rows": self.store.list_files(t)})
        return {"targets": result, "marked": marked}

    def print_status(self, data: dict) -> None:
        if not data["targets"]:
            print("[staging-status] 还没有初始化任何 target，先跑 staging-init --target ...")
            return
        if data["marked"]:
            print(f"[staging-status] 本地缺失标记为『{STATUS_LOCAL_DELETED}』{len(data['marked'])} 条")
        for t in data["targets"]:
            print(f"\n[staging-status] target={t['target']}")
            print(f"  待下载目录: {t['pending_dir']}")
            print(f"  已下载目录: {t['downloaded_dir']}")
            counts = t["counts"]
            detail = "  ".join(f"{s}={counts.get(s, 0)}" for s in ALL_STATUSES if counts.get(s))
            print(f"  状态统计: {detail or '无记录'}")
            if t["rows"]:
                print(f"  {'状态':<8} {'大小':>12}  {'fs_id':>16}  云端路径 / 本地路径")
                for r in t["rows"]:
                    local = f"  <= {r['local_path']}" if r["local_path"] else ""
                    print(f"  {r['status']:<8} {r['size']:>12}  {r['fs_id']:>16}  "
                          f"{r['cloud_path']}{local}")
        print()


# --------------------------------------------------------------------------- #
# 备份区：递归合并 + 内容去重
# --------------------------------------------------------------------------- #

def _rename_rel(rel: str, taken: set) -> str:
    if "/" in rel:
        parent, name = rel.rsplit("/", 1)
        prefix = parent + "/"
    else:
        prefix, name = "", rel
    stem, ext = posixpath.splitext(name)
    ext_b = ext.encode("utf-8")
    for i in range(1, 10000):
        tag = "__merged" if i == 1 else f"__merged{i}"
        # 百度文件名上限按字节计；预留 tag + 扩展名后截断主名，不截断半个字符
        limit = 250 - len(ext_b) - len(tag.encode("utf-8"))
        head = stem.encode("utf-8")[:max(limit, 0)].decode("utf-8", "ignore")
        cand = f"{prefix}{head}{tag}{ext}"
        if cand.lower() not in taken:
            taken.add(cand.lower())
            return cand
    raise StagingError(f"无法为 {rel} 生成不冲突的新文件名")


def backup_merge(service: StagingService, root: str, sources=None,
                 on_conflict: str = "report", dry_run: bool = False,
                 report_path=None) -> dict:
    """把 sources 递归合并进 root，并对 root 做 size+md5 去重。

    - 同名同内容：source 副本移到 root/_dedupe_trash。
    - 同名不同内容：on_conflict=report（默认）只报告、两边都不动；
      on_conflict=rename 把 source 副本改名成 name__merged.ext，保留两份，不覆盖。
    - 历史素材不删除；去重只移到 _dedupe_trash。
    """
    root = norm_path(root)
    sources = [norm_path(s) for s in (sources or []) if norm_path(s) != root]
    if root == "/" or _is_trash(root):
        raise StagingError("备份根目录不能是 / 或 _dedupe_trash")
    if on_conflict not in ("report", "rename"):
        raise StagingError("on_conflict 只能是 report 或 rename")
    for s in sources:
        if is_under(root, s) or is_under(s, root):
            raise StagingError(f"备份根与 source 不能互相嵌套: {root} / {s}")
        if s == "/" or _is_trash(s):
            raise StagingError(f"source 非法: {s}")

    root_items = service._safe_list(root)
    root_files = service._files(root, root_items)
    virtual = {
        f["path"]: dict(f, _rel=rel_path(f["path"], root) or _basename(f["path"]))
        for f in root_files
    }
    taken = {(rel_path(p, root) or _basename(p)).lower() for p in virtual}
    moves, trash, conflicts, reports = [], [], [], []

    for s in sources:
        s_files = service._files(s)
        service._fill_md5(s_files)
        for f in sorted(s_files, key=lambda x: (x["path"].count("/"), x["path"])):
            rel = rel_path(f["path"], s) or _basename(f["path"])
            dest_path = join_path(root, rel)
            hit = virtual.get(dest_path)
            if hit is None:
                item = _move_item(f, posixpath.dirname(dest_path),
                                  _basename(dest_path))
                moves.append(item)
                taken.add(rel.lower())
                virtual[dest_path] = dict(f, path=dest_path, _rel=rel,
                                          _source_path=f["path"])
                continue
            if _same_content(hit, f):
                trash.append(_trash_item_rel(f, root, rel))
                continue
            if on_conflict == "rename":
                new_rel = _rename_rel(rel, taken)
                new_path = join_path(root, new_rel)
                item = _move_item(f, posixpath.dirname(new_path), _basename(new_path))
                moves.append(item)
                virtual[new_path] = dict(f, path=new_path, _rel=new_rel,
                                         _source_path=f["path"])
                reports.append((f["path"], new_path, "同名不同内容，改名保留两份"))
            else:
                conflicts.append((f["path"], dest_path, "同名不同内容，默认不覆盖"))
                reports.append((f["path"], dest_path, "同名不同内容，未处理"))

    # 对合并后的 root 做全局内容去重（保留最浅路径，其余入回收目录）
    groups = defaultdict(list)
    for p, f in virtual.items():
        if f.get("md5") and not _is_trash(p):
            groups[(int(f.get("size") or 0), f["md5"])].append(dict(f, path=p))
    move_by_target = {it["target_path"]: it for it in moves}
    for group in groups.values():
        if len(group) < 2:
            continue
        group.sort(key=lambda x: (_depth(x["path"], root), x["path"]))
        for dup in group[1:]:
            # 计划中的移动如果本身成为重复项，撤掉 MOVE，改为从源路径直接入回收
            if dup["path"] in move_by_target:
                moves.remove(move_by_target.pop(dup["path"]))
            rel = dup.get("_rel") or rel_path(dup["path"], root) or _basename(dup["path"])
            src = dict(dup, path=dup.get("_source_path") or dup["path"])
            trash.append(_trash_item_rel(src, root, rel))
            virtual.pop(dup["path"], None)

    print(f"[backup-merge] root={root}  source={sources or '（仅 root 内部去重）'}")
    print(f"[backup-merge] 计划：移动/改名 {len(moves)} 个，重复入回收 {len(trash)} 个，"
          f"同名冲突 {len(conflicts)} 个（策略 {on_conflict}）")
    for it in moves[:80]:
        print(f"  MOVE {it['path']} -> {it['target_path']}")
    if len(moves) > 80:
        print(f"  ... 其余 {len(moves) - 80} 个省略")
    for it in trash[:80]:
        print(f"  TRASH {it['path']} -> {it['target_path']}")
    for src, dest, reason in reports:
        print(f"  CONFLICT {src} -> {dest}：{reason}")

    if dry_run:
        print("[backup-merge] dry-run：未移动文件、未写报告\n")
        return {"moves": moves, "trash": trash, "conflicts": conflicts,
                "reports": reports, "dry_run": True}

    service.backend.ensure_dir(root)
    service._ensure_dirs(moves + trash)
    all_items = moves + trash
    confirmed, failed = service.backend.move_batch(all_items) if all_items else ([], [])
    for it in confirmed:
        service.store.journal("backup-move", root, it["target_path"], it["fs_id"],
                              f"from={it['path']}")
    if report_path and reports:
        out = Path(report_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        with open(out, "w", newline="", encoding="utf-8-sig") as fp:
            w = csv.writer(fp)
            w.writerow(["source_path", "target_path", "reason"])
            w.writerows(reports)
        print(f"[backup-merge] 冲突报告 → {out}")
    print(f"[backup-merge] 完成：成功 {len(confirmed)} 个，失败 {len(failed)} 个")
    for it, reason in failed:
        print(f"  FAILED {it['path']}: {reason}")
    print("[backup-merge] 重复项只在 _dedupe_trash，未硬删；历史素材保留\n")
    return {"moves": moves, "trash": trash, "conflicts": conflicts,
            "reports": reports, "confirmed": confirmed, "failed": failed,
            "dry_run": False}
