#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
local.py —— 本地磁盘文件去重 Provider（pan-cleaner）

子命令：
  scan  递归扫描本地目录，计算文件 md5 写入本地 SQLite
  plan  基于本地索引生成去重计划 CSV（只生成报告，不动文件）
  apply 读 plan CSV，把重复文件移动到回收目录（软删除）或直接删除

与网盘 Provider 的差异：
  - 无需 auth/init，纯本地操作
  - 文件系统不提供 md5，scan 阶段逐文件计算（大文件会慢）
  - 默认 move 到扫描根目录下的 _dedupe_trash，可随时手动搬回还原
  - delete 是真删除（Windows 下不进回收站），请优先用 move

用法示例：
  pan-cleaner local scan D:\\photos
  pan-cleaner local plan
  pan-cleaner local apply data/local/dedupe_plan.csv --mode move
  pan-cleaner local apply data/local/dedupe_plan.csv --mode move --dry-run
"""

from __future__ import annotations
import os, sys, csv, json, time, sqlite3, hashlib, shutil, argparse
from pathlib import Path
from collections import defaultdict
from datetime import datetime

if getattr(sys, "frozen", False):
    HERE = Path(sys.executable).resolve().parent          # 打包后：exe 所在目录
else:
    HERE = Path(__file__).resolve().parents[2]            # 开发时：src/providers/local.py → 项目根
DATA = HERE / "data" / "local"
DATA.mkdir(parents=True, exist_ok=True)
DB_FILE = DATA / "index.db"
JOURNAL_FILE = DATA / "apply_done.jsonl"    # 已成功处理的路径，重跑时跳过（续传）
FAILED_FILE = DATA / "apply_failed.csv"     # 本次执行中失败/已变化的文件
PLAN_FILE = DATA / "dedupe_plan.csv"
TRASH_DIRNAME = "_dedupe_trash"             # 回收目录名，scan/plan 一律忽略其内容

CHUNK = 100       # apply 每批处理条数
HASH_BLOCK = 1 << 20


# --------------------------------------------------------------------------- #
# SQLite 索引
# --------------------------------------------------------------------------- #

SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
    path  TEXT PRIMARY KEY,     -- 本地绝对路径
    size  INTEGER NOT NULL,
    md5   TEXT NOT NULL,
    mtime REAL NOT NULL,        -- os.stat 的 st_mtime（浮点，未变化的文件两次取值一致）
    ts    INTEGER NOT NULL      -- 入库时间
);
CREATE INDEX IF NOT EXISTS idx_files_size ON files(size);
CREATE INDEX IF NOT EXISTS idx_files_md5 ON files(md5);
CREATE TABLE IF NOT EXISTS scan_meta (
    key   TEXT PRIMARY KEY,
    value TEXT
);
"""


def db() -> sqlite3.Connection:
    con = sqlite3.connect(DB_FILE)
    con.executescript(SCHEMA)
    return con


def _set_meta(con: sqlite3.Connection, key: str, value) -> None:
    con.execute("INSERT OR REPLACE INTO scan_meta VALUES (?, ?)", (key, str(value)))
    con.commit()


def _get_meta(key: str):
    con = db()
    row = con.execute("SELECT value FROM scan_meta WHERE key=?", (key,)).fetchone()
    con.close()
    return row[0] if row else None


def _is_trash(path: str) -> bool:
    norm = path.replace("\\", "/")
    return any(part == TRASH_DIRNAME for part in norm.split("/"))


# --------------------------------------------------------------------------- #
# scan：递归扫描 + 计算 md5
# --------------------------------------------------------------------------- #

def _md5_of(path: str) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fp:
        for block in iter(lambda: fp.read(HASH_BLOCK), b""):
            h.update(block)
    return h.hexdigest()


def cmd_scan(args):
    root = str(Path(args.root).resolve())
    if not os.path.isdir(root):
        raise SystemExit(f"[ERROR] 目录不存在或不是目录: {root}")
    min_size = args.min_size

    con = db()
    con.execute("DELETE FROM files")
    _set_meta(con, "scan_status", "running")
    cur = con.cursor()

    print(f"[scan] root={root}  最小文件={min_size} 字节（小于此值不参与去重）")
    total, hashed, skipped, errors = 0, 0, 0, 0
    t0 = time.time()

    def walk():
        for dirpath, dirnames, filenames in os.walk(root):
            # 剪枝：回收目录（以及任何名为 _dedupe_trash 的子目录）不进索引
            dirnames[:] = [d for d in dirnames if d != TRASH_DIRNAME]
            yield dirpath, filenames

    rows = []
    for dirpath, filenames in walk():
        for name in filenames:
            total += 1
            p = os.path.join(dirpath, name)
            try:
                st = os.stat(p)
            except OSError as e:
                errors += 1
                print(f"  [跳过] stat 失败 {p}: {e}")
                continue
            if not os.path.isfile(p):   # 符号链接指向目录等异常情况
                skipped += 1
                continue
            if st.st_size < min_size:
                skipped += 1
                continue
            try:
                md5 = _md5_of(p)
            except OSError as e:
                errors += 1
                print(f"  [跳过] 读取失败 {p}: {e}")
                continue
            hashed += 1
            rows.append((p, st.st_size, md5, st.st_mtime, int(time.time())))
            if hashed % 200 == 0:
                cur.executemany("INSERT OR REPLACE INTO files VALUES (?,?,?,?,?)", rows)
                con.commit()
                rows = []
                print(f"  已哈希 {hashed} 个文件（跳过 {skipped}，错误 {errors}，"
                      f"用时 {time.time() - t0:.0f}s）")
    if rows:
        cur.executemany("INSERT OR REPLACE INTO files VALUES (?,?,?,?,?)", rows)
        con.commit()

    _set_meta(con, "scan_status", "done")
    _set_meta(con, "scan_root", root)
    _set_meta(con, "scan_finished_at", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    con.close()
    print(f"[scan 完成] 共 {total} 个文件，参与去重 {hashed}，跳过 {skipped}，错误 {errors}，"
          f"用时 {time.time() - t0:.0f}s")
    print(f"[scan 完成] 索引 → {DB_FILE}\n")


# --------------------------------------------------------------------------- #
# plan：判重 + 报告
# --------------------------------------------------------------------------- #

def _fmt_size(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.2f}{unit}" if unit != "B" else f"{n}{unit}"
        n /= 1024
    return f"{n:.2f}PB"


def cmd_plan(args):
    min_size = args.min_size
    strategy = args.strategy or "shallow"
    keep_paths = [p.strip() for p in (args.keep_paths or "").split(",") if p.strip()]

    status = _get_meta("scan_status")
    if status == "running" and not args.allow_partial:
        raise SystemExit(
            "[ERROR] 上次 scan 中途中断，索引不完整（保留项可能选错），已拒绝生成计划\n"
            "[ERROR] 请重新运行 scan；确认无碍可加 --allow-partial 强制生成"
        )
    if status is None:
        print("[plan] 提示: 索引未记录扫描状态，无法确认是否完整")

    con = db()
    rows = con.execute("SELECT path, size, md5, mtime FROM files WHERE size>=?", (min_size,)).fetchall()
    con.close()
    rows = [r for r in rows if not _is_trash(r[0])]   # 双保险：忽略回收目录内容

    # 两段判重：先按大小分组，再在同大小里按 md5 分组
    by_size: dict[int, list] = defaultdict(list)
    for r in rows:
        by_size[r[1]].append(r)

    groups = []
    for bucket in by_size.values():
        if len(bucket) < 2:
            continue
        by_md5: dict[str, list] = defaultdict(list)
        for r in bucket:
            by_md5[r[2]].append(r)
        for g in by_md5.values():
            if len(g) > 1:
                groups.append(g)

    def rank_key(r: tuple):
        path, size, md5, mtime = r
        depth = path.count("\\") + path.count("/")
        if strategy == "by_path" and keep_paths:
            hit = 0 if any(path.startswith(p) for p in keep_paths) else 1
            return (hit, depth, mtime)
        if strategy == "oldest":
            return (mtime, depth)
        return (depth, mtime)   # shallow 默认：路径越浅越先；同层按 mtime 最早

    plan_path = args.out or PLAN_FILE
    total_size = 0
    n_groups = 0

    with open(plan_path, "w", newline="", encoding="utf-8-sig") as fp:
        w = csv.writer(fp)
        w.writerow(["group_id", "action", "path", "size", "md5", "mtime",
                    "keeper_path", "dup_count"])
        for gid, g in enumerate(groups, 1):
            keep = min(g, key=rank_key)
            dup_count = len(g) - 1
            for r in g:
                path, size, md5, mtime = r
                action = "KEEP" if r == keep else "DUPLICATE"
                w.writerow([gid, action, path, size, md5, mtime, keep[0], dup_count])
                if action == "DUPLICATE":
                    total_size += size
            n_groups += 1

    print(f"[plan] 小文件阈值 = {min_size} 字节  保留策略 = {strategy}")
    print(f"[plan] {n_groups} 组重复，可回收 ≈ {_fmt_size(total_size)}")
    print(f"[plan] 报告 → {plan_path}")
    print("[plan] 如果内容 OK，跑 `pan-cleaner local apply <plan.csv> --mode move` 执行\n")


# --------------------------------------------------------------------------- #
# apply：move 或 delete
# --------------------------------------------------------------------------- #

def _load_done() -> set[str]:
    """读取进度：已成功处理的路径集合。"""
    done = set()
    if JOURNAL_FILE.exists():
        for line in JOURNAL_FILE.read_text(encoding="utf-8").splitlines():
            try:
                done.add(json.loads(line)["path"])
            except (ValueError, KeyError, TypeError):
                continue
    return done


def _journal(items: list[dict], mode: str) -> None:
    """每批成功后立即落盘，进程被杀也不丢进度。"""
    with open(JOURNAL_FILE, "a", encoding="utf-8") as fp:
        for it in items:
            fp.write(json.dumps({
                "ts": int(time.time()), "mode": mode,
                "path": it["path"], "dest": it.get("dest"),
            }, ensure_ascii=False) + "\n")


def _verify_chunk(items: list[dict], verify_md5: bool):
    """执行前核对：文件仍在原路径，且大小/修改时间（可选 md5）与扫描时一致。

    返回 (仍有效的, [(项, 原因)], 已在回收目录的)。第三类是之前处理过但没有
    进度记录的文件，视为已处理。
    """
    valid, changed, already = [], [], []
    for it in items:
        p = it["path"]
        if _is_trash(p):
            already.append(it)
            continue
        try:
            st = os.stat(p)
        except OSError:
            changed.append((it, "文件已不存在"))
            continue
        if not os.path.isfile(p):
            changed.append((it, "已不是普通文件"))
            continue
        if st.st_size != it["size"]:
            changed.append((it, "大小已变化"))
            continue
        if abs(st.st_mtime - it["mtime"]) > 2:   # 容忍 2 秒：FAT 等文件系统时间精度低
            changed.append((it, "修改时间已变化"))
            continue
        if verify_md5 and _md5_of(p) != it["md5"]:
            changed.append((it, "md5 已变化"))
            continue
        valid.append(it)
    return valid, changed, already


def _dest_path(trash_dir: str, src: str, md5: str) -> str:
    """回收目录内的目标路径：名字后缀 md5 前 8 位避免不同文件重名；仍冲突则加序号。"""
    stem, ext = os.path.splitext(os.path.basename(src))
    cand = os.path.join(trash_dir, f"{stem}__{md5[:8]}{ext}")
    n = 1
    while os.path.exists(cand):
        cand = os.path.join(trash_dir, f"{stem}__{md5[:8]}_{n}{ext}")
        n += 1
    return cand


def cmd_apply(args):
    plan_path = args.plan
    if not os.path.exists(plan_path):
        raise SystemExit(f"[ERROR] 找不到 plan 文件 {plan_path}")

    rows = list(csv.DictReader(open(plan_path, encoding="utf-8-sig")))
    dups = [r for r in rows if r["action"] == "DUPLICATE"]
    if not dups:
        print("[apply] 没有 DUPLICATE 行，退出。")
        return

    items = [{
        "path": r["path"],
        "size": int(r["size"] or 0),
        "md5": r.get("md5") or "",
        "mtime": float(r["mtime"] or 0),
    } for r in dups]

    done = _load_done()
    pending = [it for it in items if it["path"] not in done]

    if args.mode == "move":
        trash_dir = args.move_to
        if not trash_dir:
            scan_root = _get_meta("scan_root")
            # 默认放在扫描根目录下的 _dedupe_trash：同盘符移动是瞬时改名，且位置直观
            trash_dir = os.path.join(scan_root, TRASH_DIRNAME) if scan_root else \
                str(Path(plan_path).resolve().parent.parent / TRASH_DIRNAME)
        print(f"[apply] 回收目录 = {trash_dir}（文件只是移动，可随时搬回还原）")
    else:
        print("[apply] ⚠ 硬删除！Windows 下 os.remove 不进回收站，删了就找不回来")

    if args.dry_run:
        print(f"[dry-run] mode={args.mode}，计划共 {len(items)} 个重复文件")
        print(f"[dry-run] 其中 {len(items) - len(pending)} 个之前已成功处理（将跳过），本次待处理 {len(pending)} 个")
        print("[dry-run] 正式执行时会逐批核对文件未变化；本次未实际执行")
        return

    print(f"[apply] 计划 {len(items)} 个，已处理过 {len(items) - len(pending)} 个，"
          f"本次待处理 {len(pending)} 个，mode={args.mode}")
    if not pending:
        print("[apply] 没有需要处理的文件。")
        return

    confirm = input("真的执行吗？输入 YES 确认: ").strip()
    if confirm != "YES":
        print("[apply] 已取消。")
        return

    if args.mode == "move":
        os.makedirs(trash_dir, exist_ok=True)

    ok_n, failed, changed, already_n = 0, [], [], 0

    def _flush_failed():
        """失败/已变化明细落盘；异常中止前也要调用，否则明细只留在控制台。"""
        if failed or changed:
            with open(FAILED_FILE, "w", newline="", encoding="utf-8-sig") as fp:
                w = csv.writer(fp)
                w.writerow(["reason", "path"])
                for it, reason in failed:
                    w.writerow([reason, it["path"]])
                for it, reason in changed:
                    w.writerow([reason, it["path"]])

    try:
        for i in range(0, len(pending), CHUNK):
            chunk = pending[i:i + CHUNK]
            valid, c, already = _verify_chunk(chunk, args.verify_md5)
            changed += c
            if already:   # 之前已处理过，补记进度，以后不再重复核对
                _journal(already, "already_in_trash")
                already_n += len(already)
            ok_batch = []
            for it in valid:
                try:
                    if args.mode == "move":
                        dest = _dest_path(trash_dir, it["path"], it["md5"])
                        shutil.move(it["path"], dest)
                        it["dest"] = dest
                    else:
                        os.remove(it["path"])
                    ok_batch.append(it)
                except OSError as e:
                    failed.append((it, f"{args.mode} 失败: {e}"))
                    continue
            _journal(ok_batch, args.mode)
            ok_n += len(ok_batch)
            print(f"  [apply] 进度 {min(i + CHUNK, len(pending))}/{len(pending)}  "
                  f"成功={ok_n} 失败={len(failed)} 执行前已变化={len(changed)} "
                  f"已在回收目录={already_n}")
    finally:
        _flush_failed()

    print(f"\n[apply 完成] 成功 {ok_n}，失败 {len(failed)}，执行前核对发现已变化 {len(changed)}（未动），"
          f"之前已在回收目录 {already_n}（视为已处理）")
    if failed or changed:
        print(f"[apply] 失败/已变化明细 → {FAILED_FILE}")
        print("[apply] 失败的修复原因后重跑同一命令即可续传（已成功的不会重复处理）")
    if args.mode == "move":
        print(f"提示：确认无误后可手动清空 {trash_dir} 释放空间。\n")


# --------------------------------------------------------------------------- #
# main
# --------------------------------------------------------------------------- #

def build_parser():
    p = argparse.ArgumentParser(
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description="本地磁盘文件去重（按 md5）",
        epilog=(
            "示例：\n"
            "  pan-cleaner local scan D:\\photos        # 扫描并计算 md5\n"
            "  pan-cleaner local scan D:\\photos --min-size 10485760\n"
            "  pan-cleaner local plan                   # 生成去重计划\n"
            "  pan-cleaner local apply data/local/dedupe_plan.csv --mode move\n"
            "  pan-cleaner local apply data/local/dedupe_plan.csv --mode delete --dry-run\n"
        ),
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("scan", help="递归扫描本地目录 → SQLite（自动忽略 _dedupe_trash 目录）")
    sp.add_argument("root", help="要扫描的本地目录")
    sp.add_argument("--min-size", type=int, default=1 << 20,
                    help="小于此字节数的文件不参与去重（默认 1MB）")

    sp = sub.add_parser("plan", help="基于 SQLite 索引生成去重 CSV 计划")
    sp.add_argument("--strategy", choices=["shallow", "oldest", "by_path"], default="shallow",
                    help="保留策略（默认 shallow：路径最浅的优先）")
    sp.add_argument("--keep-paths", default="",
                    help="strategy=by_path 时的优先保留目录前缀，逗号分隔")
    sp.add_argument("--min-size", type=int, default=1 << 20,
                    help="小于此字节数的文件不参与去重（默认 1MB，需与 scan 一致或更小）")
    sp.add_argument("--out", help="输出 CSV 路径")
    sp.add_argument("--allow-partial", action="store_true",
                    help="索引不完整（上次 scan 中断）时仍生成计划")

    sp = sub.add_parser("apply", help="读 plan CSV，执行移动或删除")
    sp.add_argument("plan", help="plan CSV 路径")
    sp.add_argument("--mode", choices=["move", "delete"], default="move",
                    help="move=移动到回收目录（默认，可还原），delete=直接删除")
    sp.add_argument("--move-to", default=None,
                    help="move 模式的回收目录，默认 <plan 所在 data 目录>/../_dedupe_trash")
    sp.add_argument("--verify-md5", action="store_true",
                    help="执行前重新计算 md5 核对（更安全但更慢；默认核对大小+修改时间）")
    sp.add_argument("--dry-run", action="store_true",
                    help="只打印，不真正执行")

    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        {
            "scan":  cmd_scan,
            "plan":  cmd_plan,
            "apply": cmd_apply,
        }[args.cmd](args)
    except KeyboardInterrupt:
        print("\n[interrupted] 已中止。")
        sys.exit(130)


if __name__ == "__main__":
    main()
