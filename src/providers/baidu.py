#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
baidu.py —— 百度网盘 Provider（pan-cleaner，走开放平台 Xpan API）

子命令：
  init     交互式写入 .env
  auth     启动 OAuth 授权，首次获取 access_token / refresh_token
  refresh  手动用 refresh_token 换新 access_token
  scan     递归扫描 BD_ROOT，把文件元数据写入本地 SQLite
  plan     基于本地索引生成去重计划 CSV（默认 dry-run，不改网盘）
  apply    读 plan CSV，用 move（软删除）或 delete（硬删）执行

所有 token 和扫描结果都保存在 ./data 目录。
删除/移动前务必先跑 plan 看报告，apply 会要求二次确认。
"""

from __future__ import annotations
import os, sys, csv, json, time, sqlite3, argparse, secrets, webbrowser
from pathlib import Path
from collections import defaultdict
from datetime import datetime
from urllib.parse import urlencode, parse_qs, urlsplit

import requests

if getattr(sys, "frozen", False):
    HERE = Path(sys.executable).resolve().parent          # 打包后：exe 所在目录
else:
    HERE = Path(__file__).resolve().parents[2]            # 开发时：src/providers/baidu.py → 项目根
DATA = HERE / "data" / "baidu"
DATA.mkdir(parents=True, exist_ok=True)
ENV_FILE = HERE / ".env"
TOKEN_FILE = DATA / ".tokens.json"
DB_FILE = DATA / "index.db"
JOURNAL_FILE = DATA / "apply_done.jsonl"    # 已成功处理的 fs_id，重跑时跳过（续传）
FAILED_FILE = DATA / "apply_failed.csv"     # 本次执行中失败/已变化的文件
TRASH_DIRNAME = "_dedupe_trash"             # 回收目录名，scan/plan 一律忽略其内容

OAUTH_AUTHORIZE = "https://pan.baidu.com/union/oauth/authorize"
OAUTH_CODE2TOKEN = "https://pan.baidu.com/xpan/oauth/code2token"
OAUTH_REFRESH = "https://pan.baidu.com/xpan/oauth/refreshtoken"
XPAN_FILE = "https://pan.baidu.com/rest/2.0/xpan/file"           # filemanager
XPAN_MULTI = "https://pan.baidu.com/rest/2.0/xpan/multimedia"    # listall / filemetas


# --------------------------------------------------------------------------- #
# 环境变量 / token 管理
# --------------------------------------------------------------------------- #

def load_env() -> dict[str, str]:
    """从 .env 读环境变量（不覆盖已有 os.environ）。"""
    if not ENV_FILE.exists():
        return {}
    env = {}
    for raw in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip().strip("'\"")
    return env

ENV = load_env()


def require_env(key: str) -> str:
    v = ENV.get(key) or os.environ.get(key)
    if not v:
        raise SystemExit(f"[ERROR] 缺少 {key}，请先跑 `pan-cleaner baidu init` 或在 .env 里设置")
    return v


def load_tokens() -> dict:
    if TOKEN_FILE.exists():
        return json.loads(TOKEN_FILE.read_text(encoding="utf-8"))
    return {}


def save_tokens(t: dict) -> None:
    TOKEN_FILE.write_text(json.dumps(t, ensure_ascii=False, indent=2), encoding="utf-8")


def access_token() -> str:
    """懒加载：过期自动刷新。"""
    t = load_tokens()
    if not t.get("access_token"):
        raise SystemExit("[ERROR] 还没授权，先跑 `pan-cleaner baidu auth`")
    # -60s 提前刷新
    if int(t.get("expires_at", 0)) - 60 < int(time.time()):
        print("[token] access_token 已过期，用 refresh_token 刷新…")
        t = _refresh_token(t["refresh_token"])
    return t["access_token"]


def _refresh_token(refresh_token: str) -> dict:
    payload = {
        "refresh_token": refresh_token,
        "client_id": require_env("BD_APP_KEY"),
        "client_secret": require_env("BD_APP_SECRET"),
    }
    r = requests.post(OAUTH_REFRESH, json=payload, timeout=30)
    r.raise_for_status()
    data = r.json()
    if data.get("errno", 0) != 0 or "access_token" not in data:
        raise SystemExit(
            f"[ERROR] refresh 失败: errno={data.get('errno')} "
            f"errmsg={data.get('errmsg')} request_id={data.get('request_id')}"
        )
    data["expires_at"] = int(time.time()) + int(data.get("expires_in", 2592000))
    save_tokens(data)  # refresh_token 单次有效，必须覆盖保存新值
    return data


# --------------------------------------------------------------------------- #
# HTTP 封装（含限速 + 重试）
# --------------------------------------------------------------------------- #

def _request(method: str, url: str, *, ok_errnos: tuple = (), **kwargs) -> dict:
    """带 access_token、限速、指数退避；网络异常和 5xx 也重试。

    ok_errnos 里的 errno 不抛异常，原样返回响应（用于批量接口的"部分失败"）。
    """
    kwargs.setdefault("timeout", 30)
    params = kwargs.setdefault("params", {})
    params.setdefault("access_token", access_token())

    delay = 0.2
    data = None
    for attempt in range(4):
        time.sleep(delay)
        delay = min(delay * 2, 8)
        try:
            r = requests.request(method, url, **kwargs)
        except requests.RequestException as e:
            print(f"  [retry {attempt+1}] 网络异常: {e}")
            continue
        if r.status_code >= 500:
            print(f"  [retry {attempt+1}] HTTP {r.status_code}")
            continue
        try:
            data = r.json()
        except ValueError:
            r.raise_for_status()
            raise

        # 21311 是 QPS 超限；其他常见 errno 都需要重试
        errno = data.get("errno", 0)
        if errno in (0, None) or errno in ok_errnos:
            return data
        if errno in (20012, 31034):
            print(f"  [限速] errno={errno}，等待 60 秒后重试")
            time.sleep(60)
            continue
        if errno in (-7, -8, -22, 110, 21311):
            print(f"  [retry {attempt+1}] errno={errno} data={data}")
            continue
        raise RuntimeError(f"[API ERROR] {data}")

    raise RuntimeError(f"[API ERROR] 多次重试仍失败: {data}")


# --------------------------------------------------------------------------- #
# CLI: init / auth / refresh
# --------------------------------------------------------------------------- #

def cmd_init(_args):
    print("=== 初始化 .env ===")
    print("请先在 https://pan.baidu.com/union/ 创建应用，并在应用后台配置授权回调地址。")
    print("本地测试推荐：http://localhost:8765/callback")
    print("应用后台与这里填写的地址必须逐字一致（含尾斜杠）。")
    print()
    default_redirect = "http://localhost:8765/callback"
    redirect = input(f"redirect_uri [默认 {default_redirect}]: ").strip() or default_redirect
    app_key = input("Client ID (App Key): ").strip()
    app_secret = input("Client Secret: ").strip()
    if not app_key or not app_secret:
        raise SystemExit("[ERROR] App Key / Secret 不能留空")

    content = (
        f"BD_APP_KEY={app_key}\n"
        f"BD_APP_SECRET={app_secret}\n"
        f"BD_REDIRECT_URI={redirect}\n"
        f"BD_ROOT=/\n"
        f"BD_MIN_SIZE=1048576\n"
        f"BD_KEEP_STRATEGY=shallow\n"
    )
    ENV_FILE.write_text(content, encoding="utf-8")
    print(f"\n[OK] 已写入 {ENV_FILE}，接下来跑 `pan-cleaner baidu auth`\n")


def cmd_auth(_args):
    """目录授权：用户可选择指定目录或全盘，回调 URL 中取得一次性 code。"""
    app_key = require_env("BD_APP_KEY")
    redirect = require_env("BD_REDIRECT_URI")
    state = secrets.token_urlsafe(16)
    url = OAUTH_AUTHORIZE + "?" + urlencode({
        "client_id": app_key,
        "redirect_uri": redirect,
        "state": state,
        "show_dir": 1,
    })
    print("=== 目录授权 ===")
    print("1) 浏览器将打开授权页；如果没弹出，请手动复制下面链接：")
    print(f"   {url}")
    print("2) 要扫描整个网盘，请在授权页选择「全盘授权」再确认")
    print("3) 授权后浏览器会跳到回调地址；localhost 显示无法连接也正常")
    print("4) 复制浏览器地址栏的完整回调 URL 贴回来（其中含 code 和 state）")
    print()
    webbrowser.open(url)
    callback = input("完整回调 URL: ").strip()
    params = parse_qs(urlsplit(callback).query)
    if params.get("errno"):
        raise SystemExit(f"[ERROR] 授权失败: {params}")
    if params.get("state", [""])[0] != state:
        raise SystemExit("[ERROR] state 校验失败，请重新运行 auth 并粘贴本次完整回调 URL")
    code = params.get("code", [""])[0]
    if not code:
        raise SystemExit("[ERROR] 回调 URL 中没有 code")

    r = requests.post(OAUTH_CODE2TOKEN, json={
        "code": code,
        "client_id": app_key,
        "client_secret": require_env("BD_APP_SECRET"),
        "redirect_uri": redirect,
        "state": state,
    }, timeout=30)
    data = r.json()
    if data.get("errno", 0) != 0 or "access_token" not in data:
        raise SystemExit(
            f"[ERROR] token 交换失败: errno={data.get('errno')} "
            f"errmsg={data.get('errmsg')} request_id={data.get('request_id')}"
        )
    data["expires_at"] = int(time.time()) + int(data.get("expires_in", 2592000))
    save_tokens(data)
    print(f"\n[OK] token 已保存到 {TOKEN_FILE}")
    print(f"[授权权限] {data.get('scope', '')}")
    print(f"[授权目录] {data.get('authorized_paths', [])}")
    print("现在可以跑 `pan-cleaner baidu scan --root /` 开始扫描。\n")


def cmd_refresh(_args):
    t = load_tokens()
    if not t.get("refresh_token"):
        raise SystemExit("[ERROR] 没有 refresh_token，先跑 auth")
    t = _refresh_token(t["refresh_token"])
    print(f"[OK] access_token 已刷新，有效期至 {datetime.fromtimestamp(t['expires_at'])}")


# --------------------------------------------------------------------------- #
# SQLite 索引
# --------------------------------------------------------------------------- #

SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
    path TEXT PRIMARY KEY,      -- 网盘路径，含前导 /
    fs_id   INTEGER,
    size    INTEGER NOT NULL,
    md5     TEXT,
    mtime   INTEGER,
    is_dir  INTEGER NOT NULL,   -- 0/1
    ts      INTEGER NOT NULL    -- 入库时间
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
    return any(part == TRASH_DIRNAME for part in path.split("/"))


# --------------------------------------------------------------------------- #
# listall 递归扫描
# --------------------------------------------------------------------------- #

def _listall(path: str, start: int = 0, limit: int = 1000) -> dict:
    return _request("GET", XPAN_MULTI, params={
        "method": "listall",
        "path": path, "recursion": 1,
        "start": start, "limit": limit,
        "order": "name",
    })


def _authorized_paths() -> list[str]:
    """目录授权的 authorized_paths；空列表表示全盘授权或旧 token。"""
    t = load_tokens()
    paths = t.get("authorized_paths") or []
    if isinstance(paths, str):
        paths = [paths]
    return [p for p in paths if p]


def _is_full_scope(paths: list[str]) -> bool:
    return (not paths) or any(
        p.rstrip("/") in ("", "/") or p in ("全部文件", "*") for p in paths
    )


def _path_in_scope(path: str, paths: list[str]) -> bool:
    p = path.rstrip("/")
    return any(p == a.rstrip("/") or p.startswith(a.rstrip("/") + "/") for a in paths)


def _check_scope(root: str) -> None:
    """目录授权模式下，校验扫描根路径是否在授权范围内（errno 20020 提前拦截）。"""
    paths = _authorized_paths()
    if _is_full_scope(paths) or _path_in_scope(root, paths):
        return
    raise SystemExit(
        f"[ERROR] 扫描根 {root} 不在授权范围内（errno 20020: 该路径不在允许的访问范围内）\n"
        f"[ERROR] 当前授权目录: {', '.join(paths)}\n"
        f"[ERROR] 两种解决办法:\n"
        f"  1. 重跑 `pan-cleaner baidu auth`，在授权页选择「全盘授权」\n"
        f"  2. 保持指定目录授权，用 --root 或 BD_ROOT 指向授权目录，如: "
        f"pan-cleaner baidu scan --root {paths[0]}"
    )


def cmd_scan(args):
    root = args.root or ENV.get("BD_ROOT", "/")
    limit = 1000
    _check_scope(root)

    con = db()
    con.execute("DELETE FROM files")   # 全量重扫，简单可靠
    _set_meta(con, "scan_status", "running")   # 中途中断会保持 running，plan 据此拒绝
    cur = con.cursor()

    print(f"[scan] root={root}  分页={limit}")
    total, files, dirs = 0, 0, 0
    start = 0
    batch_no = 0

    while True:
        batch_no += 1
        data = _listall(root, start=start, limit=limit)
        items = data.get("list", []) or []
        total += len(items)

        rows = []
        for it in items:
            path = it.get("path") or it.get("server_path")
            if not path or _is_trash(path):   # 回收目录不入索引，否则下次 plan 会把正本当重复
                continue
            is_dir = 1 if it.get("isdir") == 1 else 0
            size = int(it.get("size", 0) or 0)
            rows.append((
                path,
                int(it.get("fs_id", 0) or 0),
                size,
                it.get("md5") or "",
                int(it.get("server_mtime", it.get("local_mtime", 0)) or 0),
                is_dir,
                int(time.time()),
            ))
            if is_dir:
                dirs += 1
            else:
                files += 1

        cur.executemany(
            "INSERT OR REPLACE INTO files VALUES (?,?,?,?,?,?,?)", rows
        )
        con.commit()
        print(f"  batch {batch_no}: +{len(rows)} (files={files} dirs={dirs} total={total})")

        if not data.get("has_more"):
            break
        if data.get("cursor") is None:
            raise RuntimeError("[API ERROR] has_more=1 但响应缺少 cursor")
        start = data["cursor"]
        time.sleep(7)  # 官方建议 listall 每分钟不超过 8–10 次

    _set_meta(con, "scan_status", "done")
    _set_meta(con, "scan_root", root)
    _set_meta(con, "scan_finished_at", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    con.close()
    print(f"[scan 完成] 共 {total} 项（文件 {files}，目录 {dirs}，已忽略 {TRASH_DIRNAME}/ 内的内容），写入 {DB_FILE}")
    if total == 0:
        paths = load_tokens().get("authorized_paths")
        if paths:
            print(f"[scan 提示] 当前授权目录：{paths}")
            print("[scan 提示] 请确认 root 位于授权范围内；全盘扫描需重新 auth 并选择「全盘授权」。")
        else:
            print("[scan 提示] 当前 token 没有目录授权信息，可能是旧 oob token；请重新运行 auth。")
    print()


# --------------------------------------------------------------------------- #
# 判重 + 报告
# --------------------------------------------------------------------------- #

def _fmt_size(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.2f}{unit}" if unit != "B" else f"{n}{unit}"
        n /= 1024
    return f"{n:.2f}PB"


def cmd_plan(args):
    min_size = int(ENV.get("BD_MIN_SIZE", 1 << 20))
    strategy = args.strategy or ENV.get("BD_KEEP_STRATEGY", "shallow")
    keep_paths_cfg = ENV.get("BD_KEEP_PATHS", "").strip()
    keep_paths = [p.strip() for p in keep_paths_cfg.split(",") if p.strip()] if keep_paths_cfg else []

    status = _get_meta("scan_status")
    if status == "running" and not args.allow_partial:
        raise SystemExit(
            "[ERROR] 上次 scan 中途中断，索引不完整（保留项可能选错），已拒绝生成计划\n"
            "[ERROR] 请重新运行 scan；确认无碍可加 --allow-partial 强制生成"
        )
    if status is None:
        print("[plan] 提示: 索引未记录扫描状态（由旧版本 scan 生成），无法确认是否完整")

    con = db()
    cur = con.cursor()
    cur.execute("SELECT path, fs_id, size, md5, mtime FROM files WHERE is_dir=0 AND size>=?", (min_size,))
    # 双保险：旧索引里若已混入回收目录内容，同样忽略
    rows = [r for r in cur.fetchall() if not _is_trash(r[0])]
    con.close()

    # 两段判重
    by_size: dict[int, list[tuple]] = defaultdict(list)
    for r in rows:
        by_size[r[2]].append(r)

    groups: list[list[tuple]] = []
    for bucket in by_size.values():
        if len(bucket) < 2:
            continue
        by_md5: dict[str, list[tuple]] = defaultdict(list)
        for r in bucket:
            md5 = r[3] or ""
            if not md5:                  # 没 md5 不参与判重
                continue
            by_md5[md5].append(r)
        for g in by_md5.values():
            if len(g) > 1:
                groups.append(g)

    def rank_key(r: tuple):
        path, fs_id, size, md5, mtime = r
        if strategy == "by_path" and keep_paths:
            # 命中 keep_paths 里的任何前缀就优先保留；没命中按 shallow
            hit = 0 if any(path.startswith(p) for p in keep_paths) else 1
            return (hit, path.count("/"), mtime)
        if strategy == "oldest":
            return (mtime, path.count("/"))
        # shallow 默认：路径越浅越先；同层按 mtime 最早
        return (path.count("/"), mtime)

    plan_path = args.out or (DATA / "dedupe_plan.csv")
    total_size = 0
    n_groups = 0

    with open(plan_path, "w", newline="", encoding="utf-8-sig") as fp:
        w = csv.writer(fp)
        w.writerow([
            "group_id", "action", "path", "fs_id", "size", "md5",
            "keeper_path", "dup_count",
        ])
        for gid, g in enumerate(groups, 1):
            keep = min(g, key=rank_key)
            dup_count = len(g) - 1
            for r in g:
                path, fs_id, size, md5, mtime = r
                action = "KEEP" if r == keep else "DUPLICATE"
                w.writerow([gid, action, path, fs_id, size, md5, keep[0], dup_count])
                if action == "DUPLICATE":
                    total_size += size
            n_groups += 1

    print(f"[plan] 小文件阈值 = {_fmt_size(min_size)}  保留策略 = {strategy}")
    print(f"[plan] {len(groups)} 组重复，可回收 ≈ {_fmt_size(total_size)}")
    print(f"[plan] 报告 → {plan_path}")
    print("[plan] 如果内容 OK，跑 `pan-cleaner baidu apply <plan.csv>` 执行\n")


# --------------------------------------------------------------------------- #
# apply：move 或 delete
# --------------------------------------------------------------------------- #

# 各操作发给接口的字段（官方 move 认 path/dest/newname，delete 只认 path）
_BODY_KEYS = {"move": ("path", "dest", "newname"), "delete": ("path",)}


def _filemanager(opera: str, filelist: list[dict]) -> tuple[list[dict], list[tuple[dict, object]]]:
    """filemanager 批量操作，每批 50 条；POST 表单传 filelist，避免 GET URL 超长 (414)。

    返回 (成功项, [(失败项, errno)])。errno 12 表示批量部分失败，按 info 逐条判定；
    整批级错误（参数/鉴权等）直接抛出。注意返回值不可全信：实测 move 到授权目录之外时，
    文件移成功但每条都报 -9，所以调用方要用 _recheck_moved 核实。
    """
    keys = _BODY_KEYS[opera]
    ok_all, bad_all = [], []
    for chunk in (filelist[i:i+50] for i in range(0, len(filelist), 50)):
        body = [{k: it[k] for k in keys} for it in chunk]
        params = {"method": "filemanager", "opera": opera, "async": 0}
        data = {"filelist": json.dumps(body, ensure_ascii=False)}
        resp = _request("POST", XPAN_FILE, params=params, data=data, ok_errnos=(12,))

        failed = {}
        if resp.get("errno") == 12:
            failed = {i.get("path"): i.get("errno") for i in resp.get("info") or [] if i.get("errno")}
        for it in chunk:
            if it["path"] in failed:
                bad_all.append((it, failed[it["path"]]))
            else:
                ok_all.append(it)
        time.sleep(0.4)
    return ok_all, bad_all


def _recheck_moved(bad: list[tuple[dict, object]]) -> tuple[list[dict], list[tuple[dict, object]]]:
    """move 报失败的条目，用 filemetas 查真实位置：已在回收目录的算成功。

    实测网盘后端有生效延迟：move 实际已成功，但紧跟着的 filemetas 仍返回旧路径，
    导致误判失败（2026-12-03 的 173 个"失败"，几分钟后核实全部已移入回收目录）。
    所以每轮查询前先等待，多轮确认后才判真失败。
    """
    if not bad:
        return [], []
    moved, still = [], list(bad)
    for wait in (2, 6, 12):
        time.sleep(wait)
        metas = _filemetas([it["fs_id"] for it, _ in still])
        nxt = []
        for it, errno in still:
            cur = (metas.get(it["fs_id"]) or {}).get("path") or ""
            if _is_trash(cur):
                moved.append(it)
            else:
                nxt.append((it, errno))
        still = nxt
        if not still:
            break
    return moved, still


def _filemetas(fs_ids: list[int]) -> dict[int, dict]:
    """filemetas：按 fs_id 查当前元数据（只读）。"""
    data = _request("GET", XPAN_MULTI, params={
        "method": "filemetas",
        "fsids": json.dumps(fs_ids),
        "dlink": 0,
    })
    return {int(it["fs_id"]): it for it in (data.get("list") or []) if it.get("fs_id")}


def _verify_chunk(items: list[dict]) -> tuple[list[dict], list[tuple[dict, str]], list[dict]]:
    """执行前核对：文件仍在原路径，且 size/md5 与计划一致。

    返回 (仍有效的, [(项, 原因)], 已在回收目录的)。第三类是之前处理过但没有进度记录的文件。
    """
    metas = _filemetas([it["fs_id"] for it in items])
    valid, changed, already = [], [], []
    for it in items:
        meta = metas.get(it["fs_id"])
        cur = (meta or {}).get("path") or ""
        if meta is None:
            changed.append((it, "文件已不存在"))
        elif _is_trash(cur):
            already.append(it)
        elif cur != it["path"]:
            changed.append((it, f"路径已变为 {cur}"))
        elif int(meta.get("size", 0) or 0) != it["size"]:
            changed.append((it, "大小已变化"))
        elif it["md5"] and meta.get("md5") and meta["md5"] != it["md5"]:
            changed.append((it, "md5 已变化"))
        else:
            valid.append(it)
    return valid, changed, already


def _load_done() -> set[int]:
    """读取进度：已成功处理的 fs_id 集合（fs_id 在 move 前后不变，可跨重扫续传）。"""
    done = set()
    if JOURNAL_FILE.exists():
        for line in JOURNAL_FILE.read_text(encoding="utf-8").splitlines():
            try:
                done.add(int(json.loads(line)["fs_id"]))
            except (ValueError, KeyError, TypeError):
                continue
    return done


def _journal(items: list[dict], mode: str) -> None:
    """每批成功后立即落盘，进程被杀也不丢进度。"""
    with open(JOURNAL_FILE, "a", encoding="utf-8") as fp:
        for it in items:
            fp.write(json.dumps({
                "ts": int(time.time()), "mode": mode, "fs_id": it["fs_id"],
                "path": it["path"], "dest": it.get("dest"),
            }, ensure_ascii=False) + "\n")


def _ensure_dir(path: str) -> None:
    """尽量确保目标目录存在；无法确认时也不中止，交给第一批移动的真实结果来把关。

    - 建目录用 method=create（filemanager 没有 add 操作，那样会报 errno 2 参数错误）。
    - listall 对"不在授权范围"和"不存在"都报错，不能当作"目录不存在"的依据，
      所以两种探测都失败时只提示、继续：目录真的不可用的话第一批会全部失败并立即中止。
    """
    try:
        # 不带 autoname：目录已存在时让其报错走下面的分支，避免自动改名造出多余目录
        _request("POST", XPAN_FILE, params={
            "method": "create", "isdir": 1, "size": 0, "block_list": "[]",
        }, data={"path": path})
        print(f"[apply] 已创建目标目录 {path}")
        return
    except RuntimeError as e:
        create_err = str(e)[:200]
    try:
        _listall(path, limit=1)
        return   # 已存在
    except Exception as e:
        list_err = str(e)[:200]
    print(f"[apply] 提示: 无法确认目标目录 {path} 是否可用（建目录: {create_err}；列出: {list_err}）")
    print("[apply] 将继续尝试；若第一批移动全部失败会立即中止，不会有文件被移动")


def cmd_apply(args):
    plan_path = args.plan
    if not os.path.exists(plan_path):
        raise SystemExit(f"[ERROR] 找不到 plan 文件 {plan_path}")

    rows = list(csv.DictReader(open(plan_path, encoding="utf-8-sig")))
    dups = [r for r in rows if r["action"] == "DUPLICATE"]
    if not dups:
        print("[apply] 没有 DUPLICATE 行，退出。")
        return

    # ---- 前置检查：dry-run 也全部走一遍，保证 dry-run 通过后正式执行不会被这些检查拦下 ----
    # 目标目录：默认移到第一个授权目录下的 _dedupe_trash。
    # 目录授权模式下，目标目录也必须在授权范围内，否则 API 报 errno -9。
    target_root = None
    if args.mode == "move":
        paths = _authorized_paths()
        target_root = args.move_to
        if not target_root:
            target_root = (
                "/_dedupe_trash" if _is_full_scope(paths)
                else f"{paths[0].rstrip('/')}/_dedupe_trash"
            )
        elif not _is_full_scope(paths) and not _path_in_scope(target_root, paths):
            # 不硬拦截：以 _ensure_dir 的真实结果为准，建不出目录会在移动任何文件之前中止
            print(f"[apply] 提示: 目标目录 {target_root} 不在授权目录内（{', '.join(paths)}），"
                  f"若接口拒绝会在移动任何文件之前中止")
        print(f"[apply] 移动目标目录 = {target_root}")
    else:
        print("[apply] ⚠ 硬删除！删除后进回收站，需手动清空才释放空间")

    items = []
    for r in dups:
        it = {
            "path": r["path"],
            "fs_id": int(r["fs_id"] or 0),
            "size": int(r["size"] or 0),
            "md5": r.get("md5") or "",
        }
        if args.mode == "move":
            # 用 fs_id 做文件名后缀避免目标目录重名
            name = r["path"].rsplit("/", 1)[-1]
            it["dest"] = target_root
            it["newname"] = f"{name}__fsid{r['fs_id']}"
        items.append(it)

    done = _load_done()
    pending = [it for it in items if it["fs_id"] not in done]

    if args.dry_run:
        print(f"[dry-run] mode={args.mode}，计划共 {len(items)} 个重复文件")
        print(f"[dry-run] 其中 {len(items) - len(pending)} 个之前已成功处理（将跳过），本次待处理 {len(pending)} 个")
        print("[dry-run] 正式执行时会逐批用 filemetas 核对文件未变化；本次未实际执行")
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
        _ensure_dir(target_root)

    ok_n, failed, changed, already_n, false_fail_n = 0, [], [], 0, 0

    def _flush_failed():
        """失败/已变化明细落盘；整批中止前也要调用，否则明细只留在控制台。"""
        if failed or changed:
            with open(FAILED_FILE, "w", newline="", encoding="utf-8-sig") as fp:
                w = csv.writer(fp)
                w.writerow(["reason", "path", "fs_id"])
                for it, errno in failed:
                    w.writerow([f"errno={errno}", it["path"], it["fs_id"]])
                for it, reason in changed:
                    w.writerow([reason, it["path"], it["fs_id"]])

    for i in range(0, len(pending), 50):
        chunk = pending[i:i + 50]
        valid, c, already = _verify_chunk(chunk)
        changed += c
        if already:   # 之前已处理过，补记进度，以后不再重复核对
            _journal(already, "already_in_trash")
            already_n += len(already)
        if valid:
            ok, bad = _filemanager(args.mode, valid)
            if bad and args.mode == "move":
                moved, bad = _recheck_moved(bad)
                ok += moved
                false_fail_n += len(moved)
            _journal(ok, args.mode)   # 先落盘再继续，中途崩溃也能续传
            ok_n += len(ok)
            failed += bad
            if valid and not ok:   # 核实后确实一条都没动，继续下去没有意义
                _flush_failed()
                raise RuntimeError(
                    f"[API ERROR] 本批 {len(valid)} 条全部失败（已用 filemetas 多轮核实确实未移动），已中止；"
                    f"之前成功的批次已记录，修复后重跑同一命令即可续传。首条失败: {bad[0][0]['path']} "
                    f"errno={bad[0][1]} {bad[0][0].get('newname', '')}"
                )
        print(f"  [apply] 进度 {min(i + 50, len(pending))}/{len(pending)}  "
              f"成功={ok_n} 失败={len(failed)} 执行前已变化={len(changed)} 已在回收目录={already_n}")

    _flush_failed()

    print(f"\n[apply 完成] 成功 {ok_n}，失败 {len(failed)}，执行前核对发现已变化 {len(changed)}（未动），"
          f"之前已在回收目录 {already_n}（视为已处理）")
    if false_fail_n:
        print(f"[apply] 其中 {false_fail_n} 个接口曾报失败，经 filemetas 核实实际已移动")
    if failed or changed:
        print(f"[apply] 失败/已变化明细 → {FAILED_FILE}")
        print("[apply] 失败的修复原因后重跑同一命令即可续传（已成功的不会重复处理）")
    print("提示：如果是硬删除，记得回网盘网页版清空回收站才释放空间。\n")


# --------------------------------------------------------------------------- #
# main
# --------------------------------------------------------------------------- #

def build_parser():
    p = argparse.ArgumentParser(
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description="百度网盘递归去重（官方 Xpan API）",
        epilog=(
            "示例：\n"
            "  pan-cleaner baidu init\n"
            "  pan-cleaner baidu auth\n"
            "  pan-cleaner baidu scan                 # 全量扫描\n"
            "  pan-cleaner baidu scan --root /工作    # 只扫子目录\n"
            "  pan-cleaner baidu plan                 # 生成去重计划\n"
            "  pan-cleaner baidu apply data/dedupe_plan.csv --mode move\n"
            "  pan-cleaner baidu apply data/dedupe_plan.csv --mode delete --dry-run\n"
        ),
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init", help="交互式生成 .env")
    sub.add_parser("auth", help="目录授权（可选全盘），首次获取 token")
    sub.add_parser("refresh", help="用 refresh_token 刷新 access_token")

    sp = sub.add_parser("scan", help="递归扫描网盘 → SQLite（自动忽略回收目录 _dedupe_trash）")
    sp.add_argument("--root", help="扫描根路径，默认 .env 里的 BD_ROOT")

    sp = sub.add_parser("plan", help="基于 SQLite 索引生成去重 CSV 计划")
    sp.add_argument("--strategy", choices=["shallow", "oldest", "by_path"],
                    help="保留策略（默认 shallow）")
    sp.add_argument("--out", help="输出 CSV 路径")
    sp.add_argument("--allow-partial", action="store_true",
                    help="索引不完整（上次 scan 中断）时仍生成计划")

    sp = sub.add_parser("apply", help="读 plan CSV，执行移动或删除")
    sp.add_argument("plan", help="plan CSV 路径")
    sp.add_argument("--mode", choices=["move", "delete"], default="move",
                    help="move=软删除到回收目录，delete=直接进回收站")
    sp.add_argument("--move-to", default=None,
                    help="move 模式的目标目录，默认 第一个授权目录/_dedupe_trash")
    sp.add_argument("--dry-run", action="store_true",
                    help="只打印，不真正执行")

    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        {
            "init":    cmd_init,
            "auth":    cmd_auth,
            "refresh": cmd_refresh,
            "scan":    cmd_scan,
            "plan":    cmd_plan,
            "apply":   cmd_apply,
        }[args.cmd](args)
    except KeyboardInterrupt:
        print("\n[interrupted] 已中止。")
        sys.exit(130)


if __name__ == "__main__":
    main()
