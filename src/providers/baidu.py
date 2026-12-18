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
import os, sys, csv, json, time, sqlite3, argparse, secrets, webbrowser, hashlib
from pathlib import Path
from collections import defaultdict, Counter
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
JOURNAL_FILE = DATA / "apply_done.jsonl"    # 已成功处理的 fs_id（审计日志；重跑以云端实际状态为准）
FAILED_FILE = DATA / "apply_failed.csv"     # 本次执行中失败/已变化的文件
TRASH_DIRNAME = "_dedupe_trash"             # 回收目录名，scan/plan 一律忽略其内容
LOCAL_DB_FILE = HERE / "data" / "local" / "index.db"        # 本地 provider 的索引（跨端比对用）
LOCAL_PLAN_FILE = HERE / "data" / "local" / "dedupe_plan.csv"  # 本地 plan（用于排除本地待删副本）

# TODO(待实测): 以下 OAuth 端点与参数格式需用真实应用核对（官方流程可能是
# openapi.baidu.com/oauth/2.0/token + grant_type 表单）。未实测前不改变行为。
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
    # utf-8-sig：兼容 Windows 记事本保存的带 BOM 的 .env，避免首个键名带 \ufeff
    for raw in ENV_FILE.read_text(encoding="utf-8-sig").splitlines():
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

        # TODO(待实测): 以下 errno 集合是经验值，token 失效类（-6/111 等）与配额类
        # 错误是否应走刷新/长退避需用真实账号核对；21311/31034 的实际触发阈值与
        # 当前 0.2s 请求间隔、listall 7s 间隔是否足够也需实测。确认前保持行为不变。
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

# 扫描暂存表：scan 先写这里，成功后一次性切换到 files；失败/中断不影响旧索引
STAGING_SCHEMA = """
CREATE TABLE IF NOT EXISTS files_staging (
    path TEXT PRIMARY KEY,
    fs_id   INTEGER,
    size    INTEGER NOT NULL,
    md5     TEXT,
    mtime   INTEGER,
    is_dir  INTEGER NOT NULL,
    ts      INTEGER NOT NULL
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


def _norm_remote_path(path: str) -> str:
    """规范化网盘路径：去掉尾部 /，根路径统一为 /。"""
    p = (path or "").strip()
    if not p:
        return "/"
    return p.rstrip("/") or "/"


def _path_has_prefix(path: str, prefix: str) -> bool:
    """按路径分量判断前缀，避免 /work 命中 /workshop。"""
    p = _norm_remote_path(path)
    a = _norm_remote_path(prefix)
    if a == "/":
        return True
    return p == a or p.startswith(a + "/")


def _is_trash(path: str, roots=None) -> bool:
    """回收目录判定：目录名命中，或位于已记录的回收根目录下。"""
    if any(part == TRASH_DIRNAME for part in (path or "").split("/")):
        return True
    if roots:
        return any(_path_has_prefix(path, r) for r in roots)
    return False


def _load_trash_roots() -> list:
    """读取历史 apply 记录过的回收根目录（支持 --move-to 自定义目录）。"""
    raw = _get_meta("trash_roots")
    if not raw:
        return []
    try:
        v = json.loads(raw)
    except (ValueError, TypeError):
        return []
    if isinstance(v, str):
        v = [v]
    if not isinstance(v, list):
        return []
    return [str(x) for x in v if x]


def _add_trash_root(root: str) -> None:
    root = _norm_remote_path(root)
    if root == "/":   # 防御：根目录不能被当作回收目录，否则 scan 会过滤全盘
        return
    roots = _load_trash_roots()
    if root not in [_norm_remote_path(r) for r in roots]:
        roots.append(root)
        con = db()
        _set_meta(con, "trash_roots", json.dumps(roots, ensure_ascii=False))
        con.close()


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
    return any(_path_has_prefix(path, a) for a in paths)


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
    prev = con.execute("SELECT value FROM scan_meta WHERE key='scan_status'").fetchone()
    prev_status = prev[0] if prev else None

    # 先写暂存表，扫描完整成功后再原子切换；失败/中断时旧索引保持不变
    con.executescript(STAGING_SCHEMA)
    con.execute("DELETE FROM files_staging")
    con.commit()
    _set_meta(con, "scan_status", "running")   # 扫描期间 plan 应拒绝
    cur = con.cursor()

    trash_roots = _load_trash_roots()
    scan_id = datetime.now().strftime("%Y%m%d%H%M%S")

    print(f"[scan] root={root}  分页={limit}  scan_id={scan_id}")
    seen, files, dirs, skipped_trash, skipped_nopath = 0, 0, 0, 0, 0
    start = 0
    batch_no = 0

    try:
        while True:
            batch_no += 1
            data = _listall(root, start=start, limit=limit)
            items = data.get("list", []) or []
            seen += len(items)

            rows = []
            for it in items:
                path = it.get("path") or it.get("server_path")
                if not path:
                    skipped_nopath += 1
                    continue
                if _is_trash(path, trash_roots):   # 回收目录不入索引，否则下次 plan 会把正本当重复
                    skipped_trash += 1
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
                "INSERT OR REPLACE INTO files_staging VALUES (?,?,?,?,?,?,?)", rows
            )
            con.commit()
            print(f"  batch {batch_no}: +{len(rows)} "
                  f"(files={files} dirs={dirs} 累计入索引={files + dirs} 接口返回={seen})")

            # has_more 可能是字符串："0" 也是真值，必须显式转 int
            if int(data.get("has_more") or 0) != 1:
                break
            cursor = data.get("cursor")
            if cursor is None:
                raise RuntimeError("[API ERROR] has_more=1 但响应缺少 cursor")
            start = cursor
            time.sleep(7)  # 官方建议 listall 每分钟不超过 8–10 次

        # 原子切换：旧索引在 swap 之前一直可用
        con.execute("BEGIN")
        con.execute("DELETE FROM files")
        con.execute(
            "INSERT INTO files (path, fs_id, size, md5, mtime, is_dir, ts) "
            "SELECT path, fs_id, size, md5, mtime, is_dir, ts FROM files_staging"
        )
        con.commit()
        con.execute("DELETE FROM files_staging")
        con.commit()
    except BaseException:
        try:
            con.rollback()
        except sqlite3.Error:
            pass
        try:
            con.execute("DELETE FROM files_staging")
            con.commit()
        except sqlite3.Error:
            pass
        # 恢复上一轮状态，保证旧索引仍可被 plan 使用
        if prev_status is None:
            con.execute("DELETE FROM scan_meta WHERE key='scan_status'")
            con.commit()
        else:
            _set_meta(con, "scan_status", prev_status)
        con.close()
        if prev_status == "done":
            print("[scan 失败] 已回滚暂存表，保留上次完整索引；可先 plan，或修复后重跑 scan")
        else:
            print("[scan 失败] 已回滚暂存表，索引未变更")
        raise

    _set_meta(con, "scan_status", "done")
    _set_meta(con, "scan_root", root)
    _set_meta(con, "scan_id", scan_id)
    _set_meta(con, "scan_finished_at", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    _set_meta(con, "scan_seen_count", seen)
    _set_meta(con, "scan_file_count", files)
    _set_meta(con, "scan_dir_count", dirs)
    _set_meta(con, "scan_trash_skipped", skipped_trash)
    con.close()
    print(f"[scan 完成] 接口返回 {seen} 项，入索引 {files + dirs} 项"
          f"（文件 {files}，目录 {dirs}）；忽略回收目录 {skipped_trash} 项"
          + (f"，无路径 {skipped_nopath} 项" if skipped_nopath else ""))
    print(f"[scan 完成] scan_id={scan_id}，写入 {DB_FILE}")
    if seen == 0:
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


def _dedupe_groups(rows):
    """两段判重：先按大小分桶，再在同大小内按 md5 分组。"""
    by_size = defaultdict(list)
    for r in rows:
        by_size[r[2]].append(r)
    groups = []
    for bucket in by_size.values():
        if len(bucket) < 2:
            continue
        by_md5 = defaultdict(list)
        for r in bucket:
            by_md5[r[3]].append(r)
        for g in by_md5.values():
            if len(g) > 1:
                groups.append(g)
    return groups


def _num_meta(key, default=0):
    v = _get_meta(key)
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def _local_norm(path: str) -> str:
    return os.path.normcase(os.path.normpath(path))


def _local_is_trash(path: str) -> bool:
    return any(part == TRASH_DIRNAME for part in path.replace("\\", "/").split("/"))


def _load_local_plan_duplicates(plan_file=None) -> set:
    """读取本地 plan 中标记为 DUPLICATE 的路径，避免两端各删一份。"""
    p = Path(plan_file or LOCAL_PLAN_FILE)
    if not p.exists():
        return set()
    try:
        with open(p, encoding="utf-8-sig") as fp:
            rows = list(csv.DictReader(fp))
    except (OSError, csv.Error):
        return set()
    return {
        _local_norm(r.get("path", ""))
        for r in rows
        if r.get("action") == "DUPLICATE" and r.get("path")
    }


def _load_local_index(db_path, min_size, excluded):
    """只读打开本地索引，返回 {(size, md5): [本地路径...]} 与 scan_meta。"""
    p = Path(db_path)
    if not p.exists():
        raise SystemExit(
            f"[ERROR] 找不到本地索引 {p}\n"
            f"[ERROR] 请先运行 `pan-cleaner local scan <下载目录...>` 建立本地索引"
        )
    uri = p.resolve().as_uri() + "?mode=ro"
    con = sqlite3.connect(uri, uri=True)
    try:
        meta = dict(con.execute("SELECT key, value FROM scan_meta").fetchall())
        rows = con.execute(
            "SELECT path, size, md5 FROM files WHERE size>=? AND md5<>''",
            (min_size,),
        ).fetchall()
    except sqlite3.Error as e:
        raise SystemExit(f"[ERROR] 读取本地索引失败（{p}）: {e}")
    finally:
        con.close()

    index = {}
    for path, size, md5 in rows:
        if not path or not md5 or _local_is_trash(path):
            continue
        if _local_norm(path) in excluded:
            continue
        index.setdefault((int(size), md5), []).append(path)
    for paths in index.values():
        paths.sort(key=lambda x: (x.count("/") + x.count("\\"), x))
    return index, meta


def cmd_plan(args):
    env_min = int(ENV.get("BD_MIN_SIZE", 1 << 20))
    min_size_arg = getattr(args, "min_size", None)
    min_size = min_size_arg if min_size_arg is not None else env_min
    strategy = args.strategy or ENV.get("BD_KEEP_STRATEGY", "shallow")
    keep_paths_arg = getattr(args, "keep_paths", None)
    if keep_paths_arg is not None:
        keep_paths = [p.strip() for p in keep_paths_arg.split(",") if p.strip()]
    else:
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
    if status == "running":
        print("[plan] ⚠ 已使用 --allow-partial：索引可能不完整，KEEP 选择仅供参考")

    trash_roots = _load_trash_roots()
    con = db()
    cur = con.cursor()
    cur.execute("SELECT path, fs_id, size, md5, mtime FROM files WHERE is_dir=0 AND size>=?", (min_size,))
    # 双保险：旧索引里若已混入回收目录内容，同样忽略
    rows = [r for r in cur.fetchall() if not _is_trash(r[0], trash_roots)]
    con.close()

    sizes = Counter(r[2] for r in rows)
    no_md5 = [r for r in rows if not (r[3] or "")]
    no_md5_candidates = sum(1 for r in no_md5 if sizes[r[2]] > 1)
    usable = [r for r in rows if r[3]]

    vs_local = bool(getattr(args, "vs_local", False))
    local_db = Path(getattr(args, "local_db", None) or LOCAL_DB_FILE)
    local_hits = {}
    local_meta = {}
    excluded = set()
    if vs_local:
        excluded = _load_local_plan_duplicates()
        local_index, local_meta = _load_local_index(local_db, min_size, excluded)
        for r in usable:
            for lp in local_index.get((r[2], r[3]), []):
                # plan 阶段先做一次廉价的存在性/大小核对，避免把已删的本地文件写进计划
                try:
                    if os.path.isfile(lp) and os.path.getsize(lp) == r[2]:
                        local_hits[r[0]] = lp
                        break
                except OSError:
                    continue

    # 已被本地覆盖的云端文件不再参与云端内部重复分组，避免同一文件被写两次
    cloud_rows = [r for r in usable if r[0] not in local_hits]
    groups = _dedupe_groups(cloud_rows)

    def rank_key(r: tuple):
        path, fs_id, size, md5, mtime = r
        if strategy == "by_path" and keep_paths:
            # 命中 keep_paths 里的任何前缀就优先保留；没命中按 shallow
            hit = 0 if any(_path_has_prefix(path, p) for p in keep_paths) else 1
            return (hit, path.count("/"), mtime, path)
        if strategy == "oldest":
            return (mtime, path.count("/"), path)
        # shallow 默认：路径越浅越先；同层按 mtime 最早；最后用 path 保证确定性
        return (path.count("/"), mtime, path)

    plan_path = args.out or (DATA / "dedupe_plan.csv")
    total_size = 0
    n_groups = 0
    gid = 0

    with open(plan_path, "w", newline="", encoding="utf-8-sig") as fp:
        w = csv.writer(fp)
        w.writerow([
            "group_id", "action", "path", "fs_id", "size", "md5",
            "keeper_path", "dup_count", "local_path", "match",
        ])
        for g in groups:
            gid += 1
            keep = min(g, key=rank_key)
            dup_count = len(g) - 1
            for r in g:
                path, fs_id, size, md5, mtime = r
                action = "KEEP" if r == keep else "DUPLICATE"
                w.writerow([gid, action, path, fs_id, size, md5, keep[0], dup_count, "", ""])
                if action == "DUPLICATE":
                    total_size += size
            n_groups += 1
        for r in usable:
            lp = local_hits.get(r[0])
            if not lp:
                continue
            gid += 1
            path, fs_id, size, md5, mtime = r
            w.writerow([gid, "LOCAL_COVERED", path, fs_id, size, md5, lp, 1, lp, "size+md5"])
            total_size += size

    print(f"[plan] 小文件阈值 = {_fmt_size(min_size)}  保留策略 = {strategy}")
    scan_id = _get_meta("scan_id")
    if scan_id:
        print(f"[plan] 索引 scan_id={scan_id} 文件={_num_meta('scan_file_count')} "
              f"目录={_num_meta('scan_dir_count')} 完成于={_get_meta('scan_finished_at')}")
    print(f"[plan] 候选文件 {len(rows)} 个")
    if no_md5:
        print(f"[plan] 因缺 md5 无法判重: {len(no_md5)} 个"
              f"（其中 {no_md5_candidates} 个与其他文件同大小）")
        if vs_local:
            print("[plan] 以上文件同样无法与本地比对")
    if vs_local:
        lst = (local_meta or {}).get("scan_status")
        if lst and lst != "done":
            print(f"[plan] ⚠ 本地索引 scan_status={lst}，可能不完整，建议先重跑 local scan")
        print(f"[plan] 本地索引 {local_db}：按 size+md5 匹配，命中 {len(local_hits)} 个云端文件")
        if excluded:
            print(f"[plan] 已排除本地 plan 中 {len(excluded)} 个待删路径作为覆盖依据")
    print(f"[plan] 云端内部重复 {n_groups} 组；本地已覆盖 {len(local_hits)} 个")
    print(f"[plan] 可回收 ≈ {_fmt_size(total_size)}")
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
    文件移成功但每条都报 -9，所以调用方要用 _confirm_applied 核实。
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


def _confirm_applied(opera: str, items: list[dict], trash_roots,
                     waits=(2, 6, 12)) -> tuple[list[dict], list[dict]]:
    """执行后用 filemetas 核实真实状态，不轻信 filemanager 的返回。

    - move：文件路径进入回收目录才算成功（容忍后端生效延迟，多轮等待）。
    - delete：filemetas 不再返回原路径才算成功。
    返回 (已确认, 未确认)。未确认的由调用方记为失败，绝不写 journal。
    """
    if not items:
        return [], []
    pending, confirmed = list(items), []
    for wait in waits:
        time.sleep(wait)
        metas = _filemetas([it["fs_id"] for it in pending])
        nxt = []
        for it in pending:
            meta = metas.get(it["fs_id"])
            cur = (meta or {}).get("path") or ""
            if opera == "move":
                ok = bool(meta) and _is_trash(cur, trash_roots)
            else:   # delete：已不在原路径（不存在或已进回收站）即视为成功
                ok = (meta is None) or (cur != it["path"])
            (confirmed if ok else nxt).append(it)
        pending = nxt
        if not pending:
            break
    return confirmed, pending


def _filemetas(fs_ids: list[int]) -> dict[int, dict]:
    """filemetas：按 fs_id 查当前元数据（只读）。"""
    data = _request("GET", XPAN_MULTI, params={
        "method": "filemetas",
        "fsids": json.dumps(fs_ids),
        "dlink": 0,
    })
    return {int(it["fs_id"]): it for it in (data.get("list") or []) if it.get("fs_id")}


def _verify_chunk(items: list[dict], trash_roots=None) -> tuple[list[dict], list[tuple[dict, str]], list[dict]]:
    """执行前核对：文件仍在原路径，且 size/md5 与计划一致。

    返回 (仍有效的, [(项, 原因)], 已在回收目录的)。第三类视为之前已处理。
    """
    metas = _filemetas([it["fs_id"] for it in items])
    valid, changed, already = [], [], []
    for it in items:
        meta = metas.get(it["fs_id"])
        cur = (meta or {}).get("path") or ""
        if meta is None:
            changed.append((it, "文件已不存在"))
        elif _is_trash(cur, trash_roots):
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


PLAN_REQUIRED = ("group_id", "action", "path", "fs_id", "size", "md5", "keeper_path")


def _validate_plan(rows: list[dict]) -> dict:
    """校验 plan CSV 的结构与组内一致性，返回 {group_id: KEEP 行}。

    防御手工编辑导致的同路径重复、同 fs_id 重复、一组多个 KEEP、keeper 自身也被标记删除等。
    """
    for r in rows:
        missing = [k for k in PLAN_REQUIRED if k not in r]
        if missing:
            raise SystemExit(f"[ERROR] plan CSV 缺少列: {', '.join(missing)}")
        if r.get("action") not in ("KEEP", "DUPLICATE", "LOCAL_COVERED"):
            raise SystemExit(f"[ERROR] plan 中出现非法 action: {r.get('action')} @ {r.get('path')}")

    actionable = [r for r in rows if r["action"] in ("DUPLICATE", "LOCAL_COVERED")]
    seen_paths, seen_fs = set(), set()
    for r in actionable:
        path = r.get("path") or ""
        if not path:
            raise SystemExit("[ERROR] plan 中存在空 path 的待执行行")
        try:
            fs_id = int(r.get("fs_id") or 0)
        except ValueError:
            raise SystemExit(f"[ERROR] plan 中 fs_id 非整数: {r.get('fs_id')} @ {path}")
        if fs_id <= 0:
            raise SystemExit(f"[ERROR] plan 中 fs_id 缺失: {path}")
        if path in seen_paths:
            raise SystemExit(f"[ERROR] plan 中同一路径重复出现: {path}")
        if fs_id in seen_fs:
            raise SystemExit(f"[ERROR] plan 中同一 fs_id 重复出现: {fs_id} @ {path}")
        seen_paths.add(path)
        seen_fs.add(fs_id)
        if r["action"] == "LOCAL_COVERED" and not (r.get("local_path") or ""):
            raise SystemExit(f"[ERROR] LOCAL_COVERED 行缺少 local_path: {path}")

    by_group = defaultdict(lambda: {"KEEP": [], "DUPLICATE": [], "LOCAL_COVERED": []})
    for r in rows:
        by_group[r["group_id"]][r["action"]].append(r)

    keepers = {}
    for gid, g in by_group.items():
        if g["LOCAL_COVERED"] and (g["KEEP"] or g["DUPLICATE"]):
            raise SystemExit(f"[ERROR] group {gid} 同时包含 LOCAL_COVERED 与云端重复行")
        if g["DUPLICATE"]:
            if len(g["KEEP"]) != 1:
                raise SystemExit(f"[ERROR] group {gid} 有 DUPLICATE 但 KEEP 行数为 {len(g['KEEP'])}")
            keep = g["KEEP"][0]
            keepers[gid] = keep
            for r in g["DUPLICATE"]:
                if r["path"] == keep["path"]:
                    raise SystemExit(f"[ERROR] group {gid} 的 KEEP 同时被标记为 DUPLICATE: {r['path']}")
                if r.get("keeper_path") and r["keeper_path"] != keep["path"]:
                    raise SystemExit(
                        f"[ERROR] group {gid} 的 keeper_path 与 KEEP 行不一致: "
                        f"{r['keeper_path']} != {keep['path']}"
                    )
    return keepers


def _verify_keepers(keeper_rows: list[dict], trash_roots) -> dict:
    """确认每组 KEEP 文件仍在原路径且 size/md5 未变；否则整组跳过。"""
    def _fsid(r):
        try:
            return int(r.get("fs_id") or 0)
        except (TypeError, ValueError):
            return 0

    bad = {}
    rows = []
    for r in keeper_rows:
        if _fsid(r) <= 0:
            bad[r["group_id"]] = "keeper 缺少 fs_id，无法核对"
        else:
            rows.append(r)
    for i in range(0, len(rows), 50):
        chunk = rows[i:i + 50]
        metas = _filemetas([_fsid(r) for r in chunk])
        for r in chunk:
            gid = r["group_id"]
            meta = metas.get(_fsid(r))
            cur = (meta or {}).get("path") or ""
            if meta is None:
                bad[gid] = "keeper 已不存在"
            elif _is_trash(cur, trash_roots):
                bad[gid] = "keeper 已在回收目录"
            elif cur != r["path"]:
                bad[gid] = f"keeper 路径已变为 {cur}"
            elif int(meta.get("size", 0) or 0) != int(r.get("size") or 0):
                bad[gid] = "keeper 大小已变化"
            elif r.get("md5") and meta.get("md5") and meta["md5"] != r["md5"]:
                bad[gid] = "keeper md5 已变化"
    return bad


HASH_BLOCK = 1 << 20


def _md5_file(path: str) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fp:
        for block in iter(lambda: fp.read(HASH_BLOCK), b""):
            h.update(block)
    return h.hexdigest()


def _verify_local_copy(it: dict, local_dups: set) -> tuple[bool, str]:
    """实时校验本地副本：存在、size 一致、md5 重算一致，且未被本地 plan 标记为待删。"""
    path = it.get("local_path") or ""
    if not path:
        return False, "缺少 local_path"
    if _local_norm(path) in local_dups:
        return False, "本地副本已被本地 plan 标记为 DUPLICATE"
    try:
        st = os.stat(path)
    except OSError:
        return False, "本地文件不存在"
    if not os.path.isfile(path):
        return False, "本地路径不是普通文件"
    if int(st.st_size) != int(it.get("size") or 0):
        return False, "本地文件大小已变化"
    try:
        if _md5_file(path) != (it.get("md5") or ""):
            return False, "本地文件 md5 已变化"
    except OSError as e:
        return False, f"本地文件读取失败: {e}"
    return True, ""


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

    # 清理上一轮失败清单，避免残留误导
    if FAILED_FILE.exists():
        try:
            FAILED_FILE.unlink()
        except OSError:
            pass

    with open(plan_path, encoding="utf-8-sig") as fp:
        rows = list(csv.DictReader(fp))
    keepers = _validate_plan(rows)
    dups = [r for r in rows if r["action"] in ("DUPLICATE", "LOCAL_COVERED")]
    local_rows = [r for r in dups if r["action"] == "LOCAL_COVERED"]
    if not dups:
        print("[apply] 没有可执行行，退出。")
        return

    allow_delete_local = bool(getattr(args, "allow_delete_local_covered", False))
    if local_rows and args.mode != "move" and not allow_delete_local:
        raise SystemExit(
            "[ERROR] plan 含 LOCAL_COVERED 行，但 --mode delete 未获授权。\n"
            "[ERROR] 本地已下载的文件默认只允许软删除到回收目录；"
            "确需硬删请显式加 --allow-delete-local-covered"
        )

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
        scan_root = _get_meta("scan_root")
        if _norm_remote_path(target_root) == "/" or (
                scan_root and _path_has_prefix(scan_root, target_root)):
            raise SystemExit(
                f"[ERROR] --move-to {target_root} 覆盖了扫描根（{scan_root or '/'}），"
                f"会把正常文件当成回收内容；请改用扫描根下的专用子目录"
            )
        print(f"[apply] 移动目标目录 = {target_root}")
    else:
        print("[apply] ⚠ 硬删除！删除后进回收站，需手动清空才释放空间")

    items = []
    for r in dups:
        it = {
            "group_id": r["group_id"],
            "path": r["path"],
            "fs_id": int(r["fs_id"] or 0),
            "size": int(r["size"] or 0),
            "md5": r.get("md5") or "",
            "local_covered": r["action"] == "LOCAL_COVERED",
        }
        if it["local_covered"]:
            it["local_path"] = r.get("local_path") or r.get("keeper_path") or ""
        if args.mode == "move":
            # 用 fs_id 做文件名后缀避免目标目录重名
            name = r["path"].rsplit("/", 1)[-1]
            it["dest"] = target_root
            it["newname"] = f"{name}__fsid{r['fs_id']}"
        items.append(it)

    done = _load_done()
    if done:
        print(f"[apply] journal 有 {len(done)} 个历史处理项；本次以云端实际状态为准"
              f"（恢复回原路径的文件会重新处理，不再永久跳过）")

    trash_roots = _load_trash_roots()
    keeper_bad = _verify_keepers(list(keepers.values()), trash_roots)
    if keeper_bad:
        print(f"[apply] ⚠ {len(keeper_bad)} 组的 keeper 已失效，对应 DUPLICATE 将整组跳过（不会动）")

    local_dups = _load_local_plan_duplicates()
    if local_dups:
        print(f"[apply] 本地 plan 中 {len(local_dups)} 个待删路径将不作为本地覆盖依据")
    if local_rows:
        print(f"[apply] 其中 LOCAL_COVERED {len(local_rows)} 个；执行前会重算本地 md5")

    # keeper 失效的组先剔除，其余进入待处理
    pending, changed = [], []
    for it in items:
        if not it["local_covered"] and it["group_id"] in keeper_bad:
            changed.append((it, keeper_bad[it["group_id"]]))
        else:
            pending.append(it)

    ok_n, failed, already_n = 0, [], 0

    def _flush_failed():
        """失败/已变化明细落盘；整批中止前也要调用，否则明细只留在控制台。"""
        if failed or changed:
            with open(FAILED_FILE, "w", newline="", encoding="utf-8-sig") as fp:
                w = csv.writer(fp)
                w.writerow(["reason", "path", "fs_id"])
                for it, reason in failed:
                    w.writerow([reason, it["path"], it["fs_id"]])
                for it, reason in changed:
                    w.writerow([reason, it["path"], it["fs_id"]])

    if getattr(args, "dry_run", False):
        print(f"[dry-run] mode={args.mode}，计划共 {len(items)} 个重复文件，"
              f"其中 {len(changed)} 个因 keeper 失效跳过")
        print("[dry-run] 正在用 filemetas 核对云端文件、重算本地 md5…")
        ready_n = 0
        changed_n = len(changed)
        for i in range(0, len(pending), 50):
            valid, c, already = _verify_chunk(pending[i:i + 50], trash_roots)
            changed_n += len(c)
            already_n += len(already)
            for it in valid:
                if it["local_covered"]:
                    ok, reason = _verify_local_copy(it, local_dups)
                    if ok:
                        ready_n += 1
                    else:
                        changed_n += 1
                else:
                    ready_n += 1
        print(f"[dry-run] 可执行 {ready_n} 个；执行前已变化/不可执行 {changed_n} 个；"
              f"已在回收目录 {already_n} 个")
        print("[dry-run] 本次未实际执行\n")
        return

    if not pending:
        _flush_failed()
        print("[apply] 没有可处理的文件（keeper 均失效）。")
        return

    print(f"[apply] 计划 {len(items)} 个，keeper 失效跳过 {len(changed)} 个，"
          f"本次待处理 {len(pending)} 个，mode={args.mode}")
    confirm = input("真的执行吗？输入 YES 确认: ").strip()
    if confirm != "YES":
        print("[apply] 已取消。")
        return

    if args.mode == "move":
        _ensure_dir(target_root)
        _add_trash_root(target_root)   # 记录自定义回收目录，避免下次 scan 重新索引
        trash_roots = _load_trash_roots()

    try:
        for i in range(0, len(pending), 50):
            chunk = pending[i:i + 50]
            valid, c, already = _verify_chunk(chunk, trash_roots)
            changed += c
            already_n += len(already)

            runnable = []
            for it in valid:
                if it["local_covered"]:
                    ok, reason = _verify_local_copy(it, local_dups)
                    if ok:
                        runnable.append(it)
                    else:
                        changed.append((it, reason))
                else:
                    runnable.append(it)
            if not runnable:
                continue

            _, reported_bad = _filemanager(args.mode, runnable)
            # 不轻信 filemanager 返回：执行后用 filemetas 逐条核实真实状态
            confirmed, unconfirmed = _confirm_applied(args.mode, runnable, trash_roots)
            _journal(confirmed, args.mode)   # 只记录已核实的成功项
            ok_n += len(confirmed)
            bad_map = {it["path"]: err for it, err in reported_bad}
            for it in unconfirmed:
                failed.append((it, f"errno={bad_map.get(it['path'], '未确认')}"))
            if not confirmed:   # 核实后确实一条都没动，继续下去没有意义
                _flush_failed()
                first = unconfirmed[0] if unconfirmed else runnable[0]
                raise RuntimeError(
                    f"[API ERROR] 本批 {len(runnable)} 条执行后均未确认成功，已中止；"
                    f"之前成功的批次已记录，修复后重跑同一命令即可续传。"
                    f"首条: {first['path']} {first.get('newname', '')}"
                )
            print(f"  [apply] 进度 {min(i + 50, len(pending))}/{len(pending)}  "
                  f"成功={ok_n} 失败={len(failed)} 执行前已变化={len(changed)} 已在回收目录={already_n}")
    finally:
        _flush_failed()

    print(f"\n[apply 完成] 成功 {ok_n}，失败 {len(failed)}，执行前核对发现已变化/不可执行 "
          f"{len(changed)}（未动），之前已在回收目录 {already_n}（视为已处理）")
    if failed or changed:
        print(f"[apply] 失败/已变化明细 → {FAILED_FILE}")
        print("[apply] 失败的修复原因后重跑同一命令即可重试（以云端实际状态为准）")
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
            "  pan-cleaner baidu plan --vs-local       # 结合本地索引，标记已下载的云端副本\n"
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
    sp.add_argument("--min-size", type=int, default=None,
                    help="小于此字节数的文件不参与判重（默认取 .env 的 BD_MIN_SIZE）")
    sp.add_argument("--keep-paths", default=None,
                    help="strategy=by_path 时的优先保留目录前缀，逗号分隔（默认取 BD_KEEP_PATHS）")
    sp.add_argument("--vs-local", action="store_true",
                    help="读取本地索引，按 size+md5 匹配已在本地下载的文件，生成 LOCAL_COVERED 行")
    sp.add_argument("--local-db", default=None,
                    help="本地索引路径（默认 data/local/index.db）")
    sp.add_argument("--allow-partial", action="store_true",
                    help="索引不完整（上次 scan 中断）时仍生成计划")

    sp = sub.add_parser("apply", help="读 plan CSV，执行移动或删除")
    sp.add_argument("plan", help="plan CSV 路径")
    sp.add_argument("--mode", choices=["move", "delete"], default="move",
                    help="move=软删除到回收目录，delete=直接进回收站")
    sp.add_argument("--move-to", default=None,
                    help="move 模式的目标目录，默认 第一个授权目录/_dedupe_trash")
    sp.add_argument("--allow-delete-local-covered", action="store_true",
                    help="允许对 LOCAL_COVERED 行执行硬删除（默认只允许 move）")
    sp.add_argument("--dry-run", action="store_true",
                    help="只打印，不真正执行（仍会用 filemetas/本地 md5 做真实核对）")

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
        print("\n[interrupted] 已中止；已确认成功的批次已记录，请查看上方输出")
        sys.exit(130)


if __name__ == "__main__":
    main()
