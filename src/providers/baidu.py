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
  merge-plan   对比同账号下两个目录，生成合并计划 CSV
  merge-apply  读 merge 计划 CSV，把 source 中的文件 move 到 target 对应路径

手动版素材暂存与备份状态管理（不实现下载/上传 API）：
  staging-init     初始化 <target>/待下载、<target>/已下载，并把已有素材移入已下载
  staging-scan     扫描待下载区，按 size+md5 去重，重复项移到 _dedupe_trash
  staging-match    扫描本地下载目录，匹配云端待下载文件并移动到已下载
  staging-confirm  本地复核通过后删除云端已下载副本；本地缺失则标记已删
  staging-status   查看状态机统计（可 --check-local 同步本地缺失为已删）
  backup-merge     合格素材备份区递归合并 + size+md5 去重，保留历史素材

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

from . import baidu_staging as staging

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
        # 错误是否应走刷新/长退避需用真实账号核对；限流类 errno 的实际触发阈值
        # 需实测（scan 默认 1s 分页间隔 + 触发后自动放慢 7s 兜底）。确认前保持行为不变。
        # 21311 是 QPS 超限；其他常见 errno 都需要重试
        errno = data.get("errno", 0)
        if errno in (0, None) or errno in ok_errnos:
            return data
        if errno in (20012, 31034, 21311):
            print(f"  [限速] errno={errno}，等待 60 秒后重试")
            time.sleep(60)
            _listall_slowdown()
            continue
        if errno in (-7, -8, -22, 110):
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


# listall 分页节奏（秒）：官方文档未给精确 QPS 阈值，仅说明"对异常行为限流"。
# 单页上限固定 1000 条（API 限制），提速只能靠缩短分页间隔：默认快节奏，
# 触发限流错误码后自动放慢到官方建议的安全值。
_LISTALL_FAST = 1.0
_LISTALL_SAFE = 7.0
_listall_interval = _LISTALL_FAST


def _listall_sleep() -> None:
    time.sleep(_listall_interval)


def _listall_slowdown() -> None:
    """触发限流后放慢本进程后续所有 listall 分页间隔。"""
    global _listall_interval
    if _listall_interval < _LISTALL_SAFE:
        _listall_interval = _LISTALL_SAFE
        print(f"  [限速] 分页间隔自动放慢为 {_LISTALL_SAFE}s")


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

    global _listall_interval
    _listall_interval = max(0.0, float(getattr(args, "interval", None) or _LISTALL_FAST))

    # --reuse：云端文件没变时无需重扫，索引里的 md5 仍然有效，秒级完成
    if getattr(args, "reuse", False):
        con = db()
        status = con.execute("SELECT value FROM scan_meta WHERE key='scan_status'").fetchone()
        sroot = con.execute("SELECT value FROM scan_meta WHERE key='scan_root'").fetchone()
        if status and status[0] == "done" and sroot and sroot[0] == root:
            files, dirs = con.execute(
                "SELECT SUM(is_dir=0), SUM(is_dir=1) FROM files").fetchone()
            finished = con.execute(
                "SELECT value FROM scan_meta WHERE key='scan_finished_at'").fetchone()
            con.close()
            print(f"[scan --reuse] 索引未过期，跳过重新扫描：根={root} 文件={files} 目录={dirs}"
                  f" 完成于={finished[0] if finished else '?'}")
            print("[scan --reuse] 云端有变动时请重跑 scan（不带 --reuse）重建索引\n")
            return
        con.close()
        print("[scan --reuse] 没有可复用的完整索引（或扫描根不同），改为全量扫描")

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
            _listall_sleep()   # 默认 1s；触发限流后自动放慢为 7s（官方建议 8–10 次/分）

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


def _filemanager(opera: str, filelist: list[dict], ondup: str = None) -> tuple[list[dict], list[tuple[dict, object]]]:
    """filemanager 批量操作，每批 50 条；POST 表单传 filelist，避免 GET URL 超长 (414)。

    返回 (成功项, [(失败项, errno)])。errno 12 表示批量部分失败，按 info 逐条判定；
    整批级错误（参数/鉴权等）直接抛出。注意返回值不可全信：实测 move 到授权目录之外时，
    文件移成功但每条都报 -9，所以调用方要用 _confirm_applied 核实。

    ondup: 仅 move 使用。传 "fail" 时目标已存在会报错而不是覆盖（merge 用）。
    """
    keys = _BODY_KEYS[opera]
    ok_all, bad_all = [], []
    for chunk in (filelist[i:i+50] for i in range(0, len(filelist), 50)):
        body = [{k: it[k] for k in keys} for it in chunk]
        params = {"method": "filemanager", "opera": opera, "async": 0}
        if ondup:
            params["ondup"] = ondup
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
    if getattr(args, "yes", False):
        print("[apply] 已通过 --yes 确认执行")
    else:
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
# 目录合并：merge-plan / merge-apply
# --------------------------------------------------------------------------- #

MERGE_PLAN_FILE = DATA / "merge_plan.csv"   # 默认合并计划路径（可用 --out 覆盖）
MERGE_REQUIRED = ("relative_path", "source_path", "target_path", "size", "md5", "action", "reason")
MERGE_ACTIONS = ("MKDIR", "MOVE", "RENAME", "SKIP_SAME", "CONFLICT")
MERGE_EXEC_ACTIONS = ("MKDIR", "MOVE", "RENAME")
MERGE_FIELDS = MERGE_REQUIRED + (
    "source_fs_id", "target_fs_id", "target_size", "target_md5", "source_root", "target_root",
)


def _list_tree(root: str) -> list[dict]:
    """递归列出 root 下全部条目（listall 自动分页，间隔同 scan）。"""
    items, start = [], 0
    while True:
        data = _listall(root, start=start, limit=1000)
        items.extend(data.get("list") or [])
        if int(data.get("has_more") or 0) != 1:
            break
        cursor = data.get("cursor")
        if cursor is None:
            raise RuntimeError("[API ERROR] has_more=1 但响应缺少 cursor")
        start = cursor
        _listall_sleep()  # 同 scan：默认 1s，触发限流自动放慢
    return items


def _merge_rel(path: str, root: str) -> str:
    """把绝对路径转成相对 root 的路径；不在 root 下返回空串。"""
    p, r = _norm_remote_path(path), _norm_remote_path(root)
    if r == "/":
        return p.lstrip("/")
    if p == r:
        return ""
    return p[len(r) + 1:] if p.startswith(r + "/") else ""


def _merge_index(items: list[dict], root: str) -> dict[str, dict]:
    """构建 {相对路径: listall 条目}；回收目录内容一律不参与合并。"""
    index = {}
    for it in items:
        p = _norm_remote_path(it.get("path") or "")
        if not p or _is_trash(p):
            continue
        rel = _merge_rel(p, root)
        if rel:
            index[rel] = it
    return index


def _merge_roots(source: str, target: str) -> tuple[str, str]:
    """合并安全校验：非根、不相同、不嵌套、都在授权目录内。"""
    s, t = _norm_remote_path(source), _norm_remote_path(target)
    if s == "/" or t == "/":
        raise SystemExit("[ERROR] merge 的 source/target 不能是网盘根目录 /，请指定具体目录")
    if s == t:
        raise SystemExit(f"[ERROR] source 与 target 不能相同: {s}")
    if _path_has_prefix(s, t) or _path_has_prefix(t, s):
        raise SystemExit(f"[ERROR] source 与 target 不能互相嵌套: {s} / {t}")
    paths = _authorized_paths()
    if not _is_full_scope(paths):
        for label, p in (("source", s), ("target", t)):
            if not _path_in_scope(p, paths):
                raise SystemExit(
                    f"[ERROR] {label} {p} 不在授权目录内（{', '.join(paths)}）\n"
                    f"[ERROR] 请重新 auth 选择「全盘授权」，或改用授权目录下的路径"
                )
    return s, t


def _merge_same_content(sit: dict, tit: dict) -> bool:
    """size 相同且 md5 非空且一致，才认为内容一致。"""
    smd5, tmd5 = sit.get("md5") or "", tit.get("md5") or ""
    return (
        int(sit.get("size", 0) or 0) == int(tit.get("size", 0) or 0)
        and bool(smd5) and smd5 == tmd5
    )


def _truncate_utf8(text: str, max_bytes: int) -> str:
    """按 UTF-8 字节数截断，避免中文/长文件名超长；不会截断半个字符。"""
    if max_bytes <= 0:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    return raw[:max_bytes].decode("utf-8", "ignore")


def _merge_rename_rel(rel: str, taken: set) -> str:
    """为冲突文件生成 target 下不重名的新相对路径，如 a__merged.mkv。"""
    if "/" in rel:
        parent, name = rel.rsplit("/", 1)
        prefix = parent + "/"
    else:
        prefix, name = "", rel
    stem, ext = os.path.splitext(name)
    ext_b = ext.encode("utf-8")
    for i in range(1, 10000):
        tag = "__merged" if i == 1 else f"__merged{i}"
        # 百度文件名上限按字节计，留出 tag + 扩展名后截断主名
        head = _truncate_utf8(stem, 250 - len(ext_b) - len(tag.encode("utf-8")))
        cand = prefix + head + tag + ext
        if cand.lower() not in taken:
            taken.add(cand.lower())
            return cand
    raise SystemExit(f"[ERROR] 无法为 {rel} 生成不冲突的新文件名")


def _merge_row(source, target, rel, action, reason, sitem=None, titem=None, target_rel=None):
    """构造一行计划；source/target 为已校验的绝对根目录。"""
    t_rel = target_rel or rel
    return {
        "relative_path": rel,
        "source_path": f"{source}/{rel}",
        "target_path": f"{target}/{t_rel}",
        "size": int((sitem or {}).get("size", 0) or 0),
        "md5": (sitem or {}).get("md5") or "",
        "action": action,
        "reason": reason,
        "source_fs_id": int((sitem or {}).get("fs_id", 0) or 0),
        "target_fs_id": int((titem or {}).get("fs_id", 0) or 0),
        "target_size": int((titem or {}).get("size", 0) or 0),
        "target_md5": (titem or {}).get("md5") or "",
        "source_root": source,
        "target_root": target,
    }


def cmd_merge_plan(args):
    source, target = _merge_roots(args.source, args.target)
    on_conflict = getattr(args, "on_conflict", None) or "skip"

    try:
        src = _merge_index(_list_tree(source), source)
    except RuntimeError as e:
        raise SystemExit(f"[ERROR] 无法列出 source {source}: {e}")
    try:
        tgt = _merge_index(_list_tree(target), target)
    except RuntimeError as e:
        raise SystemExit(f"[ERROR] 无法列出 target {target}: {e}")

    print(f"[merge-plan] source={source}（{len(src)} 项）  target={target}（{len(tgt)} 项）")
    print(f"[merge-plan] 同名冲突策略 = {on_conflict}（默认 skip，不覆盖）")

    rels = sorted(set(src) | set(tgt), key=lambda r: (r.count("/"), r))
    taken = {r.lower() for r in tgt}
    rows = []

    for rel in rels:
        sit, tit = src.get(rel), tgt.get(rel)
        s_dir = bool(sit and int(sit.get("isdir") or 0) == 1)
        t_dir = bool(tit and int(tit.get("isdir") or 0) == 1)

        if sit and not tit:
            if s_dir:
                rows.append(_merge_row(source, target, rel, "MKDIR",
                                       "仅 source 存在的目录，在 target 下创建", sit))
            else:
                rows.append(_merge_row(source, target, rel, "MOVE",
                                       "仅 source 存在的文件，移动到 target 对应路径", sit))
            continue

        if sit and tit:
            if s_dir and t_dir:
                continue   # 两边都是目录，结构已对齐
            if s_dir != t_dir:
                rows.append(_merge_row(source, target, rel, "CONFLICT",
                                       "同相对路径下类型不一致（目录/文件）", sit, tit))
                continue
            # 两边都是文件
            if _merge_same_content(sit, tit):
                rows.append(_merge_row(source, target, rel, "SKIP_SAME",
                                       "size+md5 一致，跳过（source 副本保留）", sit, tit))
            elif not (sit.get("md5") and tit.get("md5")):
                reason = "缺少 md5，无法确认内容一致"
                if on_conflict == "rename":
                    new_rel = _merge_rename_rel(rel, taken)
                    rows.append(_merge_row(source, target, rel, "RENAME",
                                           reason + "，改名保留两份", sit, tit, new_rel))
                else:
                    rows.append(_merge_row(source, target, rel, "CONFLICT",
                                           reason + "，默认不覆盖", sit, tit))
            elif on_conflict == "rename":
                new_rel = _merge_rename_rel(rel, taken)
                rows.append(_merge_row(source, target, rel, "RENAME",
                                       "同名不同内容，改名后保留两份", sit, tit, new_rel))
            else:
                rows.append(_merge_row(source, target, rel, "CONFLICT",
                                       "同名不同内容，默认不覆盖，需人工处理", sit, tit))
            continue

        # target 独有的文件/目录：合并方向是 source → target，保留不动，不写计划行

    out = Path(getattr(args, "out", None) or MERGE_PLAN_FILE)
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="", encoding="utf-8-sig") as fp:
        w = csv.DictWriter(fp, fieldnames=list(MERGE_FIELDS))
        w.writeheader()
        w.writerows(rows)

    counts = Counter(r["action"] for r in rows)
    move_bytes = sum(r["size"] for r in rows if r["action"] in ("MOVE", "RENAME"))
    detail = "  ".join(f"{a}={counts[a]}" for a in MERGE_ACTIONS if counts.get(a))
    print(f"[merge-plan] 计划 {len(rows)} 行：{detail or '无差异'}")
    print(f"[merge-plan] 待移动 ≈ {_fmt_size(move_bytes)}")
    if counts.get("CONFLICT"):
        print(f"[merge-plan] ⚠ {counts['CONFLICT']} 个同名冲突默认不处理；"
              f"需要保留两份可重跑 --on-conflict rename")
    print(f"[merge-plan] 报告 → {out}")
    print("[merge-plan] 人工审核后执行：pan-cleaner baidu merge-apply <plan.csv> [--dry-run]\n")


def _merge_root_from_path(path: str, rel: str):
    """由 source_path/target_path 和 relative_path 反推根目录。"""
    p = _norm_remote_path(path)
    suffix = "/" + rel
    if not p.endswith(suffix):
        return None
    return _norm_remote_path(p[:-len(suffix)] or "/")


def _validate_merge_plan(rows: list[dict]) -> dict:
    """校验合并计划 CSV 的结构、路径安全性与重复目标，返回解析后的行。"""
    if not rows:
        return {"source_root": "", "target_root": "", "rows": []}

    for r in rows:
        missing = [k for k in MERGE_REQUIRED if k not in r]
        if missing:
            raise SystemExit(f"[ERROR] merge plan CSV 缺少列: {', '.join(missing)}")

    source_roots, target_roots = set(), set()
    exe_targets, exe_sources = set(), set()
    parsed = []

    for r in rows:
        rel = (r.get("relative_path") or "").strip()
        if (not rel or rel.startswith("/")
                or any(part in ("", ".", "..") for part in rel.split("/"))):
            raise SystemExit(f"[ERROR] merge plan 中非法 relative_path: {rel!r}")
        action = (r.get("action") or "").strip()
        if action not in MERGE_ACTIONS:
            raise SystemExit(f"[ERROR] merge plan 中出现非法 action: {action} @ {rel}")

        source_path = _norm_remote_path(r.get("source_path") or "")
        target_path = _norm_remote_path(r.get("target_path") or "")
        if not source_path or not target_path:
            raise SystemExit(f"[ERROR] merge plan 中 path 为空: {rel}")

        src_root = (r.get("source_root") or "").strip() or _merge_root_from_path(source_path, rel)
        if not src_root:
            raise SystemExit(f"[ERROR] source_path 与 relative_path 不匹配: {source_path} / {rel}")
        src_root = _norm_remote_path(src_root)

        tgt_root = (r.get("target_root") or "").strip()
        if tgt_root:
            tgt_root = _norm_remote_path(tgt_root)
        elif action == "RENAME":
            raise SystemExit(f"[ERROR] RENAME 行缺少 target_root 列，无法校验: {rel}")
        else:
            tgt_root = _merge_root_from_path(target_path, rel)
        if not tgt_root:
            raise SystemExit(f"[ERROR] target_path 与 relative_path 不匹配: {target_path} / {rel}")

        if source_path != f"{src_root}/{rel}":
            raise SystemExit(f"[ERROR] source_path 与 source_root 不一致: {source_path}")
        expected_target = f"{tgt_root}/{rel}"
        if action == "RENAME":
            parent_rel = rel.rsplit("/", 1)[0] if "/" in rel else ""
            expected_parent = f"{tgt_root}/{parent_rel}" if parent_rel else tgt_root
            if target_path.rsplit("/", 1)[0] != expected_parent:
                raise SystemExit(f"[ERROR] RENAME 目标目录与 relative_path 不一致: {target_path}")
            if target_path == expected_target:
                raise SystemExit(f"[ERROR] RENAME 目标路径与原路径相同: {target_path}")
        elif target_path != expected_target:
            raise SystemExit(
                f"[ERROR] target_path 与 target_root/relative_path 不一致: "
                f"{target_path} != {expected_target}"
            )

        try:
            source_fs_id = int(r.get("source_fs_id") or 0)
            target_fs_id = int(r.get("target_fs_id") or 0)
            size = int(r.get("size") or 0)
            target_size = int(r.get("target_size") or 0)
        except (TypeError, ValueError):
            raise SystemExit(f"[ERROR] merge plan 中 fs_id/size 不是整数: {rel}")
        if action in ("MOVE", "RENAME") and source_fs_id <= 0:
            raise SystemExit(f"[ERROR] {action} 行缺少 source_fs_id: {rel}")
        if action == "RENAME" and target_fs_id <= 0:
            raise SystemExit(f"[ERROR] RENAME 行缺少 target_fs_id（冲突文件）: {rel}")

        if action in MERGE_EXEC_ACTIONS:
            if target_path in exe_targets:
                raise SystemExit(f"[ERROR] merge plan 中目标路径重复: {target_path}")
            if source_path in exe_sources:
                raise SystemExit(f"[ERROR] merge plan 中源路径重复: {source_path}")
            exe_targets.add(target_path)
            exe_sources.add(source_path)

        source_roots.add(src_root)
        target_roots.add(tgt_root)
        parsed.append({
            "relative_path": rel,
            "action": action,
            "source_path": source_path,
            "target_path": target_path,
            "size": size,
            "md5": r.get("md5") or "",
            "reason": r.get("reason") or "",
            "source_fs_id": source_fs_id,
            "target_fs_id": target_fs_id,
            "target_size": target_size,
            "target_md5": r.get("target_md5") or "",
        })

    if len(source_roots) != 1 or len(target_roots) != 1:
        raise SystemExit(
            f"[ERROR] merge plan 混入了多个根目录: source={sorted(source_roots)} "
            f"target={sorted(target_roots)}"
        )
    source_root, target_root = source_roots.pop(), target_roots.pop()
    _merge_roots(source_root, target_root)   # 再走一次相同/嵌套/授权校验
    return {"source_root": source_root, "target_root": target_root, "rows": parsed}


def _merge_exec_items(rows: list[dict], target_root: str) -> list[dict]:
    """把计划中的 MOVE/RENAME 行转成 filemanager move 所需结构。"""
    items = []
    for r in rows:
        if r["action"] not in ("MOVE", "RENAME"):
            continue
        target_path = r["target_path"]
        dest, name = target_path.rsplit("/", 1) if "/" in target_path else ("/", target_path)
        items.append({
            "path": r["source_path"],
            "fs_id": r["source_fs_id"],
            "size": r["size"],
            "md5": r["md5"],
            "dest": dest or "/",
            "newname": name,
            "target_path": target_path,
            "relative_path": r["relative_path"],
            "target_fs_id": r["target_fs_id"],
            "target_size": r["target_size"],
            "target_md5": r["target_md5"],
            # target_fs_id 存在时用冲突文件的原路径核对“冲突状态未变”
            "conflict_path": (
                f"{target_root}/{r['relative_path']}" if r["target_fs_id"] else ""
            ),
        })
    return items


def _merge_meta_matches(meta: dict, item: dict) -> bool:
    if int(meta.get("size", 0) or 0) != int(item.get("size") or 0):
        return False
    want, got = item.get("md5") or "", meta.get("md5") or ""
    return not (want and got and want != got)


def _verify_merge_sources(items: list[dict]) -> tuple[list[dict], list[tuple[dict, str]], list[dict]]:
    """执行前用 filemetas 复核源文件：仍在原路径且 size/md5 未变。

    若 fs_id 已经位于 target_path（上次执行成功），归入 already，用于幂等重跑。
    返回 (待移动, [(项, 原因)], 已合并)。
    """
    if not items:
        return [], [], []
    metas = _filemetas([it["fs_id"] for it in items])
    valid, changed, already = [], [], []
    for it in items:
        meta = metas.get(it["fs_id"])
        cur = (meta or {}).get("path") or ""
        if meta is None:
            changed.append((it, "源文件已不存在"))
        elif cur == it["target_path"]:
            if _merge_meta_matches(meta, it):
                already.append(it)
            else:
                changed.append((it, "目标文件已存在但 size/md5 已变化"))
        elif cur != it["path"]:
            changed.append((it, f"源路径已变为 {cur}"))
        elif not _merge_meta_matches(meta, it):
            changed.append((it, "源文件 size/md5 已变化"))
        else:
            valid.append(it)
    return valid, changed, already


def _verify_merge_conflicts(items: list[dict]) -> dict[str, str]:
    """执行前核对 target 冲突文件仍在原路径且 size/md5 未变。"""
    need = [it for it in items if it.get("target_fs_id") and it.get("conflict_path")]
    if not need:
        return {}
    metas = _filemetas([it["target_fs_id"] for it in need])
    bad = {}
    for it in need:
        meta = metas.get(it["target_fs_id"])
        cur = (meta or {}).get("path") or ""
        if meta is None:
            bad[it["relative_path"]] = "冲突文件已不存在"
        elif cur != it["conflict_path"]:
            bad[it["relative_path"]] = f"冲突文件路径已变为 {cur}"
        elif int(meta.get("size", 0) or 0) != int(it.get("target_size") or 0):
            bad[it["relative_path"]] = "冲突文件大小已变化"
        elif it.get("target_md5") and meta.get("md5") and meta["md5"] != it["target_md5"]:
            bad[it["relative_path"]] = "冲突文件 md5 已变化"
    return bad


def _confirm_merge_moves(items: list[dict], waits=(2, 6, 12)) -> tuple[list[dict], list[dict]]:
    """move 后用 filemetas 复核：fs_id 已到 target_path 且 size/md5 一致才算成功。"""
    if not items:
        return [], []
    pending, confirmed = list(items), []
    for wait in waits:
        time.sleep(wait)
        metas = _filemetas([it["fs_id"] for it in pending])
        nxt = []
        for it in pending:
            meta = metas.get(it["fs_id"])
            ok = (
                meta is not None
                and (meta.get("path") or "") == it["target_path"]
                and _merge_meta_matches(meta, it)
            )
            (confirmed if ok else nxt).append(it)
        pending = nxt
        if not pending:
            break
    return confirmed, pending


def _journal_merge(items: list[dict], mode: str = "merge") -> None:
    """合并成功的 fs_id 立即落盘；只记录已用 filemetas 核实的项。"""
    if not items:
        return
    with open(JOURNAL_FILE, "a", encoding="utf-8") as fp:
        for it in items:
            fp.write(json.dumps({
                "ts": int(time.time()), "mode": mode, "fs_id": it["fs_id"],
                "path": it["path"], "dest": it.get("dest"),
                "newname": it.get("newname"), "target_path": it.get("target_path"),
            }, ensure_ascii=False) + "\n")


def _remove_empty_source_dirs(source_root: str) -> tuple[int, list[tuple[str, int, str]]]:
    """--remove-empty-dirs：由深到浅删除 source 下的空目录，不删 source 根。

    每次删除都用 filemetas 复核；未确认的记入失败清单，不写 journal。
    """
    if not source_root or source_root == "/":
        return 0, []
    try:
        items = _list_tree(source_root)
    except Exception as e:   # 网络/权限问题：不猜、不删
        print(f"[merge-apply] 无法重新列出 source，跳过空目录清理: {str(e)[:200]}")
        return 0, []

    dirs, children, nodes = {}, defaultdict(set), []
    for it in items:
        p = _norm_remote_path(it.get("path") or "")
        if not p or p == source_root or _is_trash(p):
            continue
        nodes.append(p)
        if int(it.get("isdir") or 0) == 1:
            dirs[p] = int(it.get("fs_id", 0) or 0)
    for p in nodes:
        parent = p.rsplit("/", 1)[0] or "/"
        if parent in dirs:
            children[parent].add(p)
    for d in dirs:
        children.setdefault(d, set())

    removed, failed = 0, []
    leaves = [d for d, ch in children.items() if not ch]
    leaves.sort(key=lambda p: p.count("/"), reverse=True)

    while leaves:
        batch, leaves = leaves[:50], leaves[50:]
        body = [{"path": d, "fs_id": dirs[d]} for d in batch if d in dirs]
        if not body:
            continue
        try:
            _filemanager("delete", body)
            confirmed, unconfirmed = _confirm_applied("delete", body, [])
        except Exception as e:
            failed.extend((it["path"], it["fs_id"], f"删除空目录失败: {str(e)[:120]}") for it in body)
            continue
        _journal_merge(confirmed, "merge-rmdir")
        for it in confirmed:
            removed += 1
            d = it["path"]
            dirs.pop(d, None)
            children.pop(d, None)
            parent = d.rsplit("/", 1)[0] or "/"
            if parent in children:
                children[parent].discard(d)
                if not children[parent] and parent != source_root and parent in dirs:
                    leaves.append(parent)
        for it in unconfirmed:
            failed.append((it["path"], it["fs_id"], "空目录删除未确认（可能仍非空）"))
    return removed, failed


def _flush_merge_failed(failed: list[tuple[dict, str]], changed: list[tuple[dict, str]]) -> None:
    """失败/已变化明细写入既有 FAILED_FILE（列格式与 apply 一致）。"""
    if not failed and not changed:
        return
    with open(FAILED_FILE, "w", newline="", encoding="utf-8-sig") as fp:
        w = csv.writer(fp)
        w.writerow(["reason", "path", "fs_id"])
        for it, reason in list(changed) + list(failed):
            w.writerow([reason, it.get("path", ""), it.get("fs_id", "")])


def cmd_merge_apply(args):
    plan_path = args.plan
    if not os.path.exists(plan_path):
        raise SystemExit(f"[ERROR] 找不到 merge plan 文件 {plan_path}")

    if FAILED_FILE.exists():
        try:
            FAILED_FILE.unlink()
        except OSError:
            pass

    with open(plan_path, encoding="utf-8-sig") as fp:
        rows = list(csv.DictReader(fp))
    info = _validate_merge_plan(rows)
    source_root, target_root = info["source_root"], info["target_root"]
    parsed = info["rows"]
    if not parsed:
        print("[merge-apply] 计划为空，退出。")
        return

    mkdirs = [r for r in parsed if r["action"] == "MKDIR"]
    moves = [r for r in parsed if r["action"] in ("MOVE", "RENAME")]
    conflicts = [r for r in parsed if r["action"] == "CONFLICT"]
    sames = [r for r in parsed if r["action"] == "SKIP_SAME"]
    items = _merge_exec_items(moves, target_root)

    print(f"[merge-apply] source={source_root}  target={target_root}")
    print(f"[merge-apply] 计划：MKDIR={len(mkdirs)} MOVE/RENAME={len(items)} "
          f"SKIP_SAME={len(sames)} CONFLICT={len(conflicts)}")
    if conflicts:
        print(f"[merge-apply] ⚠ {len(conflicts)} 个同名冲突不会执行，需人工处理")

    if not mkdirs and not items:
        print("[merge-apply] 没有可执行行（全部跳过/冲突），退出。")
        return

    if getattr(args, "dry_run", False):
        print("[dry-run] 正在用 filemetas 复核源文件与冲突状态…")
        ready_n, changed_n, already_n = 0, 0, 0
        for i in range(0, len(items), 50):
            valid, changed, already = _verify_merge_sources(items[i:i + 50])
            changed_n += len(changed)
            already_n += len(already)
            bad_conf = _verify_merge_conflicts(valid)
            changed_n += len(bad_conf)
            ready_n += len(valid) - len(bad_conf)
        print(f"[dry-run] 可移动 {ready_n} 个；执行前已变化/不可执行 {changed_n} 个；"
              f"之前已合并 {already_n} 个；将创建目录 {len(mkdirs)} 个")
        if getattr(args, "remove_empty_dirs", False):
            print("[dry-run] 已指定 --remove-empty-dirs：正式执行时会清理 source 下空目录")
        print("[dry-run] 本次未实际执行\n")
        return

    if getattr(args, "yes", False):
        print("[merge-apply] 已通过 --yes 确认执行")
    else:
        confirm = input("真的执行吗？输入 YES 确认: ").strip()
        if confirm != "YES":
            print("[merge-apply] 已取消。")
            return

    _ensure_dir(target_root)
    for r in sorted(mkdirs, key=lambda x: (x["relative_path"].count("/"), x["relative_path"])):
        _ensure_dir(r["target_path"])
    if mkdirs:
        print(f"[merge-apply] 已尝试创建 {len(mkdirs)} 个目标目录")

    done = _load_done()
    if done:
        print(f"[merge-apply] journal 有 {len(done)} 个历史处理项；本次以云端实际状态为准")

    failed, changed = [], []
    ok_n, already_n = 0, 0

    try:
        for i in range(0, len(items), 50):
            chunk = items[i:i + 50]
            valid, bad_source, already = _verify_merge_sources(chunk)
            changed += bad_source
            already_n += len(already)

            bad_conf = _verify_merge_conflicts(valid)
            if bad_conf:
                kept = []
                for it in valid:
                    reason = bad_conf.get(it["relative_path"])
                    if reason:
                        changed.append((it, reason))
                    else:
                        kept.append(it)
                valid = kept
            if not valid:
                continue

            _, reported_bad = _filemanager("move", valid, ondup="fail")
            # 不轻信 filemanager 返回：用 filemetas 复核真实落点
            confirmed, unconfirmed = _confirm_merge_moves(valid)
            _journal_merge(confirmed)
            ok_n += len(confirmed)
            err_map = {it["path"]: err for it, err in reported_bad}
            for it in unconfirmed:
                failed.append((it, f"errno={err_map.get(it['path'], '未确认')}"))

            if not confirmed:
                _flush_merge_failed(failed, changed)
                first = unconfirmed[0] if unconfirmed else valid[0]
                raise RuntimeError(
                    f"[API ERROR] 本批 {len(valid)} 条移动后均未确认成功，已中止；"
                    f"之前成功的批次已写入 journal，修复后重跑同一命令即可续传。"
                    f"首条: {first['path']} -> {first['target_path']}"
                )
            print(f"  [merge-apply] 进度 {min(i + 50, len(items))}/{len(items)}  "
                  f"成功={ok_n} 失败={len(failed)} 已变化={len(changed)} 已合并={already_n}")

        removed_dirs = 0
        if getattr(args, "remove_empty_dirs", False):
            removed_dirs, dir_failed = _remove_empty_source_dirs(source_root)
            for path, fs_id, reason in dir_failed:
                failed.append(({"path": path, "fs_id": fs_id}, reason))
            print(f"[merge-apply] 空目录清理：删除 {removed_dirs} 个，"
                  f"失败/未确认 {len(dir_failed)} 个")
    finally:
        _flush_merge_failed(failed, changed)

    print(f"\n[merge-apply 完成] 移动成功 {ok_n}，失败 {len(failed)}，"
          f"执行前已变化/不可执行 {len(changed)}，之前已合并 {already_n}")
    if failed or changed:
        print(f"[merge-apply] 失败/已变化明细 → {FAILED_FILE}")
        print("[merge-apply] 修复原因后重跑同一命令即可重试（以云端实际状态为准）")
    print()


# --------------------------------------------------------------------------- #
# 手动版素材暂存 / 备份状态管理（staging-* / backup-merge）
# --------------------------------------------------------------------------- #

class _BaiduStagingRemote(staging.RemoteBackend):
    """把 staging 模块的 RemoteBackend 协议接到既有 Xpan 封装上。"""

    def list_tree(self, root: str) -> list:
        return _list_tree(root)

    def filemetas(self, fs_ids: list) -> dict:
        if not fs_ids:
            return {}
        return _filemetas([int(x) for x in fs_ids])

    def ensure_dir(self, path: str) -> None:
        _ensure_dir(path)

    def move_batch(self, items: list) -> tuple:
        payload = [{
            "path": it["path"], "fs_id": it["fs_id"],
            "dest": it["dest"], "newname": it["newname"],
        } for it in items]
        _, reported_bad = _filemanager("move", payload, ondup="fail")
        # 不轻信 filemanager 返回：用 filemetas 核实文件真的落到 target_path
        confirmed, unconfirmed = _confirm_merge_moves(items)
        err_map = {it["path"]: err for it, err in reported_bad}
        failed = [(it, f"errno={err_map.get(it['path'], '未确认')}") for it in unconfirmed]
        return confirmed, failed

    def delete_batch(self, items: list) -> tuple:
        payload = [{"path": it["path"], "fs_id": it["fs_id"]} for it in items]
        _, reported_bad = _filemanager("delete", payload)
        confirmed, unconfirmed = _confirm_applied("delete", payload, _load_trash_roots())
        err_map = {it["path"]: err for it, err in reported_bad}
        failed = [(it, f"errno={err_map.get(it['path'], '未确认')}") for it in unconfirmed]
        return confirmed, failed


def _staging_service(dry_run: bool = False) -> staging.StagingService:
    # dry-run 且状态库尚不存在时用内存库，避免仅预览就创建 data/baidu/staging.db
    db_path = staging.STAGING_DB_FILE
    if dry_run and not Path(db_path).exists():
        db_path = ":memory:"
    return staging.StagingService(_BaiduStagingRemote(), staging.StagingStore(db_path))


def _staging_confirm(args, action: str) -> bool:
    if getattr(args, "dry_run", False) or getattr(args, "yes", False):
        return True
    return input(f"{action}，输入 YES 确认: ").strip() == "YES"


def _run_staging(args, fn, action: str):
    svc = _staging_service(dry_run=getattr(args, "dry_run", False))
    try:
        if not _staging_confirm(args, action):
            print("[staging] 已取消。")
            return None
        return fn(svc)
    finally:
        svc.close()


def cmd_staging_init(args):
    _run_staging(
        args,
        lambda svc: svc.init_target(args.target, dry_run=args.dry_run),
        f"将把 {args.target} 下、两个状态目录之外的已有素材移动到『已下载』",
    )


def cmd_staging_scan(args):
    _run_staging(
        args,
        lambda svc: svc.scan_pending(args.target, dry_run=args.dry_run),
        f"将对待下载区 {args.target}/{staging.PENDING_DIRNAME} 做去重并移动重复项",
    )


def cmd_staging_match(args):
    _run_staging(
        args,
        lambda svc: svc.match_local(args.target, args.download_dir, dry_run=args.dry_run),
        "将通过 size+md5 匹配本地下载目录，并把云端文件移动到『已下载』",
    )


def cmd_staging_confirm(args):
    _run_staging(
        args,
        lambda svc: svc.confirm_delete(args.target, dry_run=args.dry_run),
        f"将删除 {args.target} 云端『已下载』中经本地复核的文件",
    )


def cmd_staging_status(args):
    svc = _staging_service(dry_run=not Path(staging.STAGING_DB_FILE).exists())
    try:
        data = svc.sync_status(args.target, check_local=args.check_local)
        svc.print_status(data)
    finally:
        svc.close()


# ---- seestar-ingest：转存目录自动合并 + 残留副本清理 ----

SEESTAR_KEEPERS = ("S50P", "S30P")
SEESTAR_SKIP_NAMES = {"trash", "_dedupe_trash"} | {k.lower() for k in SEESTAR_KEEPERS}
SEESTAR_AUDIT_FILE = DATA / "seestar_ingest_audit.jsonl"


def _seestar_classify(name: str):
    """从转存目录名识别所属型号；唯一命中才返回，0 个或多个命中都视为无法识别。"""
    up = (name or "").upper()
    hits = [k for k in SEESTAR_KEEPERS if k in up]
    return hits[0] if len(hits) == 1 else None


def _seestar_same_at_target(sfile: dict, keeper: tuple) -> bool:
    """残留副本与 keeper 条目 (fs_id, md5, size) 是否内容一致。"""
    smd5 = sfile.get("md5") or ""
    return (int(sfile.get("size", 0) or 0) == keeper[2]
            and bool(smd5) and smd5 == keeper[1])


def _seestar_audit(rec: dict):
    try:
        with open(SEESTAR_AUDIT_FILE, "a", encoding="utf-8") as fp:
            fp.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except OSError:
        pass


def _seestar_delete_shell(path: str) -> bool:
    ok, bad = _filemanager("delete", [{"path": path}])
    if bad:
        print(f"  [cleanup] {path} 删除失败: {bad}")
        return False
    time.sleep(1)
    try:
        _listall(path, limit=1)
        print(f"  [cleanup] {path} 删除后仍可列出（生效延迟），需复查")
        return False
    except Exception:
        print(f"  [cleanup] {path} 空壳已删除并验证")
        _seestar_audit({"src": path, "rel": "__shell__"})
        return True


def _seestar_cleanup_leftovers(src: str, tgt: str, dry: bool = False) -> int:
    """删除 src 中与 tgt 同路径同内容(size+md5)的残留副本，src 变空后删壳。

    不按 journal 跳过：同一链接重复转存时文件路径相同，
    每次删除都以「与正本实时 size+md5 一致」为准，audit 仅作审计。
    """
    try:
        sitems = _list_tree(src)
    except Exception as e:
        print(f"  [cleanup] 无法列出 {src}（可能已删除）: {e}")
        return 0
    sfiles = [it for it in sitems if int(it.get("isdir") or 0) != 1]
    if not sfiles:
        if not dry:
            _seestar_delete_shell(src)
        return 0

    tidx = {}
    for it in _list_tree(tgt):
        if int(it.get("isdir") or 0) == 1:
            continue
        rel = _merge_rel(it.get("path") or "", tgt)
        if rel:
            tidx[rel] = (int(it.get("fs_id", 0) or 0),
                         it.get("md5") or "", int(it.get("size", 0) or 0))

    safe, unsafe = [], []
    for it in sfiles:
        rel = _merge_rel(_norm_remote_path(it.get("path") or ""), src)
        t = tidx.get(rel)
        if t and _seestar_same_at_target(it, t):
            safe.append({"path": _norm_remote_path(it["path"]),
                         "fs_id": int(it.get("fs_id", 0) or 0),
                         "rel": rel, "tfs": t[0], "tmd5": t[1]})
        else:
            unsafe.append(rel)
    print(f"  [cleanup] 残留 {len(sfiles)} 个：可删 {len(safe)}，"
          f"与正本不一致/缺 md5 保留 {len(unsafe)}")
    for rel in unsafe[:5]:
        print(f"    ⚠ 保留: {rel}")
    if dry or not safe:
        return 0

    # 删除前复核 keeper 目标当下仍存在且 md5 一致
    tm = {}
    fs_ids = sorted({s["tfs"] for s in safe})
    for i in range(0, len(fs_ids), 50):
        tm.update(_filemetas(fs_ids[i:i + 50]))
    dels = [s for s in safe
            if tm.get(s["tfs"]) and (tm[s["tfs"]].get("md5") or "") == s["tmd5"]]
    skip_n = len(safe) - len(dels)
    if skip_n:
        print(f"  [cleanup] {skip_n} 个目标已变化，保留")

    ok_n = fail_n = 0
    for i in range(0, len(dels), 50):
        batch = dels[i:i + 50]
        _filemanager("delete", [{"path": d["path"], "fs_id": d["fs_id"]} for d in batch])
        m2 = _filemetas([d["fs_id"] for d in batch])
        for d in batch:
            if d["fs_id"] in m2:
                fail_n += 1
            else:
                ok_n += 1
                _seestar_audit({"src": src, "rel": d["rel"],
                                "path": d["path"], "fs_id": d["fs_id"]})
        print(f"    删除进度 {ok_n + fail_n}/{len(dels)}  成功={ok_n} 未确认={fail_n}")

    _remove_empty_source_dirs(src)
    left = [it for it in _list_tree(src) if int(it.get("isdir") or 0) != 1]
    if not left:
        _seestar_delete_shell(src)
    else:
        print(f"  [cleanup] 仍剩 {len(left)} 个文件，保留空壳")
    return ok_n


def cmd_seestar_ingest(args):
    """自动发现 /seestar 下新转存目录 -> 合并进对应型号正本 -> 清理残留副本。"""
    root = _norm_remote_path(getattr(args, "root", None) or "/seestar")
    dry = bool(getattr(args, "dry_run", False))
    on_conflict = getattr(args, "on_conflict", None) or "rename"

    data = _request("GET", XPAN_FILE, params={
        "method": "list", "dir": root, "limit": 100, "order": "name", "web": 1,
    })
    dirs = [it for it in (data.get("list") or []) if it.get("isdir") == 1]

    pairs, unknown = [], []
    for it in dirs:
        name = it.get("server_filename") or (it.get("path") or "").rsplit("/", 1)[-1]
        if (name or "").lower() in SEESTAR_SKIP_NAMES:
            continue
        keeper = _seestar_classify(name)
        if keeper:
            pairs.append((it["path"], f"{root}/{keeper}", name))
        else:
            unknown.append(name)

    print(f"[seestar-ingest] {root} 下 {len(dirs)} 个目录："
          f"待合并 {len(pairs)}，跳过保留 {len(unknown)}")
    for n in unknown:
        print(f"  ⚠ 无法识别型号，跳过: {n}")
    if not pairs:
        print("[seestar-ingest] 没有待合并的转存目录，结束。")
        return

    moved_total = 0
    for src, tgt, name in pairs:
        print(f"\n=== {name} -> {tgt}")
        plan_path = DATA / f"seestar_ingest_plan_{tgt.rsplit('/', 1)[-1]}.csv"
        try:
            cmd_merge_plan(argparse.Namespace(
                source=src, target=tgt, on_conflict=on_conflict, out=str(plan_path)))
        except SystemExit as e:
            print(f"  [ERROR] 生成合并计划失败，跳过该目录: {e}")
            continue
        if dry:
            print("[dry-run] 只生成合并计划，不执行移动/清理")
            continue
        try:
            cmd_merge_apply(argparse.Namespace(
                plan=str(plan_path), yes=True, dry_run=False, remove_empty_dirs=True))
        except SystemExit as e:
            print(f"  [ERROR] 合并执行失败: {e}")
        moved_total += _seestar_cleanup_leftovers(src, tgt, dry=False)

    print(f"\n[seestar-ingest] 完成。清理残留副本 {moved_total} 个。")


def cmd_backup_merge(args):
    def _run(svc):
        return staging.backup_merge(
            svc, args.root, sources=args.source, on_conflict=args.on_conflict,
            dry_run=args.dry_run, report_path=args.out,
        )

    _run_staging(
        args, _run,
        f"将递归合并备份区 {args.root} 并移动重复项到 _dedupe_trash",
    )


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
            "  pan-cleaner baidu merge-plan --source /相册备份 --target /相册\n"
            "  pan-cleaner baidu merge-plan --source /旧 --target /新 --on-conflict rename\n"
            "  pan-cleaner baidu merge-apply data/baidu/merge_plan.csv --dry-run\n"
            "  pan-cleaner baidu merge-apply data/baidu/merge_plan.csv --remove-empty-dirs\n"
            "  pan-cleaner baidu staging-init --target /seestar/项目A --dry-run\n"
            "  pan-cleaner baidu staging-scan --target /seestar/项目A\n"
            "  pan-cleaner baidu staging-match --target /seestar/项目A --download-dir ~/Downloads\n"
            "  pan-cleaner baidu staging-confirm --target /seestar/项目A --dry-run\n"
            "  pan-cleaner baidu staging-status --target /seestar/项目A --check-local\n"
            "  pan-cleaner baidu backup-merge --root /合格素材/项目A --dry-run\n"
        ),
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init", help="交互式生成 .env")
    sub.add_parser("auth", help="目录授权（可选全盘），首次获取 token")
    sub.add_parser("refresh", help="用 refresh_token 刷新 access_token")

    sp = sub.add_parser("scan", help="递归扫描网盘 → SQLite（自动忽略回收目录 _dedupe_trash）")
    sp.add_argument("--root", help="扫描根路径，默认 .env 里的 BD_ROOT")
    sp.add_argument("--interval", type=float, default=_LISTALL_FAST,
                    help="listall 分页间隔秒数（默认 %.1fs；官方安全值 %.0fs，触发限流会自动放慢）"
                         % (_LISTALL_FAST, _LISTALL_SAFE))
    sp.add_argument("--reuse", action="store_true",
                    help="云端索引未过期时跳过重新扫描（云端有变动请重跑不带 --reuse）")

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
    sp.add_argument("--yes", action="store_true",
                    help="跳过交互确认（用于脚本/自动化）")
    sp.add_argument("--dry-run", action="store_true",
                    help="只打印，不真正执行（仍会用 filemetas/本地 md5 做真实核对）")

    sp = sub.add_parser("merge-plan", help="对比同账号两个目录，生成合并计划 CSV")
    sp.add_argument("--source", required=True, help="源目录（合并后内容会移走）")
    sp.add_argument("--target", required=True, help="目标目录（保留并接收 source 内容）")
    sp.add_argument("--out", default=None, help="输出 CSV 路径（默认 data/baidu/merge_plan.csv）")
    sp.add_argument("--on-conflict", choices=["skip", "rename"], default="skip",
                    help="同名不同内容时：skip=不处理（默认），rename=改名保留两份")

    sp = sub.add_parser("merge-apply", help="读 merge-plan CSV，把 source 文件移动到 target")
    sp.add_argument("plan", help="merge plan CSV 路径")
    sp.add_argument("--yes", action="store_true",
                    help="跳过交互确认（用于脚本/自动化）")
    sp.add_argument("--dry-run", action="store_true",
                    help="只打印，不移动（仍会用 filemetas 复核源文件与冲突状态）")
    sp.add_argument("--remove-empty-dirs", action="store_true",
                    help="移动完成后删除 source 下的空目录（默认保留；不会删 source 根）")

    # ---- 手动版素材暂存 / 备份状态管理 ----
    sp = sub.add_parser("staging-init",
                        help="初始化 target 的 待下载/已下载 目录，已有素材移入已下载")
    sp.add_argument("--target", required=True, help="目标根目录，如 /seestar/项目A")
    sp.add_argument("--dry-run", action="store_true", help="只列出清单，不改云端/不写状态库")
    sp.add_argument("--yes", action="store_true", help="跳过 YES 二次确认")

    sp = sub.add_parser("staging-scan",
                        help="扫描待下载区，按 size+md5 去重并把重复项移到 _dedupe_trash")
    sp.add_argument("--target", required=True, help="目标根目录，如 /seestar/项目A")
    sp.add_argument("--dry-run", action="store_true", help="只列出清单，不移动/不写状态库")
    sp.add_argument("--yes", action="store_true", help="跳过 YES 二次确认")

    sp = sub.add_parser("staging-match",
                        help="扫描本地下载目录，匹配云端待下载文件并移动到已下载")
    sp.add_argument("--target", required=True, help="目标根目录，如 /seestar/项目A")
    sp.add_argument("--download-dir", action="append", required=True,
                    help="本地下载目录，可重复指定多个")
    sp.add_argument("--dry-run", action="store_true", help="只匹配并打印，不移动/不写状态库")
    sp.add_argument("--yes", action="store_true", help="跳过 YES 二次确认")

    sp = sub.add_parser("staging-confirm",
                        help="本地复核通过后删除云端已下载副本；本地缺失则标记已删")
    sp.add_argument("--target", required=True, help="目标根目录，如 /seestar/项目A")
    sp.add_argument("--dry-run", action="store_true", help="只校验并打印，不删除/不写状态库")
    sp.add_argument("--yes", action="store_true", help="跳过 YES 二次确认")

    sp = sub.add_parser("staging-status",
                        help="查看 target 的待下载/已下载/已删/已确认删除状态")
    sp.add_argument("--target", default=None, help="目标根目录；省略则显示全部 target")
    sp.add_argument("--check-local", action="store_true",
                    help="检查本地文件是否还在，缺失的已下载记录标记为『已删』")

    sp = sub.add_parser("backup-merge",
                        help="合格素材备份区递归合并 + size+md5 去重（保留历史素材）")
    sp.add_argument("--root", required=True, help="备份根目录，如 /合格素材/项目A")
    sp.add_argument("--source", action="append", default=[],
                    help="可选：要合并进 root 的额外备份目录，可重复指定")
    sp.add_argument("--on-conflict", choices=["report", "rename"], default="report",
                    help="同名不同内容：report=只报告（默认），rename=改名保留两份")
    sp.add_argument("--out", default=None, help="冲突报告 CSV 路径（默认不写）")
    sp.add_argument("--dry-run", action="store_true", help="只列出清单，不移动/不写报告")
    sp.add_argument("--yes", action="store_true", help="跳过 YES 二次确认")

    sp = sub.add_parser("seestar-ingest",
                        help="自动发现转存目录并合并进 S50P/S30P 正本，清理残留副本")
    sp.add_argument("--root", default="/seestar",
                    help="Seestar 根目录（默认 /seestar）")
    sp.add_argument("--on-conflict", choices=["skip", "rename"], default="rename",
                    help="同名不同内容：rename=改名保留两份（默认），skip=不处理")
    sp.add_argument("--dry-run", action="store_true",
                    help="只生成各合并计划 CSV，不移动不删除")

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
            "merge-plan":  cmd_merge_plan,
            "merge-apply": cmd_merge_apply,
            "staging-init": cmd_staging_init,
            "staging-scan": cmd_staging_scan,
            "staging-match": cmd_staging_match,
            "staging-confirm": cmd_staging_confirm,
            "staging-status": cmd_staging_status,
            "backup-merge": cmd_backup_merge,
            "seestar-ingest": cmd_seestar_ingest,
        }[args.cmd](args)
    except KeyboardInterrupt:
        print("\n[interrupted] 已中止；已确认成功的批次已记录，请查看上方输出")
        sys.exit(130)


if __name__ == "__main__":
    main()
