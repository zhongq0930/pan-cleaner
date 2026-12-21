#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pan-cleaner —— 多家网盘清理工具（统一入口）

用法：
  开发调试: python src/main.py <provider> <command> [args...]
  打包运行: dist/pan-cleaner.exe <provider> <command> [args...]

示例：
  python src/main.py baidu init
  python src/main.py baidu auth
  python src/main.py baidu scan --root /
  python src/main.py baidu plan
  python src/main.py baidu apply data/baidu/dedupe_plan.csv --mode move
  python src/main.py baidu staging-init --target /seestar/项目A --dry-run
  python src/main.py baidu staging-scan --target /seestar/项目A
  python src/main.py baidu staging-match --target /seestar/项目A --download-dir ~/Downloads
  python src/main.py baidu staging-confirm --target /seestar/项目A --dry-run
  python src/main.py baidu staging-status --target /seestar/项目A --check-local
  python src/main.py baidu backup-merge --root /合格素材/项目A --dry-run
  python src/main.py local scan D:\\photos
  python src/main.py local plan
  python src/main.py local apply data/local/dedupe_plan.csv --mode move

打包：在项目根目录运行 python build.py，产物为 dist/pan-cleaner.exe。

新增网盘：在 src/providers/ 下新建 <name>.py 实现 main(argv)，
并在 src/providers/__init__.py 的 PROVIDERS 注册，即可用 <name> 子命令。
"""

import sys
import traceback
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from providers import PROVIDERS  # noqa: E402

# 日志目录：打包后 = exe 所在目录/logs，开发时 = 项目根/logs
if getattr(sys, "frozen", False):
    _HERE = Path(sys.executable).resolve().parent
else:
    _HERE = Path(__file__).resolve().parent.parent
LOG_DIR = _HERE / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)


def main():
    if len(sys.argv) < 2 or sys.argv[1] in ("-h", "--help", "help"):
        print(__doc__.strip())
        print(f"\n已支持的网盘: {', '.join(PROVIDERS)}")
        print(f"查看某网盘的命令: pan-cleaner <name> -h")
        sys.exit(0)

    name, rest = sys.argv[1], sys.argv[2:]
    if name not in PROVIDERS:
        print(f"[ERROR] 不支持的网盘: {name}（可用: {', '.join(PROVIDERS)}）")
        sys.exit(1)

    PROVIDERS[name].main(rest)


if __name__ == "__main__":
    try:
        main()
    except SystemExit as e:
        # 业务层主动退出且带消息时（如范围校验失败），也记入日志便于排查
        if isinstance(e.code, str) and e.code.strip():
            log_file = LOG_DIR / f"pan-cleaner_{datetime.now():%Y%m%d}.log"
            with open(log_file, "a", encoding="utf-8") as fp:
                fp.write(f"\n[{datetime.now():%Y-%m-%d %H:%M:%S}] cmd: {' '.join(sys.argv)}\n")
                fp.write(f"SystemExit: {e.code.strip()}\n")
        raise
    except KeyboardInterrupt:
        print("\n[中断] 命令已停止：scan 会保留上次索引；apply 已确认成功的批次已写入 journal，"
              "未执行的不会继续")
        sys.exit(130)
    except Exception:
        log_file = LOG_DIR / f"pan-cleaner_{datetime.now():%Y%m%d}.log"
        with open(log_file, "a", encoding="utf-8") as fp:
            fp.write(f"\n[{datetime.now():%Y-%m-%d %H:%M:%S}] cmd: {' '.join(sys.argv)}\n")
            traceback.print_exc(file=fp)
        last = traceback.format_exc().strip().splitlines()[-1]
        print(f"\n[ERROR] {last}")
        print(f"[ERROR] 完整报错已写入: {log_file}")
        sys.exit(1)
