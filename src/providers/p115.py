# -*- coding: utf-8 -*-
"""p115.py —— 115 网盘 Provider（pan-cleaner，预留位，尚未实现）

注意：115 的去重规则与百度不同——按「文件名」判重，而不是 md5。
实现时请勿直接复用 baidu.py 的 md5 分组逻辑。

子命令约定（与 baidu 保持一致）：
  init / auth / refresh / scan / plan / apply

数据目录约定：项目根/data/115/
"""

import argparse


def build_parser():
    p = argparse.ArgumentParser(
        prog="pan-cleaner 115",
        description="115 网盘去重（预留，尚未实现；按文件名判重，不按 md5）",
    )
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("init", "auth", "refresh", "scan", "plan", "apply"):
        sub.add_parser(name)
    return p


def main(argv=None):
    build_parser().parse_args(argv)
    raise SystemExit("[ERROR] 115 网盘尚未实现（预留位，计划按文件名去重）")
