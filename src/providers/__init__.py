# -*- coding: utf-8 -*-
"""pan-cleaner 的网盘 Provider 注册表。

新增网盘（以阿里云盘为例）的约定：
1. 在本目录新建 aliyun.py，实现 main(argv)，argv 为去掉 provider 名后的 CLI 参数；
   建议子命令：init / auth / refresh / scan / plan / apply。
2. 该盘的 token、SQLite 索引、plan CSV 统一放在 项目根/data/aliyun/。
3. 配置写在项目根 .env，使用自己的前缀（BD_*、ALIYUN_*…），互不干扰。
4. 在下方 PROVIDERS 注册。

之后即可使用：pan-cleaner aliyun scan（或 python src/main.py aliyun scan）
"""
from . import baidu, p115, local

PROVIDERS = {
    "baidu": baidu,
    "115": p115,   # 预留：尚未实现（按文件名去重，非 md5）
    "local": local,  # 本地磁盘去重（按 md5）
}
