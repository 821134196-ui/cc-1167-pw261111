#!/usr/bin/env python3
"""顶层启动器：python3 -I run_experiments.py [--rounds N] [--scenario name]

放在仓库根目录，使隔离模式（-I）下也能定位 muxlab 包。
"""

import asyncio
import os
import sys

# -I 隔离模式下 sys.path 不含脚本目录，显式补回仓库根
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from muxlab.run import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
