# -*- coding: utf-8 -*-
"""`python -m taskflow ...` 入口（见 taskflow.cli）。"""
import sys

from .cli import main

if __name__ == "__main__":
    sys.exit(main())
