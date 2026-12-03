#!/usr/bin/env python3
"""Compat shim for older ops notes — delegates to tg-socks-probe-nodes.py."""
from pathlib import Path
import runpy

runpy.run_path(str(Path(__file__).with_name("tg-socks-probe-nodes.py")), run_name="__main__")
