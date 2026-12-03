#!/usr/bin/env python3
"""Find a working TG SOCKS xray node from cached sub.raw.txt and persist TG_EGRESS_NODE_INDEX.

Ops-only helper used by tg-socks-watchdog.ps1. Never prints tokens/URLs/secrets.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

EGRESS = Path(os.environ.get("TG_EGRESS_DIR", r"C:\Users\FloraFlow\.floraflow\tg-egress"))
SUB = EGRESS / "sub.raw.txt"
CONFIG = EGRESS / "config.json"
PID_PATH = EGRESS / "xray.pid"
ENV_FILE = EGRESS / "tg-egress.env"
DEFAULT_XRAY = Path(r"C:\Program Files\FlyFrogLLC\Happ\core\xray.exe")
SOCKS_HOST = "127.0.0.1"
SOCKS_PORT = 10808


def load_dotenv(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def load_token() -> str:
    for p in (
        Path(os.environ.get("USERPROFILE", r"C:\Users\FloraFlow")) / ".floraflow" / "local-pg.env",
        Path(r"C:\FloraFlow\.env"),
    ):
        env = load_dotenv(p)
        for key in ("TELEGRAM_BOT_TOKEN", "TG_BOT_TOKEN", "BOT_TOKEN"):
            if env.get(key):
                return env[key]
    raise SystemExit("bot token not found in local env files")


def redact(text: str, token: str) -> str:
    return (text or "").replace(token, "***")


def write_node_config(nodes: list, idx: int) -> str:
    cfg = json.loads(json.dumps(nodes[idx]))
    inbounds = []
    for ib in cfg.get("inbounds") or []:
        proto = (ib.get("protocol") or "").lower()
        if proto in ("socks", "http"):
            ib = dict(ib)
            ib["listen"] = SOCKS_HOST
            if proto == "socks":
                ib["port"] = SOCKS_PORT
            else:
                ib["port"] = 10809
            inbounds.append(ib)
    if not any((ib.get("protocol") or "").lower() == "socks" for ib in inbounds):
        inbounds.insert(
            0,
            {
                "tag": "socks",
                "port": SOCKS_PORT,
                "listen": SOCKS_HOST,
                "protocol": "socks",
                "settings": {"auth": "noauth", "udp": True},
            },
        )
    cfg["inbounds"] = inbounds
    cfg["log"] = {"loglevel": "warning", "access": None}
    CONFIG.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
    remarks = (cfg.get("remarks") or "")[:80]
    return f"idx={idx} remarks={remarks!r} outbounds={len(cfg.get('outbounds') or [])}"


def stop_xray() -> None:
    try:
        subprocess.check_output(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                "Get-CimInstance Win32_Process -Filter \"Name='xray.exe'\" | "
                "Where-Object { $_.CommandLine -and $_.CommandLine -like '*tg-egress*config.json*' } | "
                "ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }",
            ],
            text=True,
            stderr=subprocess.STDOUT,
        )
    except subprocess.CalledProcessError:
        pass
    time.sleep(1.0)


def start_xray(xray: Path) -> int:
    stop_xray()
    creation = 0x00000008  # DETACHED_PROCESS
    subprocess.Popen(
        [str(xray), "-config", str(CONFIG)],
        cwd=str(xray.parent),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=creation,
    )
    for _ in range(30):
        time.sleep(0.4)
        try:
            out = subprocess.check_output(
                [
                    "powershell",
                    "-NoProfile",
                    "-Command",
                    f"(Get-NetTCPConnection -LocalPort {SOCKS_PORT} -State Listen -ErrorAction SilentlyContinue | "
                    f"Where-Object {{ $_.LocalAddress -eq '{SOCKS_HOST}' }} | Select-Object -First 1).OwningProcess",
                ],
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
            if out.isdigit():
                PID_PATH.write_text(out, encoding="ascii")
                return int(out)
        except subprocess.CalledProcessError:
            pass
    raise RuntimeError(f"xray did not listen on {SOCKS_HOST}:{SOCKS_PORT}")


def test_tg(token: str, timeout: int = 16) -> tuple[bool, str]:
    url = f"https://api.telegram.org/bot{token}/getMe"
    body = Path(os.environ.get("TEMP", r"C:\Windows\Temp")) / "tg-probe-body.txt"
    if body.exists():
        body.unlink()
    proc = subprocess.run(
        [
            "curl.exe",
            "-sS",
            "-m",
            str(timeout),
            "--socks5-hostname",
            f"{SOCKS_HOST}:{SOCKS_PORT}",
            url,
            "-o",
            str(body),
        ],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        err = redact((proc.stderr or "").strip(), token)[:120]
        return False, f"curl_exit={proc.returncode} {err}"
    raw = body.read_text(encoding="utf-8", errors="replace") if body.exists() else ""
    compact = raw.replace(" ", "")
    if '"ok":true' in compact:
        uname = "?"
        marker = '"username":"'
        if marker in compact:
            i = compact.find(marker) + len(marker)
            j = compact.find('"', i)
            uname = compact[i:j]
        return True, f"username={uname}"
    snip = redact(raw, token)[:80] or "empty"
    return False, snip


def persist_index(idx: int) -> None:
    lines = ENV_FILE.read_text(encoding="utf-8", errors="replace").splitlines() if ENV_FILE.exists() else []
    found = False
    out = []
    for line in lines:
        if line.strip().startswith("TG_EGRESS_NODE_INDEX="):
            out.append(f"TG_EGRESS_NODE_INDEX={idx}")
            found = True
        else:
            out.append(line)
    if not found:
        out.append(f"TG_EGRESS_NODE_INDEX={idx}")
    ENV_FILE.write_text("\n".join(out) + "\n", encoding="utf-8")


def build_order(n: int, prefer: int | None) -> list[int]:
    base = [0, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 15, 20, 25, 30, 35, 1]
    if prefer is not None and prefer not in base:
        base.insert(0, prefer)
    elif prefer is not None:
        base = [prefer] + [i for i in base if i != prefer]
    order = [i for i in base if 0 <= i < n]
    seen: set[int] = set()
    return [i for i in order if not (i in seen or seen.add(i))]


def main() -> int:
    ap = argparse.ArgumentParser(description="Probe cached TG VLESS nodes via local SOCKS")
    ap.add_argument("--check-only", action="store_true", help="Only test current SOCKS; do not rotate")
    ap.add_argument("--timeout", type=int, default=16)
    args = ap.parse_args()

    env = load_dotenv(ENV_FILE)
    xray = Path(env.get("TG_EGRESS_XRAY") or DEFAULT_XRAY)
    if not xray.exists():
        print(f"xray missing: {xray}")
        return 2

    token = load_token()
    current = None
    if env.get("TG_EGRESS_NODE_INDEX", "").isdigit():
        current = int(env["TG_EGRESS_NODE_INDEX"])

    if args.check_only:
        ok, detail = test_tg(token, timeout=args.timeout)
        print(f"CHECK current_idx={current} ok={ok} {detail}")
        return 0 if ok else 1

    if not SUB.exists():
        print("sub.raw.txt missing — refresh subscription on a machine that can fetch it")
        return 2
    nodes = json.loads(SUB.read_text(encoding="utf-8-sig"))
    if not isinstance(nodes, list) or not nodes:
        print("sub.raw.txt empty/invalid")
        return 2

    order = build_order(len(nodes), current)
    print(f"nodes={len(nodes)} probing={order}")
    winner = None
    for idx in order:
        try:
            info = write_node_config(nodes, idx)
            pid = start_xray(xray)
            ok, detail = test_tg(token, timeout=args.timeout)
            print(f"{info} | xray={pid} | {detail}")
            if ok:
                winner = idx
                break
        except Exception as e:
            print(f"idx={idx} FAIL {type(e).__name__}: {e}")
    if winner is None:
        print("NO_WORKING_NODE")
        return 1
    persist_index(winner)
    print(f"WINNER_NODE={winner}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
