#!/usr/bin/env python3
"""Сторож failover для knyajestvo.ru.

Логика:
  1) Health домашнего IP (Host: domain) — истина о доме.
  2) DNS смотрим в двух местах: публичный resolve + зона Reg.ru API.
  3) Дом down → wake Amvera, A→failover (force, если API/public не совпали).
  4) Дом up → A→дом, sleep Amvera только когда public уже на доме.

Запуск:
  python failover/watch.py
  python failover/watch.py --dry-run
  python failover/watch.py --set-ttl 300

Секреты — env или файл failover/.env (не коммитить).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import socket
import ssl
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# Task Scheduler / cp1251: не падать на Unicode в print
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
except Exception:
    pass

from amvera_scale import AmveraError, sleep as amvera_sleep, wake as amvera_wake  # noqa: E402
from regru_dns import RegRuError, get_a_records, set_apex_a, set_zone_ttl  # noqa: E402
from tg_notify import send_telegram  # noqa: E402


def _load_dotenv(path: Path) -> None:
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip().strip('"').strip("'")
        os.environ.setdefault(k, v)


def env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def env_int(name: str, default: int) -> int:
    try:
        return int(env(name, str(default)) or default)
    except ValueError:
        return default


def log(msg: str) -> None:
    """Stdout + append watch.log (ASCII-safe arrows)."""
    text = (
        str(msg)
        .replace("→", "->")
        .replace("⚠", "!")
        .replace("✅", "OK")
        .replace("❌", "ERR")
    )
    print(text, flush=True)
    try:
        with (ROOT / "watch.log").open("a", encoding="utf-8") as fh:
            fh.write(time.strftime("%Y-%m-%dT%H:%M:%S ") + text + "\n")
    except Exception:
        pass


def resolve_a(name: str) -> list[str]:
    try:
        infos = socket.getaddrinfo(name, 443, type=socket.SOCK_STREAM)
    except socket.gaierror:
        return []
    out: list[str] = []
    for info in infos:
        ip = info[4][0]
        if ":" not in ip and ip not in out:
            out.append(ip)
    return out


def apex_ips_from_api(username: str, password: str, domain: str) -> list[str]:
    """A @ from Reg.ru zone API (may diverge from public cache briefly)."""
    ips: list[str] = []
    for rr in get_a_records(username, password, domain):
        if rr.get("subdomain") in ("@", domain, ""):
            ip = rr.get("ip") or ""
            if ip and ip not in ips:
                ips.append(ip)
    return ips


def http_health(
    *,
    host: str,
    ip: str,
    path: str = "/healthz",
    timeout: float = 8.0,
    sni_host: str | None = None,
) -> tuple[bool, str]:
    """HTTPS GET на конкретный IP с Host/SNI = host."""
    sni = sni_host or host
    url_path = path if path.startswith("/") else f"/{path}"
    context = ssl.create_default_context()
    try:
        with socket.create_connection((ip, 443), timeout=timeout) as sock:
            with context.wrap_socket(sock, server_hostname=sni) as ssock:
                req = (
                    f"GET {url_path} HTTP/1.1\r\n"
                    f"Host: {host}\r\n"
                    f"User-Agent: floraflow-failover/1.0\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("ascii")
                ssock.sendall(req)
                chunks = []
                while True:
                    buf = ssock.recv(4096)
                    if not buf:
                        break
                    chunks.append(buf)
                    if len(b"".join(chunks)) > 20000:
                        break
        raw = b"".join(chunks).decode("latin-1", errors="replace")
        status_line = raw.split("\r\n", 1)[0]
        ok = status_line.startswith("HTTP/1.") and (
            " 200 " in status_line or status_line.endswith(" 200") or " 200" in status_line
        )
        return ok, status_line or "empty response"
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"


def public_http_ok(url: str, timeout: float = 10.0) -> tuple[bool, str]:
    req = urllib.request.Request(url, method="GET", headers={"User-Agent": "floraflow-failover/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            code = getattr(resp, "status", None) or resp.getcode()
            return int(code) == 200, f"HTTP {code}"
    except urllib.error.HTTPError as exc:
        return False, f"HTTP {exc.code}"
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"


def watcher_label() -> str:
    """Кто шлёт алерт: home (дом) или ffwatch (Amvera)."""
    explicit = env("WATCH_SENDER") or env("FAILOVER_SENDER")
    if explicit:
        return explicit.lower()
    state_dir = env("FAILOVER_STATE_DIR")
    if state_dir in ("/data", "/data/") or ROOT.name == "failover_lib":
        return "ffwatch"
    return "home"


def _redact(text: str) -> str:
    """Убрать токены/пароли из текста алерта."""
    s = str(text or "")
    s = re.sub(r"(?i)(bot\d+:)[A-Za-z0-9_-]{20,}", r"\1***", s)
    s = re.sub(r"(?i)(token[=:\s]+)[A-Za-z0-9._-]{12,}", r"\1***", s)
    s = re.sub(r"(?i)(password[=:\s]+)\S+", r"\1***", s)
    s = re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._-]{12,}", r"\1***", s)
    s = re.sub(r"eyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9._-]{10,}", "***jwt***", s)
    return s[:240]


def _short_why(detail: str, *, kind: str) -> str:
    d = (detail or "").lower()
    if "timeout" in d or "timed out" in d:
        return f"таймаут {kind}"
    if "connection refused" in d or "10061" in d:
        return f"{kind}: connection refused"
    if "10060" in d:
        return f"таймаут {kind}"
    if "name or service not known" in d or "getaddrinfo" in d:
        return f"{kind}: DNS resolve fail"
    if "certificate" in d or "ssl" in d:
        return f"{kind}: SSL"
    m = re.search(r"HTTP(?:/1\.\d)?\s+(\d{3})", detail or "", re.I)
    if m:
        return f"{kind}: HTTP {m.group(1)}"
    clean = _redact(detail).replace("\n", " ").strip()
    return (clean[:80] + "…") if len(clean) > 80 else (clean or kind)


def _ips_short(ips: list[str]) -> str:
    if not ips:
        return "—"
    return ",".join(ips[:3])


def _yn(ok: bool) -> str:
    return "да" if ok else "нет"


def main() -> int:
    parser = argparse.ArgumentParser(description="FloraFlow DNS/Amvera failover watcher")
    parser.add_argument("--dry-run", action="store_true", help="Только проверки, без DNS/Amvera/TG side-effects")
    parser.add_argument("--set-ttl", type=int, default=0, help="Выставить зональный TTL и выйти")
    parser.add_argument("--force-failover", action="store_true", help="Принудительно уйти на failover")
    parser.add_argument("--force-home", action="store_true", help="Принудительно вернуть на дом")
    args = parser.parse_args()

    _load_dotenv(ROOT / ".env")

    domain = env("FAILOVER_DOMAIN", "knyajestvo.ru")
    home_ip = env("HOME_IP", "95.31.41.191")
    failover_ip = env("FAILOVER_IP")
    health_path = env("HOME_HEALTH_PATH", "/healthz")
    fail_threshold = env_int("FAIL_THRESHOLD", 2)
    ok_threshold = env_int("OK_THRESHOLD", 2)
    state_path = Path(env("FAILOVER_STATE_FILE", str(ROOT / "state.json")))
    who = watcher_label()

    regru_user = env("REGRU_USERNAME")
    regru_pass = env("REGRU_PASSWORD")
    amvera_url = env("AMVERA_MCP_URL", "https://openmcp.msk1.amvera.ru/mcp")
    amvera_token = env("AMVERA_TOKEN")
    amvera_project = env("AMVERA_PROJECT_ID")
    tg_token = env("TG_BOT_TOKEN")
    tg_chat = env("TG_CHAT_ID")
    tg_api = env("TG_API_BASE", "https://api.telegram.org")

    dry = args.dry_run or env("DRY_RUN", "").lower() in ("1", "true", "yes")

    if args.set_ttl:
        if not regru_user or not regru_pass:
            log("REGRU_USERNAME/PASSWORD required")
            return 2
        if dry:
            log(f"[dry-run] set TTL {args.set_ttl} for {domain}")
            return 0
        set_zone_ttl(regru_user, regru_pass, domain, args.set_ttl)
        log(f"TTL set to {args.set_ttl}")
        return 0

    if not failover_ip:
        log("FAILOVER_IP is required (Amvera public A for stub)")
        return 2

    # --- probes ---
    home_ok, home_detail = http_health(host=domain, ip=home_ip, path=health_path)
    if not home_ok and health_path != "/":
        home_ok2, home_detail2 = http_health(host=domain, ip=home_ip, path="/")
        if home_ok2:
            home_ok, home_detail = home_ok2, f"{home_detail} -> / ok ({home_detail2})"

    public_ips = resolve_a(domain)
    public_on_home = home_ip in public_ips
    public_on_failover = failover_ip in public_ips

    api_ips: list[str] = []
    api_err = ""
    if regru_user and regru_pass:
        try:
            api_ips = apex_ips_from_api(regru_user, regru_pass, domain)
        except Exception as exc:
            api_err = f"{type(exc).__name__}: {exc}"
    api_denied = "denied" in api_err.lower() or "access to api" in api_err.lower()
    api_on_home = home_ip in api_ips
    api_on_failover = failover_ip in api_ips

    public_ok, public_detail = public_http_ok(f"https://{domain}/")

    # нужно переписать зону, если целевой IP ещё не везде.
    # если Reg.ru режет IP воркера — DNS-шаг пропускаем (только Amvera),
    # ориентируемся на публичный resolve.
    if api_denied:
        need_dns_failover = False
        need_dns_home = False
        log("Reg.ru API denied from this IP — DNS flips skipped (whitelist egress)")
    else:
        need_dns_failover = (not api_on_failover) or (not public_on_failover)
        need_dns_home = (not api_on_home) or (not public_on_home)

    snap = {
        "domain": domain,
        "home_ok": home_ok,
        "home_detail": home_detail,
        "public_ips": public_ips,
        "api_ips": api_ips,
        "api_err": api_err or None,
        "public_on_home": public_on_home,
        "public_on_failover": public_on_failover,
        "api_on_home": api_on_home,
        "api_on_failover": api_on_failover,
        "public_ok": public_ok,
        "public_detail": public_detail,
        "dry_run": dry,
        "watcher": who,
    }
    log(json.dumps(snap, ensure_ascii=True, indent=2))

    state = {"fail_streak": 0, "ok_streak": 0, "mode": "unknown", "last_tg_key": ""}
    if state_path.is_file():
        try:
            state.update(json.loads(state_path.read_text(encoding="utf-8")))
        except Exception:
            pass

    if home_ok:
        state["ok_streak"] = int(state.get("ok_streak") or 0) + 1
        state["fail_streak"] = 0
    else:
        state["fail_streak"] = int(state.get("fail_streak") or 0) + 1
        state["ok_streak"] = 0

    want_failover = args.force_failover or (
        not home_ok and state["fail_streak"] >= fail_threshold and not args.force_home
    )
    want_home = args.force_home or (
        home_ok and state["ok_streak"] >= ok_threshold and not args.force_failover
    )

    actions: list[str] = []
    fatal: Exception | None = None
    home_why = _short_why(home_detail, kind="health")
    public_why = _short_why(public_detail, kind="сайт")

    def facts_line(*, a_before: str | None = None, a_after: str | None = None, extra: str = "") -> str:
        parts = [
            f"home_ok={_yn(home_ok)}",
            f"public_ok={_yn(public_ok)}",
        ]
        if a_before is not None or a_after is not None:
            before = a_before if a_before is not None else _ips_short(public_ips or api_ips)
            after = a_after if a_after is not None else before
            parts.append(f"A {before}→{after}")
        if extra:
            parts.append(extra)
        parts.append(f"от: {who}")
        return " · ".join(parts)

    def notify(key: str, line1: str, line2: str = "") -> None:
        """Алерт только при смене ключа (переход/actionable), без спама каждый poll."""
        prev = str(state.get("last_tg_key") or "")
        if key and key == prev:
            log(f"[tg skip same] {key}")
            return
        text = line1.strip()
        if line2.strip():
            text = f"{text}\n{line2.strip()}"
        text = _redact(text)
        actions.append(f"tg:{key}:{text[:60]}")
        state["last_tg_key"] = key
        if dry or not tg_token or not tg_chat:
            log(f"[tg skipped] {text}")
            return
        try:
            send_telegram(tg_token, tg_chat, text, api_base=tg_api)
            log(f"[tg ok] {key}")
        except Exception as exc:
            log(f"TG failed: {exc}")

    def dns_flip(to_ip: str, *, force: bool) -> None:
        actions.append(f"dns:{to_ip}:force={int(force)}")
        if dry:
            log(f"[dry-run] DNS A @/www -> {to_ip} force={force}")
            return
        if not regru_user or not regru_pass:
            raise RegRuError("REGRU_USERNAME/PASSWORD required for DNS flip")
        set_apex_a(regru_user, regru_pass, domain, to_ip, force=force)

    def amvera_set(replicas: int) -> None:
        actions.append(f"amvera:{replicas}")
        if dry:
            log(f"[dry-run] Amvera replicas -> {replicas}")
            return
        if not amvera_token or not amvera_project:
            log("Amvera token/project missing — skip scale")
            return
        if replicas <= 0:
            amvera_sleep(amvera_url, amvera_token, amvera_project)
        else:
            amvera_wake(amvera_url, amvera_token, amvera_project)

    # Reg.ru API denied — один раз на переход, даже без failover
    if api_denied:
        notify(
            "api_denied",
            "Reg.ru API отказал этому IP — DNS не трогаю.",
            facts_line(extra="нужен whitelist egress"),
        )
    elif str(state.get("last_tg_key") or "") == "api_denied":
        # сброс ключа при восстановлении API, чтобы следующий deny снова алертнул
        state["last_tg_key"] = "api_ok"

    # Дом жив, DNS дома, но публичный сайт молчит — переход
    if home_ok and public_on_home and not public_ok and not want_failover:
        notify(
            "public_down_home",
            f"Публичный сайт не отвечает ({public_why}), дом сам жив.",
            facts_line(a_before=_ips_short(public_ips)),
        )
    elif home_ok and public_ok and str(state.get("last_tg_key") or "") == "public_down_home":
        state["last_tg_key"] = "public_ok_home"

    try:
        if want_failover and need_dns_failover:
            log("-> failover (wake Amvera, then DNS)")
            a_before = _ips_short(api_ips or public_ips)
            amvera_ok = False
            amvera_err = ""
            try:
                amvera_set(1)
                amvera_ok = True
            except AmveraError as exc:
                fatal = exc
                amvera_err = _redact(str(exc))
                log(f"Amvera wake failed: {exc}")
            if not dry:
                time.sleep(env_int("WAKE_GRACE_SEC", 15))
            try:
                dns_flip(failover_ip, force=True)
            except RegRuError as exc:
                fatal = exc
                log(f"DNS failover failed (Amvera wake may have succeeded): {exc}")
                wake_bit = "Amvera wake ok" if amvera_ok else f"Amvera wake fail ({amvera_err or 'err'})"
                notify(
                    "failover_dns_fail",
                    f"Дом упал ({home_why}), DNS на Amvera не записался.",
                    facts_line(
                        a_before=a_before,
                        a_after=a_before,
                        extra=f"{wake_bit}; {_redact(str(exc))}",
                    ),
                )
                if amvera_ok:
                    state["mode"] = "failover_partial"
            else:
                wake_bit = "Amvera wake ok" if amvera_ok else f"Amvera wake fail ({amvera_err or 'err'})"
                notify(
                    "failover_ok",
                    f"Дом упал ({home_why}) — DNS переключил на Amvera.",
                    facts_line(a_before=a_before, a_after=failover_ip, extra=wake_bit),
                )
                state["mode"] = "failover" if amvera_ok else "failover_partial"
                if not amvera_ok:
                    fatal = fatal or AmveraError(amvera_err or "wake failed")

        elif want_failover and not need_dns_failover:
            # DNS уже на Amvera — но контейнер мог спать → 503
            a_now = _ips_short(api_ips or public_ips) or failover_ip
            if api_denied:
                # DNS не трогаем; будим Amvera если сайт мёртв
                if not public_ok:
                    log("API denied + site down -> wake Amvera only")
                    try:
                        amvera_set(1)
                        notify(
                            "failover_amvera_only",
                            f"Дом упал ({home_why}); Reg.ru API denied — только бужу Amvera.",
                            facts_line(a_before=a_now, a_after=a_now, extra="Amvera wake ok"),
                        )
                    except AmveraError as exc:
                        fatal = exc
                        notify(
                            "failover_amvera_fail",
                            f"Дом упал ({home_why}); Reg.ru denied, Amvera wake fail.",
                            facts_line(a_before=a_now, extra=_redact(str(exc))),
                        )
                else:
                    log("API denied, DNS unknown/site ok — no DNS flip")
            elif not public_ok:
                log("failover DNS ok, site down -> wake Amvera")
                try:
                    amvera_set(1)
                    notify(
                        "failover_already_wake",
                        f"DNS уже на Amvera, сайт молчит ({public_why}) — бужу контейнер.",
                        facts_line(a_before=a_now, a_after=a_now, extra="Amvera wake ok"),
                    )
                except AmveraError as exc:
                    fatal = exc
                    notify(
                        "failover_amvera_fail",
                        f"DNS уже на Amvera, сайт молчит — Amvera wake fail.",
                        facts_line(a_before=a_now, extra=_redact(str(exc))),
                    )
            else:
                log("already on failover")
            state["mode"] = "failover"

        elif want_home and need_dns_home:
            log("-> failback home (DNS first, sleep Amvera after public home)")
            a_before = _ips_short(api_ips or public_ips)
            try:
                dns_flip(home_ip, force=True)
            except RegRuError as exc:
                fatal = exc
                log(f"DNS failback failed: {exc}")
                notify(
                    "failback_dns_fail",
                    "Дом снова жив, но DNS домой не записался.",
                    facts_line(a_before=a_before, a_after=a_before, extra=_redact(str(exc))),
                )
            else:
                if not dry:
                    time.sleep(env_int("FAILBACK_GRACE_SEC", 20))
                # перепроверить public — не усыплять Amvera, пока клиенты ещё на failover
                pub2 = resolve_a(domain)
                if home_ip in pub2 or dry:
                    sleep_ok = True
                    sleep_err = ""
                    try:
                        amvera_set(0)
                    except AmveraError as exc:
                        sleep_ok = False
                        sleep_err = _redact(str(exc))
                        log(f"Amvera sleep fail: {exc}")
                    state["mode"] = "home"
                    sleep_bit = "Amvera sleep ok" if sleep_ok else f"Amvera sleep fail ({sleep_err})"
                    notify(
                        "failback_ok",
                        "Дом снова жив — DNS вернул домой.",
                        facts_line(a_before=a_before, a_after=home_ip, extra=sleep_bit),
                    )
                else:
                    log(
                        f"DNS API flipped to home, public still {pub2} — "
                        "keep Amvera up until cache catches up"
                    )
                    state["mode"] = "failback_pending"
                    notify(
                        "failback_pending",
                        "Дом жив, зона Reg.ru → дом, public ещё старый — Amvera не усыпляю.",
                        facts_line(
                            a_before=a_before,
                            a_after=home_ip,
                            extra=f"public={_ips_short(pub2)}",
                        ),
                    )

        elif want_home and not need_dns_home:
            log("already on home")
            # если public на доме, а Amvera ещё крутится — усыпить
            if public_on_home and public_ok:
                try:
                    amvera_set(0)
                except AmveraError as exc:
                    log(f"Amvera sleep skip/fail: {exc}")
            # тихий успех: если раньше был failover — один раз «уже дома»
            prev_mode = str(state.get("mode") or "")
            if prev_mode not in ("home", "unknown", ""):
                notify(
                    "already_home",
                    "DNS уже на доме, всё ок.",
                    facts_line(a_before=_ips_short(public_ips or api_ips), a_after=home_ip),
                )
            state["mode"] = "home"

        else:
            log(
                f"waiting hysteresis fail={state['fail_streak']}/{fail_threshold} "
                f"ok={state['ok_streak']}/{ok_threshold}"
            )
            # Первый промах health до порога — без TG (антиспам).
    except (RegRuError, AmveraError) as exc:
        fatal = exc
        log(f"ACTION ERROR: {exc}")
        notify(
            "action_error",
            f"Ошибка failover: {_redact(str(exc))}",
            facts_line(),
        )

    state["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    state["last_actions"] = actions
    state["watcher"] = who
    state["last_snap"] = {
        "home_ok": home_ok,
        "public_ips": public_ips,
        "api_ips": api_ips,
        "public_ok": public_ok,
        "api_denied": api_denied,
    }
    if not dry:
        state_path.parent.mkdir(parents=True, exist_ok=True)
        state_path.write_text(json.dumps(state, ensure_ascii=True, indent=2), encoding="utf-8")
    else:
        log(f"[dry-run] state would be: {json.dumps(state, ensure_ascii=True)}")

    if fatal:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
