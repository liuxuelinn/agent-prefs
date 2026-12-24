#!/usr/bin/env python3
"""Local Dev Service Guard: multi-task concurrency isolation & 24GB Mac memory/swap protection.

Subcommands:
  status                Show memory/swap summary, active frontends (with proxy targets), and local backends.
  prune                 Clean dead worktree servers, restart loops, and idle frontends (30m auto_test / 4h expired).
  ensure-slot           Enforce max concurrent heavy frontend slots without evicting active human_acceptance tasks.
  start-frontend        Start/reuse a local frontend with auto port-shift, zero-intrusion low-mem override, and --backend-port proxy binding.
  start-pf-micro-proxy  Start/reuse lightweight origin-rewriting proxy for unchanged senguo-pf-micro-front (/cashierdesk/*) with multi-port isolation.
  kill-dir              Stop dev server process trees under a directory, restore temporary proxy configs, and release leases.
  stop                  Stop dev server process trees by port or keyword match and restore temporary proxy configs.
"""
from __future__ import annotations

import argparse
import datetime as dt
import fcntl
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

GUARD_DIR = Path.home() / ".config" / "dev-guard"
LOG_FILE = GUARD_DIR / "guard.log"
FRONTEND_LEASES_FILE = GUARD_DIR / "human_acceptance_leases.json"
PF_BACKENDS_FILE = GUARD_DIR / "pf_backends.json"
PROXY_BACKUPS_FILE = GUARD_DIR / "proxy_backups.json"
MAX_LOG_BYTES = 1024 * 1024

DEFAULT_MAX_HEAVY = 3
AUTO_TEST_IDLE_SEC = 25 * 60  # 25 minutes during slot check

HEAVY_FRONTEND_MARKERS = (
    "react-app-rewired",
    "vue-cli-service",
    "webpack-dev-server",
    "craco",
    "senguo-pf-easy-mobile",
    "senguo-pf-manage-frontend",
    "pf-cashier-web",
)

FRONTEND_DEV_MARKERS = (
    *HEAVY_FRONTEND_MARKERS,
    "vite",
    "next dev",
    "nuxt dev",
    "prototype/server",
    "pf_micro_proxy.mjs",
)

BACKEND_DEV_MARKERS = (
    "pfsource/app.py",
    "pfsource/server.py",
    "app.py --debug",
    "app.py --port",
    "uvicorn",
    "flask run",
    "manage.py runserver",
)

WRAPPER_CMD_MARKERS = (
    "npm start",
    "npm run",
    "npm exec",
    "npx ",
    "pnpm ",
    "yarn ",
    "cross-env",
    "react-app-rewired",
    "vue-cli-service",
    "vite",
    "while true",
)

SAFE_NEVER_KILL_COMM = (
    "launchd",
    "WindowServer",
    "Antigravity",
    "language_server",
    "ChatGPT",
    "Codex",
    "codex",
    "Docker",
    "com.docker",
    "VirtualMachine",
    "mysqld",
    "redis-server",
    "mongod",
    "beam.smp",
    "Google Chrome",
    "iKuuuVPN",
    "Clash",
    "DingTalk",
    "WeChat",
    "login",
    "sshd",
)


def log_event(msg: str) -> None:
    try:
        GUARD_DIR.mkdir(parents=True, exist_ok=True)
        if LOG_FILE.exists() and LOG_FILE.stat().st_size > MAX_LOG_BYTES:
            lines = LOG_FILE.read_text(encoding="utf-8", errors="ignore").splitlines()[-500:]
            LOG_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
        ts = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with LOG_FILE.open("a", encoding="utf-8") as f:
            f.write(f"[{ts}] {msg}\n")
    except Exception:
        pass


def run_cmd(cmd: list[str], timeout: int = 10) -> str:
    try:
        proc = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=timeout,
        )
        return proc.stdout or ""
    except Exception:
        return ""


def infer_task_id(path_str: str) -> str:
    norm = os.path.abspath(path_str or "")
    m = re.search(r"[/\\]\.worktrees[/\\]([^/\\]+)(?:[/\\]|$)", norm)
    if m:
        return m.group(1)
    m_codex = re.search(r"[/\\]\.codex[/\\]worktrees[/\\]([^/\\]+)(?:[/\\]|$)", norm)
    if m_codex:
        return m_codex.group(1)
    return ""


def parse_etime_seconds(etime: str) -> int:
    """Parse ps etime format [[dd-]hh:]mm:ss to seconds."""
    s = etime.strip()
    days = 0
    if "-" in s:
        d_part, s = s.split("-", 1)
        days = int(d_part)
    parts = [int(p) for p in s.split(":")]
    if len(parts) == 3:
        h, m, sec = parts
    elif len(parts) == 2:
        h, m, sec = 0, parts[0], parts[1]
    elif len(parts) == 1:
        h, m, sec = 0, 0, parts[0]
    else:
        return 0
    return days * 86400 + h * 3600 + m * 60 + sec


def get_system_memory_summary() -> dict[str, Any]:
    swap_raw = run_cmd(["sysctl", "vm.swapusage"]).strip()
    swap_used_mb = 0.0
    swap_total_mb = 0.0
    m_used = re.search(r"used\s*=\s*([\d.]+)M", swap_raw)
    m_tot = re.search(r"total\s*=\s*([\d.]+)M", swap_raw)
    if m_used:
        swap_used_mb = float(m_used.group(1))
    if m_tot:
        swap_total_mb = float(m_tot.group(1))

    mp_raw = run_cmd(["memory_pressure"])
    free_pct = None
    m_free = re.search(r"System-wide memory free percentage:\s*(\d+)%", mp_raw)
    if m_free:
        free_pct = int(m_free.group(1))

    swap_pct = round((swap_used_mb / swap_total_mb) * 100.0, 1) if swap_total_mb > 0 else 0.0
    return {
        "swap_used_gb": round(swap_used_mb / 1024.0, 2),
        "swap_total_gb": round(swap_total_mb / 1024.0, 2),
        "swap_used_pct": swap_pct,
        "memory_free_pct": free_pct,
    }


def list_all_processes() -> dict[int, dict[str, Any]]:
    raw = run_cmd(["ps", "-axo", "pid=,ppid=,etime=,rss=,comm=,args="])
    procs: dict[int, dict[str, Any]] = {}
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 5)
        if len(parts) < 6:
            continue
        try:
            pid = int(parts[0])
            ppid = int(parts[1])
            etime_sec = parse_etime_seconds(parts[2])
            rss_mb = round(int(parts[3]) / 1024.0, 1)
        except ValueError:
            continue
        comm = parts[4]
        args = parts[5]
        procs[pid] = {
            "pid": pid,
            "ppid": ppid,
            "etime": parts[2],
            "etime_sec": etime_sec,
            "rss_mb": rss_mb,
            "comm": comm,
            "args": args,
        }
    return procs


def get_self_ancestry(procs: dict[int, dict[str, Any]]) -> set[int]:
    anc: set[int] = set()
    cur = os.getpid()
    while cur and cur not in anc:
        anc.add(cur)
        p = procs.get(cur)
        if not p:
            break
        cur = p["ppid"]
    return anc


def is_protected_process(p: dict[str, Any]) -> bool:
    comm = p.get("comm", "")
    args = p.get("args", "")
    for marker in SAFE_NEVER_KILL_COMM:
        if marker in comm or marker in args.split(" ", 1)[0]:
            return True
    return False


def is_restart_loop(p: dict[str, Any]) -> bool:
    args = p.get("args", "")
    if "while true" not in args and "while :" not in args:
        return False
    return any(m in args for m in FRONTEND_DEV_MARKERS + ("npm start", "npm run", "npx "))


def classify_dev_process(p: dict[str, Any]) -> str | None:
    """Return 'loop' | 'heavy_frontend' | 'frontend' | 'backend' | None."""
    if is_protected_process(p):
        return None
    args = p.get("args", "")
    if "dev_guard.py" in args or "task_worktree.py" in args or "pf_local_backend.py" in args:
        return None
    if is_restart_loop(p):
        return "loop"
    if any(m in args for m in HEAVY_FRONTEND_MARKERS):
        return "heavy_frontend"
    if any(m in args for m in FRONTEND_DEV_MARKERS):
        return "frontend"
    if any(m in args for m in BACKEND_DEV_MARKERS):
        return "backend"
    return None


def get_cwds_and_ports(pids: list[int]) -> tuple[dict[int, str], dict[int, list[int]], dict[int, int]]:
    cwds: dict[int, str] = {}
    listen_ports: dict[int, list[int]] = {}
    estab_counts: dict[int, int] = {}
    if not pids:
        return cwds, listen_ports, estab_counts

    pid_arg = ",".join(str(x) for x in pids)

    out_cwd = run_cmd(["lsof", "-a", "-p", pid_arg, "-d", "cwd", "-Fn"])
    cur_pid = None
    for line in out_cwd.splitlines():
        if line.startswith("p"):
            try:
                cur_pid = int(line[1:])
            except ValueError:
                cur_pid = None
        elif line.startswith("n") and cur_pid is not None:
            cwds[cur_pid] = line[1:]

    out_net = run_cmd(["lsof", "-nP", "-a", "-p", pid_arg, "-iTCP"])
    for line in out_net.splitlines()[1:]:
        parts = line.split()
        if len(parts) < 9:
            continue
        try:
            pid = int(parts[1])
        except ValueError:
            continue
        name_part = " ".join(parts[8:])
        if "(LISTEN)" in name_part:
            m = re.search(r":(\d+)\s*\(LISTEN\)", name_part)
            if m:
                port = int(m.group(1))
                listen_ports.setdefault(pid, [])
                if port not in listen_ports[pid]:
                    listen_ports[pid].append(port)
        elif "(ESTABLISHED)" in name_part:
            estab_counts[pid] = estab_counts.get(pid, 0) + 1

    return cwds, listen_ports, estab_counts


def is_tcp_port_in_use(port: int) -> bool:
    if port <= 0:
        return False
    out = run_cmd(["lsof", f"-tiTCP:{port}", "-sTCP:LISTEN"]).strip()
    return bool(out)


def allocate_free_port(preferred_port: int, reserved_skip: set[int] | None = None, max_scan: int = 80) -> int:
    """Return preferred_port if free, otherwise scan upward for the first free TCP port."""
    skip = reserved_skip or set()
    cand = preferred_port
    for _ in range(max_scan):
        if cand not in skip and not is_tcp_port_in_use(cand):
            return cand
        cand += 1
    raise RuntimeError(f"Unable to find free TCP port starting from {preferred_port}")


def get_top_mem_map(pids: list[int]) -> dict[int, float]:
    """Fetch macOS phys_footprint (MB) from `top -l 1` for accurate memory visibility."""
    mem_map: dict[int, float] = {}
    if not pids:
        return mem_map
    pid_set = set(pids)
    raw = run_cmd(["top", "-l", "1", "-o", "mem", "-n", "120", "-stats", "pid,mem"], timeout=12)
    for line in raw.splitlines():
        parts = line.strip().split()
        if len(parts) != 2 or not parts[0].isdigit():
            continue
        pid = int(parts[0])
        if pid not in pid_set:
            continue
        val = parts[1].rstrip("+-")
        try:
            if val.endswith("G"):
                mem_map[pid] = round(float(val[:-1]) * 1024.0, 1)
            elif val.endswith("M"):
                mem_map[pid] = round(float(val[:-1]), 1)
            elif val.endswith("K"):
                mem_map[pid] = round(float(val[:-1]) / 1024.0, 1)
            elif val.endswith("B"):
                mem_map[pid] = round(float(val[:-1]) / (1024.0 * 1024.0), 2)
        except ValueError:
            pass
    return mem_map


def collect_dev_services() -> tuple[dict[int, dict[str, Any]], list[dict[str, Any]]]:
    procs = list_all_processes()
    self_anc = get_self_ancestry(procs)

    matched: list[dict[str, Any]] = []
    for pid, p in procs.items():
        if pid in self_anc:
            continue
        kind = classify_dev_process(p)
        if not kind:
            continue
        item = dict(p)
        item["kind"] = kind
        matched.append(item)

    pids = [m["pid"] for m in matched]
    cwds, listen_ports, estab_counts = get_cwds_and_ports(pids)
    mem_map = get_top_mem_map(pids)
    matched_pids = set(pids)

    for m in matched:
        pid = m["pid"]
        cwd = cwds.get(pid, "")
        m["cwd"] = cwd
        m["cwd_exists"] = os.path.isdir(cwd) if cwd else True
        m["ports"] = sorted(listen_ports.get(pid, []))
        m["estab"] = estab_counts.get(pid, 0)
        m["mem_mb"] = mem_map.get(pid, m["rss_mb"])

        root = pid
        cur = m["ppid"]
        visited = {pid}
        while cur and cur not in visited and cur in procs:
            visited.add(cur)
            parent = procs[cur]
            if is_protected_process(parent):
                break
            if cur in matched_pids or any(w in parent["args"] for w in WRAPPER_CMD_MARKERS):
                root = cur
                cur = parent["ppid"]
            else:
                break
        m["root_pid"] = root

    groups: dict[int, list[dict[str, Any]]] = {}
    for m in matched:
        groups.setdefault(m["root_pid"], []).append(m)

    services: list[dict[str, Any]] = []
    for root_pid, members in groups.items():
        members_sorted = sorted(
            members,
            key=lambda x: (1 if x["ports"] else 0, x["mem_mb"]),
            reverse=True,
        )
        primary = members_sorted[0]
        all_ports = sorted({pt for x in members for pt in x["ports"]})
        total_estab = sum(x["estab"] for x in members)
        total_mem_mb = round(sum(x["mem_mb"] for x in members), 1)
        any_loop = any(x["kind"] == "loop" for x in members)
        any_heavy = any(x["kind"] == "heavy_frontend" for x in members)
        any_frontend = any(x["kind"] in ("heavy_frontend", "frontend") for x in members)
        cwd = primary["cwd"] or next((x["cwd"] for x in members if x["cwd"]), "")
        cwd_exists = os.path.isdir(cwd) if cwd else True
        if any_loop:
            kind = "loop"
        elif any_heavy:
            kind = "heavy_frontend"
        elif any_frontend:
            kind = "frontend"
        else:
            kind = "backend"

        tree_pids = collect_subtree(root_pid, procs, self_anc)
        services.append(
            {
                "root_pid": root_pid,
                "primary_pid": primary["pid"],
                "pids": sorted(tree_pids),
                "kind": kind,
                "ports": all_ports,
                "estab": total_estab,
                "mem_mb": total_mem_mb,
                "etime": primary["etime"],
                "etime_sec": max(x["etime_sec"] for x in members),
                "cwd": cwd,
                "cwd_exists": cwd_exists,
                "task_id": infer_task_id(cwd) or infer_task_id(primary["args"]),
                "args": primary["args"][:180],
            }
        )

    services.sort(key=lambda s: s["mem_mb"], reverse=True)
    return procs, services


def collect_subtree(root_pid: int, procs: dict[int, dict[str, Any]], self_anc: set[int]) -> set[int]:
    children_map: dict[int, list[int]] = {}
    for pid, p in procs.items():
        children_map.setdefault(p["ppid"], []).append(pid)

    result: set[int] = set()
    stack = [root_pid]
    while stack:
        cur = stack.pop()
        if cur in result or cur in self_anc:
            continue
        p = procs.get(cur)
        if not p or is_protected_process(p):
            continue
        result.add(cur)
        for ch in children_map.get(cur, []):
            stack.append(ch)
    return result


def kill_pids(pids: list[int], dry_run: bool = False) -> list[int]:
    targets = sorted(set(pids))
    if not targets:
        return []
    if dry_run:
        return targets

    for pid in targets:
        try:
            os.kill(pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            pass

    deadline = time.time() + 2.0
    alive = set(targets)
    while alive and time.time() < deadline:
        time.sleep(0.2)
        still = set()
        for pid in alive:
            try:
                os.kill(pid, 0)
                still.add(pid)
            except (ProcessLookupError, PermissionError):
                pass
        alive = still

    for pid in alive:
        try:
            os.kill(pid, signal.SIGKILL)
        except Exception:
            pass
    return targets


def format_duration(sec: int) -> str:
    if sec >= 86400:
        return f"{sec // 86400}d{(sec % 86400) // 3600}h"
    if sec >= 3600:
        return f"{sec // 3600}h{(sec % 3600) // 60}m"
    return f"{sec // 60}m"


# ---------------------------------------------------------------------------
# Proxy Backup & Zero-Intrusion Multi-Repo Proxy Binding
# ---------------------------------------------------------------------------


def _load_proxy_backups() -> dict[str, dict[str, Any]]:
    if not PROXY_BACKUPS_FILE.is_file():
        return {}
    try:
        raw = json.loads(PROXY_BACKUPS_FILE.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


def _save_proxy_backups(data: dict[str, dict[str, Any]]) -> None:
    GUARD_DIR.mkdir(parents=True, exist_ok=True)
    tmp = PROXY_BACKUPS_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, PROXY_BACKUPS_FILE)


def _snapshot_file_once(entry: dict[str, Any], target_dir: str, rel_path: str) -> None:
    files = entry.setdefault("files", {})
    if rel_path in files:
        # Never overwrite original backup with our generated temporary file!
        return
    abs_p = Path(target_dir) / rel_path
    if abs_p.is_file():
        files[rel_path] = {"existed": True, "content": abs_p.read_text(encoding="utf-8", errors="ignore")}
    else:
        files[rel_path] = {"existed": False, "content": ""}


def get_recorded_proxy_binding(target_dir: str) -> dict[str, Any] | None:
    real_dir = os.path.realpath(target_dir)
    return _load_proxy_backups().get(real_dir)


def detect_repo_proxy_kind(target_dir: str) -> str:
    p = Path(target_dir)
    bak = p / "src" / "setupProxy-bak.js"
    if bak.is_file():
        txt = bak.read_text(encoding="utf-8", errors="ignore")
        if "createProxyMiddleware" in txt or "'/proxy'" in txt or '"/proxy"' in txt:
            return "pf-cashier-web"
        return "senguo-pf-easy-mobile"
    if (p / "dev_config" / "default.json").is_file() and (p / "vue.config.js").is_file():
        return "senguo-pf-manage-frontend"
    vite_cfg = p / "vite.config.ts"
    if vite_cfg.is_file() and "vite.proxy.config" in vite_cfg.read_text(encoding="utf-8", errors="ignore"):
        return "pf-mproducer-supplier"
    name = p.name
    if name in ("senguo-pf-easy-mobile", "pf-cashier-web", "senguo-pf-manage-frontend", "pf-mproducer-supplier"):
        return name
    return "generic"


def default_preferred_port(target_dir: str, framework: str) -> int:
    repo_kind = detect_repo_proxy_kind(target_dir)
    if repo_kind == "senguo-pf-easy-mobile":
        return 3029
    if repo_kind == "senguo-pf-manage-frontend":
        return 8095
    if repo_kind == "pf-cashier-web":
        return 3000
    if repo_kind == "pf-mproducer-supplier":
        return 3009
    if framework == "cra-rewired":
        return 3000
    return 0


def apply_frontend_proxy_binding(
    target_dir: str,
    allocated_port: int,
    backend_target: str | None = None,
    qiankun_url: str | None = None,
) -> dict[str, Any]:
    """Idempotently write gitignored proxy config for target_dir with automatic first-touch backup."""
    real_dir = os.path.realpath(target_dir)
    repo_kind = detect_repo_proxy_kind(real_dir)
    backups = _load_proxy_backups()
    entry = backups.get(real_dir) or {"dir": real_dir, "repo_kind": repo_kind, "files": {}}

    touched: list[str] = []
    if repo_kind == "senguo-pf-easy-mobile" and backend_target:
        rel = "src/setupProxy.js"
        _snapshot_file_once(entry, real_dir, rel)
        content = (
            "const proxy = require('http-proxy-middleware');\n\n"
            f"const PROXY_TARGET_ADDRESS = {json.dumps(backend_target)};\n"
            "const TEST_ENV_TARGET_ADDRESS = 'https://pftest.senguo.me';\n\n"
            "module.exports = function(app) {\n"
            "\tapp.use(\n"
            "\t\t'/public/producer-v1', proxy({\n"
            "\t\t\ttarget: TEST_ENV_TARGET_ADDRESS,\n"
            "\t\t\tchangeOrigin: true,\n"
            "\t\t\tpathRewrite: {\n"
            "\t\t\t\t'^/public': ''\n"
            "\t\t\t}\n"
            "\t\t}),\n"
            "\t);\n"
            "\tapp.use(\n"
            "\t\t'/public', proxy({\n"
            "\t\t\ttarget: PROXY_TARGET_ADDRESS,\n"
            "\t\t\tchangeOrigin: true,\n"
            "\t\t\tpathRewrite: {\n"
            "\t\t\t\t'^/public': '/'\n"
            "\t\t\t}\n"
            "\t\t}),\n"
            "\t);\n"
            "};\n\n"
            "module.exports.PROXY_TARGET_ADDRESS = PROXY_TARGET_ADDRESS;\n"
        )
        dst = Path(real_dir) / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_text(content, encoding="utf-8")
        entry["backend_target"] = backend_target
        touched.append(rel)

    elif repo_kind == "pf-cashier-web" and backend_target:
        rel = "src/setupProxy.js"
        _snapshot_file_once(entry, real_dir, rel)
        content = (
            "const { createProxyMiddleware } = require('http-proxy-middleware');\n\n"
            f"const PROXY_TARGET_ADDRESS = {json.dumps(backend_target)};\n\n"
            "module.exports = function(app) {\n"
            "    app.use(createProxyMiddleware(\n"
            "        '/proxy', {\n"
            "            target: PROXY_TARGET_ADDRESS,\n"
            "            changeOrigin: true,\n"
            "            pathRewrite: {\n"
            "                '^/proxy': '/'\n"
            "            }\n"
            "        }\n"
            "    ));\n"
            "};\n\n"
            "module.exports.PROXY_TARGET_ADDRESS = PROXY_TARGET_ADDRESS;\n"
        )
        dst = Path(real_dir) / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_text(content, encoding="utf-8")
        entry["backend_target"] = backend_target
        touched.append(rel)

    elif repo_kind == "senguo-pf-manage-frontend" and (backend_target or allocated_port):
        rel = "dev_config/settings.json"
        dst = Path(real_dir) / rel
        cur_cfg: dict[str, Any] = {}
        if dst.is_file():
            try:
                cur_cfg = json.loads(dst.read_text(encoding="utf-8"))
            except Exception:
                cur_cfg = {}
        need_port_update = bool(allocated_port and cur_cfg.get("DEV_PORT") != allocated_port)
        need_target_update = bool(backend_target and cur_cfg.get("PROXY_TARGET_ADDRESS") != backend_target)
        if need_port_update or need_target_update or not dst.is_file():
            _snapshot_file_once(entry, real_dir, rel)
            cur_cfg.setdefault("SERVER_HOST", "pfzone.senguo.me")
            if allocated_port:
                cur_cfg["DEV_PORT"] = allocated_port
            if backend_target:
                cur_cfg["PROXY_TARGET_ADDRESS"] = backend_target
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_text(json.dumps(cur_cfg, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            touched.append(rel)
        if backend_target:
            entry["backend_target"] = backend_target

    elif repo_kind == "pf-mproducer-supplier" and backend_target:
        rel = "vite.proxy.config.mjs"
        _snapshot_file_once(entry, real_dir, rel)
        content = f"export default {{\n\tproxyTargetAddress: {json.dumps(backend_target)},\n}}\n"
        (Path(real_dir) / rel).write_text(content, encoding="utf-8")
        entry["backend_target"] = backend_target
        touched.append(rel)

    if qiankun_url and repo_kind == "senguo-pf-manage-frontend":
        rel_env = ".env.development.local"
        _snapshot_file_once(entry, real_dir, rel_env)
        env_p = Path(real_dir) / rel_env
        existing_lines = env_p.read_text(encoding="utf-8", errors="ignore").splitlines() if env_p.is_file() else []
        kept_lines = [ln for ln in existing_lines if not ln.strip().startswith("VUE_APP_QIANKUNURL")]
        kept_lines.append(f"VUE_APP_QIANKUNURL = '{qiankun_url}'")
        env_p.write_text("\n".join(kept_lines) + "\n", encoding="utf-8")
        entry["qiankun_url"] = qiankun_url
        touched.append(rel_env)

    if allocated_port:
        entry["port"] = allocated_port

    if entry.get("files"):
        backups[real_dir] = entry
        _save_proxy_backups(backups)

    return {"repo_kind": repo_kind, "backend_target": entry.get("backend_target"), "touched_files": touched}


def restore_proxy_backups_under(target_dir: str) -> list[str]:
    """Restore any backed-up gitignored proxy configs matching target_dir or its subdirectories."""
    real_target = os.path.realpath(target_dir)
    backups = _load_proxy_backups()
    if not backups:
        return []
    restored: list[str] = []
    remaining: dict[str, dict[str, Any]] = {}
    for bdir, entry in backups.items():
        if bdir == real_target or bdir.startswith(real_target + os.sep):
            if os.path.isdir(bdir):
                for rel, snap in (entry.get("files") or {}).items():
                    abs_f = Path(bdir) / rel
                    try:
                        if snap.get("existed"):
                            abs_f.parent.mkdir(parents=True, exist_ok=True)
                            abs_f.write_text(snap.get("content", ""), encoding="utf-8")
                        elif abs_f.exists():
                            abs_f.unlink()
                        restored.append(str(abs_f))
                    except Exception:
                        pass
        else:
            remaining[bdir] = entry
    _save_proxy_backups(remaining)
    return restored


def _purge_dead_pf_backends_registry() -> None:
    """Sync pf_backends.json if any backend processes were stopped via dev_guard."""
    if not PF_BACKENDS_FILE.is_file():
        return
    try:
        raw = json.loads(PF_BACKENDS_FILE.read_text(encoding="utf-8"))
        entries = raw.get("backends") if isinstance(raw, dict) else None
        if not isinstance(entries, dict):
            return
        changed = False
        kept: dict[str, Any] = {}
        for pt_str, meta in entries.items():
            if str(pt_str).isdigit() and is_tcp_port_in_use(int(pt_str)):
                kept[pt_str] = meta
            else:
                changed = True
        if changed:
            raw["backends"] = kept
            raw["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            PF_BACKENDS_FILE.write_text(json.dumps(raw, ensure_ascii=False, indent=2), encoding="utf-8")
            legacy_8897 = Path("/tmp/pf_local_backend_8897.meta.json")
            if "8897" not in kept and legacy_8897.is_file():
                legacy_8897.unlink()
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Human Acceptance Leases & Protection
# ---------------------------------------------------------------------------


def _record_frontend_human_lease(target_dir: str, lease_minutes: int = 120) -> None:
    real_dir = os.path.realpath(target_dir)
    now_ep = time.time()
    until_ep = now_ep + max(1, int(lease_minutes)) * 60
    task_id = infer_task_id(real_dir)
    GUARD_DIR.mkdir(parents=True, exist_ok=True)
    leases: dict[str, Any] = {}
    if FRONTEND_LEASES_FILE.is_file():
        try:
            raw = json.loads(FRONTEND_LEASES_FILE.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                # Keep unexpired or recently expired (< 6h) so prune knows human history
                leases = {
                    k: v
                    for k, v in raw.items()
                    if isinstance(v, dict) and float(v.get("lease_until_epoch") or 0) > (now_ep - 6 * 3600)
                }
        except Exception:
            leases = {}
    leases[real_dir] = {
        "dir": real_dir,
        "task_id": task_id,
        "lease_mode": "human_acceptance",
        "lease_until_epoch": until_ep,
    }
    try:
        FRONTEND_LEASES_FILE.write_text(json.dumps(leases, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


def _release_frontend_human_lease(target_dir: str) -> None:
    if not FRONTEND_LEASES_FILE.is_file():
        return
    real_dir = os.path.realpath(target_dir)
    try:
        raw = json.loads(FRONTEND_LEASES_FILE.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return
        kept = {
            k: v
            for k, v in raw.items()
            if not (k == real_dir or k.startswith(real_dir + os.sep) or real_dir.startswith(k + os.sep))
        }
        FRONTEND_LEASES_FILE.write_text(json.dumps(kept, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


def _active_human_acceptance_targets() -> tuple[set[str], set[str]]:
    now_ep = time.time()
    tasks: set[str] = set()
    dirs: set[str] = set()

    # 1. Multi-port pf_backends.json registry
    if PF_BACKENDS_FILE.is_file():
        try:
            raw = json.loads(PF_BACKENDS_FILE.read_text(encoding="utf-8"))
            entries = raw.get("backends", {}) if isinstance(raw, dict) else {}
            if isinstance(entries, dict):
                for meta in entries.values():
                    if (
                        isinstance(meta, dict)
                        and meta.get("lease_mode") == "human_acceptance"
                        and float(meta.get("lease_until_epoch") or 0) > now_ep
                    ):
                        tid = str(meta.get("task_id") or "").strip()
                        if tid:
                            tasks.add(tid)
                        bdir = str(meta.get("backend_dir") or "").strip()
                        if bdir and os.path.exists(bdir):
                            dirs.add(os.path.realpath(bdir))
        except Exception:
            pass

    # 2. Legacy singleton backend meta files
    for meta_file in (
        Path("/tmp/pf_local_backend_8897.meta.json"),
        Path.home() / ".local" / "state" / "pf-backend-local" / "runtime_owner.json",
    ):
        if not meta_file.is_file():
            continue
        try:
            meta = json.loads(meta_file.read_text(encoding="utf-8"))
            if meta.get("lease_mode") == "human_acceptance" and float(meta.get("lease_until_epoch") or 0) > now_ep:
                tid = str(meta.get("task_id") or "").strip()
                if tid:
                    tasks.add(tid)
                bdir = str(meta.get("backend_dir") or "").strip()
                if bdir and os.path.exists(bdir):
                    dirs.add(os.path.realpath(bdir))
        except Exception:
            pass

    # 3. Frontend human acceptance leases
    if FRONTEND_LEASES_FILE.is_file():
        try:
            leases = json.loads(FRONTEND_LEASES_FILE.read_text(encoding="utf-8"))
            if isinstance(leases, dict):
                for entry in leases.values():
                    if isinstance(entry, dict) and float(entry.get("lease_until_epoch") or 0) > now_ep:
                        tid = str(entry.get("task_id") or "").strip()
                        if tid:
                            tasks.add(tid)
                        ldir = str(entry.get("dir") or "").strip()
                        if ldir:
                            dirs.add(ldir)
        except Exception:
            pass
    return tasks, dirs


def _was_ever_human_acceptance_dir(cwd_real: str) -> bool:
    if not cwd_real or not FRONTEND_LEASES_FILE.is_file():
        return False
    try:
        leases = json.loads(FRONTEND_LEASES_FILE.read_text(encoding="utf-8"))
        if isinstance(leases, dict):
            return any(cwd_real == d or cwd_real.startswith(d + os.sep) for d in leases.keys())
    except Exception:
        pass
    return False


def _is_human_acceptance_protected(cwd_real: str, protected_tasks: set[str], protected_dirs: set[str]) -> bool:
    if not cwd_real:
        return False
    for d in protected_dirs:
        if cwd_real == d or cwd_real.startswith(d + os.sep) or d.startswith(cwd_real + os.sep):
            return True
    for tid in protected_tasks:
        base_tid = re.sub(r"^([A-Z]+-\d+).*$", r"\1", tid)
        if f"/{tid}/" in cwd_real or (base_tid and (f"/{base_tid}/" in cwd_real or f"/{base_tid}-" in cwd_real)):
            return True
    return False


# ---------------------------------------------------------------------------
# Subcommands
# ---------------------------------------------------------------------------


def cmd_status(args: argparse.Namespace) -> int:
    sys_mem = get_system_memory_summary()
    _, services = collect_dev_services()
    protected_tasks, protected_dirs = _active_human_acceptance_targets()
    proxy_backups = _load_proxy_backups()

    for s in services:
        s_real = os.path.realpath(s["cwd"]) if s["cwd"] and os.path.exists(s["cwd"]) else s["cwd"]
        # For pfsource backend cwd, map to parent pf-backend dir
        norm_dir = os.path.dirname(s_real) if os.path.basename(s_real) == "pfsource" else s_real
        s["lease"] = "human_accept" if _is_human_acceptance_protected(norm_dir, protected_tasks, protected_dirs) else "auto_test"
        pb = proxy_backups.get(s_real)
        s["backend_target"] = pb.get("backend_target") if pb else None

    payload = {"system": sys_mem, "services": services}
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    print(
        f"System: Swap {sys_mem['swap_used_gb']}/{sys_mem['swap_total_gb']} GB ({sys_mem['swap_used_pct']}%) | "
        f"Memory Free: {sys_mem['memory_free_pct']}%"
    )
    if not services:
        print("No local dev servers detected.")
        return 0

    print(
        f"{'ROOT':>6} {'KIND':<14} {'MEM(MB)':>8} {'UPTIME':>7} {'PORTS':<12} "
        f"{'ESTAB':>5} {'LEASE':<12} {'TASK':<14} {'PROXY/DIR'}"
    )
    for s in services:
        ports_str = ",".join(str(p) for p in s["ports"]) or "-"
        cwd_tag = "" if s["cwd_exists"] else "[DEAD!] "
        proxy_tag = f"-> {s['backend_target']} | " if s.get("backend_target") else ""
        task_str = (s.get("task_id") or "-")[:14]
        print(
            f"{s['root_pid']:>6} {s['kind']:<14} {s['mem_mb']:>8.1f} "
            f"{format_duration(s['etime_sec']):>7} {ports_str:<12} {s['estab']:>5} "
            f"{s['lease']:<12} {task_str:<14} {cwd_tag}{proxy_tag}{s['cwd']}"
        )
    return 0


def cmd_prune(args: argparse.Namespace) -> int:
    _, services = collect_dev_services()
    protected_tasks, protected_dirs = _active_human_acceptance_targets()
    human_expired_idle_sec = int(args.idle_hours * 3600)
    auto_idle_sec = int(args.auto_idle_minutes * 60)
    actions: list[dict[str, Any]] = []

    for s in services:
        s_real = os.path.realpath(s["cwd"]) if s["cwd"] and os.path.exists(s["cwd"]) else s["cwd"]
        is_protected = _is_human_acceptance_protected(s_real, protected_tasks, protected_dirs)
        reason = None

        if not s["cwd_exists"]:
            reason = "dead_worktree_cwd"
        elif s["kind"] == "loop":
            reason = "restart_loop_forbidden"
        elif not is_protected and s["kind"] in ("heavy_frontend", "frontend"):
            if s["estab"] == 0:
                was_human = _was_ever_human_acceptance_dir(s_real)
                if not was_human and auto_idle_sec > 0 and s["etime_sec"] >= auto_idle_sec:
                    reason = f"idle_auto_test_frontend_over_{int(args.auto_idle_minutes)}m"
                elif human_expired_idle_sec > 0 and s["etime_sec"] >= human_expired_idle_sec:
                    reason = f"idle_expired_frontend_over_{args.idle_hours}h"
            elif args.max_unprotected_hours > 0 and s["etime_sec"] >= int(args.max_unprotected_hours * 3600):
                reason = f"overnight_unprotected_frontend_over_{args.max_unprotected_hours}h"

        if reason:
            killed = kill_pids(s["pids"], dry_run=args.dry_run)
            restored = restore_proxy_backups_under(s_real) if (not args.dry_run and s_real) else []
            actions.append(
                {
                    "reason": reason,
                    "root_pid": s["root_pid"],
                    "ports": s["ports"],
                    "mem_mb": s["mem_mb"],
                    "cwd": s["cwd"],
                    "pids": killed,
                    "restored_configs": restored,
                    "dry_run": args.dry_run,
                }
            )
            if not args.dry_run:
                log_event(
                    f"prune reason={reason} root={s['root_pid']} ports={s['ports']} "
                    f"mem_mb={s['mem_mb']} cwd={s['cwd']} killed={killed}"
                )

    if actions and not args.dry_run:
        _purge_dead_pf_backends_registry()

    result = {
        "action": "prune",
        "dry_run": args.dry_run,
        "cleaned_count": len(actions),
        "cleaned": actions,
        "system": get_system_memory_summary(),
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def _enforce_heavy_slot_limit(
    keep_dir: str,
    max_heavy: int,
    req_lease_mode: str = "auto_test",
    force: bool = False,
    dry_run: bool = False,
) -> tuple[bool, list[dict[str, Any]], dict[str, Any] | None]:
    """Prune zombies & idle auto_test frontends, then enforce hard heavy-frontend cap without over-provisioning."""
    _, services = collect_dev_services()
    protected_tasks, protected_dirs = _active_human_acceptance_targets()
    sys_mem = get_system_memory_summary()

    # Dynamic memory emergency cap on extreme swap/RAM pressure
    eff_max_heavy = max_heavy
    if (
        not force
        and req_lease_mode != "human_acceptance"
        and sys_mem.get("memory_free_pct") is not None
        and sys_mem["memory_free_pct"] < 12
        and sys_mem["swap_used_pct"] >= 88.0
    ):
        eff_max_heavy = min(max_heavy, 2)

    cleaned: list[dict[str, Any]] = []
    remaining: list[dict[str, Any]] = []

    for s in services:
        s_real = os.path.realpath(s["cwd"]) if s["cwd"] and os.path.exists(s["cwd"]) else s["cwd"]
        is_same_keep = bool(keep_dir and s_real and (s_real == keep_dir or s_real.startswith(keep_dir + os.sep)))
        is_protected = _is_human_acceptance_protected(s_real, protected_tasks, protected_dirs)

        reason = None
        if not s["cwd_exists"]:
            reason = "dead_worktree_cwd"
        elif s["kind"] == "loop":
            reason = "restart_loop_forbidden"
        elif (
            not is_same_keep
            and not is_protected
            and not _was_ever_human_acceptance_dir(s_real)
            and s["kind"] == "heavy_frontend"
            and s["estab"] == 0
            and s["etime_sec"] >= AUTO_TEST_IDLE_SEC
        ):
            reason = "idle_auto_test_over_25m"

        if reason:
            killed = kill_pids(s["pids"], dry_run=dry_run)
            if not dry_run and s_real:
                restore_proxy_backups_under(s_real)
            cleaned.append(
                {
                    "reason": reason,
                    "root_pid": s["root_pid"],
                    "ports": s["ports"],
                    "mem_mb": s["mem_mb"],
                    "cwd": s["cwd"],
                    "pids": killed,
                }
            )
            if not dry_run:
                log_event(f"slot-clean:{reason} root={s['root_pid']} cwd={s['cwd']} killed={killed}")
        else:
            remaining.append(s)

    heavy = [s for s in remaining if s["kind"] == "heavy_frontend"]
    already_running_keep = False
    other_heavy: list[dict[str, Any]] = []
    evictable: list[dict[str, Any]] = []
    protected_heavy: list[dict[str, Any]] = []

    for s in heavy:
        s_real = os.path.realpath(s["cwd"]) if s["cwd"] and os.path.exists(s["cwd"]) else s["cwd"]
        if keep_dir and s_real and (s_real == keep_dir or s_real.startswith(keep_dir + os.sep)):
            already_running_keep = True
            continue
        other_heavy.append(s)
        if _is_human_acceptance_protected(s_real, protected_tasks, protected_dirs):
            protected_heavy.append(s)
        else:
            evictable.append(s)

    allowed_other = eff_max_heavy if already_running_keep else max(0, eff_max_heavy - 1)
    if len(other_heavy) > allowed_other:
        needed = len(other_heavy) - allowed_other
        evictable.sort(key=lambda s: (0 if s["estab"] == 0 else 1, -s["etime_sec"]))
        to_evict = evictable[:needed]
        for s in to_evict:
            s_real = os.path.realpath(s["cwd"]) if s["cwd"] and os.path.exists(s["cwd"]) else s["cwd"]
            killed = kill_pids(s["pids"], dry_run=dry_run)
            if not dry_run and s_real:
                restore_proxy_backups_under(s_real)
            cleaned.append(
                {
                    "reason": f"heavy_slot_limit_{eff_max_heavy}",
                    "root_pid": s["root_pid"],
                    "ports": s["ports"],
                    "mem_mb": s["mem_mb"],
                    "cwd": s["cwd"],
                    "pids": killed,
                }
            )
            if not dry_run:
                log_event(
                    f"ensure-slot:evict root={s['root_pid']} ports={s['ports']} "
                    f"mem_mb={s['mem_mb']} cwd={s['cwd']} killed={killed}"
                )

        remaining_other_count = len(other_heavy) - len(to_evict)
        if remaining_other_count > allowed_other and not force:
            err_payload = {
                "ok": False,
                "error": "HEAVY_SLOT_EXHAUSTED",
                "max_heavy": eff_max_heavy,
                "active_protected_count": len(protected_heavy),
                "active_protected": [
                    {
                        "task_id": p.get("task_id") or "",
                        "ports": p.get("ports"),
                        "mem_mb": p.get("mem_mb"),
                        "cwd": p.get("cwd"),
                    }
                    for p in protected_heavy
                ],
                "system": sys_mem,
                "hint": (
                    f"当前已有 {len(protected_heavy)} 个正在人工验收的重型前端受保护运行（槽位上限 {eff_max_heavy}），"
                    "为防止 24GB 内存/Swap 打爆，已拒绝超发启动新重型前端；请先完成并停止其中一个验收前端（dev_guard.py kill-dir），或显式传 --force。"
                ),
            }
            return False, cleaned, err_payload

    return True, cleaned, None


def cmd_ensure_slot(args: argparse.Namespace) -> int:
    keep_dir = os.path.realpath(args.keep_dir) if args.keep_dir else ""
    ok, cleaned, err_payload = _enforce_heavy_slot_limit(
        keep_dir=keep_dir,
        max_heavy=args.max_heavy,
        req_lease_mode="auto_test",
        force=args.force,
        dry_run=args.dry_run,
    )
    if not ok and err_payload:
        print(json.dumps(err_payload, ensure_ascii=False, indent=2))
        return 3
    result = {
        "action": "ensure-slot",
        "ok": True,
        "max_heavy": args.max_heavy,
        "dry_run": args.dry_run,
        "cleaned_count": len(cleaned),
        "cleaned": cleaned,
        "system": get_system_memory_summary(),
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def cmd_kill_dir(args: argparse.Namespace) -> int:
    target = os.path.realpath(os.path.expanduser(args.dir))
    procs = list_all_processes()
    self_anc = get_self_ancestry(procs)

    cand_pids = [pid for pid, p in procs.items() if pid not in self_anc and not is_protected_process(p)]
    cwds, listen_ports, _ = get_cwds_and_ports(cand_pids)

    roots_to_kill: set[int] = set()
    killed_ports: set[int] = set()
    for pid in cand_pids:
        p = procs[pid]
        if "dev_guard.py" in p["args"] or "task_worktree.py" in p["args"] or "pf_local_backend.py" in p["args"]:
            continue
        # Do not kill shared celery worker unless explicitly stopped via pf_local_backend.py --stop-celery
        if "celery_asyn_work_yy" in p["args"] and os.path.isdir(target):
            continue
        cwd = cwds.get(pid, "")
        cwd_real = os.path.realpath(cwd) if cwd and os.path.exists(cwd) else cwd
        in_cwd = bool(cwd_real and (cwd_real == target or cwd_real.startswith(target + os.sep)))
        in_args = target in p["args"] or args.dir in p["args"]
        if in_cwd or in_args:
            if p["comm"] == "git" or p["args"].startswith("git "):
                continue
            roots_to_kill.add(pid)
            for pt in listen_ports.get(pid, []):
                killed_ports.add(pt)

    # Also find any paired pf_micro_proxy bound to a killed manage-port
    if killed_ports:
        for pid in cand_pids:
            p = procs[pid]
            if "pf_micro_proxy.mjs" in p["args"]:
                for kpt in killed_ports:
                    if f"--manage-port {kpt}" in p["args"]:
                        roots_to_kill.add(pid)

    all_pids: set[int] = set()
    for r in roots_to_kill:
        all_pids.update(collect_subtree(r, procs, self_anc))

    killed = kill_pids(sorted(all_pids), dry_run=args.dry_run)
    restored: list[str] = []
    if not args.dry_run:
        _release_frontend_human_lease(target)
        restored = restore_proxy_backups_under(target)
        _purge_dead_pf_backends_registry()
    if (killed or restored) and not args.dry_run:
        log_event(f"kill-dir dir={target} killed={killed} restored={restored}")

    print(
        json.dumps(
            {
                "action": "kill-dir",
                "dir": target,
                "dry_run": args.dry_run,
                "killed_pids": killed,
                "restored_configs": restored,
            },
            ensure_ascii=False,
        )
    )
    return 0


def cmd_stop(args: argparse.Namespace) -> int:
    _, services = collect_dev_services()
    stopped: list[dict[str, Any]] = []
    for s in services:
        hit = False
        if args.port and args.port in s["ports"]:
            hit = True
        if args.match and (args.match in s["cwd"] or args.match in s["args"]):
            hit = True
        if hit:
            s_real = os.path.realpath(s["cwd"]) if s["cwd"] and os.path.exists(s["cwd"]) else s["cwd"]
            killed = kill_pids(s["pids"], dry_run=args.dry_run)
            restored: list[str] = []
            if not args.dry_run and s_real:
                _release_frontend_human_lease(s_real)
                restored = restore_proxy_backups_under(s_real)
            stopped.append(
                {
                    "root_pid": s["root_pid"],
                    "ports": s["ports"],
                    "mem_mb": s["mem_mb"],
                    "cwd": s["cwd"],
                    "pids": killed,
                    "restored_configs": restored,
                }
            )
            if not args.dry_run:
                log_event(f"stop root={s['root_pid']} ports={s['ports']} cwd={s['cwd']} killed={killed}")

    if stopped and not args.dry_run:
        _purge_dead_pf_backends_registry()

    print(
        json.dumps(
            {
                "action": "stop",
                "dry_run": args.dry_run,
                "stopped_count": len(stopped),
                "stopped": stopped,
                "system": get_system_memory_summary(),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


def _http_probe(port: int, path: str = "/", timeout: float = 3.0) -> int:
    if not port:
        return 0
    norm_path = path if path.startswith("/") else f"/{path}"
    url = f"http://127.0.0.1:{port}{norm_path}"
    out = run_cmd(
        ["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", str(timeout), url],
        timeout=int(timeout) + 2,
    ).strip()
    return int(out) if out.isdigit() else 0


_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]")


def _check_log_compile_errors(log_path: str) -> tuple[bool, str]:
    """Inspect tail of bundler startup log to catch false-positive HTTP 200 on compile errors."""
    try:
        p = Path(log_path)
        if not p.exists():
            return False, ""
        data = p.read_bytes()[-32768:].decode("utf-8", errors="ignore")
    except Exception:
        return False, ""
    clean = _ANSI_RE.sub("", data)
    err_matches = list(re.finditer(r"(?:Failed to compile|Module build failed)", clean))
    if not err_matches:
        return False, ""
    last_err = err_matches[-1]
    ok_matches = list(re.finditer(r"(?:Compiled successfully|Compiled with \d+ warning|DONE\s+Compiled)", clean))
    if ok_matches and ok_matches[-1].start() > last_err.start():
        return False, ""
    tail_lines = [ln.strip() for ln in clean[last_err.start() :].splitlines() if ln.strip()][:12]
    return True, "\n".join(tail_lines)


def _verify_pf_micro_proxy(port: int, host: str, manage_port: int, upstream: str) -> dict[str, Any]:
    """Verify /cashierdesk/flow.html HTTP 200 and confirm chunk-common JS rewrote upstream domain."""
    import urllib.parse
    import urllib.request

    upstream_host = urllib.parse.urlparse(upstream).netloc or "pftest.senguo.me"
    expected_api = f"http://{host}:{manage_port}/proxy"
    flow_url = f"http://127.0.0.1:{port}/cashierdesk/flow.html"
    try:
        with urllib.request.urlopen(flow_url, timeout=6) as resp:
            code = getattr(resp, "status", 200)
            html = resp.read().decode("utf-8", errors="ignore")
    except Exception as exc:
        return {"ok": False, "http_code": 0, "error": f"flow.html probe failed: {exc}"}

    if code != 200:
        return {"ok": False, "http_code": code, "error": f"flow.html returned HTTP {code}"}

    m = re.search(r"(/cashierdesk/js/chunk-common\.[^\"'\s]+\.js(?:\?[^\"'\s]*)?)", html)
    if not m:
        return {"ok": False, "http_code": code, "error": "chunk-common JS reference not found in flow.html"}
    chunk_path = m.group(1)
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{chunk_path}", timeout=8) as resp:
            js_code = getattr(resp, "status", 200)
            js_body = resp.read().decode("utf-8", errors="ignore")
    except Exception as exc:
        return {"ok": False, "http_code": code, "chunk_js": chunk_path, "error": f"chunk JS fetch failed: {exc}"}

    upstream_leaks = js_body.count(upstream_host)
    proxy_refs = js_body.count(expected_api)
    ok = js_code == 200 and upstream_leaks == 0 and proxy_refs >= 1
    return {
        "ok": ok,
        "http_code": code,
        "chunk_js": chunk_path,
        "upstream_leaks": upstream_leaks,
        "proxy_refs": proxy_refs,
        "expected_api_base": expected_api,
    }


def cmd_start_pf_micro_proxy(args: argparse.Namespace) -> int:
    proxy_script = GUARD_DIR / "pf_micro_proxy.mjs"
    if not proxy_script.exists():
        print(json.dumps({"ok": False, "error": f"proxy script not found: {proxy_script}"}, ensure_ascii=False))
        return 1

    backend_url = f"http://127.0.0.1:{args.backend_port}" if args.backend_port else args.backend
    _, services = collect_dev_services()

    # Reuse existing micro-proxy already serving this exact manage_port & backend_url
    same_manage = [
        s
        for s in services
        if "pf_micro_proxy.mjs" in s["args"] and f"--manage-port {args.manage_port}" in s["args"]
    ]
    if same_manage and not args.restart:
        svc = same_manage[0]
        cur_port = svc["ports"][0] if svc["ports"] else args.port
        if f"--backend {backend_url}" in svc["args"]:
            check = _verify_pf_micro_proxy(cur_port, args.host, args.manage_port, args.upstream)
            if check.get("ok"):
                qiankun_url = f"http://{args.host}:{cur_port}/cashierdesk/flow.html"
                if args.manage_dir:
                    apply_frontend_proxy_binding(args.manage_dir, args.manage_port, qiankun_url=qiankun_url)
                res = {
                    "ok": True,
                    "action": "start-pf-micro-proxy",
                    "status": "reused",
                    "pid": svc["root_pid"],
                    "port": cur_port,
                    "manage_port": args.manage_port,
                    "backend": backend_url,
                    "qiankun_url": qiankun_url,
                    "mem_mb": svc["mem_mb"],
                    "rewrite_verified": True,
                    **check,
                }
                print(json.dumps(res, ensure_ascii=False, indent=2))
                return 0

    # Stop only micro-proxies belonging to THIS manage_port (never kill another task's micro-proxy!)
    for svc in same_manage:
        kill_pids(svc["pids"], dry_run=False)
        log_event(f"start-pf-micro-proxy:restart-stop root={svc['root_pid']} manage_port={args.manage_port}")
    if same_manage:
        time.sleep(0.4)

    # Auto-shift port if args.port (default 3031) is occupied by another task's micro-proxy or service
    target_port = allocate_free_port(args.port)
    qiankun_url = f"http://{args.host}:{target_port}/cashierdesk/flow.html"
    if args.manage_dir:
        apply_frontend_proxy_binding(args.manage_dir, args.manage_port, qiankun_url=qiankun_url)

    env = os.environ.copy()
    node_bin = _resolve_node_bin("v16.20.2")
    if node_bin:
        env["PATH"] = f"{node_bin}:{env.get('PATH', '')}"

    log_path = f"/tmp/dev_guard_pf_micro_proxy_{target_port}.log"
    cmd = [
        "node",
        str(proxy_script),
        "--port",
        str(target_port),
        "--manage-port",
        str(args.manage_port),
        "--host",
        args.host,
        "--upstream",
        args.upstream,
        "--backend",
        backend_url,
    ]
    log_fh = open(log_path, "wb")
    try:
        proc = subprocess.Popen(
            cmd,
            cwd=str(GUARD_DIR),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    finally:
        log_fh.close()

    deadline = time.time() + args.timeout
    last_check: dict[str, Any] = {"ok": False, "http_code": 0}
    while time.time() < deadline:
        if proc.poll() is not None:
            break
        last_check = _verify_pf_micro_proxy(target_port, args.host, args.manage_port, args.upstream)
        if last_check.get("ok"):
            break
        time.sleep(0.5)

    _, final_svcs = collect_dev_services()
    mem_mb = 0.0
    for s in final_svcs:
        if proc.pid in s["pids"] or target_port in s["ports"]:
            mem_mb = s["mem_mb"]
            break

    ok = bool(last_check.get("ok")) and proc.poll() is None
    log_event(
        f"start-pf-micro-proxy ok={ok} pid={proc.pid} port={target_port} "
        f"manage_port={args.manage_port} backend={backend_url} mem_mb={mem_mb}"
    )
    res = {
        "ok": ok,
        "action": "start-pf-micro-proxy",
        "status": "started" if ok else "failed",
        "pid": proc.pid,
        "port": target_port,
        "requested_port": args.port,
        "port_shifted": target_port != args.port,
        "manage_port": args.manage_port,
        "backend": backend_url,
        "qiankun_url": qiankun_url,
        "mem_mb": mem_mb,
        "log_file": log_path,
        "rewrite_verified": ok,
        **last_check,
    }
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if ok else 1


def _detect_frontend_framework(target_dir: str) -> str:
    pkg_path = Path(target_dir) / "package.json"
    if not pkg_path.exists():
        return "generic"
    try:
        pkg = json.loads(pkg_path.read_text(encoding="utf-8"))
    except Exception:
        return "generic"
    scripts = pkg.get("scripts") or {}
    deps = {**(pkg.get("dependencies") or {}), **(pkg.get("devDependencies") or {})}
    start_script = str(scripts.get("start") or "")
    serve_script = str(scripts.get("serve") or "")
    dev_script = str(scripts.get("dev") or "")
    if ("react-app-rewired" in start_script or "react-app-rewired" in deps) and (
        Path(target_dir) / "config-overrides.js"
    ).exists():
        return "cra-rewired"
    if "vue-cli-service" in serve_script or "@vue/cli-service" in deps:
        return "vue-cli"
    if "vite" in dev_script or "vite" in deps:
        return "vite"
    return "generic"


def _resolve_node_bin(preferred_version: str = "v16.20.2") -> str | None:
    if preferred_version:
        cand = Path.home() / ".nvm" / "versions" / "node" / preferred_version / "bin"
        if (cand / "node").exists():
            return str(cand)
    return None


def cmd_start_frontend(args: argparse.Namespace) -> int:
    GUARD_DIR.mkdir(parents=True, exist_ok=True)
    lock_path = GUARD_DIR / "frontend.lock"
    with lock_path.open("a+", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            return _cmd_start_frontend_locked(args)
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def _cmd_start_frontend_locked(args: argparse.Namespace) -> int:
    target = os.path.realpath(os.path.expanduser(args.dir))
    if not os.path.isdir(target):
        print(json.dumps({"ok": False, "error": f"directory not found: {target}"}, ensure_ascii=False))
        return 1

    framework = _detect_frontend_framework(target)
    health_path = args.health_path or "/"
    desired_backend_target: str | None = None
    if args.backend_port and args.backend_port > 0:
        desired_backend_target = f"http://127.0.0.1:{args.backend_port}"
    elif args.backend_target:
        desired_backend_target = args.backend_target.strip()

    # Step 1: check if already running & healthy for THIS directory (even if port shifted previously)
    _, services = collect_dev_services()
    existing = [
        s
        for s in services
        if s["cwd_exists"]
        and s["kind"] in ("heavy_frontend", "frontend")
        and (os.path.realpath(s["cwd"]) == target or os.path.realpath(s["cwd"]).startswith(target + os.sep))
    ]
    recorded_binding = get_recorded_proxy_binding(target)
    proxy_changed = bool(
        desired_backend_target
        and (not recorded_binding or recorded_binding.get("backend_target") != desired_backend_target)
    )

    if existing and not args.restart and not proxy_changed:
        svc = existing[0]
        cur_port = svc["ports"][0] if svc["ports"] else args.port
        is_raw_unmanaged_cra = framework == "cra-rewired" and "dev_guard_cra_override_" not in svc.get("args", "")
        code = _http_probe(cur_port, health_path) if cur_port else 0
        if code in (200, 301, 302, 304) and not is_raw_unmanaged_cra:
            if getattr(args, "lease_mode", "auto_test") == "human_acceptance":
                _record_frontend_human_lease(target, getattr(args, "lease_minutes", 120))
            res = {
                "ok": True,
                "action": "start-frontend",
                "status": "reused",
                "framework": framework,
                "pid": svc["root_pid"],
                "port": cur_port,
                "backend_target": recorded_binding.get("backend_target") if recorded_binding else None,
                "http_code": code,
                "mem_mb": svc["mem_mb"],
                "dir": target,
            }
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

    # Step 2: stop any existing instance belonging ONLY to target dir (NEVER kill other tasks' ports!)
    prev_port = existing[0]["ports"][0] if (existing and existing[0]["ports"]) else 0
    for svc in existing:
        kill_pids(svc["pids"], dry_run=False)
        log_event(f"start-frontend:restart-stop root={svc['root_pid']} dir={target}")
    if existing:
        time.sleep(1.0)

    # Step 3: enforce hard heavy-frontend slot cap BEFORE launching
    is_heavy = framework in ("cra-rewired", "vue-cli") or any(m in target for m in HEAVY_FRONTEND_MARKERS)
    if is_heavy:
        slot_ok, _, slot_err = _enforce_heavy_slot_limit(
            keep_dir=target,
            max_heavy=args.max_heavy,
            req_lease_mode=getattr(args, "lease_mode", "auto_test"),
            force=args.force,
            dry_run=False,
        )
        if not slot_ok and slot_err:
            print(json.dumps(slot_err, ensure_ascii=False, indent=2))
            return 3

    # Step 4: determine free TCP port (auto-shift when requested/default port is occupied by another task)
    preferred_port = args.port or prev_port or default_preferred_port(target, framework)
    if preferred_port > 0:
        if args.force_port and is_tcp_port_in_use(preferred_port):
            _, cur_svcs = collect_dev_services()
            for s in cur_svcs:
                if preferred_port in s["ports"]:
                    kill_pids(s["pids"], dry_run=False)
                    log_event(f"start-frontend:force-port port={preferred_port} root={s['root_pid']}")
            time.sleep(0.5)
        port = allocate_free_port(preferred_port, reserved_skip={3031} if preferred_port != 3031 else set())
    else:
        port = 0

    # Step 5: apply zero-intrusion gitignored proxy config binding (with first-touch backup)
    proxy_info = apply_frontend_proxy_binding(
        target_dir=target,
        allocated_port=port,
        backend_target=desired_backend_target,
    )

    if getattr(args, "lease_mode", "auto_test") == "human_acceptance":
        _record_frontend_human_lease(target, getattr(args, "lease_minutes", 120))

    # Step 6: build zero-intrusion low-memory launch command
    env = os.environ.copy()
    env["GENERATE_SOURCEMAP"] = "false"
    env["BROWSER"] = "none"
    if port:
        env["PORT"] = str(port)

    node_bin = _resolve_node_bin(args.node_version or ("v16.20.2" if framework in ("cra-rewired", "vue-cli") else ""))
    if node_bin:
        env["PATH"] = f"{node_bin}:{env.get('PATH', '')}"

    dir_hash = hashlib.sha1(target.encode("utf-8")).hexdigest()[:8]
    safe_tag = f"{re.sub(r'[^a-zA-Z0-9_-]+', '_', Path(target).name)}_{dir_hash}"
    log_path = f"/tmp/dev_guard_fe_{safe_tag}_{port or 'auto'}.log"
    stdin_fd: int | None = None
    stdin_target: Any = subprocess.DEVNULL

    if framework == "cra-rewired":
        override_path = f"/tmp/dev_guard_cra_override_{port or safe_tag}.js"
        orig_cfg = os.path.join(target, "config-overrides.js")
        override_js = (
            f"const orig = require({json.dumps(orig_cfg)});\n"
            "module.exports = function(config, env) {\n"
            "  const next = typeof orig === 'function' ? orig(config, env) : (orig.webpack ? orig.webpack(config, env) : config);\n"
            "  if (next && Array.isArray(next.plugins)) {\n"
            "    next.plugins = next.plugins.filter(p => !(p && p.constructor && /ForkTsChecker/i.test(p.constructor.name)));\n"
            "  }\n"
            "  if (next) {\n"
            "    if (next.cache && typeof next.cache === 'object' && next.cache.type === 'filesystem') {\n"
            f"      next.cache = Object.assign({{}}, next.cache, {{ name: {json.dumps(safe_tag)}, maxMemoryGenerations: 0 }});\n"
            "    } else {\n"
            "      next.cache = { type: 'memory', maxGenerations: 1 };\n"
            "    }\n"
            "    next.devtool = false;\n"
            "  }\n"
            "  return next;\n"
            "};\n"
        )
        Path(override_path).write_text(override_js, encoding="utf-8")
        fifo_path = f"/tmp/dev_guard_stdin_{port or safe_tag}.fifo"
        if os.path.exists(fifo_path):
            os.unlink(fifo_path)
        os.mkfifo(fifo_path)
        stdin_fd = os.open(fifo_path, os.O_RDWR)
        stdin_target = stdin_fd
        env["CI"] = "true"
        cmd = [
            "node",
            f"--max-old-space-size={args.max_mem_mb}",
            "node_modules/react-app-rewired/scripts/start.js",
            "--config-overrides",
            override_path,
        ]
    elif framework == "vue-cli":
        env["NODE_OPTIONS"] = f"--max-old-space-size={args.max_mem_mb}"
        cmd = ["npm", "run", "serve"]
        if port:
            cmd.extend(["--", "--port", str(port)])
    elif framework == "vite":
        cmd = ["npm", "run", "dev"]
        if port:
            cmd.extend(["--", "--port", str(port)])
    else:
        cmd = ["npm", "start"]

    log_fh = open(log_path, "wb")
    try:
        proc = subprocess.Popen(
            cmd,
            cwd=target,
            env=env,
            stdin=stdin_target,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    finally:
        log_fh.close()
        if stdin_fd is not None:
            os.close(stdin_fd)

    # Step 7: wait for HTTP ready + 3s post-compile stability check
    deadline = time.time() + args.timeout
    ready_code = 0
    detected_port = port
    while time.time() < deadline:
        if proc.poll() is not None:
            break
        if not detected_port:
            _, cur_svcs = collect_dev_services()
            for s in cur_svcs:
                if proc.pid in s["pids"] and s["ports"]:
                    detected_port = s["ports"][0]
                    break
        if detected_port:
            code = _http_probe(detected_port, health_path)
            if code in (200, 301, 302, 304):
                ready_code = code
                break
        time.sleep(1)

    if ready_code:
        time.sleep(3)
        stable_code = _http_probe(detected_port, health_path) if proc.poll() is None else 0
    else:
        stable_code = 0

    _, final_svcs = collect_dev_services()
    mem_mb = 0.0
    for s in final_svcs:
        if proc.pid in s["pids"] or (detected_port and detected_port in s["ports"]):
            mem_mb = s["mem_mb"]
            break

    ok = stable_code in (200, 301, 302, 304)
    compile_err_excerpt = ""
    status = "started" if ok else "failed"
    if ok:
        has_compile_err, compile_err_excerpt = _check_log_compile_errors(log_path)
        if has_compile_err:
            ok = False
            status = "compile_error"

    log_event(
        f"start-frontend ok={ok} status={status} framework={framework} pid={proc.pid} port={detected_port} "
        f"backend={proxy_info.get('backend_target')} code={stable_code} mem_mb={mem_mb} dir={target}"
    )
    res: dict[str, Any] = {
        "ok": ok,
        "action": "start-frontend",
        "status": status,
        "framework": framework,
        "pid": proc.pid,
        "port": detected_port,
        "requested_port": preferred_port,
        "port_shifted": bool(preferred_port and detected_port and preferred_port != detected_port),
        "backend_target": proxy_info.get("backend_target"),
        "http_code": stable_code,
        "mem_mb": mem_mb,
        "log_file": log_path,
        "dir": target,
    }
    if compile_err_excerpt:
        res["compile_error"] = compile_err_excerpt
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if ok else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Local Dev Service Guard")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_st = sub.add_parser("status", help="Show system memory and local dev servers")
    p_st.add_argument("--json", action="store_true")

    p_pr = sub.add_parser("prune", help="Prune dead worktree servers, restart loops, and idle frontends")
    p_pr.add_argument("--idle-hours", type=float, default=4.0, help="Idle threshold in hours for expired human sessions")
    p_pr.add_argument("--auto-idle-minutes", type=float, default=30.0, help="Idle threshold in minutes for auto_test frontends")
    p_pr.add_argument("--max-unprotected-hours", type=float, default=12.0, help="Max lifetime in hours for unprotected frontends kept alive only by stale HMR tabs (0 disables)")
    p_pr.add_argument("--dry-run", action="store_true")

    p_sl = sub.add_parser("ensure-slot", help="Ensure heavy frontend concurrency slot before starting a new one")
    p_sl.add_argument("--max-heavy", type=int, default=DEFAULT_MAX_HEAVY)
    p_sl.add_argument("--keep-dir", default="", help="Target repo/worktree dir about to start")
    p_sl.add_argument("--force", action="store_true")
    p_sl.add_argument("--dry-run", action="store_true")

    p_sf = sub.add_parser("start-frontend", help="Start or reuse a local frontend with low-memory config and HTTP probe")
    p_sf.add_argument("--dir", required=True, help="Frontend repository or worktree directory")
    p_sf.add_argument("--port", type=int, default=0, help="Preferred port (auto-shifts if occupied by another task)")
    p_sf.add_argument("--backend-port", type=int, default=0, help="Bind gitignored frontend proxy to http://127.0.0.1:<backend-port>")
    p_sf.add_argument("--backend-target", default="", help="Bind gitignored frontend proxy to explicit upstream URL (e.g. https://pftest.senguo.me)")
    p_sf.add_argument("--health-path", default="/", help="HTTP health probe path (default /)")
    p_sf.add_argument("--max-heavy", type=int, default=DEFAULT_MAX_HEAVY, help="Max concurrent heavy frontend slots (default 3)")
    p_sf.add_argument("--max-mem-mb", type=int, default=3584, help="Node max-old-space-size in MB (default 3584)")
    p_sf.add_argument("--node-version", default="", help="Optional nvm node version override (default v16.20.2 for CRA/Vue)")
    p_sf.add_argument("--timeout", type=int, default=150, help="Startup readiness timeout in seconds (default 150)")
    p_sf.add_argument("--restart", action="store_true", help="Force restart target dir even if already running and healthy")
    p_sf.add_argument("--force", action="store_true", help="Override heavy slot cap")
    p_sf.add_argument("--force-port", action="store_true", help="Force kill another service occupying --port instead of shifting")
    p_sf.add_argument(
        "--lease-mode",
        choices=["auto_test", "human_acceptance"],
        default="auto_test",
        help="Protect human_acceptance frontend from background slot eviction",
    )
    p_sf.add_argument("--lease-minutes", type=int, default=120, help="Human acceptance lease duration in minutes")

    p_mp = sub.add_parser(
        "start-pf-micro-proxy",
        help="Start or reuse lightweight origin-rewriting proxy for unchanged senguo-pf-micro-front",
    )
    p_mp.add_argument("--port", type=int, default=3031, help="Preferred micro-front proxy port (auto-shifts if used by another manage-port)")
    p_mp.add_argument("--manage-port", type=int, default=8095, help="Local senguo-pf-manage-frontend port")
    p_mp.add_argument("--manage-dir", default="", help="Optional senguo-pf-manage-frontend worktree dir to write VUE_APP_QIANKUNURL")
    p_mp.add_argument("--host", default="pfzone.senguo.me", help="Local dev host (default pfzone.senguo.me)")
    p_mp.add_argument("--upstream", default="https://pftest.senguo.me", help="Upstream micro-front origin")
    p_mp.add_argument("--backend-port", type=int, default=0, help="Local pf-backend port (overrides --backend)")
    p_mp.add_argument("--backend", default="http://127.0.0.1:8897", help="Local pf-backend fallback URL")
    p_mp.add_argument("--timeout", type=int, default=15, help="Startup verification timeout in seconds")
    p_mp.add_argument("--restart", action="store_true", help="Force restart proxy even if already healthy")

    p_kd = sub.add_parser("kill-dir", help="Kill dev processes bound to a directory and restore temporary proxy configs")
    p_kd.add_argument("--dir", required=True)
    p_kd.add_argument("--dry-run", action="store_true")

    p_sp = sub.add_parser("stop", help="Stop dev servers by port or keyword and restore temporary proxy configs")
    p_sp.add_argument("--port", type=int, default=0)
    p_sp.add_argument("--match", default="")
    p_sp.add_argument("--dry-run", action="store_true")

    args = parser.parse_args()
    if args.cmd == "status":
        return cmd_status(args)
    if args.cmd == "prune":
        return cmd_prune(args)
    if args.cmd == "ensure-slot":
        return cmd_ensure_slot(args)
    if args.cmd == "start-frontend":
        return cmd_start_frontend(args)
    if args.cmd == "start-pf-micro-proxy":
        return cmd_start_pf_micro_proxy(args)
    if args.cmd == "kill-dir":
        return cmd_kill_dir(args)
    if args.cmd == "stop":
        return cmd_stop(args)
    return 1


if __name__ == "__main__":
    sys.exit(main())
