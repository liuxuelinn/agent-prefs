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
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from dev_guard_state import (  # noqa: E402
    ExclusiveFileLock,
    FRONTEND_LOCK_FILE,
    GUARD_DIR,
    HEAVY_REPO_NAMES,
    MICRO_PROXY_LOCK_FILE,
    active_human_acceptance_targets,
    apply_frontend_proxy_binding,
    build_frontend_log_path,
    check_log_compile_errors,
    classify_dev_command,
    collect_subtree,
    default_health_path,
    default_preferred_port,
    detect_frontend_framework,
    detect_repo_proxy_kind,
    extract_micro_backend_url,
    extract_micro_manage_port,
    find_paired_manage_ports_under,
    format_duration,
    get_recorded_proxy_binding,
    infer_task_id,
    is_human_acceptance_protected,
    is_protected_process,
    is_tcp_port_listening_fast,
    kill_pids,
    load_proxy_backups,
    parse_etime_seconds,
    parse_system_memory_summary,
    parse_top_mem_map,
    prepare_cra_low_mem_override,
    purge_dead_pf_backends_registry,
    read_effective_qiankun_url,
    reconcile_orphaned_proxy_backups,
    record_frontend_human_lease,
    release_frontend_human_lease,
    resolve_node_bin,
    restore_proxy_backups_under,
    rollback_manage_qiankun_binding,
    spawn_micro_proxy_proc,
    verify_pf_micro_proxy,
    was_ever_human_acceptance_dir,
)

LOG_FILE = GUARD_DIR / "guard.log"
MAX_LOG_BYTES = 1024 * 1024
DEFAULT_MAX_HEAVY = 3
AUTO_TEST_IDLE_SEC = 25 * 60

_WRAPPER_CMD_RE = re.compile(
    r"(?:npm\s+(?:start|run|exec)|(?:^|[\s/])(?:npx|pnpm|yarn|cross-env|react-app-rewired|vue-cli-service|vite)(?:\.[cm]?js)?(?:\s|$)|while\s+true)"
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
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        return proc.stdout or ""
    except Exception as exc:
        log_event(f"run_cmd_error cmd={cmd[:2]} err={type(exc).__name__}:{exc}")
        return ""


def safe_realpath(path_str: str) -> str:
    if not path_str:
        return ""
    return os.path.realpath(path_str) if os.path.exists(path_str) else path_str


def get_system_memory_summary() -> dict[str, Any]:
    return parse_system_memory_summary(run_cmd(["sysctl", "vm.swapusage"]).strip(), run_cmd(["memory_pressure"]))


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
        procs[pid] = {
            "pid": pid,
            "ppid": ppid,
            "etime": parts[2],
            "etime_sec": etime_sec,
            "rss_mb": rss_mb,
            "comm": parts[4],
            "args": parts[5],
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


def classify_dev_process(p: dict[str, Any]) -> str | None:
    if is_protected_process(p):
        return None
    return classify_dev_command(p.get("args", ""))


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
            cur_pid = int(line[1:]) if line[1:].isdigit() else None
        elif line.startswith("n") and cur_pid is not None:
            cwds[cur_pid] = line[1:]

    out_net = run_cmd(["lsof", "-nP", "-a", "-p", pid_arg, "-iTCP"])
    for line in out_net.splitlines()[1:]:
        parts = line.split()
        if len(parts) < 9 or not parts[1].isdigit():
            continue
        pid = int(parts[1])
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
    if is_tcp_port_listening_fast(port):
        return True
    return bool(run_cmd(["lsof", f"-tiTCP:{port}", "-sTCP:LISTEN"]).strip())


def allocate_free_port(preferred_port: int, reserved_skip: set[int] | None = None, max_scan: int = 80) -> int:
    skip = reserved_skip or set()
    cand = preferred_port
    for _ in range(max_scan):
        if cand not in skip and not is_tcp_port_in_use(cand):
            return cand
        cand += 1
    raise RuntimeError(f"Unable to find free TCP port starting from {preferred_port}")


def get_top_mem_map(pids: list[int]) -> dict[int, float]:
    if not pids:
        return {}
    return parse_top_mem_map(run_cmd(["top", "-l", "1", "-o", "mem", "-n", "120", "-stats", "pid,mem"], timeout=12), pids)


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
            if cur in matched_pids or bool(_WRAPPER_CMD_RE.search(parent["args"])):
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
        members_sorted = sorted(members, key=lambda x: (1 if x["ports"] else 0, x["mem_mb"]), reverse=True)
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

        full_args = " ; ".join(dict.fromkeys(x["args"] for x in members_sorted))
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
                "full_args": full_args,
                "args": primary["args"][:180],
            }
        )

    services.sort(key=lambda s: s["mem_mb"], reverse=True)
    return procs, services


def resolve_paired_manage_service(micro_svc: dict[str, Any], all_services: list[dict[str, Any]]) -> tuple[int, dict[str, Any] | None]:
    """For a pf_micro_proxy.mjs service, return (manage_port, live_manage_frontend_service_or_None)."""
    mport = extract_micro_manage_port(micro_svc.get("full_args") or micro_svc.get("args") or "")
    if not mport:
        return 0, None
    for s in all_services:
        if (
            s["root_pid"] != micro_svc["root_pid"]
            and s["kind"] in ("heavy_frontend", "frontend")
            and mport in s["ports"]
        ):
            return mport, s
    return mport, None


def _kill_paired_micro_proxies(
    stopped_manage_ports: set[int],
    all_services: list[dict[str, Any]],
    dry_run: bool = False,
) -> list[dict[str, Any]]:
    """Stop any pf_micro_proxy.mjs instances paired to manage-frontend ports that were stopped/evicted."""
    if not stopped_manage_ports:
        return []
    killed_items: list[dict[str, Any]] = []
    for s in all_services:
        mport = extract_micro_manage_port(s.get("full_args") or "")
        if mport and mport in stopped_manage_ports:
            killed = kill_pids(s["pids"], dry_run=dry_run)
            killed_items.append(
                {
                    "reason": f"paired_micro_proxy_manage_{mport}_stopped",
                    "root_pid": s["root_pid"],
                    "ports": s["ports"],
                    "mem_mb": s["mem_mb"],
                    "cwd": s["cwd"],
                    "pids": killed,
                }
            )
            if not dry_run:
                log_event(f"paired-micro-stop manage_port={mport} root={s['root_pid']} killed={killed}")
    return killed_items


def cmd_status(args: argparse.Namespace) -> int:
    sys_mem = get_system_memory_summary()
    _, services = collect_dev_services()
    protected_tasks, protected_dirs = active_human_acceptance_targets()
    proxy_backups = load_proxy_backups()

    for s in services:
        s_real = safe_realpath(s["cwd"])
        mport, paired_manage = resolve_paired_manage_service(s, services)
        if mport and paired_manage:
            s_real = safe_realpath(paired_manage["cwd"])
            s["task_id"] = paired_manage.get("task_id") or infer_task_id(s_real)
        norm_dir = os.path.dirname(s_real) if os.path.basename(s_real) == "pfsource" else s_real
        s["lease"] = "human_accept" if is_human_acceptance_protected(norm_dir, protected_tasks, protected_dirs) else "auto_test"
        pb = proxy_backups.get(s_real)
        s["backend_target"] = pb.get("backend_target") if pb else None

    if args.json:
        sanitized = [{k: v for k, v in s.items() if k != "full_args"} for s in services]
        print(json.dumps({"system": sys_mem, "services": sanitized}, ensure_ascii=False, indent=2))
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
    with ExclusiveFileLock(FRONTEND_LOCK_FILE):
        if not args.dry_run:
            purge_dead_pf_backends_registry(is_tcp_port_in_use)
        _, services = collect_dev_services()
        protected_tasks, protected_dirs = active_human_acceptance_targets()
        human_expired_idle_sec = int(args.idle_hours * 3600)
        auto_idle_sec = int(args.auto_idle_minutes * 60)
        actions: list[dict[str, Any]] = []
        pruned_roots: set[int] = set()

        # Pass 1: prune regular services first so Pass 2 sees whether a paired manage-frontend was just pruned
        micro_services: list[dict[str, Any]] = []
        for s in services:
            if extract_micro_manage_port(s.get("full_args") or "") > 0:
                micro_services.append(s)
                continue
            s_real = safe_realpath(s["cwd"])
            norm_dir = os.path.dirname(s_real) if os.path.basename(s_real) == "pfsource" else s_real
            is_protected = is_human_acceptance_protected(norm_dir, protected_tasks, protected_dirs)
            reason = None
            if not s["cwd_exists"]:
                reason = "dead_worktree_cwd"
            elif s["kind"] == "loop":
                reason = "restart_loop_forbidden"
            elif not is_protected and s["kind"] in ("heavy_frontend", "frontend"):
                if s["estab"] == 0:
                    was_human = was_ever_human_acceptance_dir(s_real)
                    if not was_human and auto_idle_sec > 0 and s["etime_sec"] >= auto_idle_sec:
                        reason = f"idle_auto_test_frontend_over_{int(args.auto_idle_minutes)}m"
                    elif human_expired_idle_sec > 0 and s["etime_sec"] >= human_expired_idle_sec:
                        reason = f"idle_expired_frontend_over_{args.idle_hours}h"
                elif args.max_unprotected_hours > 0 and s["etime_sec"] >= int(args.max_unprotected_hours * 3600):
                    reason = f"overnight_unprotected_frontend_over_{args.max_unprotected_hours}h"

            if reason:
                pruned_roots.add(s["root_pid"])
                killed = kill_pids(s["pids"], dry_run=args.dry_run)
                restored: list[str] = []
                if not args.dry_run and s_real and s["kind"] != "backend":
                    release_frontend_human_lease(s_real, descend=False)
                    restored = restore_proxy_backups_under(s_real, descend=False)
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
                    log_event(f"prune reason={reason} root={s['root_pid']} ports={s['ports']} cwd={s['cwd']} killed={killed}")

        # Pass 2: prune dead-cwd/loop or orphaned pf_micro_proxy.mjs whose paired manage-frontend is down or just pruned
        for s in micro_services:
            mport, paired_manage = resolve_paired_manage_service(s, services)
            reason = None
            if not s["cwd_exists"]:
                reason = "dead_worktree_cwd"
            elif s["kind"] == "loop":
                reason = "restart_loop_forbidden"
            elif paired_manage is None or paired_manage["root_pid"] in pruned_roots:
                reason = f"orphaned_micro_proxy_manage_{mport}_down"
            if reason:
                killed = kill_pids(s["pids"], dry_run=args.dry_run)
                actions.append(
                    {
                        "reason": reason,
                        "root_pid": s["root_pid"],
                        "ports": s["ports"],
                        "mem_mb": s["mem_mb"],
                        "cwd": s["cwd"],
                        "pids": killed,
                        "restored_configs": [],
                        "dry_run": args.dry_run,
                    }
                )
                if not args.dry_run:
                    log_event(f"prune reason={reason} root={s['root_pid']} ports={s['ports']} cwd={s['cwd']} killed={killed}")

        if not args.dry_run:
            live_fe_dirs = {
                safe_realpath(s["cwd"])
                for s in services
                if s["root_pid"] not in pruned_roots and s["kind"] in ("heavy_frontend", "frontend") and s["cwd"]
            }
            orphan_restored = reconcile_orphaned_proxy_backups(live_fe_dirs, protected_tasks, protected_dirs)
            if orphan_restored:
                log_event(f"prune:orphan-proxy-restored files={orphan_restored}")
            if actions:
                purge_dead_pf_backends_registry(is_tcp_port_in_use)

    print(
        json.dumps(
            {
                "action": "prune",
                "dry_run": args.dry_run,
                "cleaned_count": len(actions),
                "cleaned": actions,
                "system": get_system_memory_summary(),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


def _enforce_heavy_slot_limit(
    keep_dir: str,
    max_heavy: int,
    req_lease_mode: str = "auto_test",
    force: bool = False,
    dry_run: bool = False,
) -> tuple[bool, int, list[dict[str, Any]], dict[str, Any] | None]:
    """Prune zombies & idle auto_test frontends, then enforce hard heavy-frontend cap without over-provisioning."""
    _, services = collect_dev_services()
    protected_tasks, protected_dirs = active_human_acceptance_targets()
    sys_mem = get_system_memory_summary()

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
        s_real = safe_realpath(s["cwd"])
        is_same_keep = bool(keep_dir and s_real and (s_real == keep_dir or s_real.startswith(keep_dir + os.sep)))
        is_protected = is_human_acceptance_protected(s_real, protected_tasks, protected_dirs)

        reason = None
        if not s["cwd_exists"]:
            reason = "dead_worktree_cwd"
        elif s["kind"] == "loop":
            reason = "restart_loop_forbidden"
        elif (
            not is_same_keep
            and not is_protected
            and not was_ever_human_acceptance_dir(s_real)
            and s["kind"] == "heavy_frontend"
            and s["estab"] == 0
            and s["etime_sec"] >= AUTO_TEST_IDLE_SEC
        ):
            reason = "idle_auto_test_over_25m"

        if reason:
            killed = kill_pids(s["pids"], dry_run=dry_run)
            if not dry_run and s_real and s["kind"] != "backend":
                release_frontend_human_lease(s_real, descend=False)
                restore_proxy_backups_under(s_real, descend=False)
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
            if s["ports"]:
                cleaned.extend(_kill_paired_micro_proxies(set(s["ports"]), services, dry_run=dry_run))
            if not dry_run:
                log_event(f"slot-clean:{reason} root={s['root_pid']} cwd={s['cwd']} killed={killed}")
        else:
            remaining.append(s)

    heavy = [s for s in remaining if s["kind"] == "heavy_frontend"]
    other_heavy: list[dict[str, Any]] = []
    evictable: list[dict[str, Any]] = []
    protected_heavy: list[dict[str, Any]] = []

    for s in heavy:
        s_real = safe_realpath(s["cwd"])
        if keep_dir and s_real and (s_real == keep_dir or s_real.startswith(keep_dir + os.sep)):
            continue
        other_heavy.append(s)
        if is_human_acceptance_protected(s_real, protected_tasks, protected_dirs):
            protected_heavy.append(s)
        else:
            evictable.append(s)

    # Always reserve 1 heavy slot for keep_dir / incoming heavy frontend (never allow eff_max_heavy + 1)
    allowed_other = max(0, eff_max_heavy - 1)
    # Fail fast BEFORE evicting any unprotected frontend if protected slots already fill/exceed cap!
    if len(protected_heavy) > allowed_other and not force:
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
        return False, eff_max_heavy, cleaned, err_payload

    if len(other_heavy) > allowed_other:
        needed = len(other_heavy) - allowed_other
        evictable.sort(key=lambda s: (0 if s["estab"] == 0 else 1, -s["etime_sec"]))
        to_evict = evictable[:needed]
        for s in to_evict:
            s_real = safe_realpath(s["cwd"])
            killed = kill_pids(s["pids"], dry_run=dry_run)
            if not dry_run and s_real:
                release_frontend_human_lease(s_real, descend=False)
                restore_proxy_backups_under(s_real, descend=False)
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
            if s["ports"]:
                cleaned.extend(_kill_paired_micro_proxies(set(s["ports"]), remaining, dry_run=dry_run))
            if not dry_run:
                log_event(f"ensure-slot:evict root={s['root_pid']} ports={s['ports']} cwd={s['cwd']} killed={killed}")

    return True, eff_max_heavy, cleaned, None


def cmd_ensure_slot(args: argparse.Namespace) -> int:
    keep_dir = os.path.realpath(os.path.expanduser(args.keep_dir)) if args.keep_dir else ""
    with ExclusiveFileLock(FRONTEND_LOCK_FILE):
        ok, eff_max_heavy, cleaned, err_payload = _enforce_heavy_slot_limit(
            keep_dir=keep_dir,
            max_heavy=args.max_heavy,
            req_lease_mode="auto_test",
            force=args.force,
            dry_run=args.dry_run,
        )
    if not ok and err_payload:
        print(json.dumps(err_payload, ensure_ascii=False, indent=2))
        return 3
    print(
        json.dumps(
            {
                "action": "ensure-slot",
                "ok": True,
                "max_heavy": args.max_heavy,
                "effective_max_heavy": eff_max_heavy,
                "dry_run": args.dry_run,
                "cleaned_count": len(cleaned),
                "cleaned": cleaned,
                "system": get_system_memory_summary(),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


def cmd_kill_dir(args: argparse.Namespace) -> int:
    abs_input = os.path.abspath(os.path.expanduser(args.dir))
    target = os.path.realpath(abs_input) if os.path.exists(abs_input) else abs_input
    home_real = os.path.realpath(str(Path.home()))
    if target in ("", "/", home_real) or (not getattr(args, "force", False) and (Path(target) / ".worktrees").is_dir()):
        print(json.dumps({"ok": False, "error": f"refusing unsafe broad kill-dir target: {target}"}, ensure_ascii=False))
        return 1

    # Anchor path match at boundaries and ignore symlink-resolved <main_repo>/node_modules/... inside worktree processes
    target_variants = sorted({target, abs_input}, key=len, reverse=True)
    boundary_patterns = [
        re.compile(r"(?:^|[\s=\"'])" + re.escape(tv) + r"(?!/node_modules(?:/|$))(?:$|[\s/\"'])")
        for tv in target_variants
        if len(tv) > 3
    ]

    with ExclusiveFileLock(FRONTEND_LOCK_FILE):
        procs, services = collect_dev_services()
        self_anc = get_self_ancestry(procs)

        roots_to_kill: set[int] = set()
        killed_ports: set[int] = find_paired_manage_ports_under(target)

        for s in services:
            full_args = s.get("full_args") or s.get("args") or ""
            if "celery_asyn_work_yy" in full_args and os.path.isdir(target):
                continue
            s_real = safe_realpath(s["cwd"])
            in_cwd = bool(s_real and (s_real == target or s_real.startswith(target + os.sep)))
            in_args = (not s_real) and any(pat.search(full_args) for pat in boundary_patterns)
            if in_cwd or in_args:
                roots_to_kill.add(s["root_pid"])
                for pt in s["ports"]:
                    killed_ports.add(pt)

        if killed_ports:
            for s in services:
                mport = extract_micro_manage_port(s.get("full_args") or "")
                if mport and mport in killed_ports:
                    roots_to_kill.add(s["root_pid"])

        all_pids: set[int] = set()
        for r in roots_to_kill:
            all_pids.update(collect_subtree(r, procs, self_anc))

        killed = kill_pids(sorted(all_pids), dry_run=args.dry_run)
        restored: list[str] = []
        if not args.dry_run:
            release_frontend_human_lease(target, descend=True)
            restored = restore_proxy_backups_under(target, descend=True)
            purge_dead_pf_backends_registry(
                is_tcp_port_in_use,
                explicit_stopped_dirs={target},
                explicit_stopped_ports=killed_ports,
            )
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
    if not args.port and not args.match:
        print(json.dumps({"ok": False, "error": "stop requires --port or --match"}, ensure_ascii=False))
        return 1
    with ExclusiveFileLock(FRONTEND_LOCK_FILE):
        _, services = collect_dev_services()
        protected_tasks, protected_dirs = active_human_acceptance_targets()
        matched_roots: set[int] = set()
        stopped_ports: set[int] = set()
        for s in services:
            full_args = s.get("full_args") or s.get("args") or ""
            hit = bool(args.port and args.port in s["ports"]) or bool(
                args.match and (args.match in s["cwd"] or args.match in full_args)
            )
            if hit:
                matched_roots.add(s["root_pid"])
                stopped_ports.update(s["ports"])
        if stopped_ports:
            for s in services:
                mport = extract_micro_manage_port(s.get("full_args") or "")
                if mport and mport in stopped_ports:
                    matched_roots.add(s["root_pid"])

        if not getattr(args, "force", False):
            protected_hits = []
            for s in services:
                if s["root_pid"] not in matched_roots:
                    continue
                s_real = safe_realpath(s["cwd"])
                mport, paired_mng = resolve_paired_manage_service(s, services)
                if mport and paired_mng:
                    s_real = safe_realpath(paired_mng["cwd"])
                norm_dir = os.path.dirname(s_real) if os.path.basename(s_real) == "pfsource" else s_real
                if is_human_acceptance_protected(norm_dir, protected_tasks, protected_dirs):
                    protected_hits.append({"root_pid": s["root_pid"], "ports": s["ports"], "cwd": s["cwd"]})
            if protected_hits:
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "error": "PROTECTED_BY_HUMAN_ACCEPTANCE",
                            "protected": protected_hits,
                            "hint": "匹配到的服务正处于人工验收保护租约中；请改用精确工作树目录清理，或确认后传 --force。",
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 3

        stopped: list[dict[str, Any]] = []
        for s in services:
            if s["root_pid"] in matched_roots:
                s_real = safe_realpath(s["cwd"])
                killed = kill_pids(s["pids"], dry_run=args.dry_run)
                restored: list[str] = []
                if not args.dry_run and s_real and s["kind"] != "backend" and s_real != safe_realpath(str(GUARD_DIR)):
                    release_frontend_human_lease(s_real, descend=False)
                    restored = restore_proxy_backups_under(s_real, descend=False)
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
            purge_dead_pf_backends_registry(is_tcp_port_in_use, explicit_stopped_ports=stopped_ports)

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
    out = run_cmd(
        ["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", str(timeout), f"http://127.0.0.1:{port}{norm_path}"],
        timeout=int(timeout) + 2,
    ).strip()
    return int(out) if out.isdigit() else 0


def _reload_manage_frontend_if_qiankun_changed(
    manage_dir: str,
    manage_port: int,
    new_qiankun_url: str,
    prev_qiankun_url: str,
) -> tuple[bool, bool, int]:
    """If manage-frontend is running with a different compiled VUE_APP_QIANKUNURL, restart it and return (attempted, ok, port)."""
    real_manage = os.path.realpath(os.path.expanduser(manage_dir))
    binding = get_recorded_proxy_binding(real_manage) or {}
    compiled_url = binding["compiled_qiankun_url"] if "compiled_qiankun_url" in binding else prev_qiankun_url
    if compiled_url == new_qiankun_url:
        return False, True, manage_port

    _, services = collect_dev_services()
    running = [
        s
        for s in services
        if s["cwd_exists"]
        and s["kind"] in ("heavy_frontend", "frontend")
        and (safe_realpath(s["cwd"]) == real_manage or safe_realpath(s["cwd"]).startswith(real_manage + os.sep))
    ]
    if not running:
        return False, True, manage_port

    protected_tasks, protected_dirs = active_human_acceptance_targets()
    lease_mode = "human_acceptance" if is_human_acceptance_protected(real_manage, protected_tasks, protected_dirs) else "auto_test"
    ns = argparse.Namespace(
        dir=real_manage,
        port=manage_port,
        backend_port=0,
        backend_target=binding.get("backend_target") or "",
        health_path="/manage/",
        max_heavy=DEFAULT_MAX_HEAVY,
        max_mem_mb=3584,
        node_version="",
        timeout=150,
        restart=True,
        force=False,
        force_port=False,
        lease_mode=lease_mode,
        lease_minutes=120,
    )
    import contextlib
    from io import StringIO

    buf = StringIO()
    with contextlib.redirect_stdout(buf):
        rc = cmd_start_frontend(ns)
    actual_port = 0
    try:
        payload = json.loads(buf.getvalue())
        if rc == 0 and payload.get("ok"):
            actual_port = int(payload.get("port") or 0)
    except Exception:
        pass
    return True, (rc == 0 and actual_port == manage_port), actual_port


def cmd_start_pf_micro_proxy(args: argparse.Namespace) -> int:
    with ExclusiveFileLock(MICRO_PROXY_LOCK_FILE):
        return _cmd_start_pf_micro_proxy_locked(args)


def _cmd_start_pf_micro_proxy_locked(args: argparse.Namespace) -> int:
    proxy_script = GUARD_DIR / "pf_micro_proxy.mjs"
    if not proxy_script.exists():
        print(json.dumps({"ok": False, "error": f"proxy script not found: {proxy_script}"}, ensure_ascii=False))
        return 1

    inherited_backend = (
        str((get_recorded_proxy_binding(os.path.realpath(os.path.expanduser(args.manage_dir))) or {}).get("backend_target") or "")
        if args.manage_dir
        else ""
    )
    backend_url = (f"http://127.0.0.1:{args.backend_port}" if args.backend_port else (args.backend or inherited_backend)) or "http://127.0.0.1:8897"
    prev_qiankun = read_effective_qiankun_url(args.manage_dir) if args.manage_dir else ""
    eff_manage_port = args.manage_port
    _, services = collect_dev_services()

    same_manage = [
        s for s in services if extract_micro_manage_port(s.get("full_args") or "") == eff_manage_port
    ]
    if same_manage and not args.restart:
        svc = same_manage[0]
        cur_port = svc["ports"][0] if svc["ports"] else args.port
        if extract_micro_backend_url(svc.get("full_args") or "") == backend_url:
            check = verify_pf_micro_proxy(cur_port, args.host, eff_manage_port, args.upstream)
            if check.get("ok"):
                qiankun_url = f"http://{args.host}:{cur_port}/cashierdesk/flow.html"
                manage_restarted = False
                if args.manage_dir:
                    apply_frontend_proxy_binding(args.manage_dir, eff_manage_port, qiankun_url=qiankun_url)
                    attempted, reload_ok, actual_mport = _reload_manage_frontend_if_qiankun_changed(
                        args.manage_dir, eff_manage_port, qiankun_url, prev_qiankun
                    )
                    if attempted and not reload_ok and actual_mport > 0:
                        # manage-frontend restarted cleanly onto shifted actual_mport -> re-pair micro-proxy on cur_port!
                        kill_pids(svc["pids"], dry_run=False)
                        time.sleep(0.3)
                        proc_re, re_ok, check, _ = spawn_micro_proxy_proc(
                            proxy_script, cur_port, actual_mport, args.host, args.upstream, backend_url, args.timeout
                        )
                        if re_ok:
                            eff_manage_port = actual_mport
                            reload_ok = True
                        else:
                            kill_pids([proc_re.pid], dry_run=False)
                    manage_restarted = attempted and reload_ok
                    if attempted and not reload_ok:
                        rollback_manage_qiankun_binding(args.manage_dir, prev_qiankun, manage_still_running=bool(actual_mport))
                        print(
                            json.dumps(
                                {
                                    "ok": False,
                                    "action": "start-pf-micro-proxy",
                                    "error": f"paired manage-frontend reload failed (expected :{eff_manage_port}, got :{actual_mport})",
                                },
                                ensure_ascii=False,
                                indent=2,
                            )
                        )
                        return 1
                res = {
                    "ok": True,
                    "action": "start-pf-micro-proxy",
                    "status": "reused",
                    "pid": svc["root_pid"],
                    "port": cur_port,
                    "manage_port": eff_manage_port,
                    "backend": backend_url,
                    "qiankun_url": qiankun_url,
                    "manage_restarted": manage_restarted,
                    "mem_mb": svc["mem_mb"],
                    "rewrite_verified": True,
                    **check,
                }
                print(json.dumps(res, ensure_ascii=False, indent=2))
                return 0

    for svc in same_manage:
        kill_pids(svc["pids"], dry_run=False)
        log_event(f"start-pf-micro-proxy:restart-stop root={svc['root_pid']} manage_port={eff_manage_port}")
    if same_manage:
        time.sleep(0.4)

    try:
        target_port = allocate_free_port(args.port)
    except RuntimeError as exc:
        print(json.dumps({"ok": False, "action": "start-pf-micro-proxy", "error": str(exc)}, ensure_ascii=False))
        return 1
    qiankun_url = f"http://{args.host}:{target_port}/cashierdesk/flow.html"

    proc, ok, last_check, log_path = spawn_micro_proxy_proc(
        proxy_script, target_port, eff_manage_port, args.host, args.upstream, backend_url, args.timeout
    )
    manage_restarted = False
    reload_err = ""
    if ok and args.manage_dir:
        apply_frontend_proxy_binding(args.manage_dir, eff_manage_port, qiankun_url=qiankun_url)
        attempted, reload_ok, actual_mport = _reload_manage_frontend_if_qiankun_changed(
            args.manage_dir, eff_manage_port, qiankun_url, prev_qiankun
        )
        if attempted and not reload_ok and actual_mport > 0:
            kill_pids([proc.pid], dry_run=False)
            time.sleep(0.3)
            proc, ok, last_check, log_path = spawn_micro_proxy_proc(
                proxy_script, target_port, actual_mport, args.host, args.upstream, backend_url, args.timeout
            )
            if ok:
                eff_manage_port = actual_mport
                reload_ok = True
        manage_restarted = attempted and reload_ok
        if attempted and not reload_ok:
            ok = False
            rollback_manage_qiankun_binding(args.manage_dir, prev_qiankun, manage_still_running=bool(actual_mport))
            reload_err = f"paired manage-frontend reload failed (expected :{eff_manage_port}, got :{actual_mport})"

    if not ok:
        kill_pids([proc.pid], dry_run=False)

    _, final_svcs = collect_dev_services()
    mem_mb = next((s["mem_mb"] for s in final_svcs if proc.pid in s["pids"] or target_port in s["ports"]), 0.0) if ok else 0.0

    log_event(
        f"start-pf-micro-proxy ok={ok} pid={proc.pid} port={target_port} "
        f"manage_port={eff_manage_port} backend={backend_url} manage_restarted={manage_restarted}"
    )
    res = {
        "ok": ok,
        "action": "start-pf-micro-proxy",
        "status": "started" if ok else "failed",
        "pid": proc.pid,
        "port": target_port,
        "requested_port": args.port,
        "port_shifted": target_port != args.port,
        "manage_port": eff_manage_port,
        "backend": backend_url,
        "qiankun_url": qiankun_url,
        "manage_restarted": manage_restarted,
        "mem_mb": mem_mb,
        "log_file": log_path,
        "rewrite_verified": ok,
        **last_check,
    }
    if reload_err:
        res["error"] = reload_err
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if ok else 1


def cmd_start_frontend(args: argparse.Namespace) -> int:
    with ExclusiveFileLock(FRONTEND_LOCK_FILE):
        return _cmd_start_frontend_locked(args)


def _cmd_start_frontend_locked(args: argparse.Namespace) -> int:
    target = os.path.realpath(os.path.expanduser(args.dir))
    if not os.path.isdir(target):
        print(json.dumps({"ok": False, "error": f"directory not found: {target}"}, ensure_ascii=False))
        return 1

    framework, pkg_scripts = detect_frontend_framework(target)
    health_path = args.health_path if (args.health_path and args.health_path != "/") else default_health_path(target)
    desired_backend_target: str | None = None
    if args.backend_port and args.backend_port > 0:
        desired_backend_target = f"http://127.0.0.1:{args.backend_port}"
    elif args.backend_target:
        desired_backend_target = args.backend_target.strip()

    protected_tasks, protected_dirs = active_human_acceptance_targets()
    already_human = is_human_acceptance_protected(target, protected_tasks, protected_dirs)
    raw_lease_arg = getattr(args, "lease_mode", None)
    if already_human:
        eff_lease_mode = "auto_test" if (raw_lease_arg == "auto_test" and args.force) else "human_acceptance"
    else:
        eff_lease_mode = "human_acceptance" if raw_lease_arg == "human_acceptance" else "auto_test"

    _, services = collect_dev_services()
    existing = [
        s
        for s in services
        if s["cwd_exists"]
        and s["cwd"]
        and s["kind"] in ("heavy_frontend", "frontend")
        and (safe_realpath(s["cwd"]) == target or safe_realpath(s["cwd"]).startswith(target + os.sep))
    ]
    if args.port:
        existing.sort(key=lambda s: 0 if args.port in s["ports"] else 1)
    recorded_binding = get_recorded_proxy_binding(target)
    repo_kind = detect_repo_proxy_kind(target)
    qiankun_mismatch = bool(
        repo_kind == "senguo-pf-manage-frontend"
        and recorded_binding
        and recorded_binding.get("qiankun_url")
        and recorded_binding.get("compiled_qiankun_url") != recorded_binding.get("qiankun_url")
    )
    proxy_changed = bool(
        (desired_backend_target and (not recorded_binding or recorded_binding.get("backend_target") != desired_backend_target))
        or qiankun_mismatch
    )

    if existing and not args.restart and not proxy_changed:
        svc = existing[0]
        cur_port = svc["ports"][0] if svc["ports"] else args.port
        explicit_port_mismatch = bool(
            args.port and cur_port and args.port != cur_port and (args.force_port or not is_tcp_port_in_use(args.port))
        )
        full_args = svc.get("full_args") or svc.get("args") or ""
        is_raw_unmanaged_cra = framework == "cra-rewired" and "dev_guard_cra_override_" not in full_args
        _, cur_log_path = build_frontend_log_path(target, cur_port)
        has_compile_err, _ = check_log_compile_errors(cur_log_path)
        code = _http_probe(cur_port, health_path) if cur_port else 0
        if code in (200, 301, 302, 304) and not is_raw_unmanaged_cra and not has_compile_err and not explicit_port_mismatch:
            if eff_lease_mode == "human_acceptance":
                record_frontend_human_lease(target, getattr(args, "lease_minutes", 120))
            elif raw_lease_arg == "auto_test" and args.force:
                release_frontend_human_lease(target, descend=False)
            res = {
                "ok": True,
                "action": "start-frontend",
                "status": "reused",
                "framework": framework,
                "pid": svc["root_pid"],
                "port": cur_port,
                "lease_mode": eff_lease_mode,
                "backend_target": recorded_binding.get("backend_target") if recorded_binding else None,
                "http_code": code,
                "mem_mb": svc["mem_mb"],
                "dir": target,
            }
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0

    # Step 2a: validate --force-port against human_acceptance leases BEFORE evicting any heavy slot or stopping existing service
    prev_port = existing[0]["ports"][0] if (existing and existing[0]["ports"]) else 0
    preferred_port = args.port or prev_port or default_preferred_port(target, framework)
    if preferred_port > 0 and args.force_port and is_tcp_port_in_use(preferred_port) and not args.force:
        _, cur_svcs = collect_dev_services()
        for s in cur_svcs:
            s_real = safe_realpath(s["cwd"])
            if preferred_port in s["ports"] and s_real != target and is_human_acceptance_protected(s_real, protected_tasks, protected_dirs):
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "error": "PORT_HELD_BY_HUMAN_ACCEPTANCE",
                            "port": preferred_port,
                            "owner_dir": s["cwd"],
                            "hint": f"端口 :{preferred_port} 正被人工验收前端占用；请去掉 --force-port 自动顺延端口，或显式加 --force。",
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 3

    # Step 2b: validate heavy slot cap BEFORE killing existing service or writing proxy files/leases!
    is_heavy = framework in ("cra-rewired", "vue-cli") or Path(target).name in HEAVY_REPO_NAMES
    if is_heavy:
        slot_ok, _, _, slot_err = _enforce_heavy_slot_limit(
            keep_dir=target,
            max_heavy=args.max_heavy,
            req_lease_mode=eff_lease_mode,
            force=args.force,
            dry_run=False,
        )
        if not slot_ok and slot_err:
            print(json.dumps(slot_err, ensure_ascii=False, indent=2))
            return 3

    # Step 3: stop existing instance belonging ONLY to target dir
    for svc in existing:
        kill_pids(svc["pids"], dry_run=False)
        log_event(f"start-frontend:restart-stop root={svc['root_pid']} dir={target}")
    if existing:
        time.sleep(1.0)

    # Step 4: allocate free TCP port (auto-shift when requested/default port is occupied by another task)
    if preferred_port > 0:
        if args.force_port and is_tcp_port_in_use(preferred_port):
            _, cur_svcs = collect_dev_services()
            for s in cur_svcs:
                if preferred_port in s["ports"]:
                    s_real = safe_realpath(s["cwd"])
                    kill_pids(s["pids"], dry_run=False)
                    if s_real and s["kind"] != "backend":
                        release_frontend_human_lease(s_real, descend=False)
                        restore_proxy_backups_under(s_real, descend=False)
                    _, cur_svcs_after = collect_dev_services()
                    _kill_paired_micro_proxies({preferred_port}, cur_svcs_after, dry_run=False)
                    log_event(f"start-frontend:force-port port={preferred_port} root={s['root_pid']}")
            time.sleep(0.5)
        try:
            port = allocate_free_port(preferred_port, reserved_skip={3031} if preferred_port != 3031 else set())
        except RuntimeError as exc:
            if recorded_binding is None:
                restore_proxy_backups_under(target, descend=False)
            if raw_lease_arg == "auto_test" and args.force:
                release_frontend_human_lease(target, descend=False)
            print(json.dumps({"ok": False, "action": "start-frontend", "error": str(exc), "dir": target}, ensure_ascii=False))
            return 1
    else:
        port = 0

    # Step 5: apply zero-intrusion gitignored proxy binding
    proxy_info = apply_frontend_proxy_binding(
        target_dir=target,
        allocated_port=port,
        backend_target=desired_backend_target,
        mark_compiled_qiankun=True,
    )

    # Step 6: build zero-intrusion low-memory launch command
    env = os.environ.copy()
    env["GENERATE_SOURCEMAP"] = "false"
    env["BROWSER"] = "none"
    if port:
        env["PORT"] = str(port)

    default_node = "v16.20.2" if framework in ("cra-rewired", "vue-cli") else ("v24.14.0" if framework == "vite" else "")
    node_bin = resolve_node_bin(args.node_version or default_node)
    if node_bin:
        env["PATH"] = f"{node_bin}:{env.get('PATH', '')}"

    safe_tag, log_path = build_frontend_log_path(target, port)
    stdin_fd: int | None = None
    stdin_target: Any = subprocess.DEVNULL

    if framework == "cra-rewired":
        cmd, stdin_fd = prepare_cra_low_mem_override(target, port, safe_tag, args.max_mem_mb)
        stdin_target = stdin_fd
        env["CI"] = "true"
    elif framework == "vue-cli":
        env["NODE_OPTIONS"] = f"--max-old-space-size={args.max_mem_mb}"
        cmd = ["npm", "run", "serve"]
        if port:
            cmd.extend(["--", "--port", str(port)])
    elif framework == "vite":
        cmd = ["npm", "run", "dev"] if "dev" in pkg_scripts else ["npm", "start"]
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

    stable_code = 0
    if ready_code:
        time.sleep(3)
        stable_code = _http_probe(detected_port, health_path) if proc.poll() is None else 0

    ok = stable_code in (200, 301, 302, 304)
    compile_err_excerpt = ""
    status = "started" if ok else "failed"
    if ok:
        has_compile_err, compile_err_excerpt = check_log_compile_errors(log_path)
        if has_compile_err:
            ok = False
            status = "compile_error"

    if ok:
        if eff_lease_mode == "human_acceptance":
            record_frontend_human_lease(target, getattr(args, "lease_minutes", 120))
        elif raw_lease_arg == "auto_test" and args.force:
            release_frontend_human_lease(target, descend=False)
        _, final_svcs = collect_dev_services()
        if prev_port and detected_port and prev_port != detected_port:
            old_micros = [s for s in final_svcs if extract_micro_manage_port(s.get("full_args") or "") == prev_port]
            if old_micros and (GUARD_DIR / "pf_micro_proxy.mjs").is_file():
                old_m = old_micros[0]
                m_proxy_port = old_m["ports"][0] if old_m["ports"] else 3031
                m_backend = extract_micro_backend_url(old_m.get("full_args") or "") or (proxy_info.get("backend_target") or "http://127.0.0.1:8897")
                kill_pids(old_m["pids"], dry_run=False)
                time.sleep(0.3)
                mp_proc, mp_ok, _, _ = spawn_micro_proxy_proc(
                    GUARD_DIR / "pf_micro_proxy.mjs",
                    m_proxy_port,
                    detected_port,
                    "pfzone.senguo.me",
                    "https://pftest.senguo.me",
                    m_backend,
                    10,
                )
                if not mp_ok:
                    kill_pids([mp_proc.pid], dry_run=False)
                    log_event(f"start-frontend:micro-proxy-repair-failed pid={mp_proc.pid} port={m_proxy_port}")
                _, final_svcs = collect_dev_services()
        mem_mb = next(
            (s["mem_mb"] for s in final_svcs if proc.pid in s["pids"] or (detected_port and detected_port in s["ports"])),
            0.0,
        )
    else:
        procs_now = list_all_processes()
        kill_pids(sorted(collect_subtree(proc.pid, procs_now, get_self_ancestry(procs_now))), dry_run=False)
        downgraded_human = bool(raw_lease_arg == "auto_test" and args.force)
        if downgraded_human:
            release_frontend_human_lease(target, descend=False)
        if recorded_binding is None or downgraded_human:
            restore_proxy_backups_under(target, descend=False)
            if prev_port:
                _, cur_svcs = collect_dev_services()
                _kill_paired_micro_proxies({prev_port}, cur_svcs, dry_run=False)
        mem_mb = 0.0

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
        "lease_mode": eff_lease_mode,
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
    p_pr.add_argument(
        "--max-unprotected-hours",
        type=float,
        default=12.0,
        help="Max lifetime in hours for unprotected frontends kept alive only by stale HMR tabs (0 disables)",
    )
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
    p_sf.add_argument("--backend-target", default="", help="Bind gitignored frontend proxy to explicit upstream URL")
    p_sf.add_argument("--health-path", default="/", help="HTTP health probe path (auto-detected per repo when /)")
    p_sf.add_argument("--max-heavy", type=int, default=DEFAULT_MAX_HEAVY, help="Max concurrent heavy frontend slots (default 3)")
    p_sf.add_argument("--max-mem-mb", type=int, default=3584, help="Node max-old-space-size in MB (default 3584)")
    p_sf.add_argument("--node-version", default="", help="Optional nvm node version override")
    p_sf.add_argument("--timeout", type=int, default=150, help="Startup readiness timeout in seconds (default 150)")
    p_sf.add_argument("--restart", action="store_true", help="Force restart target dir even if already running and healthy")
    p_sf.add_argument("--force", action="store_true", help="Override heavy slot cap")
    p_sf.add_argument("--force-port", action="store_true", help="Force kill another service occupying --port instead of shifting")
    p_sf.add_argument(
        "--lease-mode",
        choices=["auto_test", "human_acceptance"],
        default=None,
        help="Protect human_acceptance frontend from eviction (omitting preserves active human lease)",
    )
    p_sf.add_argument("--lease-minutes", type=int, default=120, help="Human acceptance lease duration in minutes")

    p_mp = sub.add_parser(
        "start-pf-micro-proxy",
        help="Start or reuse lightweight origin-rewriting proxy for unchanged senguo-pf-micro-front",
    )
    p_mp.add_argument("--port", type=int, default=3031, help="Preferred micro-front proxy port")
    p_mp.add_argument("--manage-port", type=int, default=8095, help="Local senguo-pf-manage-frontend port")
    p_mp.add_argument("--manage-dir", default="", help="Optional senguo-pf-manage-frontend worktree dir to write VUE_APP_QIANKUNURL")
    p_mp.add_argument("--host", default="pfzone.senguo.me", help="Local dev host (default pfzone.senguo.me)")
    p_mp.add_argument("--upstream", default="https://pftest.senguo.me", help="Upstream micro-front origin")
    p_mp.add_argument("--backend-port", type=int, default=0, help="Local pf-backend port (overrides --backend)")
    p_mp.add_argument("--backend", default="", help="Local pf-backend fallback URL (inherits manage-dir proxy target or :8897)")
    p_mp.add_argument("--timeout", type=int, default=15, help="Startup verification timeout in seconds")
    p_mp.add_argument("--restart", action="store_true", help="Force restart proxy even if already healthy")

    p_kd = sub.add_parser("kill-dir", help="Kill dev processes bound to a directory and restore temporary proxy configs")
    p_kd.add_argument("--dir", required=True)
    p_kd.add_argument("--force", action="store_true", help="Allow killing workspace root containing .worktrees")
    p_kd.add_argument("--dry-run", action="store_true")

    p_sp = sub.add_parser("stop", help="Stop dev servers by port or keyword and restore temporary proxy configs")
    p_sp.add_argument("--port", type=int, default=0)
    p_sp.add_argument("--match", default="")
    p_sp.add_argument("--force", action="store_true", help="Override active human_acceptance lease protection")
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
