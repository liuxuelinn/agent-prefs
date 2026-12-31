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
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from dev_guard_state import (  # noqa: E402
    ExclusiveFileLock, FRONTEND_LOCK_FILE, GUARD_DIR, HEAVY_REPO_NAMES, MICRO_PROXY_LOCK_FILE,
    _frontend_protected_backend_ports_and_tasks, acquire_guard_lifecycle_locks,
    active_human_acceptance_targets, apply_frontend_proxy_binding, build_frontend_log_path, check_log_compile_errors,
    classify_dev_command, collect_subtree, default_health_path, default_preferred_port, detect_frontend_framework,
    detect_repo_proxy_kind, extract_micro_backend_url, extract_micro_flag, extract_micro_manage_port,
    find_paired_manage_ports_under, format_duration, get_recorded_proxy_binding, group_matched_dev_services,
    has_any_registered_pf_backends, has_direct_frontend_human_lease, infer_task_id, is_human_acceptance_protected,
    is_protected_process, is_tcp_port_listening_fast, is_unsafe_broad_kill_dir, kill_pids,
    kill_process_group_and_subtree, load_proxy_backups, parse_cwds_and_ports, parse_etime_seconds,
    parse_system_memory_summary, parse_top_mem_map, prepare_cra_low_mem_override, prepare_pf_easy_rsbuild_cmd, purge_dead_pf_backends_registry,
    read_effective_qiankun_url, reconcile_orphaned_proxy_backups, record_frontend_human_lease,
    release_frontend_human_lease, render_status_output, reserved_human_frontend_ports, resolve_node_bin, resolve_paired_manage_service,
    restore_proxy_backups_under, restore_proxy_state_snapshot, rollback_manage_qiankun_binding,
    snapshot_current_proxy_state, spawn_micro_proxy_proc, verify_pf_micro_proxy, was_ever_human_acceptance_dir,
)

LOG_FILE = GUARD_DIR / "guard.log"
MAX_LOG_BYTES = 1024 * 1024
DEFAULT_MAX_HEAVY = 3
AUTO_TEST_IDLE_SEC = 25 * 60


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
    if not pids:
        return {}, {}, {}
    pid_arg = ",".join(str(x) for x in pids)
    return parse_cwds_and_ports(
        run_cmd(["lsof", "-a", "-p", pid_arg, "-d", "cwd", "-Fn"]),
        run_cmd(["lsof", "-nP", "-a", "-p", pid_arg, "-iTCP"]),
    )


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
    return procs, group_matched_dev_services(matched, procs, self_anc, cwds, listen_ports, estab_counts, mem_map)


def _port_owned_by_other_live_frontend(
    port: int,
    target_dir: str,
    all_services: list[dict[str, Any]],
    descend: bool = False,
) -> bool:
    if port <= 0:
        return False
    for s in all_services:
        if s["kind"] not in ("heavy_frontend", "frontend") or port not in s["ports"]:
            continue
        s_real = safe_realpath(s["cwd"])
        same = (s_real == target_dir or s_real.startswith(target_dir + os.sep)) if descend else (s_real == target_dir)
        if not same:
            return True
    return False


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

    return render_status_output(sys_mem, services, bool(args.json))


def cmd_prune(args: argparse.Namespace) -> int:
    with acquire_guard_lifecycle_locks():
        if not args.dry_run:
            purge_dead_pf_backends_registry(is_tcp_port_in_use)
        _, services = collect_dev_services()
        protected_tasks, protected_dirs = active_human_acceptance_targets()
        human_expired_idle_sec = int(args.idle_hours * 3600)
        auto_idle_sec = int(args.auto_idle_minutes * 60)
        actions: list[dict[str, Any]] = []
        pruned_roots: set[int] = set()

        # Pass 1: prune regular services first so Pass 2 sees whether a paired manage-frontend was just pruned
        has_active_pf_app = (
            any("app.py" in (x.get("full_args") or "") and x["kind"] == "backend" and x["cwd_exists"] for x in services)
            or has_any_registered_pf_backends(is_tcp_port_in_use if args.dry_run else None)
        )
        micro_services: list[dict[str, Any]] = []
        for s in services:
            full_args = s.get("full_args") or ""
            if extract_micro_manage_port(full_args) > 0:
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
            elif "celery_asyn_work_yy" in full_args and not has_active_pf_app:
                reason = "orphaned_celery_no_active_pf_backend"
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
                pruned_roots.add(s["root_pid"])
                killed = kill_pids(s["pids"], dry_run=args.dry_run)
                if not args.dry_run and paired_manage and paired_manage["root_pid"] not in pruned_roots and paired_manage.get("cwd"):
                    rollback_manage_qiankun_binding(safe_realpath(paired_manage["cwd"]), "", manage_still_running=True)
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

    def _evict_service_item(svc: dict[str, Any], reason_tag: str, peer_svcs: list[dict[str, Any]], log_prefix: str) -> None:
        s_real = safe_realpath(svc["cwd"])
        killed = kill_pids(svc["pids"], dry_run=dry_run)
        if not dry_run and s_real and svc["kind"] != "backend":
            release_frontend_human_lease(s_real, descend=False)
            restore_proxy_backups_under(s_real, descend=False)
        cleaned.append(
            {"reason": reason_tag, "root_pid": svc["root_pid"], "ports": svc["ports"], "mem_mb": svc["mem_mb"], "cwd": svc["cwd"], "pids": killed}
        )
        if svc["ports"]:
            cleaned.extend(_kill_paired_micro_proxies(set(svc["ports"]), peer_svcs, dry_run=dry_run))
        if not dry_run:
            log_event(f"{log_prefix} root={svc['root_pid']} ports={svc['ports']} cwd={svc['cwd']} killed={killed}")

    # Pass A: purge only broken dead-worktree or forbidden loop processes before validating protected slot cap
    for s in services:
        reason = "dead_worktree_cwd" if not s["cwd_exists"] else ("restart_loop_forbidden" if s["kind"] == "loop" else None)
        if reason:
            _evict_service_item(s, reason, services, f"slot-clean:{reason}")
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
    # Fail fast BEFORE killing any live auto_test frontend if protected slots already fill/exceed cap!
    if len(protected_heavy) > allowed_other and not force:
        err_payload = {
            "ok": False,
            "error": "HEAVY_SLOT_EXHAUSTED",
            "max_heavy": eff_max_heavy,
            "active_protected_count": len(protected_heavy),
            "active_protected": [
                {"task_id": p.get("task_id") or "", "ports": p.get("ports"), "mem_mb": p.get("mem_mb"), "cwd": p.get("cwd")}
                for p in protected_heavy
            ],
            "cleaned": cleaned,
            "system": sys_mem,
            "hint": (
                f"当前已有 {len(protected_heavy)} 个正在人工验收的重型前端受保护运行（槽位上限 {eff_max_heavy}），"
                "为防止 24GB 内存/Swap 打爆，已拒绝超发启动新重型前端；请先完成并停止其中一个验收前端（dev_guard.py kill-dir），或显式传 --force。"
            ),
        }
        return False, eff_max_heavy, cleaned, err_payload

    # Pass B: request is permitted -> reclaim idle auto_test heavy frontends first
    still_evictable: list[dict[str, Any]] = []
    evicted_idle_roots: set[int] = set()
    for s in evictable:
        s_real = safe_realpath(s["cwd"])
        if not was_ever_human_acceptance_dir(s_real) and s["estab"] == 0 and s["etime_sec"] >= AUTO_TEST_IDLE_SEC:
            _evict_service_item(s, "idle_auto_test_over_25m", remaining, "slot-clean:idle_auto_test_over_25m")
            evicted_idle_roots.add(s["root_pid"])
        else:
            still_evictable.append(s)
    if evicted_idle_roots:
        other_heavy = [s for s in other_heavy if s["root_pid"] not in evicted_idle_roots]
    evictable = still_evictable

    if len(other_heavy) > allowed_other:
        needed = len(other_heavy) - allowed_other
        evictable.sort(key=lambda s: (0 if s["estab"] == 0 else 1, -s["etime_sec"]))
        protected_heavy.sort(key=lambda s: (0 if s["estab"] == 0 else 1, -s["etime_sec"]))
        # Unprotected slots evicted first; when force=True and protected exceeds cap, evict oldest/idle protected slot to preserve hard cap
        to_evict = (evictable + protected_heavy)[:needed]
        for s in to_evict:
            _evict_service_item(s, f"heavy_slot_limit_{eff_max_heavy}", remaining, "ensure-slot:evict")

    return True, eff_max_heavy, cleaned, None


def cmd_ensure_slot(args: argparse.Namespace) -> int:
    keep_dir = os.path.realpath(os.path.expanduser(args.keep_dir)) if args.keep_dir else ""
    with acquire_guard_lifecycle_locks():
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
    force = bool(getattr(args, "force", False))
    if target in ("", "/", os.path.realpath(str(Path.home()))) or (not force and is_unsafe_broad_kill_dir(target)):
        print(json.dumps({"ok": False, "error": f"refusing unsafe broad kill-dir target: {target}"}, ensure_ascii=False))
        return 1

    # Anchor path match at boundaries and ignore symlink-resolved <main_repo>/node_modules/... inside worktree processes
    target_variants = sorted({target, abs_input}, key=len, reverse=True)
    boundary_patterns = [
        re.compile(r"(?:^|[\s=\"'])" + re.escape(tv) + r"(?!/node_modules(?:/|$))(?:$|[\s/\"'])")
        for tv in target_variants
        if len(tv) > 3
    ]

    with acquire_guard_lifecycle_locks():
        procs, services = collect_dev_services()
        if not force and is_unsafe_broad_kill_dir(target, [safe_realpath(s["cwd"]) for s in services if s.get("cwd")]):
            print(json.dumps({"ok": False, "error": f"refusing unsafe broad kill-dir target: {target}"}, ensure_ascii=False))
            return 1
        self_anc = get_self_ancestry(procs)

        roots_to_kill: set[int] = set()
        killed_ports: set[int] = {
            pt
            for pt in find_paired_manage_ports_under(target)
            if not _port_owned_by_other_live_frontend(pt, target, services, descend=True)
        }
        svc_pids: set[int] = set()
        has_external_pf_app = any(
            "app.py" in (x.get("full_args") or "")
            and x["kind"] == "backend"
            and x["cwd_exists"]
            and not (safe_realpath(x["cwd"]) == target or safe_realpath(x["cwd"]).startswith(target + os.sep))
            for x in services
        )

        for s in services:
            svc_pids.update(s["pids"])
            full_args = s.get("full_args") or s.get("args") or ""
            if "celery_asyn_work_yy" in full_args and os.path.isdir(target) and has_external_pf_app:
                continue
            s_real = safe_realpath(s["cwd"])
            in_cwd = bool(s_real and (s_real == target or s_real.startswith(target + os.sep)))
            in_args = any(pat.search(full_args) for pat in boundary_patterns)
            if in_cwd or in_args:
                roots_to_kill.add(s["root_pid"])
                for pt in s["ports"]:
                    killed_ports.add(pt)

        # Also catch unrecognized custom TCP listening servers (e.g. node custom_server.js) bound under target
        raw_listen = run_cmd(["lsof", "-nP", "-iTCP", "-sTCP:LISTEN"])
        extra_listen_ports: dict[int, list[int]] = {}
        for ln in raw_listen.splitlines()[1:]:
            cols = ln.split()
            if len(cols) < 9 or not cols[1].isdigit():
                continue
            lpid = int(cols[1])
            if lpid in self_anc or lpid in svc_pids or lpid not in procs or is_protected_process(procs[lpid]):
                continue
            m_pt = re.search(r":(\d+)\s*\(LISTEN\)", " ".join(cols[8:]))
            if m_pt:
                extra_listen_ports.setdefault(lpid, []).append(int(m_pt.group(1)))
        if extra_listen_ports:
            extra_cwds, _, _ = get_cwds_and_ports(sorted(extra_listen_ports))
            for lpid, lports in extra_listen_ports.items():
                lcwd = safe_realpath(extra_cwds.get(lpid, ""))
                largs = procs[lpid].get("args", "")
                if (lcwd and (lcwd == target or lcwd.startswith(target + os.sep))) or any(
                    pat.search(largs) for pat in boundary_patterns
                ):
                    roots_to_kill.add(lpid)
                    killed_ports.update(lports)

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
    with acquire_guard_lifecycle_locks():
        _, services = collect_dev_services()
        protected_tasks, protected_dirs = active_human_acceptance_targets()
        matched_roots: set[int] = set()
        stopped_ports: set[int] = set()
        for s in services:
            full_args = s.get("full_args") or s.get("args") or ""
            match_args = full_args if "node_modules" in (args.match or "") else re.sub(r"\S+/node_modules/\S+", "", full_args)
            hit = bool(args.port and args.port in s["ports"]) or bool(
                args.match and (args.match in s["cwd"] or args.match in match_args)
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
                elif not args.dry_run and extract_micro_manage_port(s.get("full_args") or "") > 0:
                    _, paired_mng = resolve_paired_manage_service(s, services)
                    if paired_mng and paired_mng["root_pid"] not in matched_roots and paired_mng.get("cwd"):
                        rollback_manage_qiankun_binding(safe_realpath(paired_mng["cwd"]), "", manage_still_running=True)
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


def _is_ipv4_tcp_open(port: int) -> bool:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.12)
            return s.connect_ex(("127.0.0.1", port)) == 0
    except OSError:
        return False


def _http_probe(port: int, path: str = "/", timeout: float = 3.0) -> int:
    if not port:
        return 0
    norm_path = path if path.startswith("/") else f"/{path}"
    out = run_cmd(
        ["curl", "--noproxy", "*", "-g", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", str(timeout), f"http://127.0.0.1:{port}{norm_path}"],
        timeout=int(timeout) + 2,
    ).strip()
    code = int(out) if out.isdigit() else 0
    if code > 0 or _is_ipv4_tcp_open(port):
        return code
    out6 = run_cmd(
        ["curl", "--noproxy", "*", "-g", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", str(timeout), f"http://[::1]:{port}{norm_path}"],
        timeout=int(timeout) + 2,
    ).strip()
    return int(out6) if out6.isdigit() else 0


def _reload_manage_frontend_if_qiankun_changed(
    manage_dir: str,
    manage_port: int,
    new_qiankun_url: str,
    prev_qiankun_url: str,
    force: bool = False,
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

    lease_mode = "human_acceptance" if has_direct_frontend_human_lease(real_manage) else None
    ns = argparse.Namespace(
        dir=real_manage, port=manage_port, backend_port=0, backend_target=binding.get("backend_target") or "",
        health_path="/manage/", max_heavy=DEFAULT_MAX_HEAVY, max_mem_mb=3584, node_version="", timeout=150,
        restart=True, force=force, force_port=False, lease_mode=lease_mode, lease_minutes=120,
        _skip_micro_repair=True, _holding_micro_lock=True,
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
    with acquire_guard_lifecycle_locks():
        return _cmd_start_pf_micro_proxy_locked(args)


def _cmd_start_pf_micro_proxy_locked(args: argparse.Namespace) -> int:
    proxy_script = GUARD_DIR / "pf_micro_proxy.mjs"
    if not proxy_script.exists():
        print(json.dumps({"ok": False, "error": f"proxy script not found: {proxy_script}"}, ensure_ascii=False))
        return 1

    real_manage_dir = os.path.realpath(os.path.expanduser(args.manage_dir)) if args.manage_dir else ""
    recorded_manage = get_recorded_proxy_binding(real_manage_dir) if real_manage_dir else None
    inherited_backend = str((recorded_manage or {}).get("backend_target") or "")
    backend_url = (f"http://127.0.0.1:{args.backend_port}" if args.backend_port else (args.backend or inherited_backend)) or "http://127.0.0.1:8897"
    prev_qiankun = read_effective_qiankun_url(real_manage_dir) if real_manage_dir else ""
    _, services = collect_dev_services()
    protected_tasks, protected_dirs = active_human_acceptance_targets()

    if args.manage_port and args.manage_port > 0:
        eff_manage_port = args.manage_port
    elif real_manage_dir:
        live_mng = next(
            (
                s
                for s in services
                if s["cwd_exists"]
                and s["kind"] in ("heavy_frontend", "frontend")
                and s["ports"]
                and (safe_realpath(s["cwd"]) == real_manage_dir or safe_realpath(s["cwd"]).startswith(real_manage_dir + os.sep))
            ),
            None,
        )
        eff_manage_port = (live_mng["ports"][0] if live_mng else int((recorded_manage or {}).get("port") or 0)) or 8095
    else:
        eff_manage_port = 8095

    if real_manage_dir:
        foreign_mng = next(
            (
                s
                for s in services
                if s["kind"] in ("heavy_frontend", "frontend")
                and eff_manage_port in s["ports"]
                and safe_realpath(s["cwd"]) != real_manage_dir
                and not safe_realpath(s["cwd"]).startswith(real_manage_dir + os.sep)
            ),
            None,
        )
        if foreign_mng is not None:
            print(
                json.dumps(
                    {
                        "ok": False,
                        "action": "start-pf-micro-proxy",
                        "error": "MANAGE_PORT_OWNED_BY_OTHER_DIR",
                        "manage_port": eff_manage_port,
                        "manage_dir": real_manage_dir,
                        "owner_dir": foreign_mng["cwd"],
                        "hint": f"端口 :{eff_manage_port} 当前归属其他前端目录 {foreign_mng['cwd']}；请省略 --manage-port 自动识别或先启动 {real_manage_dir}。",
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 3

    def _blocked_by_other_human_manage(micro_svc: dict[str, Any]) -> dict[str, Any] | None:
        if getattr(args, "force", False):
            return None
        _, pm = resolve_paired_manage_service(micro_svc, services)
        if not pm:
            return None
        pm_real = safe_realpath(pm["cwd"])
        if real_manage_dir and (pm_real == real_manage_dir or pm_real.startswith(real_manage_dir + os.sep)):
            return None
        return pm if is_human_acceptance_protected(pm_real, protected_tasks, protected_dirs) else None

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
                eff_pid = svc["root_pid"]
                if args.manage_dir:
                    pre_mp_snap = snapshot_current_proxy_state(real_manage_dir)
                    apply_frontend_proxy_binding(args.manage_dir, eff_manage_port, qiankun_url=qiankun_url)
                    attempted, reload_ok, actual_mport = _reload_manage_frontend_if_qiankun_changed(
                        args.manage_dir, eff_manage_port, qiankun_url, prev_qiankun, force=bool(getattr(args, "force", False))
                    )
                    if attempted and not reload_ok and actual_mport > 0 and _blocked_by_other_human_manage(svc) is None:
                        # manage-frontend restarted cleanly onto shifted actual_mport -> re-pair micro-proxy on cur_port!
                        kill_pids(svc["pids"], dry_run=False)
                        time.sleep(0.3)
                        proc_re, re_ok, check, _ = spawn_micro_proxy_proc(
                            proxy_script, cur_port, actual_mport, args.host, args.upstream, backend_url, args.timeout
                        )
                        if re_ok:
                            eff_manage_port = actual_mport
                            eff_pid = proc_re.pid
                            reload_ok = True
                        else:
                            kill_pids([proc_re.pid], dry_run=False)
                    manage_restarted = attempted and reload_ok
                    if attempted and not reload_ok:
                        if actual_mport or recorded_manage is not None or has_direct_frontend_human_lease(real_manage_dir):
                            restore_proxy_state_snapshot(real_manage_dir, pre_mp_snap)
                        else:
                            restore_proxy_backups_under(real_manage_dir, descend=False)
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
                    "ok": True, "action": "start-pf-micro-proxy", "status": "reused", "pid": eff_pid,
                    "port": cur_port, "manage_port": eff_manage_port, "backend": backend_url, "qiankun_url": qiankun_url,
                    "manage_restarted": manage_restarted, "mem_mb": svc["mem_mb"], "rewrite_verified": True, **check,
                }
                print(json.dumps(res, ensure_ascii=False, indent=2))
                return 0

    for svc in same_manage:
        pm_prot = _blocked_by_other_human_manage(svc)
        if pm_prot is not None:
            print(
                json.dumps(
                    {
                        "ok": False,
                        "action": "start-pf-micro-proxy",
                        "error": "PROTECTED_BY_HUMAN_ACCEPTANCE",
                        "manage_port": eff_manage_port,
                        "owner_dir": pm_prot["cwd"],
                        "hint": f"配对在 :{eff_manage_port} 上的微前端代理正处于人工验收保护中；请传自己的 --manage-dir 或显式加 --force。",
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 3
    for svc in same_manage:
        kill_pids(svc["pids"], dry_run=False)
        log_event(f"start-pf-micro-proxy:restart-stop root={svc['root_pid']} manage_port={eff_manage_port}")
    if same_manage:
        time.sleep(0.4)

    try:
        mp_skip = set(range(8897, 8905))
        if not getattr(args, "force", False):
            mp_skip.update(reserved_human_frontend_ports(real_manage_dir))
        target_port = allocate_free_port(args.port, reserved_skip=mp_skip)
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
        pre_mp_snap = snapshot_current_proxy_state(real_manage_dir)
        apply_frontend_proxy_binding(args.manage_dir, eff_manage_port, qiankun_url=qiankun_url)
        attempted, reload_ok, actual_mport = _reload_manage_frontend_if_qiankun_changed(
            args.manage_dir, eff_manage_port, qiankun_url, prev_qiankun, force=bool(getattr(args, "force", False))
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
            if actual_mport or recorded_manage is not None or has_direct_frontend_human_lease(real_manage_dir):
                restore_proxy_state_snapshot(real_manage_dir, pre_mp_snap)
            else:
                restore_proxy_backups_under(real_manage_dir, descend=False)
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
        **last_check,
        "ok": ok, "action": "start-pf-micro-proxy", "status": "started" if ok else "failed", "pid": proc.pid,
        "port": target_port, "requested_port": args.port, "port_shifted": target_port != args.port,
        "manage_port": eff_manage_port, "backend": backend_url, "qiankun_url": qiankun_url,
        "manage_restarted": manage_restarted, "mem_mb": mem_mb, "log_file": log_path, "rewrite_verified": ok,
    }
    if reload_err:
        res["error"] = reload_err
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if ok else 1


def cmd_start_frontend(args: argparse.Namespace) -> int:
    if getattr(args, "_holding_micro_lock", False):
        return _cmd_start_frontend_locked(args)
    with acquire_guard_lifecycle_locks():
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
    own_dir_human = has_direct_frontend_human_lease(target)
    raw_lease_arg = getattr(args, "lease_mode", None)
    if own_dir_human:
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
        and "compiled_qiankun_url" in recorded_binding
        and (recorded_binding.get("compiled_qiankun_url") or "") != read_effective_qiankun_url(target)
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
        is_raw_unmanaged_cra = (
            framework == "cra-rewired"
            and "dev_guard_cra_override_" not in full_args
            and "rsbuild-runner" not in full_args
            and "rsbuild-node" not in full_args
        )
        want_cra_fallback = os.environ.get("DEV_GUARD_USE_CRA", "").strip().lower() in ("1", "true", "yes")
        engine_mismatch = want_cra_fallback and ("rsbuild-runner" in full_args or "rsbuild-node" in full_args)
        _, cur_log_path = build_frontend_log_path(target, cur_port)
        has_compile_err, _ = check_log_compile_errors(cur_log_path)
        code = _http_probe(cur_port, health_path) if cur_port else 0
        if code in (200, 301, 302, 304) and not is_raw_unmanaged_cra and not engine_mismatch and not has_compile_err and not explicit_port_mismatch:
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
    live_prev_port = existing[0]["ports"][0] if (existing and existing[0]["ports"]) else 0
    rec_prev_port = int((recorded_binding or {}).get("port") or 0)
    if rec_prev_port and _port_owned_by_other_live_frontend(rec_prev_port, target, services):
        rec_prev_port = 0
    prev_port = live_prev_port or rec_prev_port
    preferred_port = args.port or prev_port or default_preferred_port(target, framework)
    if preferred_port > 0 and args.force_port and is_tcp_port_in_use(preferred_port) and not args.force:
        _, cur_svcs = collect_dev_services()
        fe_prot_be_ports, _ = _frontend_protected_backend_ports_and_tasks(time.time())
        for s in cur_svcs:
            if preferred_port not in s["ports"]:
                continue
            s_real = safe_realpath(s["cwd"])
            mport, paired_mng = resolve_paired_manage_service(s, cur_svcs)
            if mport and paired_mng:
                s_real = safe_realpath(paired_mng["cwd"])
            norm_dir = os.path.dirname(s_real) if os.path.basename(s_real) == "pfsource" else s_real
            be_port_prot = s["kind"] == "backend" and preferred_port in fe_prot_be_ports
            if norm_dir != target and (be_port_prot or is_human_acceptance_protected(norm_dir, protected_tasks, protected_dirs)):
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "error": "PORT_HELD_BY_HUMAN_ACCEPTANCE",
                            "port": preferred_port,
                            "owner_dir": norm_dir or s["cwd"],
                            "hint": f"端口 :{preferred_port} 正被人工验收服务占用；请去掉 --force-port 自动顺延端口，或显式加 --force。",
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
            killed_backend_port = False
            for s in cur_svcs:
                if preferred_port in s["ports"]:
                    s_real = safe_realpath(s["cwd"])
                    kill_pids(s["pids"], dry_run=False)
                    if s["kind"] == "backend":
                        killed_backend_port = True
                    elif extract_micro_manage_port(s.get("full_args") or "") > 0:
                        _, paired_mng = resolve_paired_manage_service(s, cur_svcs)
                        if paired_mng and paired_mng.get("cwd"):
                            rollback_manage_qiankun_binding(safe_realpath(paired_mng["cwd"]), "", manage_still_running=True)
                    elif s_real and s_real != safe_realpath(str(GUARD_DIR)):
                        release_frontend_human_lease(s_real, descend=False)
                        restore_proxy_backups_under(s_real, descend=False)
                    _, cur_svcs_after = collect_dev_services()
                    _kill_paired_micro_proxies({preferred_port}, cur_svcs_after, dry_run=False)
                    log_event(f"start-frontend:force-port port={preferred_port} root={s['root_pid']}")
            time.sleep(0.5)
            if killed_backend_port:
                purge_dead_pf_backends_registry(is_tcp_port_in_use, explicit_stopped_ports={preferred_port})
        try:
            skip_ports: set[int] = set(range(8897, 8905))
            if preferred_port != 3031:
                skip_ports.add(3031)
            if not args.force and not args.force_port:
                skip_ports.update(reserved_human_frontend_ports(target))
            elif args.force or args.force_port:
                skip_ports.discard(preferred_port)
            port = allocate_free_port(preferred_port, reserved_skip=skip_ports)
        except RuntimeError as exc:
            if recorded_binding is None:
                restore_proxy_backups_under(target, descend=False)
            if raw_lease_arg == "auto_test" and args.force:
                release_frontend_human_lease(target, descend=False)
            print(json.dumps({"ok": False, "action": "start-frontend", "error": str(exc), "dir": target}, ensure_ascii=False))
            return 1
    else:
        port = 0

    # Step 5: strip stale/foreign micro-proxy VUE_APP_QIANKUNURL after crash+port-shift, then apply proxy binding
    pre_start_snapshot = snapshot_current_proxy_state(target)
    if repo_kind == "senguo-pf-manage-frontend" and not getattr(args, "_skip_micro_repair", False):
        eff_qurl = read_effective_qiankun_url(target)
        m_qp = re.search(r":(\d+)/cashierdesk/", eff_qurl)
        if m_qp and ((recorded_binding or {}).get("qiankun_url") or (Path(target) / ".env.development.local").is_file()):
            qport = int(m_qp.group(1))
            _, q_svcs = collect_dev_services()
            live_mp = next((s for s in q_svcs if qport in s["ports"] and extract_micro_manage_port(s.get("full_args") or "") > 0), None)
            mp_mport = extract_micro_manage_port((live_mp or {}).get("full_args") or "") if live_mp else 0
            if not live_mp or (mp_mport not in {p for p in (port, live_prev_port) if p} or _port_owned_by_other_live_frontend(mp_mport, target, q_svcs)):
                rollback_manage_qiankun_binding(target, "", manage_still_running=True)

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

    repo_kind_for_node = detect_repo_proxy_kind(target)
    use_cra_fallback = os.environ.get("DEV_GUARD_USE_CRA", "").strip().lower() in ("1", "true", "yes")
    rsbuild_launch = (
        prepare_pf_easy_rsbuild_cmd(target, port, desired_backend_target)
        if (repo_kind_for_node == "senguo-pf-easy-mobile" and framework == "cra-rewired" and not use_cra_fallback)
        else None
    )
    if rsbuild_launch is not None:
        default_node = "v24.14.0"
        framework = "rsbuild-hybrid"
    elif repo_kind_for_node == "senguo-pf-micro-front" and resolve_node_bin("v14.21.3"):
        default_node = "v14.21.3"
    elif framework in ("cra-rewired", "vue-cli"):
        default_node = "v16.20.2"
    elif framework == "vite":
        default_node = "v24.14.0"
    else:
        default_node = ""
    node_bin = resolve_node_bin(args.node_version or default_node)
    if node_bin:
        env["PATH"] = f"{node_bin}:{env.get('PATH', '')}"

    safe_tag, log_path = build_frontend_log_path(target, port)
    stdin_fd: int | None = None
    stdin_target: Any = subprocess.DEVNULL

    if rsbuild_launch is not None:
        cmd, rsbuild_env = rsbuild_launch
        env.update(rsbuild_env)
    elif framework == "cra-rewired":
        cmd, stdin_fd = prepare_cra_low_mem_override(target, port, safe_tag, args.max_mem_mb)
        stdin_target = stdin_fd
        env["CI"] = "true"
    elif framework == "vue-cli":
        env["NODE_OPTIONS"] = f"--max-old-space-size={args.max_mem_mb}"
        cmd = ["npm", "run", "serve"]
        if port:
            cmd.extend(["--", "--port", str(port)])
    elif framework == "vite":
        script_key = "dev" if "dev" in pkg_scripts else "start"
        cmd = ["npm", "run", "dev"] if script_key == "dev" else ["npm", "start"]
        vite_args: list[str] = []
        if port:
            vite_args.extend(["--port", str(port), "--strictPort"])
        vite_cfg_has_host = any(
            (Path(target) / fn).is_file() and "host:" in (Path(target) / fn).read_text(encoding="utf-8", errors="ignore")
            for fn in ("vite.config.ts", "vite.config.mts", "vite.config.js", "vite.config.mjs")
        )
        if "--host" not in str(pkg_scripts.get(script_key) or "") and not vite_cfg_has_host:
            vite_args.extend(["--host", "127.0.0.1"])
        if vite_args:
            cmd.extend(["--", *vite_args])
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

    # Step 7: wait for HTTP ready + post-compile stability check (give cold CRA5 worktree cache extra headroom)
    cache_dir = Path(target) / "node_modules" / ".cache" / safe_tag
    has_warm_pack = cache_dir.is_dir() and any(cache_dir.glob("*.pack"))
    eff_timeout = (
        max(args.timeout, 210)
        if (framework == "cra-rewired" and args.timeout == 150 and not has_warm_pack)
        else args.timeout
    )
    deadline = time.time() + eff_timeout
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
        stable_deadline = time.time() + 25
        while time.time() < stable_deadline and proc.poll() is None:
            probe = _http_probe(detected_port, health_path, timeout=6.0)
            if probe in (200, 301, 302, 304):
                stable_code = probe
                break
            time.sleep(1.5)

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
        if repo_kind == "senguo-pf-manage-frontend" and not getattr(args, "_skip_micro_repair", False):
            lookup_mports = {
                p
                for p in (live_prev_port, detected_port)
                if p and not _port_owned_by_other_live_frontend(p, target, final_svcs)
            }
            old_micros = [s for s in final_svcs if extract_micro_manage_port(s.get("full_args") or "") in lookup_mports]
            if old_micros and detected_port and (GUARD_DIR / "pf_micro_proxy.mjs").is_file():
                old_m = old_micros[0]
                old_mport = extract_micro_manage_port(old_m.get("full_args") or "")
                old_backend = extract_micro_backend_url(old_m.get("full_args") or "")
                m_backend = proxy_info.get("backend_target") or old_backend or "http://127.0.0.1:8897"
                if old_mport != detected_port or old_backend != m_backend:
                    m_proxy_port = old_m["ports"][0] if old_m["ports"] else 3031
                    old_args = old_m.get("full_args") or ""
                    m_host = extract_micro_flag(old_args, "--host", "pfzone.senguo.me")
                    m_upstream = extract_micro_flag(old_args, "--upstream", "https://pftest.senguo.me")
                    kill_pids(old_m["pids"], dry_run=False)
                    time.sleep(0.3)
                    mp_proc, mp_ok, _, _ = spawn_micro_proxy_proc(
                        GUARD_DIR / "pf_micro_proxy.mjs", m_proxy_port, detected_port, m_host, m_upstream, m_backend, 10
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
        kill_process_group_and_subtree(
            proc.pid,
            sorted(collect_subtree(proc.pid, procs_now, get_self_ancestry(procs_now))),
            dry_run=False,
        )
        downgraded_human = bool(raw_lease_arg == "auto_test" and args.force)
        if downgraded_human:
            release_frontend_human_lease(target, descend=False)
        if recorded_binding is None or downgraded_human or eff_lease_mode != "human_acceptance":
            restore_proxy_backups_under(target, descend=False)
            if live_prev_port:
                _, cur_svcs = collect_dev_services()
                if not _port_owned_by_other_live_frontend(live_prev_port, target, cur_svcs):
                    _kill_paired_micro_proxies({live_prev_port}, cur_svcs, dry_run=False)
        else:
            restore_proxy_state_snapshot(target, pre_start_snapshot)
        mem_mb = 0.0

    log_event(
        f"start-frontend ok={ok} status={status} framework={framework} pid={proc.pid} port={detected_port} "
        f"backend={proxy_info.get('backend_target')} code={stable_code} mem_mb={mem_mb} dir={target}"
    )
    res: dict[str, Any] = {
        "ok": ok, "action": "start-frontend", "status": status, "framework": framework, "pid": proc.pid,
        "port": detected_port, "requested_port": preferred_port,
        "port_shifted": bool(preferred_port and detected_port and preferred_port != detected_port),
        "lease_mode": eff_lease_mode, "backend_target": proxy_info.get("backend_target"),
        "http_code": stable_code, "mem_mb": mem_mb, "log_file": log_path, "dir": target,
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
    p_mp.add_argument("--manage-port", type=int, default=0, help="Local senguo-pf-manage-frontend port (auto-inferred from --manage-dir or 8095)")
    p_mp.add_argument("--manage-dir", default="", help="Optional senguo-pf-manage-frontend worktree dir to write VUE_APP_QIANKUNURL")
    p_mp.add_argument("--host", default="pfzone.senguo.me", help="Local dev host (default pfzone.senguo.me)")
    p_mp.add_argument("--upstream", default="https://pftest.senguo.me", help="Upstream micro-front origin")
    p_mp.add_argument("--backend-port", type=int, default=0, help="Local pf-backend port (overrides --backend)")
    p_mp.add_argument("--backend", default="", help="Local pf-backend fallback URL (inherits manage-dir proxy target or :8897)")
    p_mp.add_argument("--timeout", type=int, default=15, help="Startup verification timeout in seconds")
    p_mp.add_argument("--restart", action="store_true", help="Force restart proxy even if already healthy")
    p_mp.add_argument("--force", action="store_true", help="Override active human_acceptance protection on paired manage port")

    p_kd = sub.add_parser("kill-dir", help="Kill dev processes bound to a directory and restore temporary proxy configs")
    p_kd.add_argument("--dir", required=True)
    p_kd.add_argument("--force", action="store_true", help="Allow killing workspace root containing .worktrees")
    p_kd.add_argument("--dry-run", action="store_true")

    p_sp = sub.add_parser("stop", help="Stop dev servers by port or keyword and restore temporary proxy configs")
    p_sp.add_argument("--port", type=int, default=0)
    p_sp.add_argument("--match", default="")
    p_sp.add_argument("--force", action="store_true", help="Override active human_acceptance lease protection")
    p_sp.add_argument("--dry-run", action="store_true")

    cmd_map = {
        "status": cmd_status,
        "prune": cmd_prune,
        "ensure-slot": cmd_ensure_slot,
        "start-frontend": cmd_start_frontend,
        "start-pf-micro-proxy": cmd_start_pf_micro_proxy,
        "kill-dir": cmd_kill_dir,
        "stop": cmd_stop,
    }
    args = parser.parse_args()
    fn = cmd_map.get(args.cmd)
    return fn(args) if fn else 1


if __name__ == "__main__":
    sys.exit(main())
