#!/usr/bin/env python3
"""Antigravity historical transcript Token & efficiency audit script.

Usage:
  python3 ~/.config/agent-prefs/token_audit.py
  python3 ~/.config/agent-prefs/token_audit.py --days 7
  python3 ~/.config/agent-prefs/token_audit.py --since 2026-12-10T18:00:00Z
  python3 ~/.config/agent-prefs/token_audit.py --compare 2026-12-10T18:00:00Z
"""

import argparse
import glob
import json
import os
from collections import Counter
from datetime import datetime, timedelta, timezone

BRAIN_DIR = os.path.expanduser("~/.gemini/antigravity/brain")
IMG_EXTS = (".png", ".jpg", ".jpeg", ".webp", ".gif")


def unquote(v):
    if isinstance(v, str) and len(v) >= 2 and v[0] == '"' and v[-1] == '"':
        try:
            return json.loads(v)
        except Exception:
            return v.strip('"')
    return v


def parse_ts(ts_str):
    if not ts_str:
        return None
    s = ts_str.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


def scan_sessions(since_dt=None, until_dt=None):
    paths = sorted(glob.glob(os.path.join(BRAIN_DIR, "*/.system_generated/logs/transcript.jsonl")))
    stats = {
        "sessions": 0,
        "main_sessions": 0,
        "sub_sessions": 0,
        "steps": 0,
        "input_tokens": 0,
        "cache_read_tokens": 0,
        "output_tokens": 0,
        "over_200k_steps": 0,
        "over_300k_steps": 0,
        "poll_calls": 0,
        "main_img_reads": 0,
        "main_screenshots": 0,
        "research_total": 0,
        "research_flash": 0,
        "cold_restarts": 0,
        "cold_restart_tokens": 0,
        "models": Counter(),
    }

    for p in paths:
        s_created = None
        has_user = False
        s_steps = 0
        s_in = 0
        s_cr = 0
        s_out = 0
        s_200k = 0
        s_300k = 0
        s_poll = 0
        s_img_rd = 0
        s_ss = 0
        s_res_tot = 0
        s_res_flash = 0
        s_cold = 0
        s_cold_tok = 0
        s_models = Counter()

        with open(p, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except Exception:
                    continue
                if s_created is None and obj.get("created_at"):
                    s_created = parse_ts(obj.get("created_at"))
                t = obj.get("type")
                if t == "USER_INPUT":
                    has_user = True
                elif t == "PLANNER_RESPONSE":
                    s_steps += 1
                    inp = obj.get("input_tokens") or 0
                    cr = obj.get("cache_read_tokens") or 0
                    out = obj.get("output_tokens") or 0
                    ctx = inp + cr
                    s_in += inp
                    s_cr += cr
                    s_out += out
                    if ctx > 200_000:
                        s_200k += 1
                    if ctx > 300_000:
                        s_300k += 1
                    if inp > 50_000 and cr == 0 and s_steps > 1:
                        s_cold += 1
                        s_cold_tok += inp
                    s_models[obj.get("model") or "unknown"] += 1

                    for tc in (obj.get("tool_calls") or []):
                        name = tc.get("name") or ""
                        raw_args = tc.get("args") or tc.get("arguments") or {}
                        args = {k: unquote(v) for k, v in raw_args.items()} if isinstance(raw_args, dict) else {}
                        if name == "manage_task" and str(args.get("Action", "")) == "status":
                            s_poll += 1
                        elif name == "invoke_subagent" and str(args.get("TypeName", "")) == "research":
                            s_res_tot += 1
                            if "flash" in str(args.get("Model", "")).lower():
                                s_res_flash += 1
                        elif name == "read_file":
                            fp = str(args.get("Path", "")).lower()
                            if fp.endswith(IMG_EXTS):
                                s_img_rd += 1
                        elif name == "call_mcp_tool" and "screenshot" in str(args.get("ToolName", "")).lower():
                            s_ss += 1

        if s_steps == 0:
            continue
        if since_dt and (s_created is None or s_created < since_dt):
            continue
        if until_dt and (s_created is None or s_created >= until_dt):
            continue

        stats["sessions"] += 1
        if has_user:
            stats["main_sessions"] += 1
            stats["main_img_reads"] += s_img_rd
            stats["main_screenshots"] += s_ss
        else:
            stats["sub_sessions"] += 1
        stats["steps"] += s_steps
        stats["input_tokens"] += s_in
        stats["cache_read_tokens"] += s_cr
        stats["output_tokens"] += s_out
        stats["over_200k_steps"] += s_200k
        stats["over_300k_steps"] += s_300k
        stats["poll_calls"] += s_poll
        stats["research_total"] += s_res_tot
        stats["research_flash"] += s_res_flash
        stats["cold_restarts"] += s_cold
        stats["cold_restart_tokens"] += s_cold_tok
        stats["models"] += s_models

    return stats


def fmt_pct(num, den):
    if den <= 0:
        return "N/A"
    return f"{num / den * 100:.1f}%"


def print_report(label, st):
    tot = st["input_tokens"] + st["cache_read_tokens"] + st["output_tokens"]
    avg_step = tot // st["steps"] if st["steps"] else 0
    print(f"=== {label} ===")
    print(f"  会话数:               {st['sessions']} (主会话 {st['main_sessions']} / 子代理 {st['sub_sessions']})")
    print(f"  总规划步数:           {st['steps']:,}")
    print(f"  总 Token 消耗:        {tot:,} (均每步 {avg_step:,})")
    print(f"    - Uncached Input:   {st['input_tokens']:,}")
    print(f"    - Cache Read:       {st['cache_read_tokens']:,} (命中率 {fmt_pct(st['cache_read_tokens'], st['input_tokens'] + st['cache_read_tokens'])})")
    print(f"    - Output:           {st['output_tokens']:,}")
    print(f"  重上下文步占比 (>200K): {st['over_200k_steps']} ({fmt_pct(st['over_200k_steps'], st['steps'])})")
    print(f"  超重上下文占比 (>300K): {st['over_300k_steps']} ({fmt_pct(st['over_300k_steps'], st['steps'])})")
    print(f"  缓存冷重启 (>50K无缓存): {st['cold_restarts']} 次 (烧掉 {st['cold_restart_tokens']:,} uncached)")
    print(f"  manage_task(status)轮询: {st['poll_calls']} 次 ({fmt_pct(st['poll_calls'], st['steps'])})")
    print(f"  research 子代理切Flash: {st['research_flash']} / {st['research_total']} ({fmt_pct(st['research_flash'], st['research_total'])})")
    print(f"  主会话直接读图/截图:   读图 {st['main_img_reads']} 次 + 截图 {st['main_screenshots']} 次")


def main():
    parser = argparse.ArgumentParser(description="Audit Antigravity transcript token efficiency")
    parser.add_argument("--days", type=int, default=0, help="Only include sessions created in last N days")
    parser.add_argument("--since", default="", help="ISO timestamp lower bound (e.g. 2026-12-10T18:00:00Z)")
    parser.add_argument("--compare", default="", help="ISO split timestamp to compare BEFORE vs AFTER")
    args = parser.parse_args()

    if args.compare:
        split_dt = parse_ts(args.compare)
        if not split_dt:
            raise SystemExit(f"Invalid --compare timestamp: {args.compare}")
        before = scan_sessions(until_dt=split_dt)
        after = scan_sessions(since_dt=split_dt)
        print_report(f"优化前 (< {args.compare})", before)
        print()
        print_report(f"优化后 (>= {args.compare})", after)
        return

    since_dt = None
    if args.since:
        since_dt = parse_ts(args.since)
    elif args.days > 0:
        since_dt = datetime.now(timezone.utc) - timedelta(days=args.days)

    label = f"最近 {args.days} 天" if args.days > 0 else (f"自 {args.since} 起" if args.since else "全量历史会话")
    st = scan_sessions(since_dt=since_dt)
    print_report(label, st)


if __name__ == "__main__":
    main()
