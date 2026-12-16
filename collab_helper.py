#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Lightweight collaboration helper: conversation status titles & correction memory (Python 3.7+ stdlib)."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sys
import urllib.error
import urllib.request

DEFAULT_PREFS_DIR = Path.home() / ".config" / "agent-prefs"

STATUS_LABELS = {
    "working": "[⚙️ 进行中]",
    "decide": "[🤔 待拍板]",
    "verify": "[🧪 待验收]",
    "release": "[🚀 待发版]",
    "sync": "[💬 待同步]",
    "blocked": "[🚧 卡住了]",
    "done": "[✅ 已完成]",
}

STATUS_PREFIX_RE = re.compile(
    r"^\s*\[(?:⚙️\s*进行中|🤔\s*待拍板|🧪\s*待验收|🚀\s*待发版|💬\s*待同步|🚧\s*卡住了|✅\s*已完成)\]\s*"
)


def _utc_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _call_conversation_service(method, payload):
    addr = (os.environ.get("ANTIGRAVITY_LS_ADDRESS") or "").strip()
    csrf = (os.environ.get("ANTIGRAVITY_CSRF_TOKEN") or "").strip()
    if not addr or not csrf:
        raise RuntimeError("ANTIGRAVITY_LS_ADDRESS or ANTIGRAVITY_CSRF_TOKEN is not set in environment")
    url = "http://%s/product.v1.ConversationService/%s" % (addr, method)
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": csrf,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace"))
    except urllib.error.HTTPError as exc:
        body = ""
        try:
            body = exc.read().decode("utf-8", errors="replace")
        except Exception:
            pass
        raise RuntimeError("HTTP %s: %s" % (exc.code, body[:300]))


def strip_status_prefix(title):
    return STATUS_PREFIX_RE.sub("", (title or "").strip()).strip()


def cmd_set_status(args):
    conv_id = (args.conversation_id or os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip()
    if not conv_id:
        print(json.dumps({"ok": False, "error": "missing conversation_id"}, ensure_ascii=False))
        return 1

    prefix = STATUS_LABELS[args.status]
    base_title = (args.title or "").strip()
    if not base_title:
        info = _call_conversation_service("GetConversation", {"conversationId": conv_id})
        conv = info.get("conversation") if isinstance(info, dict) and "conversation" in info else info
        ann = (conv or {}).get("annotations") or {}
        st = (conv or {}).get("state") or {}
        existing = ann.get("title") or st.get("summary") or "未命名任务"
        base_title = strip_status_prefix(existing) or "未命名任务"
    else:
        base_title = strip_status_prefix(base_title)

    new_title = "%s %s" % (prefix, base_title)
    _call_conversation_service(
        "UpdateConversation",
        {"conversationId": conv_id, "annotations": {"title": new_title}},
    )
    print(json.dumps({"ok": True, "conversation_id": conv_id, "status": args.status, "title": new_title}, ensure_ascii=False))
    return 0


def _ensure_prefs_dir(prefs_dir):
    pdir = Path(prefs_dir).expanduser().resolve()
    pdir.mkdir(parents=True, exist_ok=True)
    pref_md = pdir / "learned_preferences.md"
    if not pref_md.exists():
        pref_md.write_text(
            "# 已沉淀的个人决策偏好与纠偏原则\n\n"
            "本文件由协作纠偏机制维护（仅记录已确认的长期原则；可随时手工编辑或删减）。\n\n",
            encoding="utf-8",
        )
    return pdir, pdir / "corrections.jsonl", pref_md


def cmd_log_correction(args):
    pdir, jsonl_path, pref_md = _ensure_prefs_dir(args.prefs_dir)
    entry = {
        "timestamp": _utc_iso(),
        "domain": args.domain.strip(),
        "original_recommendation": args.original.strip(),
        "user_correction": args.correction.strip(),
        "principle": args.principle.strip(),
        "scope": args.scope,
    }
    with open(str(jsonl_path), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")

    # Count similar domain entries (exclude scope=once temporary/task-specific workarounds)
    domain_count = 0
    for line in jsonl_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
            if row.get("domain") == entry["domain"] and row.get("scope") != "once":
                domain_count += 1
        except ValueError:
            continue

    promoted = False
    candidate_for_review = False
    if entry["scope"] != "once":
        if args.promote:
            existing_md = pref_md.read_text(encoding="utf-8")
            bullet = "- **[%s | %s]** %s（纠偏依据：%s）\n" % (
                entry["scope"], entry["domain"], entry["principle"], entry["user_correction"]
            )
            if entry["principle"] not in existing_md:
                with open(str(pref_md), "a", encoding="utf-8") as fh:
                    fh.write(bullet)
                promoted = True
        elif domain_count >= 2:
            candidate_for_review = True

    print(json.dumps({
        "ok": True,
        "logged": entry,
        "domain_count": domain_count,
        "promoted_to_preferences": promoted,
        "candidate_for_review": candidate_for_review,
        "preferences_file": str(pref_md),
    }, indent=2, ensure_ascii=False))
    return 0


def cmd_list_corrections(args):
    _, jsonl_path, pref_md = _ensure_prefs_dir(args.prefs_dir)
    rows = []
    if jsonl_path.exists():
        for line in jsonl_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    rows.append(json.loads(line))
                except ValueError:
                    continue
    rows = rows[-int(args.limit):]
    print(json.dumps({
        "ok": True,
        "count": len(rows),
        "preferences_file": str(pref_md),
        "learned_preferences": pref_md.read_text(encoding="utf-8"),
        "recent_corrections": rows,
    }, indent=2, ensure_ascii=False))
    return 0


def _ensure_playbooks_file(prefs_dir):
    pdir = Path(prefs_dir).expanduser().resolve()
    pdir.mkdir(parents=True, exist_ok=True)
    pb_path = pdir / "test-playbooks.json"
    if not pb_path.exists():
        pb_path.write_text(json.dumps({"schema_version": 1, "playbooks": {}}, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return pb_path


def cmd_playbook(args):
    pb_path = _ensure_playbooks_file(args.prefs_dir)
    data = json.loads(pb_path.read_text(encoding="utf-8"))
    books = data.setdefault("playbooks", {})

    if args.pb_action == "list":
        print(json.dumps({"ok": True, "file": str(pb_path), "repos": sorted(books.keys()), "playbooks": books}, indent=2, ensure_ascii=False))
        return 0

    repo_key = (args.repo or "").strip()
    if not repo_key:
        print(json.dumps({"ok": False, "error": "--repo is required"}, ensure_ascii=False))
        return 1

    if args.pb_action == "get":
        print(json.dumps({"ok": True, "repo": repo_key, "playbook": books.get(repo_key)}, indent=2, ensure_ascii=False))
        return 0

    if args.pb_action == "set":
        entry = books.get(repo_key) or {"repo": repo_key}
        if args.kind:
            entry["kind"] = args.kind
        if args.commands:
            entry["commands"] = [x.strip() for x in args.commands.split(";;") if x.strip()]
        if args.podlog_service:
            entry["podlog_service"] = args.podlog_service.strip()
        if args.prerequisites:
            entry["prerequisites"] = [x.strip() for x in args.prerequisites.split(";;") if x.strip()]
        if args.notes:
            entry["notes"] = args.notes.strip()
        entry["updated_at"] = _utc_iso()
        books[repo_key] = entry
        pb_path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(json.dumps({"ok": True, "file": str(pb_path), "repo": repo_key, "playbook": entry}, indent=2, ensure_ascii=False))
        return 0
    return 2


def main(argv=None):
    parser = argparse.ArgumentParser(description="Collaboration helper for status titles and correction memory")
    parser.add_argument("--prefs-dir", default=str(DEFAULT_PREFS_DIR))
    sub = parser.add_subparsers(dest="command")

    p_st = sub.add_parser("set-status", help="Set status icon prefix on current conversation title")
    p_st.add_argument("status", choices=sorted(STATUS_LABELS.keys()))
    p_st.add_argument("--title", default="", help="Optional clean base title (defaults to preserving current title)")
    p_st.add_argument("--conversation-id", default="", help="Override conversation ID (defaults to ANTIGRAVITY_CONVERSATION_ID)")

    p_log = sub.add_parser("log-correction", help="Record a user correction for preference learning")
    p_log.add_argument("--domain", required=True, help="Business/technical domain, e.g. ui-compat, api-design, release")
    p_log.add_argument("--original", required=True, help="Agent's original recommendation")
    p_log.add_argument("--correction", required=True, help="User's actual decision/correction")
    p_log.add_argument("--principle", required=True, help="Reusable principle distilled from this correction")
    p_log.add_argument("--scope", choices=("global", "project", "once"), default="global")
    p_log.add_argument("--promote", action="store_true", help="Immediately promote to learned_preferences.md")

    p_ls = sub.add_parser("list-corrections", help="Show learned preferences and recent corrections")
    p_ls.add_argument("--limit", type=int, default=20)

    p_pb = sub.add_parser("playbook", help="Read or record per-repo test playbooks")
    p_pb.add_argument("pb_action", choices=("list", "get", "set"))
    p_pb.add_argument("--repo", default="", help="Repository name, e.g. pf-backend, senguo-pf-manage-frontend")
    p_pb.add_argument("--kind", default="", help="e.g. python-backend, web-frontend, wxapp, flutter-pad")
    p_pb.add_argument("--commands", default="", help="Test/build commands separated by ';;'")
    p_pb.add_argument("--podlog-service", default="", help="Podlog service name for log verification")
    p_pb.add_argument("--prerequisites", default="", help="Required accounts/devices/permissions separated by ';;'")
    p_pb.add_argument("--notes", default="", help="Additional verified testing notes")

    args = parser.parse_args(argv)
    if not args.command:
        parser.print_help()
        return 2
    if args.command == "set-status":
        return cmd_set_status(args)
    if args.command == "log-correction":
        return cmd_log_correction(args)
    if args.command == "list-corrections":
        return cmd_list_corrections(args)
    if args.command == "playbook":
        return cmd_playbook(args)
    return 2


if __name__ == "__main__":
    sys.exit(main())
