#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Lightweight collaboration helper: conversation status titles & correction memory (Python 3.7+ stdlib)."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import urllib.error
import urllib.request

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None

DEFAULT_PREFS_DIR = Path.home() / ".config" / "agent-prefs"

CANONICAL_DOMAINS = (
    "ui",
    "plan",
    "review",
    "test",
    "release",
    "workflow",
    "backend",
    "skill",
    "general",
)

DOMAIN_ALIAS_RULES = (
    ("backend", ("backend", "api", "sql", "db", "schema", "finance", "ledger", "后端", "接口", "账务", "数据库")),
    ("review", ("review", "multi-model", "model", "brainstorm", "评审", "盲审", "脑暴", "模型")),
    ("ui", ("ui", "style", "prototype", "layout", "css", "frontend", "页面", "样式", "交互", "原型")),
    ("plan", ("plan", "doc", "dingtalk", "report", "方案", "文档", "钉钉", "播报", "需求")),
    ("test", ("test", "qa", "verify", "acceptance", "playbook", "测试", "验收", "回归")),
    ("release", ("release", "mr", "pr", "deploy", "git", "publish", "发布", "上线", "合并")),
    ("skill", ("skill", "evolution", "prompt", "rule", "技能", "规则", "进化")),
    ("workflow", ("workflow", "harness", "scope", "client", "gate", "流程", "门禁", "协作")),
)

CORRECTION_STATUSES = ("pending", "adopted", "rewritten", "rejected", "isolated")

STATUS_LABELS = {
    "working": "[⚙️ 进行中]",
    "decide": "[🤔 待拍板]",
    "verify": "[🧪 待验收]",
    "release": "[🚀 待发版]",
    "broadcast": "[📣 待播报]",
    "sync": "[📣 待播报]",
    "blocked": "[🚧 卡住了]",
    "shelved": "[⏸️ 已搁置]",
    "cancelled": "[🚫 已取消]",
    "done": "[✅ 已完成]",
}

STATUS_PREFIX_RE = re.compile(
    r"^\s*\[(?:⚙️\s*进行中|🤔\s*待拍板|🧪\s*待验收|🚀\s*待发版|📣\s*待播报|💬\s*待同步|🚧\s*卡住了|⏸️?\s*已搁置|🚫\s*已取消|✅\s*已完成)\]\s*"
)


def _utc_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_domain(raw_domain):
    text = (raw_domain or "").strip().lower()
    if not text:
        return "general"
    if text in CANONICAL_DOMAINS:
        return text
    for canonical, keywords in DOMAIN_ALIAS_RULES:
        for kw in keywords:
            if kw in text:
                return canonical
    return "general"


def make_correction_id(entry):
    seed = "|".join([
        str(entry.get("timestamp") or ""),
        str(entry.get("domain") or ""),
        str(entry.get("principle") or ""),
        str(entry.get("user_correction") or ""),
    ])
    digest = hashlib.sha1(seed.encode("utf-8", errors="ignore")).hexdigest()[:8]
    day = re.sub(r"[^0-9]", "", str(entry.get("timestamp") or ""))[:8] or datetime.now(timezone.utc).strftime("%Y%m%d")
    return "corr-%s-%s" % (day, digest)


def normalize_correction_row(row):
    if not isinstance(row, dict):
        return None
    item = dict(row)
    if not item.get("id"):
        item["id"] = make_correction_id(item)
    if not item.get("canonical_domain"):
        item["canonical_domain"] = normalize_domain(item.get("domain", ""))
    if item.get("scope") == "once":
        item["status"] = "isolated"
    elif not item.get("status"):
        item["status"] = "pending"
    return item


@contextmanager
def _corrections_lock(pdir):
    lock_path = Path(pdir) / ".corrections.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(str(lock_path), "a+", encoding="utf-8") as lf:
        if fcntl is not None:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            if fcntl is not None:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


def _load_corrections(jsonl_path):
    rows = []
    if jsonl_path.exists():
        for line in jsonl_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not line.strip():
                continue
            try:
                parsed = json.loads(line)
            except ValueError:
                continue
            norm = normalize_correction_row(parsed)
            if norm is not None:
                rows.append(norm)
    return rows


def _atomic_write_jsonl(jsonl_path, rows):
    jsonl_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".corrections-", suffix=".tmp", dir=str(jsonl_path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        os.replace(tmp_name, str(jsonl_path))
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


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


MERGED_SUFFIX_RE = re.compile(r"\s*[（(]已合并[）)]\s*$")


def strip_status_prefix(title, strip_merged_suffix=False):
    cleaned = STATUS_PREFIX_RE.sub("", (title or "").strip()).strip()
    if strip_merged_suffix:
        cleaned = MERGED_SUFFIX_RE.sub("", cleaned).strip()
    return cleaned


def _extract_title_bbs_nums(text, allow_bare_5digit=True):
    s = str(text or "")
    if not s:
        return []
    nums = []
    seen = set()

    def _push(val):
        clean = str(val or "").strip()
        if clean and clean not in seen:
            seen.add(clean)
            nums.append(clean)

    for m in re.findall(r"\bBBS[-_#\s]?(\d{4,7})\b", s, flags=re.I):
        _push(m)
    for m in re.findall(r"#20\d{6}#(\d{4,7})#", s):
        _push(m)
    for m in re.findall(r"(?:bbs\.senguo\.cc/api/s/d/|myTask\?id=)(\d{4,7})\b", s, flags=re.I):
        _push(m)
    if allow_bare_5digit:
        for m in re.findall(r"(?:^|[^\d])(\d{5})(?=$|[^\d])", s):
            _push(m)
    return nums


def _load_authoritative_bbs_owners():
    """Return (pinned_by_num, dispatched_by_num, harness_by_session_hash)."""
    pinned_by_num = {}
    dispatched_by_num = {}
    harness_by_hash = {}

    watcher_state = Path.home() / ".config" / "review-watcher" / "state.json"
    if watcher_state.is_file():
        try:
            wdata = json.loads(watcher_state.read_text(encoding="utf-8", errors="ignore"))
            for section in ("watched_tasks", "release_tracking"):
                for key, rec in (wdata.get(section) or {}).items():
                    if not isinstance(rec, dict):
                        continue
                    cid = str(rec.get("antigravity_conversation_id") or "").strip()
                    num = re.sub(r"^BBS-", "", str(rec.get("task_id") or key), flags=re.I).strip()
                    if cid and num.isdigit() and num not in pinned_by_num:
                        pinned_by_num[num] = cid
        except Exception:
            pass

    disp_state = Path.home() / ".config" / "bbs-dispatcher" / "state.json"
    if disp_state.is_file():
        try:
            ddata = json.loads(disp_state.read_text(encoding="utf-8", errors="ignore"))
            for key, rec in (ddata.get("dispatched") or {}).items():
                if not isinstance(rec, dict):
                    continue
                cid = str(rec.get("conversation_id") or "").strip()
                num = re.sub(r"^BBS-", "", str(rec.get("id") or key), flags=re.I).strip()
                if cid and num.isdigit():
                    dispatched_by_num[num] = cid
        except Exception:
            pass

    work_root = Path.home() / "Work"
    for pattern in ("pf_code/pf_ws*", "producer_code/ws*"):
        for ws in sorted(work_root.glob(pattern)):
            sdir = ws / ".harness" / "hooks" / "sessions"
            if not sdir.is_dir():
                continue
            for sf in sdir.glob("*.json"):
                try:
                    sdata = json.loads(sf.read_text(encoding="utf-8", errors="ignore"))
                    raw_tid = str(sdata.get("task_id") or "").strip()
                    num = re.sub(r"^BBS-", "", raw_tid, flags=re.I).strip()
                    if num.isdigit():
                        mtime = sf.stat().st_mtime
                        prev = harness_by_hash.get(sf.stem)
                        if not prev or mtime >= prev[1]:
                            harness_by_hash[sf.stem] = (num, mtime)
                except Exception:
                    pass

    return pinned_by_num, dispatched_by_num, harness_by_hash


def _is_authoritative_owner_of_bbs(conv_id, bbs_num, owners=None):
    cid = str(conv_id or "").strip()
    num = str(bbs_num or "").strip()
    if not cid or not num:
        return False
    pinned_by_num, dispatched_by_num, harness_by_hash = owners or _load_authoritative_bbs_owners()
    if pinned_by_num.get(num) == cid or dispatched_by_num.get(num) == cid:
        return True
    shash = hashlib.sha256(("antigravity:%s" % cid).encode("utf-8")).hexdigest()
    hit = harness_by_hash.get(shash)
    return bool(hit and hit[0] == num)


def _score_conversation_for_bbs(conv, num, owners):
    """Return tuple score (>0 tuple if eligible, None if disqualified/non-matching)."""
    if not isinstance(conv, dict):
        return None
    ann = conv.get("annotations") or {}
    if ann.get("archived"):
        return None
    cid = str(conv.get("id") or "").strip()
    if not cid:
        return None
    meta = conv.get("metadata") or {}
    st = conv.get("state") or {}

    pinned_by_num, dispatched_by_num, harness_by_hash = owners
    pinned_id = pinned_by_num.get(num, "")
    dispatched_id = dispatched_by_num.get(num, "")
    shash = hashlib.sha256(("antigravity:%s" % cid).encode("utf-8")).hexdigest()
    harness_hit = harness_by_hash.get(shash)
    is_harness_target = bool(harness_hit and harness_hit[0] == num)
    is_harness_other = bool(harness_hit and harness_hit[0] != num)
    if is_harness_other:
        return None

    custom_title = str(ann.get("title") or "").strip()
    summary = str(st.get("summary") or "").strip()
    ann_tags = [str(t).strip().lower() for t in (ann.get("tags") or [])]
    meta_tags = [str(t).strip().lower() for t in (meta.get("tags") or [])]
    tag_target = "bbs:%s" % num

    has_ann_target = tag_target in ann_tags
    has_ann_none = "bbs:none" in ann_tags
    has_ann_other = any(t.startswith("bbs:") and t not in (tag_target, "bbs:none") for t in ann_tags)
    has_meta_target = tag_target in meta_tags

    title_nums = _extract_title_bbs_nums(custom_title, allow_bare_5digit=True)
    summary_nums = _extract_title_bbs_nums(summary, allow_bare_5digit=False)
    title_has_target = num in title_nums
    title_has_other = any(n != num for n in title_nums)
    summary_has_target = (not custom_title) and (num in summary_nums)

    if (title_has_other and not title_has_target) or (has_ann_other and not title_has_target) or (has_ann_none and not title_has_target):
        return None

    is_pinned = bool(pinned_id and cid == pinned_id)
    is_dispatched = bool(dispatched_id and cid == dispatched_id)

    # Fork divergence exclusion: non-empty custom title dropped <num> and no ID-level ownership
    if custom_title and not title_has_target and not has_ann_target and not is_pinned and not is_harness_target and not is_dispatched:
        return None

    if not (is_pinned or is_harness_target or has_ann_target or has_meta_target or title_has_target or summary_has_target):
        return None

    tier = (
        6 if is_pinned
        else 5 if is_harness_target
        else 4 if (has_ann_target or (has_meta_target and title_has_target))
        else 3 if has_meta_target
        else 2 if title_has_target
        else 1
    )
    update_time = str(st.get("updateTime") or "")
    return (tier, 1 if is_dispatched else 0, update_time, cid)


def _resolve_bbs_conversation_id(bbs_id, fallback_conv_id=""):
    num = re.sub(r"^BBS-", "", str(bbs_id or "").strip(), flags=re.I)
    if not num.isdigit():
        return fallback_conv_id
    owners = _load_authoritative_bbs_owners()

    if fallback_conv_id:
        try:
            info = _call_conversation_service("GetConversation", {"conversationId": fallback_conv_id})
            conv = info.get("conversation") if isinstance(info, dict) and "conversation" in info else info
            if _score_conversation_for_bbs(conv, num, owners) is not None:
                return fallback_conv_id
        except Exception:
            pass

    candidates = []
    page_token = ""
    for _ in range(5):
        req = {"pageSize": 100, "includeArchived": False}
        proj = (os.environ.get("ANTIGRAVITY_PROJECT_ID") or "").strip()
        if proj:
            req["projectId"] = proj
        if page_token:
            req["pageToken"] = page_token
        res = _call_conversation_service("ListConversations", req)
        for conv in (res.get("conversations") or []):
            score = _score_conversation_for_bbs(conv, num, owners)
            if score is not None:
                candidates.append(score)
        page_token = str(res.get("nextPageToken") or "").strip()
        if not page_token:
            break
    if candidates:
        candidates.sort(reverse=True)
        return candidates[0][3]
    return ""


def cmd_set_status(args):
    explicit_cid = (args.conversation_id or "").strip()
    env_cid = (os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip()
    bbs_id = (getattr(args, "bbs_id", "") or "").strip()
    if explicit_cid:
        conv_id = explicit_cid
    elif bbs_id:
        conv_id = _resolve_bbs_conversation_id(bbs_id, fallback_conv_id=env_cid)
        if not conv_id:
            print(json.dumps({"ok": True, "skipped": True, "reason": "no_matching_bbs_conversation", "bbs_id": bbs_id}, ensure_ascii=False))
            return 0
    else:
        conv_id = env_cid
    if not conv_id:
        print(json.dumps({"ok": False, "error": "missing conversation_id"}, ensure_ascii=False))
        return 1

    prefix = STATUS_LABELS[args.status]
    strip_merged = args.status != "release"
    raw_arg_title = (args.title or "").strip()
    conv = None
    try:
        info = _call_conversation_service("GetConversation", {"conversationId": conv_id})
        conv = info.get("conversation") if isinstance(info, dict) and "conversation" in info else info
    except Exception:
        if not raw_arg_title:
            raise

    ann = (conv or {}).get("annotations") or {}
    meta = (conv or {}).get("metadata") or {}
    st = (conv or {}).get("state") or {}

    if not raw_arg_title:
        existing = ann.get("title") or st.get("summary") or "未命名任务"
        base_title = strip_status_prefix(existing, strip_merged_suffix=strip_merged) or "未命名任务"
    else:
        base_title = strip_status_prefix(raw_arg_title, strip_merged_suffix=strip_merged)

    new_title = "%s %s" % (prefix, base_title)
    annotations_update = {"title": new_title}

    # Auto-detach or rebind mutable annotations.tags when a Forked conversation switches title
    if raw_arg_title and conv:
        meta_bbs = [
            m.group(1)
            for t in (meta.get("tags") or [])
            for m in [re.match(r"^bbs:(\d+)$", str(t).strip(), flags=re.I)]
            if m
        ]
        ann_tags_raw = [str(t).strip() for t in (ann.get("tags") or [])]
        ann_bbs = [
            m.group(1)
            for t in ann_tags_raw
            for m in [re.match(r"^bbs:(\d+)$", t, flags=re.I)]
            if m
        ]
        has_ann_none = any(t.lower() == "bbs:none" for t in ann_tags_raw)
        title_nums = _extract_title_bbs_nums(base_title, allow_bare_5digit=True)
        if title_nums:
            target_num = title_nums[0]
            if (meta_bbs and target_num not in meta_bbs) or has_ann_none or (ann_bbs and target_num not in ann_bbs):
                annotations_update["tags"] = ["bbs:%s" % target_num]
        else:
            inherited_nums = sorted(set(meta_bbs) | set(ann_bbs))
            if inherited_nums:
                owners = _load_authoritative_bbs_owners()
                if not any(_is_authoritative_owner_of_bbs(conv_id, n, owners) for n in inherited_nums):
                    annotations_update["tags"] = ["bbs:none"]

    _call_conversation_service(
        "UpdateConversation",
        {"conversationId": conv_id, "annotations": annotations_update},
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
    raw_domain = args.domain.strip()
    canonical = normalize_domain(raw_domain)
    if args.scope == "once":
        init_status = "isolated"
    elif args.promote:
        init_status = "adopted"
    else:
        init_status = "pending"
    entry = {
        "timestamp": _utc_iso(),
        "domain": raw_domain,
        "canonical_domain": canonical,
        "original_recommendation": args.original.strip(),
        "user_correction": args.correction.strip(),
        "principle": args.principle.strip(),
        "scope": args.scope,
        "status": init_status,
    }
    source = (getattr(args, "source", "") or "").strip()
    evidence = (getattr(args, "evidence", "") or "").strip()
    cue = (getattr(args, "cue", "") or "").strip()
    if source and source != "manual":
        entry["source"] = source
    if evidence:
        entry["evidence"] = evidence
    if cue:
        entry["cue"] = cue
    entry["id"] = make_correction_id(entry)
    promoted = False
    candidate_for_review = False
    deduplicated = False
    with _corrections_lock(pdir):
        existing_rows = _load_corrections(jsonl_path)
        if evidence:
            dup = next((r for r in existing_rows if r.get("evidence") == evidence), None)
            if dup is not None:
                deduplicated = True
                entry = dup
                canonical = entry.get("canonical_domain") or canonical
        if not deduplicated:
            with open(str(jsonl_path), "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
            rows = existing_rows + [entry]
        else:
            rows = existing_rows

        domain_count = sum(
            1 for row in rows
            if row.get("canonical_domain") == canonical
            and row.get("scope") != "once"
            and row.get("status") == "pending"
        )

        if not deduplicated and entry["scope"] != "once":
            if args.promote:
                existing_md = pref_md.read_text(encoding="utf-8")
                suffix_parts = []
                if cue:
                    suffix_parts.append("触发：%s" % cue)
                if entry["user_correction"]:
                    suffix_parts.append("纠偏依据：%s" % entry["user_correction"])
                suffix = ("（%s）" % "；".join(suffix_parts)) if suffix_parts else ""
                bullet = "- **[%s | %s]** %s%s\n" % (
                    entry["scope"], canonical, entry["principle"], suffix
                )
                if entry["principle"] not in existing_md:
                    with open(str(pref_md), "a", encoding="utf-8") as fh:
                        fh.write(bullet)
                    promoted = True
            elif domain_count >= 2:
                candidate_for_review = True

    print(json.dumps({
        "ok": True,
        "deduplicated": deduplicated,
        "logged": entry,
        "canonical_domain": canonical,
        "pending_domain_count": domain_count,
        "domain_count": domain_count,
        "promoted_to_preferences": promoted,
        "candidate_for_review": candidate_for_review,
        "preferences_file": str(pref_md),
    }, indent=2, ensure_ascii=False))
    return 0


def cmd_resolve_correction(args):
    pdir, jsonl_path, pref_md = _ensure_prefs_dir(args.prefs_dir)
    target_id = args.id.strip()
    matched = None
    promoted = False
    with _corrections_lock(pdir):
        rows = _load_corrections(jsonl_path)
        for row in rows:
            if row.get("id") == target_id:
                row["status"] = args.status
                row["resolved_at"] = _utc_iso()
                if args.note:
                    row["resolution_note"] = args.note.strip()
                matched = row
                break
        if not matched:
            print(json.dumps({"ok": False, "error": "correction id not found: %s" % target_id}, ensure_ascii=False))
            return 1

        _atomic_write_jsonl(jsonl_path, rows)
        if args.promote and matched.get("scope") != "once" and args.status in ("adopted", "rewritten"):
            existing_md = pref_md.read_text(encoding="utf-8")
            principle_text = (args.note.strip() if args.status == "rewritten" and args.note else matched.get("principle", ""))
            suffix_parts = []
            if matched.get("cue"):
                suffix_parts.append("触发：%s" % matched.get("cue"))
            if matched.get("user_correction"):
                suffix_parts.append("纠偏依据：%s" % matched.get("user_correction"))
            suffix = ("（%s）" % "；".join(suffix_parts)) if suffix_parts else ""
            bullet = "- **[%s | %s]** %s%s\n" % (
                matched.get("scope", "global"),
                matched.get("canonical_domain", "general"),
                principle_text,
                suffix,
            )
            if principle_text and principle_text not in existing_md:
                with open(str(pref_md), "a", encoding="utf-8") as fh:
                    fh.write(bullet)
                promoted = True

    print(json.dumps({
        "ok": True,
        "resolved": matched,
        "promoted_to_preferences": promoted,
        "preferences_file": str(pref_md),
    }, indent=2, ensure_ascii=False))
    return 0


def _parse_preference_lines(md_text):
    items = []
    pat = re.compile(r"^\s*-\s+\*\*\[([^|\]]+)\|\s*([^\]]+)\]\*\*\s*(.+?)\s*$")
    for line in md_text.splitlines():
        m = pat.match(line)
        if not m:
            continue
        scope = m.group(1).strip()
        raw_domain = m.group(2).strip()
        body = m.group(3).strip()
        items.append({
            "scope": scope,
            "domain": raw_domain,
            "canonical_domain": normalize_domain(raw_domain),
            "text": body,
            "line": line.strip(),
        })
    return items


def cmd_prefs(args):
    _, _, pref_md = _ensure_prefs_dir(args.prefs_dir)
    md_text = pref_md.read_text(encoding="utf-8")
    items = _parse_preference_lines(md_text)
    if args.scope and args.scope != "all":
        items = [x for x in items if x["scope"] == args.scope]
    domains = []
    if args.domain:
        domains = [normalize_domain(d) for d in args.domain.split(",") if d.strip()]
        domain_set = set(domains)
        items = [x for x in items if x["canonical_domain"] in domain_set]
    if args.format == "json":
        print(json.dumps({
            "ok": True,
            "preferences_file": str(pref_md),
            "filter_domains": domains,
            "count": len(items),
            "items": items,
        }, indent=2, ensure_ascii=False))
    else:
        for x in items:
            print(x["line"])
    return 0


def cmd_list_corrections(args):
    _, jsonl_path, pref_md = _ensure_prefs_dir(args.prefs_dir)
    rows = _load_corrections(jsonl_path)
    if args.status and args.status != "all":
        rows = [r for r in rows if r.get("status") == args.status]
    limit = max(0, int(args.limit))
    rows = rows[-limit:] if limit > 0 else []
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
        pdir = pb_path.parent
        with _corrections_lock(pdir):
            data = json.loads(pb_path.read_text(encoding="utf-8"))
            books = data.setdefault("playbooks", {})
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
            tmp = pb_path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            os.replace(str(tmp), str(pb_path))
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
    p_st.add_argument("--bbs-id", default="", help="Target the conversation owning BBS-<id> instead of unrelated current conversation")

    p_log = sub.add_parser("log-correction", help="Record a user correction for preference learning")
    p_log.add_argument("--domain", required=True, help="Domain (canonical: %s)" % ", ".join(CANONICAL_DOMAINS))
    p_log.add_argument("--original", required=True, help="Agent's original recommendation")
    p_log.add_argument("--correction", required=True, help="User's actual decision/correction")
    p_log.add_argument("--principle", required=True, help="Reusable principle distilled from this correction")
    p_log.add_argument("--scope", choices=("global", "project", "once"), default="global")
    p_log.add_argument("--source", default="manual", help="Origin of correction (e.g. manual, auto_harvest)")
    p_log.add_argument("--cue", default="", help="Optional trigger cue describing when this principle applies")
    p_log.add_argument("--evidence", default="", help="Optional source anchor (e.g. conv_id:step) for deduplication")
    p_log.add_argument("--promote", action="store_true", help="Immediately promote to learned_preferences.md")

    p_prefs = sub.add_parser("prefs", help="Query promoted learned preferences by canonical domain")
    p_prefs.add_argument("--domain", default="", help="Comma-separated domains to filter (e.g. ui,backend)")
    p_prefs.add_argument("--scope", choices=("all", "global", "project"), default="all")
    p_prefs.add_argument("--format", choices=("text", "json"), default="text")

    p_res = sub.add_parser("resolve-correction", help="Mark a correction as adopted/rewritten/rejected after 4-dim evaluation")
    p_res.add_argument("--id", required=True, help="Correction ID (from list-corrections or workflow_telemetry.py)")
    p_res.add_argument("--status", choices=CORRECTION_STATUSES, required=True)
    p_res.add_argument("--note", default="", help="Evaluation note or rewritten principle")
    p_res.add_argument("--promote", action="store_true", help="Promote adopted/rewritten principle to learned_preferences.md")

    p_ls = sub.add_parser("list-corrections", help="Show learned preferences and recent corrections")
    p_ls.add_argument("--limit", type=int, default=20)
    p_ls.add_argument("--status", choices=("all",) + CORRECTION_STATUSES, default="all")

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
    if args.command == "resolve-correction":
        return cmd_resolve_correction(args)
    if args.command == "list-corrections":
        return cmd_list_corrections(args)
    if args.command == "prefs":
        return cmd_prefs(args)
    if args.command == "playbook":
        return cmd_playbook(args)
    return 2


if __name__ == "__main__":
    sys.exit(main())
