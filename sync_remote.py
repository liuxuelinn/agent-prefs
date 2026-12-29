#!/usr/bin/env python3
"""Hourly auto-sync script for ~/.config/agent-prefs (including sanitized control-plane backup)."""
import re
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

CONFIG_HOME = Path.home() / ".config"
REPO_DIR = CONFIG_HOME / "agent-prefs"
CONTROL_PLANE_DIR = REPO_DIR / "control-plane"

# Strict allowlist of control-plane source & sanitized config files to mirror into Git backup.
# Runtime state, secrets.env, SQLite DBs, usage logs, daemon PIDs, and lockfiles are NEVER mirrored.
CONTROL_PLANE_ALLOWLIST = {
    "bbs-dispatcher": ("config.json", "dispatcher.mjs", "dispatcher.test.mjs"),
    "review-watcher": (
        "config.json",
        "watcher.mjs",
        "watcher.test.mjs",
        "lib/conversation-bridge.mjs",
        "lib/dispatch-and-release.mjs",
        "lib/message-classifier.mjs",
        "lib/state-store.mjs",
        "lib/task-index.mjs",
    ),
    "dev-guard": ("dev_guard.py", "pf_micro_proxy.mjs"),
    "sg-code-review": ("config.json",),
}

SECRET_GUARD_RE = re.compile(
    r"(?:"
    r"sk-[A-Za-z0-9_-]{20,}"
    r"|gh[pousr]_[A-Za-z0-9]{20,}"
    r"|github_pat_[A-Za-z0-9_]{20,}"
    r"|figd_[A-Za-z0-9_-]{20,}"
    r"|LTAI[A-Za-z0-9]{12,}"
    r"|AKIA[0-9A-Z]{16}"
    r"|AIza[A-Za-z0-9_-]{20,}"
    r"|-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----"
    r"|Bearer\s+[A-Za-z0-9._-]{20,}"
    r"|x-antigravity-csrf-token\s*[:=]\s*[A-Za-z0-9._-]{12,}"
    r"|\"api_key\"\s*:\s*\"[^\"]+\""
    r"|(?:mysql|postgres(?:ql)?|mongodb(?:\+srv)?|rediss?|amqps?)://[^/\s:@]+:[^/\s@]+@"
    r"|access_token=[0-9a-fA-F]{32,}"
    r"|COOKIE_SECRET\s*[:=]\s*['\"]?[^\s'\"]{8,}"
    r")"
)


def mirror_control_plane():
    CONTROL_PLANE_DIR.mkdir(parents=True, exist_ok=True)
    for component, filenames in CONTROL_PLANE_ALLOWLIST.items():
        src_dir = CONFIG_HOME / component
        if not src_dir.is_dir():
            continue
        dst_dir = CONTROL_PLANE_DIR / component
        dst_dir.mkdir(parents=True, exist_ok=True)
        allowed_rel = {Path(fname).as_posix() for fname in filenames}
        for existing in sorted(dst_dir.rglob("*"), reverse=True):
            rel = existing.relative_to(dst_dir).as_posix()
            if existing.is_file() or existing.is_symlink():
                if rel not in allowed_rel:
                    existing.unlink()
            elif existing.is_dir():
                try:
                    if not any(existing.iterdir()):
                        existing.rmdir()
                except OSError:
                    pass
        for fname in filenames:
            src_file = src_dir / fname
            if not src_file.is_file():
                continue
            text = src_file.read_text(encoding="utf-8", errors="replace")
            if SECRET_GUARD_RE.search(text):
                print(f"SKIP {src_file}: inline secret pattern detected", file=sys.stderr)
                continue
            dst_file = dst_dir / fname
            dst_file.parent.mkdir(parents=True, exist_ok=True)
            old_text = dst_file.read_text(encoding="utf-8", errors="replace") if dst_file.is_file() else None
            if old_text != text:
                shutil.copy2(src_file, dst_file)


    disk_guard = Path.home() / ".local" / "bin" / "dev-disk-guard"
    if disk_guard.is_file():
        dg_text = disk_guard.read_text(encoding="utf-8", errors="replace")
        if not SECRET_GUARD_RE.search(dg_text):
            dg_dst_dir = CONTROL_PLANE_DIR / "dev-disk-guard"
            dg_dst_dir.mkdir(parents=True, exist_ok=True)
            dg_dst = dg_dst_dir / "dev-disk-guard"
            if (not dg_dst.is_file()) or dg_dst.read_text(encoding="utf-8", errors="replace") != dg_text:
                shutil.copy2(disk_guard, dg_dst)


def run_git(*args, check=True):
    return subprocess.run(
        ["git", "-C", str(REPO_DIR), *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=check,
    )


def main():
    mirror_control_plane()

    status = run_git("status", "--porcelain").stdout.strip()
    if status:
        run_git("add", "-A")
        staged_diff = run_git("diff", "--cached", "-U0").stdout
        cur_file = ""
        for line in staged_diff.splitlines():
            if line.startswith("+++ b/"):
                cur_file = line[len("+++ b/"):].strip()
                continue
            if not line.startswith("+") or line.startswith("+++"):
                continue
            if cur_file == "sync_remote.py" and ("SECRET_GUARD_RE" in line or 'r"|' in line):
                continue
            if SECRET_GUARD_RE.search(line):
                run_git("reset", check=False)
                print(f"ABORT sync_remote: secret pattern detected in staged diff ({cur_file})!", file=sys.stderr)
                return 2
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        res = run_git("commit", "-m", f"chore(agent-prefs): checkpoint local changes & control-plane {ts}", check=False)
        if res.returncode != 0 and "nothing to commit" not in (res.stdout + res.stderr).lower():
            print(res.stderr or res.stdout, file=sys.stderr)
            return res.returncode

    remotes = run_git("remote").stdout.split()
    if "origin" not in remotes:
        print("origin remote not configured; skip push", file=sys.stderr)
        return 0

    branch = run_git("rev-parse", "--abbrev-ref", "HEAD").stdout.strip() or "main"
    # Rebase if remote branch already exists
    ls_rem = run_git("ls-remote", "--heads", "origin", branch, check=False)
    if ls_rem.returncode == 0 and ls_rem.stdout.strip():
        pull = run_git("pull", "--rebase", "--autostash", "origin", branch, check=False)
        if pull.returncode != 0:
            print(pull.stderr or pull.stdout, file=sys.stderr)
            return pull.returncode

    push = run_git("push", "-u", "origin", branch, check=False)
    if push.returncode != 0:
        print(push.stderr or push.stdout, file=sys.stderr)
        return push.returncode
    print(f"Synced {REPO_DIR} -> origin/{branch}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
