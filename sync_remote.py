#!/usr/bin/env python3
"""Hourly auto-sync script for ~/.config/agent-prefs (mirrors senlin_skills sync)."""
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO_DIR = Path.home() / ".config" / "agent-prefs"


def run_git(*args, check=True):
    return subprocess.run(
        ["git", "-C", str(REPO_DIR), *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=check,
    )


def main():
    status = run_git("status", "--porcelain").stdout.strip()
    if status:
        run_git("add", "-A")
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        res = run_git("commit", "-m", f"chore(agent-prefs): checkpoint local changes {ts}", check=False)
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
