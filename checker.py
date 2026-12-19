#!/usr/bin/env python3
"""checker.py - startup checker for the omfplays pipeline.

Model: day N = process, day N+1 = upload.
The local PC never uploads. It builds reels on day N and pushes them to
GitHub; the GitHub Actions node uploads them on day N+1 at the 5 slots.

Runs at every startup (manual or Windows login). It answers two questions:

  1. Are the reels for the next upload day (N+1) processed and ready?
     (enough unposted shorts waiting in shorts/, or nothing left to slice)
  2. Are the pipeline files pushed to GitHub?
     (reels + state + code + GitHub Actions workflow)

Every check is saved in state/checker.json as the checker timeline, with the
time of the check and what happened. The file is local state (gitignored), so
recording the timeline never makes the repository dirty.
"""
from __future__ import annotations

import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
STATE_DIR = HERE / "state"
CHECKER_PATH = STATE_DIR / "checker.json"
LOCAL_CHECK_PATH = STATE_DIR / "local_check.json"
TIMELINE_LIMIT = 100

# Paths the local node pushes to GitHub on a real push: pipeline outputs,
# the GitHub Actions workflow and the node code it runs.
PUSH_PATHS = [
    "shorts",
    "state",
    "webapp",
    "logs/pipeline.log",
    ".github",
    ".gitignore",
    "upload_shorts.py",
    "cleanup_shorts.py",
    "pipeline_status.py",
    "generate_meta.py",
    "build_shorts_omf.py",
    "run_local_pipeline.py",
    "checker.py",
    "slots.json",
    "config.json",
    "requirements.txt",
    "telegram_notify.py",
]

# Paths used for the "pushed to GitHub?" check. logs/pipeline.log is left out
# on purpose: it changes on every run and is only pushed with real changes.
CHECK_PATHS = [p for p in PUSH_PATHS if p != "logs/pipeline.log"]


def _now() -> tuple[datetime, datetime]:
    utc = datetime.now(timezone.utc)
    try:
        from zoneinfo import ZoneInfo

        ist = utc.astimezone(ZoneInfo("Asia/Kolkata"))
    except Exception:
        ist = utc
    return utc, ist


def load() -> dict:
    if not CHECKER_PATH.exists():
        return {}
    try:
        data = json.loads(CHECKER_PATH.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save(data: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = CHECKER_PATH.with_suffix(".json.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    os.replace(tmp, CHECKER_PATH)


# ---------------------------------------------------------------------------
# CHECK 1: reels processed?
# ---------------------------------------------------------------------------

def reels_check(cfg: dict) -> dict:
    """Are the reels for the next upload day (N+1) processed and ready?

    Local never uploads. Day N builds and pushes; the GitHub Actions node
    uploads those reels on day N+1 at the 5 slots. So "processed" means:
    enough unposted reels are waiting in shorts/ for the next upload day.
    """
    import pipeline_status as ps

    daily = int(cfg.get("daily_shorts", 5) or 5)
    raw = ps.raw_counts()
    pending = ps.pending_shorts()          # mp4 on disk, not posted
    ready = ps.ready_shorts()              # mp4 + jpg + txt, not posted
    waiting = len(ready)
    incomplete = len(pending) - waiting
    total_slots = len(ps.slots())
    slices_left = int(raw.get("slices_left") or 0)

    if waiting >= daily:
        return {
            "processed": True,
            "needed": False,
            "detail": (
                f"{waiting} reel(s) ready with captions + thumbnails "
                f"(goal {daily} per day, {total_slots} slots)"
            ),
            "waiting": waiting,
        }

    can_build = min(max(0, daily - len(pending)), slices_left) if slices_left > 0 else 0
    if incomplete > 0:
        return {
            "processed": False,
            "needed": True,
            "detail": (
                f"{waiting}/{daily} ready, {incomplete} reel(s) missing caption or thumbnail "
                f"-> fix sidecars"
                + (f", build {can_build} more" if can_build else "")
            ),
            "build": can_build,
            "waiting": waiting,
            "incomplete": incomplete,
            "slices_left": slices_left,
        }
    if raw["total"] == 0:
        return {
            "processed": False,
            "needed": False,
            "detail": f"{waiting}/{daily} ready, raw/ is empty - need download",
            "waiting": waiting,
        }
    if slices_left <= 0:
        return {
            "processed": False,
            "needed": False,
            "detail": f"{waiting}/{daily} ready, raw has 0 slices left - need download",
            "waiting": waiting,
        }
    build = can_build
    return {
        "processed": False,
        "needed": True,
        "detail": (
            f"{waiting}/{daily} ready, {slices_left} slice(s) left "
            f"-> build up to {build} reel(s) for the next upload day"
        ),
        "build": build,
        "waiting": waiting,
        "slices_left": slices_left,
    }


# ---------------------------------------------------------------------------
# CHECK 0: is there enough raw footage? (download step)
# ---------------------------------------------------------------------------

def download_check(cfg: dict) -> dict:
    """Does the raw library need a download before processing?

    Downloads are a batch: one download brings a video with many slices.
    Download only when no slices are left at all, never just because the
    count is "low".
    """
    import pipeline_status as ps

    raw = ps.raw_counts()
    slices_left = int(raw.get("slices_left") or 0)

    if not bool(cfg.get("auto_download", False)):
        return {
            "ok": slices_left > 0,
            "needed": False,
            "detail": f"auto download off; {slices_left} slice(s) left",
        }
    if raw["total"] == 0:
        return {
            "ok": False,
            "needed": True,
            "detail": "raw/ is empty - need to download footage",
        }
    if slices_left <= 0:
        return {
            "ok": False,
            "needed": True,
            "detail": "0 slices left in raw - need to download footage",
        }
    return {
        "ok": True,
        "needed": False,
        "detail": f"{slices_left} slice(s) left - no download needed",
    }


# ---------------------------------------------------------------------------
# CHECK 2: pushed to GitHub?
# ---------------------------------------------------------------------------

def _git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", *args], cwd=str(HERE), capture_output=True, text=True, timeout=60
    )


def sync_repo() -> dict:
    """Fetch GitHub and pull new commits so local state matches the upload node.

    The GitHub Actions node posts reels, updates state/uploads.json and removes
    the posted reel files. Pulling here keeps the local reels-ready count and
    status correct even when the local node has nothing new to push.
    """
    if not (HERE / ".git").exists():
        return {"ok": False, "detail": "not a git repository"}
    r = _git("fetch", "--prune")
    if r.returncode != 0:
        return {"ok": False, "detail": "fetch failed: " + (r.stderr or r.stdout).strip()[:200]}

    behind = 0
    try:
        behind = int((_git("rev-list", "--count", "HEAD..@{u}").stdout or "0").strip() or 0)
    except Exception:
        behind = 0
    if behind <= 0:
        return {"ok": True, "detail": "local repo already matches GitHub"}

    p = _git("pull", "--rebase", "--autostash")
    if p.returncode != 0:
        _git("rebase", "--abort")
        return {"ok": False, "detail": "pull failed: " + (p.stderr or p.stdout).strip()[:200]}
    return {"ok": True, "detail": f"pulled {behind} commit(s) from GitHub"}


def github_check() -> dict:
    """Return whether the pipeline files are up to date on GitHub."""
    if not (HERE / ".git").exists():
        return {"pushed": False, "usable": False, "detail": "not a git repository"}

    up = _git("rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}")
    if up.returncode != 0 or not up.stdout.strip():
        return {"pushed": False, "usable": False, "detail": "no upstream branch set"}
    upstream = up.stdout.strip()

    ahead = 0
    try:
        ahead = int((_git("rev-list", "--count", "@{u}..HEAD").stdout or "0").strip() or 0)
    except Exception:
        ahead = 0

    changed: list[str] = []
    st = _git("status", "--porcelain", "--", *CHECK_PATHS)
    if st.returncode == 0:
        changed = [line for line in st.stdout.splitlines() if line.strip()]

    pushed = ahead == 0 and not changed
    if pushed:
        detail = f"up to date with {upstream}"
    else:
        parts = []
        if ahead:
            parts.append(f"{ahead} unpushed commit(s)")
        if changed:
            parts.append(f"{len(changed)} changed pipeline file(s)")
        detail = ", ".join(parts)

    return {
        "pushed": pushed,
        "usable": True,
        "ahead": ahead,
        "changed": len(changed),
        "upstream": upstream,
        "detail": detail,
    }


# ---------------------------------------------------------------------------
# TIMELINE
# ---------------------------------------------------------------------------

def record(
    reels_processed: bool,
    reels_detail: str,
    reels_action: str,
    github_pushed: bool,
    github_detail: str,
    github_action: str,
    run_needed: bool,
    result: str = "ok",
    downloads_ok: bool = False,
    downloads_detail: str = "",
    downloads_action: str = "",
) -> dict:
    """Append one entry to the checker timeline and update the last check time."""
    data = load()
    timeline = data.get("timeline")
    if not isinstance(timeline, list):
        timeline = []

    utc, ist = _now()
    entry = {
        "time_utc": utc.isoformat(timespec="seconds"),
        "time_ist": ist.strftime("%Y-%m-%d %H:%M IST"),
        "downloads_ok": bool(downloads_ok),
        "downloads_detail": downloads_detail,
        "downloads_action": downloads_action,
        "reels_processed": bool(reels_processed),
        "reels_detail": reels_detail,
        "reels_action": reels_action,
        "github_pushed": bool(github_pushed),
        "github_detail": github_detail,
        "github_action": github_action,
        "run_needed": bool(run_needed),
        "result": result,
    }
    timeline.append(entry)
    timeline = timeline[-TIMELINE_LIMIT:]

    data = {
        "last_check_utc": entry["time_utc"],
        "last_check_ist": entry["time_ist"],
        "last_result": result,
        "last_downloads_ok": entry["downloads_ok"],
        "last_downloads_detail": downloads_detail,
        "last_downloads_action": downloads_action,
        "last_reels_processed": entry["reels_processed"],
        "last_reels_detail": reels_detail,
        "last_reels_action": reels_action,
        "last_github_pushed": entry["github_pushed"],
        "last_github_detail": github_detail,
        "last_github_action": github_action,
        "timeline": timeline,
    }
    save(data)
    # Tracked short state so GitHub shows the last local check (pushed with the repo).
    public = {
        "last_check_utc": entry["time_utc"],
        "last_check_ist": entry["time_ist"],
        "result": result,
        "downloads_ok": entry["downloads_ok"],
        "downloads_detail": downloads_detail,
        "downloads_action": downloads_action,
        "reels_processed": entry["reels_processed"],
        "reels_detail": reels_detail,
        "reels_action": reels_action,
        "github_pushed": entry["github_pushed"],
        "github_detail": github_detail,
        "github_action": github_action,
        "run_needed": bool(run_needed),
    }
    try:
        tmp = LOCAL_CHECK_PATH.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(public, f, indent=2, ensure_ascii=False)
        os.replace(tmp, LOCAL_CHECK_PATH)
    except Exception:
        pass
    return entry


def facts() -> dict:
    """Short checker facts for status screens."""
    data = load()
    if not data:
        return {"checked": False}
    return {
        "checked": True,
        "last_check_ist": data.get("last_check_ist", "never"),
        "downloads_ok": bool(data.get("last_downloads_ok")),
        "downloads_detail": data.get("last_downloads_detail", ""),
        "downloads_action": data.get("last_downloads_action", ""),
        "reels_processed": bool(data.get("last_reels_processed")),
        "reels_detail": data.get("last_reels_detail", ""),
        "reels_action": data.get("last_reels_action", ""),
        "github_pushed": bool(data.get("last_github_pushed")),
        "github_detail": data.get("last_github_detail", ""),
        "github_action": data.get("last_github_action", ""),
        "last_result": data.get("last_result", ""),
        "count": len(data.get("timeline") or []),
    }


if __name__ == "__main__":
    import json as _json
    import sys

    print(_json.dumps(facts(), indent=2, ensure_ascii=False))
    sys.exit(0)
