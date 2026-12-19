#!/usr/bin/env python3
"""
run_local_pipeline.py — omfplays startup processor.

Runs at Windows login. Shows a startup summary, then auto-completes today's
shorts processing if it isn't done yet:

  Model: day N = process, day N+1 = upload. The local PC never uploads.
  1. checker: are the reels for the next upload day (N+1) ready?
     -> if YES, only update checker time
  2. checker: if NO, process (build reels for N+1, captions, thumbnails)
  3. checker: are pipeline files pushed to GitHub? -> if YES, note timeline;
     if NO, push reels + state + code + GitHub Actions workflow
  4. the GitHub Actions node uploads the reels on day N+1 at the 5 slots
  5. every check is saved as a timeline in state/checker.json

Never auto-uploads to Instagram — that stays a separate manual step.
Safe to run twice; never crashes on a single step failure.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

try:
    from dotenv import load_dotenv

    load_dotenv()
except Exception:
    pass

NODE = os.getenv("PIPELINE_NODE", "local")

HERE = Path(__file__).resolve().parent
RAW_DIR = HERE / "raw"
SHORTS_DIR = HERE / "shorts"
STATE_DIR = HERE / "state"
LOGS_DIR = HERE / "logs"
LOCK_PATH = STATE_DIR / "pipeline.lock"
UPLOADS_PATH = STATE_DIR / "uploads.json"
CONFIG_PATH = HERE / "config.json"
PIPELINE_LOG = LOGS_DIR / "pipeline.log"
DASHBOARD_PATH = HERE / "webapp" / "dashboard.html"
HEARTBEAT_PATH = STATE_DIR / "bot_heartbeat.json"

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


# ════════════════════════════════════════════════════════════════════════════════
# LOGGING
# ════════════════════════════════════════════════════════════════════════════════

def log(msg: str, level: str = "INFO") -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    line = f"[{ts}] [{level}] {msg}"
    print(line, flush=True)
    try:
        LOGS_DIR.mkdir(parents=True, exist_ok=True)
        with open(PIPELINE_LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


# ════════════════════════════════════════════════════════════════════════════════
# LOCK (with stale-lock recovery)
# ════════════════════════════════════════════════════════════════════════════════

def _pid_alive(pid: int) -> bool:
    if not pid or pid <= 0:
        return False
    if os.name == "nt":
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


class PipelineLock:
    """Exclusive lock that survives crashes and never needs manual deletion."""

    def __init__(self, path: Path, max_age_hours: float = 6.0):
        self.path = path
        self.max_age_hours = float(max_age_hours)
        self.fd = None

    def _holder(self) -> dict:
        try:
            raw = self.path.read_text(encoding="utf-8").strip()
        except Exception:
            return {}
        try:
            data = json.loads(raw)
            if isinstance(data, dict):
                return data
            return {"pid": int(data)}
        except Exception:
            try:
                return {"pid": int(raw.split()[0])}
            except Exception:
                return {}

    def _is_stale(self, holder: dict) -> str | None:
        pid = int(holder.get("pid") or 0)
        if pid <= 0:
            return "lock file has no usable pid"
        if not _pid_alive(pid):
            return f"pid {pid} is not running"
        try:
            age_h = (datetime.now().timestamp() - self.path.stat().st_mtime) / 3600
            if age_h > self.max_age_hours:
                return f"lock is {age_h:.1f}h old (limit {self.max_age_hours}h)"
        except Exception:
            pass
        return None

    def acquire(self) -> bool:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(2):
            try:
                self.fd = os.open(str(self.path), os.O_CREAT | os.O_EXCL | os.O_RDWR)
                payload = json.dumps(
                    {
                        "pid": os.getpid(),
                        "node": NODE,
                        "started_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    }
                )
                os.write(self.fd, payload.encode("utf-8"))
                log(f"Lock acquired: {self.path} (pid {os.getpid()})")
                return True
            except FileExistsError:
                holder = self._holder()
                reason = self._is_stale(holder)
                if reason is None:
                    log(
                        f"Another run holds the lock (pid {holder.get('pid')}, "
                        f"node {holder.get('node')}) — exiting cleanly.",
                        "WARN",
                    )
                    return False
                log(f"Removing stale lock: {reason}", "WARN")
                try:
                    self.path.unlink(missing_ok=True)
                except Exception as e:
                    log(f"Could not remove stale lock: {e}", "ERROR")
                    return False
        log("Could not acquire the pipeline lock.", "ERROR")
        return False

    def release(self) -> None:
        if self.fd is not None:
            try:
                os.close(self.fd)
            except Exception:
                pass
            self.fd = None
        try:
            if self.path.exists():
                holder = self._holder()
                if int(holder.get("pid") or 0) in (0, os.getpid()):
                    self.path.unlink(missing_ok=True)
        except Exception:
            pass


# ════════════════════════════════════════════════════════════════════════════════
# CONFIG + SUBPROCESS
# ════════════════════════════════════════════════════════════════════════════════

def load_config() -> dict:
    if not CONFIG_PATH.exists():
        raise RuntimeError(f"config.json not found at {CONFIG_PATH}")
    try:
        cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    except Exception as e:
        raise RuntimeError(f"config.json is invalid JSON: {e}")

    cfg.setdefault("daily_shorts", 5)
    cfg.setdefault("short_seconds", 40)
    cfg.setdefault("frame_width", 1080)
    cfg.setdefault("frame_height", 1920)
    cfg.setdefault("max_lock_age_hours", 6)
    cfg.setdefault("max_push_mb", 90)
    cfg.setdefault("step_retries", 2)
    cfg.setdefault("step_retry_delay_sec", 15)
    return cfg


def run_step(name: str, script: str, args: list[str] | None = None, retries: int = 2, delay: int = 15) -> int:
    """Run a sibling script with retries. Never raises."""
    env = os.environ.copy()
    env["PIPELINE_NODE"] = NODE
    env["PYTHONUNBUFFERED"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    cmd = [sys.executable, "-u", script] + (args or [])
    last = 1
    for attempt in range(1, retries + 1):
        log(f"RUN [{name}] attempt {attempt}/{retries}: {script} {' '.join(args or [])}")
        try:
            last = subprocess.run(cmd, cwd=str(HERE), env=env).returncode
        except Exception as e:
            log(f"[{name}] could not start: {e}", "ERROR")
            last = 1
        if last == 0:
            log(f"[{name}] ok")
            return 0
        log(f"[{name}] failed with exit {last}", "WARN")
        if attempt < retries:
            time.sleep(delay)
    return last


# ════════════════════════════════════════════════════════════════════════════════
# THUMBNAILS (HD quality, ffmpeg)
# ════════════════════════════════════════════════════════════════════════════════

def generate_thumbnails(limit: int | None = None) -> int:
    """Generate HD 1080x1920 thumbnails for shorts missing a .jpg sidecar."""
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        log("ffmpeg not found — skipping thumbnail generation", "WARN")
        return 0

    SHORTS_DIR.mkdir(parents=True, exist_ok=True)
    import pipeline_status as ps

    shorts = [SHORTS_DIR / f"{stem}.mp4" for stem in ps.pending_shorts()]
    if limit is not None:
        shorts = shorts[:limit]

    made = 0
    skipped = 0
    for v in shorts:
        thumb = v.with_suffix(".jpg")
        if thumb.exists() and thumb.stat().st_size > 0:
            skipped += 1
            continue
        cmd = [
            ffmpeg, "-y",
            "-i", str(v),
            "-ss", "00:00:02",
            "-vframes", "1",
            "-q:v", "2",
            "-vf", "scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920",
            str(thumb),
        ]
        try:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
            if r.returncode == 0 and thumb.exists() and thumb.stat().st_size > 0:
                made += 1
                log(f"thumbnail: {thumb.name}")
            else:
                log(f"thumbnail failed: {v.name}", "WARN")
        except Exception as e:
            log(f"thumbnail error {v.name}: {e}", "WARN")

    log(f"thumbnails: {made} new, {skipped} already present")
    return made


# ════════════════════════════════════════════════════════════════════════════════
# GIT (never blocks the pipeline)
# ════════════════════════════════════════════════════════════════════════════════

def _git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", *args], cwd=str(HERE), capture_output=True, text=True, timeout=120
    )


def git_push_changes(cfg: dict) -> tuple[bool, list[str]]:
    """Push to GitHub. Returns (success, list_of_pushed_short_stems)."""
    if not (HERE / ".git").exists():
        log("Not a git repository — skipping push.", "WARN")
        return False, []

    import checker
    import pipeline_status as ps

    # Snapshot the reels ready for the next upload day.
    shorts_before_push = ps.pending_shorts()
    log(f"Snapshot: {len(shorts_before_push)} reel(s) ready before push.")

    log("Pushing reels + captions + thumbnails + state + code + GitHub workflow...")
    r = _git("pull", "--rebase", "--autostash")
    if r.returncode != 0:
        _git("rebase", "--abort")
        log(f"git pull --rebase failed: {(r.stderr or r.stdout).strip()[:300]}", "WARN")

    paths = [p for p in checker.PUSH_PATHS if p != "logs/pipeline.log" and (HERE / p).exists()]
    add = _git("add", "-A", "--", *paths)
    if add.returncode != 0:
        log(f"git add failed: {(add.stderr or add.stdout).strip()[:300]}", "WARN")
        return False, []

    max_mb = float(cfg.get("max_push_mb", 90))
    staged = [p for p in _git("diff", "--cached", "--name-only").stdout.splitlines() if p.strip()]
    oversized = []
    for name in staged:
        path = HERE / name
        try:
            if path.is_file() and path.stat().st_size > max_mb * 1024 * 1024:
                oversized.append(name)
        except OSError:
            pass
    if oversized:
        _git("restore", "--staged", "--", *oversized)
        log(
            f"Left {len(oversized)} file(s) over {max_mb:.0f} MB out of the commit: "
            f"{', '.join(oversized[:3])}",
            "WARN",
        )

    if _git("diff", "--staged", "--quiet").returncode == 0:
        log("No changes to push.")
        return True, []

    # Include the pipeline log only when something else is pushed.
    log_add = _git("add", "-f", "logs/pipeline.log")
    if log_add.returncode != 0:
        log(f"git add -f logs/pipeline.log failed: {(log_add.stderr or log_add.stdout).strip()[:300]}", "WARN")

    msg = f"chore({NODE}): pipeline {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}"
    commit = _git("commit", "-m", msg)
    if commit.returncode != 0:
        log(f"git commit failed: {(commit.stderr or commit.stdout).strip()[:300]}", "WARN")
        return False, []

    for attempt in (1, 2):
        push = _git("push")
        if push.returncode == 0:
            log(f"Pushed {len(shorts_before_push)} reel(s) + sidecars to GitHub for the next upload day.")
            for stem in shorts_before_push:
                log(f"  pushed: {stem}.mp4 + .txt + .jpg")
            return True, shorts_before_push
        log(f"git push failed (attempt {attempt}): {(push.stderr or push.stdout).strip()[:200]}", "WARN")
        _git("pull", "--rebase", "--autostash")

    log("git push still failing — changes stay local, next run retries.", "WARN")
    return False, []


# ══════════════════════════════════════════════════════════════════════════════════
# DASHBOARD
# ════════════════════════════════════════════════════════════════════════════════

def push_check_state(cfg: dict) -> tuple[bool, str]:
    """Commit and push state/local_check.json after every check."""
    if not (HERE / ".git").exists():
        return False, "not a git repository"
    r = _git("add", "-A", "--", "state/local_check.json")
    if r.returncode != 0:
        return False, "git add failed"
    if _git("diff", "--staged", "--quiet").returncode == 0:
        return False, "no change"
    msg = f"chore({NODE}): check {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}"
    c = _git("commit", "-m", msg)
    if c.returncode != 0:
        return False, "commit failed: " + (c.stderr or c.stdout).strip()[:200]
    for attempt in (1, 2):
        p = _git("push")
        if p.returncode == 0:
            return True, "pushed"
        _git("pull", "--rebase", "--autostash")
    return False, "push failed (will retry next run)"


def write_dashboard() -> None:
    """Write a self-contained HTML dashboard to webapp/dashboard.html."""
    try:
        import html as _html
        import pipeline_status as ps

        snap = ps.snapshot()
        now = snap["now_ist"]
        rows = snap["slots_today"]

        lines = [
            "<!DOCTYPE html>",
            "<html lang='en'>",
            "<head>",
            "<meta charset='UTF-8'>",
            "<meta name='viewport' content='width=device-width, initial-scale=1.0'>",
            "<title>omfplays Dashboard</title>",
            "<style>",
            "body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #0b0c10; color: #c5c6c7; padding: 20px; }",
            "h1 { color: #66fcf1; margin-bottom: 16px; }",
            ".card { background: #1f2833; border: 1px solid #45a29e; border-radius: 10px; padding: 16px; margin-bottom: 16px; }",
            ".card h2 { color: #66fcf1; font-size: 16px; margin-bottom: 8px; }",
            ".row { display: flex; gap: 16px; flex-wrap: wrap; }",
            ".stat { flex: 1; min-width: 120px; background: #0e1521; padding: 10px; border-radius: 6px; }",
            ".stat .val { font-size: 20px; font-weight: bold; color: #45a29e; }",
            ".stat .lbl { font-size: 12px; color: #7d8a99; }",
            "pre { background: #0e1521; padding: 12px; border-radius: 6px; overflow-x: auto; font-size: 13px; }",
            ".slot { margin: 6px 0; padding: 6px 10px; background: #0e1521; border-radius: 4px; }",
            ".slot.posted { border-left: 4px solid #45a29e; }",
            ".slot.due { border-left: 4px solid #f9c74f; }",
            ".slot.missed { border-left: 4px solid #ff6b6b; }",
            ".slot.scheduled { border-left: 4px solid #6c757d; }",
            ".updated { color: #7d8a99; font-size: 12px; margin-top: 16px; }",
            "</style>",
            "</head>",
            "<body>",
            "<h1>⚡ omfplays Dashboard</h1>",
            f"<p>Last updated: {now}</p>",
            "<div class='row'>",
            f"<div class='stat'><div class='val'>{snap['shorts']['posted_today']}</div><div class='lbl'>slots posted today</div></div>",
            f"<div class='stat'><div class='val'>{snap['shorts']['pending']}</div><div class='lbl'>reels ready for next upload</div></div>",
            f"<div class='stat'><div class='val'>{snap['manifest']['total']}</div><div class='lbl'>manifest total</div></div>",
            f"<div class='stat'><div class='val'>{snap['disk_free_gb']}</div><div class='lbl'>GB disk free</div></div>",
            "</div>",
            "<div class='card'>",
            "<h2>📅 Today's Slots</h2>",
        ]
        for row in rows:
            glyph = {"posted": "✅", "due": "⏳", "missed": "✖", "scheduled": "·"}.get(row["state"], "·")
            css = row["state"]
            detail = ""
            if row["state"] == "posted":
                detail = f"by {row.get('by', '?').upper()} · {row.get('short', '?')}"
            elif row["state"] == "due":
                detail = f"due now · owner {row['owner'].upper()}"
            elif row["state"] == "missed":
                detail = f"{row.get('overdue_min', 0)}m overdue · owner {row['owner'].upper()}"
            else:
                detail = f"owner {row['owner'].upper()}"
            lines.append(f"<div class='slot {css}'>{glyph} {row['time']} IST — {detail}</div>")

        lines += [
            "</div>",
            "<div class='card'>",
            "<h2>📜 Recent Logs</h2>",
            "<pre>",
        ]
        log_path = LOGS_DIR / "pipeline.log"
        if log_path.exists():
            log_lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
            for line in log_lines[-50:]:
                lines.append(_html.escape(line))
        else:
            lines.append("No logs yet.")
        lines += [
            "</pre>",
            "</div>",
            "<div class='card'>",
            "<h2>📂 Raw Library</h2>",
            f"<p>Raw videos: {snap['raw']['total']} | Reels left: {snap['raw'].get('slices_left', 0)}</p>",
            "</div>",
            "<p class='updated'>Generated by omfplays local pipeline. Push this file to GitHub and Cloudflare Pages will redeploy.</p>",
            "</body>",
            "</html>",
        ]

        DASHBOARD_PATH.parent.mkdir(parents=True, exist_ok=True)
        DASHBOARD_PATH.write_text("\n".join(lines), encoding="utf-8")
        log(f"Dashboard written to {DASHBOARD_PATH}", "INFO")
    except Exception as e:
        log(f"Could not write dashboard: {e}", "WARN")


def write_audit_log(raw_videos: list, shorts_built: int, shorts_pushed: list,
                    shorts_on_disk: list, manifest_entries: int) -> None:
    """Write audit log tracking raw footage processing — what was downloaded,
    processed, sliced, pushed, and what remains on disk. Auditable trail."""
    AUDIT_LOG_PATH = STATE_DIR / "audit_log.json"
    try:
        try:
            audit_history = json.loads(AUDIT_LOG_PATH.read_text(encoding="utf-8"))
        except Exception:
            audit_history = []

    except Exception:
        audit_history = []

    now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")

    entry = {
        "timestamp": now_iso,
        "raw_videos_on_disk": len(raw_videos),
        "raw_video_names": [v.name for v in raw_videos],
        "manifest_entries_total": manifest_entries,
        "shorts_built_this_run": shorts_built,
        "shorts_pushed_to_github": shorts_pushed,
        "shorts_on_disk_after_run": shorts_on_disk,
    }
    audit_history.append(entry)

    AUDIT_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    AUDIT_LOG_PATH.write_text(
        json.dumps(audit_history, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    log(f"Audit log written: {shorts_built} shorts built, {len(shorts_pushed)} pushed to GitHub, "
        f"{len(shorts_on_disk)} shorts remaining on disk.", "INFO")


def write_heartbeat(online: bool = True) -> None:
    """Write bot heartbeat so Telegram knows if PC is online."""
    try:
        now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")
        entry = {
            "last_heartbeat": now_iso,
            "pc_online": online,
            "node": NODE,
        }
        HEARTBEAT_PATH.parent.mkdir(parents=True, exist_ok=True)
        HEARTBEAT_PATH.write_text(
            json.dumps(entry, indent=2, ensure_ascii=False), encoding="utf-8"
        )
    except Exception as e:
        log(f"Could not write heartbeat: {e}", "WARN")


# ═════════════════════════════════════════════════════════════════════════════════
# STARTUP SUMMARY
# ════════════════════════════════════════════════════════════════════════════════

def print_startup_summary(cfg: dict) -> None:
    """Print the startup summary block (no Telegram spam)."""
    import pipeline_status as ps

    snap = ps.snapshot()
    raw = snap["raw"]
    daily = int(cfg.get("daily_shorts", 5) or 5)
    rule = "=" * 70
    print("\n" + rule)
    print("  OMPLAYS STARTUP SUMMARY")
    print(rule)
    print(f"  time : {snap['now_ist']}")
    print(f"  node : {snap['node'].upper()}")
    print(f"  date : {snap['date']}")
    print()
    print("  LIBRARY")
    print(f"  {'raw videos':<16}: {raw['total']}")
    print(f"  {'slices used':<16}: {raw.get('slices_used', 0)} / {raw.get('slices_total', 0)}")
    print(f"  {'slices left':<16}: {raw.get('slices_left', 0)} x {raw.get('short_secs', 40)}s")
    ready_count = snap["shorts"].get("ready", snap["shorts"]["pending"])
    print(f"  {'reels ready':<16}: {ready_count} (goal {daily} per day for the next upload day)")
    print(f"  {'manifest total':<16}: {snap['manifest']['total']}")
    print(f"  {'upload by':<16}: GitHub Actions only (local never uploads)")
    print()
    print("  TODAY'S SLOTS")
    for row in snap["slots_today"]:
        state = row["state"]
        if state == "missed":
            state = f"MISSED {row.get('overdue_min', 0)}m"
        print(f"  {row['time']} IST  {state:<10}  owner {row['owner'].upper()}")
    print()
    print("  PLAN")
    waiting = snap["shorts"].get("ready", snap["shorts"]["pending"])
    if waiting >= daily:
        verdict, reason = "NO", f"{waiting} reel(s) ready for the next GitHub upload day"
    elif raw["total"] == 0:
        verdict, reason = "NO", f"{waiting}/{daily} ready, raw/ is empty - add footage by hand"
    elif raw.get("slices_left", 0) <= 0:
        verdict, reason = "NO", f"{waiting}/{daily} ready, raw has no slices left - add new footage"
    else:
        build = min(daily - waiting, raw.get("slices_left", 0))
        verdict = "YES"
        reason = f"build up to {build} reel(s) for the next upload day, captions, thumbnails, git push"
    print(f"  {'run needed':<16}: {verdict}")
    print(f"  {'reason':<16}: {reason}")
    print()
    print("  SYSTEM")
    print(f"  {'disk free':<16}: {snap['disk_free_gb']} GB")
    try:
        import checker

        cf = checker.facts()
        if cf.get("checked"):
            print(
                f"  {'last checker':<16}: {cf['last_check_ist']}  "
                f"reels {'YES' if cf['reels_processed'] else 'NO'} / "
                f"github {'YES' if cf['github_pushed'] else 'NO'}"
            )
    except Exception:
        pass
    if snap["attention"]:
        print("  attention:")
        for item in snap["attention"][:5]:
            print(f"    ! {item}")
    print(rule + "\n")


# ════════════════════════════════════════════════════════════════════════════════
# PIPELINE
# ════════════════════════════════════════════════════════════════════════════════

def run_pipeline(cfg: dict, dry_run: bool, no_push: bool) -> dict:
    import pipeline_status as ps

    steps: dict[str, str] = {}
    daily_shorts = int(cfg.get("daily_shorts", 5))
    started = datetime.now(ps.IST)
    any_work_done = False

    raw_before = ps.raw_counts()
    shorts_before = len(ps.pending_shorts())
    posted_before = len(ps.posted_on(ps.ist_now().strftime("%Y-%m-%d")))

    log("=== Startup Pipeline Started ===")
    log(
        f"Raw: {raw_before['total']} video(s) · {raw_before['slices_left']} reels left · "
        f"shorts waiting: {shorts_before}"
    )

    # Write heartbeat: PC is online
    write_heartbeat(online=True)

    # ── Step 1: build missing shorts (for the next upload day) ──
    if dry_run:
        steps["build"] = "skipped (dry run)"
    else:
        existing = len(ps.pending_shorts())
        need = max(0, daily_shorts - existing)
        if need > 0:
            log(f"Building {need} missing reel(s) for the next GitHub upload day...")
            before_build = len(list(SHORTS_DIR.glob("s*.mp4")))
            rc = run_step(
                "build",
                "build_shorts_omf.py",
                args=["--max-shorts", str(need)],
                retries=int(cfg.get("step_retries", 2)),
                delay=int(cfg.get("step_retry_delay_sec", 15)),
            )
            after_build = len(list(SHORTS_DIR.glob("s*.mp4")))
            steps["build"] = "ok" if rc == 0 else "failed"
            if rc == 0 and after_build > before_build:
                any_work_done = True
        else:
            log(f"Already {existing} reel(s) ready for the next upload day (daily cap {daily_shorts}). Skipping build.")
            steps["build"] = "skipped (enough reels)"

    # ── Step 2: generate OpenRouter captions ──
    if dry_run:
        steps["meta"] = "skipped (dry run)"
    else:
        shorts_on_disk = len(ps.pending_shorts())
        if shorts_on_disk == 0:
            log("No reels ready for upload - skipping OpenRouter captions.")
            steps["meta"] = "skipped (no reels ready)"
        else:
            log("Generating OpenRouter captions for shorts missing .txt...")
            rc = run_step(
                "meta",
                "generate_meta.py",
                retries=int(cfg.get("step_retries", 2)),
                delay=int(cfg.get("step_retry_delay_sec", 10)),
            )
            steps["meta"] = "ok" if rc == 0 else "failed"
            if rc == 0:
                any_work_done = True
            if rc != 0:
                log("Meta step failed — shorts will have fallback captions on next run.", "WARN")

    # ── Step 3: generate HD thumbnails ──
    if dry_run:
        steps["thumbnails"] = "skipped (dry run)"
    else:
        log("Generating HD thumbnails for shorts missing .jpg...")
        try:
            made = generate_thumbnails()
            steps["thumbnails"] = "ok"
            if made > 0:
                any_work_done = True
        except Exception as e:
            log(f"Thumbnail step crashed: {e}", "ERROR")
            steps["thumbnails"] = "failed"

    # ── Step 4: write dashboard (pushed later by the checker) ──
    if not dry_run:
        write_dashboard()

    after = ps.raw_counts()
    waiting = len(ps.pending_shorts())
    shorts_built_this_run = max(0, waiting - shorts_before)

    stats = {
        "node": NODE.upper(),
        "started": started.strftime("%Y-%m-%d %H:%M IST"),
        "finished": datetime.now(ps.IST).strftime("%Y-%m-%d %H:%M IST"),
        "raw_before": raw_before["slices_left"],
        "raw_after": after["slices_left"],
        "waiting_shorts": waiting,
        "shorts_before": shorts_before,
        "shorts_built": shorts_built_this_run,
        "steps": steps,
    }
    log("=== Startup Pipeline Finished ===")
    if not any_work_done:
        print("Today's processing is complete. Nothing new to do.", flush=True)
    return stats


def write_run_audit(stats: dict, pushed_stems: list[str]) -> None:
    """Write the audit entry for a processed run (called after the git push check)."""
    raw_videos_on_disk = []
    if RAW_DIR.exists():
        raw_videos_on_disk = [
            f for f in RAW_DIR.iterdir()
            if f.is_file() and f.suffix.lower() in {".mp4", ".mov", ".mkv", ".avi", ".mxf", ".ts", ".webm", ".m4v"}
        ]

    manifest_entries = 0
    try:
        manifest_path = SHORTS_DIR / "manifest.json"
        if manifest_path.exists():
            manifest_data = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest_entries = len(manifest_data) if isinstance(manifest_data, list) else 0
    except Exception:
        manifest_entries = 0

    shorts_on_disk = [p.stem for p in SHORTS_DIR.glob("s*.mp4")]
    write_audit_log(
        raw_videos=raw_videos_on_disk,
        shorts_built=int(stats.get("shorts_built", 0)),
        shorts_pushed=pushed_stems,
        shorts_on_disk=shorts_on_disk,
        manifest_entries=manifest_entries,
    )


def render_summary(stats: dict) -> str:
    steps = stats["steps"]
    step_line = " · ".join(f"{k} {v}" for k, v in steps.items())
    return "\n".join(
        [
            "STARTUP RUN SUMMARY",
            "-" * 34,
            f"node     : {stats['node']}",
            f"started  : {stats['started']}",
            f"finished : {stats['finished']}",
            f"raw reels: {stats['raw_before']} -> {stats['raw_after']}",
            f"shorts   : {stats['shorts_before']} -> {stats['waiting_shorts']} waiting",
            f"steps    : {step_line}",
        ]
    )


def print_checker_result(entry: dict) -> None:
    """Print the checker result block (plain text, no colors)."""
    rule = "-" * 52
    print("\nCHECKER RESULT")
    print(rule)
    print(f"  {'check time':<16}: {entry['time_ist']}")
    print(
        f"  {'downloads':<16}: {'YES' if entry.get('downloads_ok') else 'NO'}"
        f" - {entry.get('downloads_detail', '')}"
    )
    print(f"  {'download action':<16}: {entry.get('downloads_action', '')}")
    print(
        f"  {'reels processed':<16}: {'YES' if entry['reels_processed'] else 'NO'}"
        f" - {entry['reels_detail']}"
    )
    print(f"  {'reels action':<16}: {entry['reels_action']}")
    print(
        f"  {'github pushed':<16}: {'YES' if entry['github_pushed'] else 'NO'}"
        f" - {entry['github_detail']}"
    )
    print(f"  {'github action':<16}: {entry['github_action']}")
    print(f"  {'checker timeline':<16}: state/checker.json")
    print(rule + "\n", flush=True)


def main() -> int:
    ap = argparse.ArgumentParser(description="omfplays startup processor")
    ap.add_argument("--dry-run", action="store_true", help="report only, change nothing")
    ap.add_argument("--no-push", action="store_true", help="skip git push")
    ap.add_argument("--ignore-lock", action="store_true", help="run despite an existing lock")
    args = ap.parse_args()

    try:
        cfg = load_config()
    except RuntimeError as e:
        log(f"FATAL: {e}", "ERROR")
        return 2

    import pipeline_status as ps
    import checker

    if args.dry_run:
        print_startup_summary(cfg)
        d = checker.download_check(cfg)
        r = checker.reels_check(cfg)
        g = checker.github_check()
        print("CHECKER (preview, nothing changed)")
        print("-" * 52)
        print(f"  {'downloads':<16}: {'YES' if d.get('ok') else 'NO'} - {d['detail']}")
        print(f"  {'download action':<16}: {'download needed' if d.get('needed') else 'no download needed'}")
        print(f"  {'reels processed':<16}: {'YES' if r['processed'] else 'NO'} - {r['detail']}")
        print(f"  {'github pushed':<16}: {'YES' if g['pushed'] else 'NO'} - {g['detail']}")
        print()
        return 0

    lock = PipelineLock(LOCK_PATH, max_age_hours=cfg.get("max_lock_age_hours", 6))
    if not args.ignore_lock:
        if not lock.acquire():
            return 0
    else:
        log("--ignore-lock: running without the lock", "WARN")

    result = "ok"
    rc = 0
    stats: dict = {}
    pushed_stems: list[str] = []
    try:
        if bool(cfg.get("paused", False)):
            log("PAUSED: automation is off (config.json paused=true). No processing, no push.")
            print("PAUSED: nothing will run until config.json paused is set to false.", flush=True)
            return 0

        write_heartbeat(online=True)

        # ── CHECKER 0: pull upload results from GitHub (state + removed reels) ──
        try:
            sync = checker.sync_repo()
            log(
                f"CHECK sync: {sync.get('detail', '?')}",
                "INFO" if sync.get("ok") else "WARN",
            )
        except Exception as e:
            log(f"CHECK sync failed: {e}", "WARN")

        # ── CHECKER 0: download step - is there enough raw footage? ──
        downloads_ok: bool = False
        downloads_detail = ""
        downloads_action = ""
        dl = checker.download_check(cfg)
        downloads_detail = dl["detail"]
        if dl["needed"]:
            log(f"CHECK download: NO - {dl['detail']} - downloading raw footage.")
            before_dl = ps.raw_counts()
            rc_dl = run_step(
                "download",
                "download_channels.py",
                args=["--max-downloads", str(int(cfg.get("downloads_per_run", 1) or 1))],
                retries=int(cfg.get("step_retries", 2)),
                delay=int(cfg.get("step_retry_delay_sec", 15)),
            )
            after_dl = ps.raw_counts()
            gained = int(after_dl.get("slices_left", 0)) - int(before_dl.get("slices_left", 0))
            downloads_ok = rc_dl == 0 and int(after_dl.get("slices_left", 0)) >= int(before_dl.get("slices_left", 0))
            downloads_detail = f"{after_dl.get('slices_left', 0)} slice(s) left after download"
            if rc_dl == 0:
                downloads_action = f"downloaded ({gained:+d} slices, {after_dl.get('slices_left', 0)} left)"
            else:
                downloads_action = "download failed"
                result = "failed"
                rc = 1
                log("Download step failed - continuing with existing raw footage.", "WARN")
        else:
            downloads_ok = bool(dl.get("ok"))
            log(
                f"CHECK download: {'YES' if downloads_ok else 'NO'} - {dl['detail']} "
                "- no download needed."
            )
            if not bool(cfg.get("auto_download", False)):
                downloads_action = "skipped (auto download off)"
            else:
                downloads_action = "skipped (enough raw)"

        # ── CHECKER 1: are today's reels processed? ──
        reels = checker.reels_check(cfg)
        run_needed = bool(reels.get("needed"))
        if reels["processed"]:
            log(f"CHECK reels: YES - {reels['detail']} - skip processing, update checker time.")
            reels_action = "skipped (already processed)"
        elif not run_needed:
            log(f"CHECK reels: NO - {reels['detail']} - nothing to process.")
            reels_action = "skipped (nothing to build)"
        else:
            log(f"CHECK reels: NO - {reels['detail']} - starting processing.")
            try:
                stats = run_pipeline(cfg, args.dry_run, args.no_push)
                failed = [k for k, v in stats.get("steps", {}).items() if v == "failed"]
                built_now = int(stats.get("shorts_built", 0))
                if failed:
                    reels_action = "processed, failed step(s): " + ", ".join(failed)
                elif built_now > 0:
                    reels_action = f"processed ({built_now} short(s) built)"
                else:
                    reels_action = "processed (no new shorts built)"
                # Record the node run before the push so it is pushed with the rest.
                ps.record_node_run(
                    "failed" if failed else "ok",
                    note=f"shorts waiting: {stats.get('waiting_shorts', 0)}",
                    built=built_now,
                )
            except Exception as e:
                result = "failed"
                rc = 1
                reels_action = "processing failed"
                stats = {}
                log(f"FATAL: {e}\n{traceback.format_exc()}", "ERROR")

        # ── CHECKER 2: are the pipeline files pushed to GitHub? ──
        gh = checker.github_check()
        if not gh.get("usable"):
            log(f"CHECK github: NO - {gh['detail']} - cannot push.")
            github_action = f"skipped ({gh['detail']})"
        elif gh["pushed"]:
            log(f"CHECK github: YES - {gh['detail']} - update checker time only.")
            github_action = "already pushed"
        elif args.no_push:
            log(f"CHECK github: NO - {gh['detail']} - push skipped (--no-push).")
            github_action = "skipped (--no-push)"
        else:
            log(f"CHECK github: NO - {gh['detail']} - pushing to GitHub.")
            ok, pushed_stems = git_push_changes(cfg)
            if ok:
                github_action = "pushed now"
                if pushed_stems:
                    log(f"Kept {len(pushed_stems)} short(s) on disk for GitHub node Instagram upload.")
            else:
                github_action = "push failed"
                result = "failed"
                rc = 1
            gh = checker.github_check()
            if ok and not gh["pushed"]:
                log(f"After push: {gh['detail']} - will retry next run.", "WARN")

        if stats:
            try:
                write_run_audit(stats, pushed_stems)
            except Exception as e:
                log(f"Could not write audit log: {e}", "WARN")
            print(render_summary(stats), flush=True)

        # Final reels state for the timeline
        if run_needed and reels_action.startswith("processed") and "failed" not in reels_action:
            final = checker.reels_check(cfg)
            recorded_processed = final["processed"]
            recorded_detail = final["detail"]
        else:
            recorded_processed = reels["processed"]
            recorded_detail = reels["detail"]

        entry = checker.record(
            reels_processed=recorded_processed,
            reels_detail=recorded_detail,
            reels_action=reels_action,
            github_pushed=bool(gh.get("pushed")),
            github_detail=gh.get("detail", ""),
            github_action=github_action,
            run_needed=run_needed,
            result=result,
            downloads_ok=downloads_ok,
            downloads_detail=downloads_detail,
            downloads_action=downloads_action,
        )
        print_checker_result(entry)
        # Telegram: plain checker result (never blocks the pipeline)
        try:
            from telegram_notify import notify_startup_check

            snap_tg = ps.snapshot()
            notify_startup_check(
                entry,
                ready=len(ps.ready_shorts()),
                goal=int(cfg.get("daily_shorts", 5) or 5),
                slices_left=int(snap_tg["raw"].get("slices_left", 0) or 0),
                snap=snap_tg,
            )
        except Exception as e:
            log(f"Telegram check message skipped: {e}", "WARN")

        # Push the tracked check state so GitHub shows this check.
        if not args.no_push:
            try:
                st_ok, st_detail = push_check_state(cfg)
                if st_ok:
                    log("Check state pushed to GitHub (state/local_check.json).")
            except Exception as e:
                log(f"Check state push skipped: {e}", "WARN")
    except Exception as e:
        result = "failed"
        rc = 1
        log(f"FATAL: {e}\n{traceback.format_exc()}", "ERROR")
    finally:
        lock.release()
        write_heartbeat(online=False)
        if result == "failed":
            try:
                ps.record_node_run("failed", note="startup pipeline failed")
            except Exception as e:
                log(f"Could not record node status: {e}", "WARN")

    return rc


if __name__ == "__main__":
    sys.exit(main())
