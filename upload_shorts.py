#!/usr/bin/env python3
"""upload_shorts.py — publish omfplays shorts to Instagram.

Ownership model (no double-posting between the two nodes):

  every slot in slots.json names its owner node — "local" (this PC) or
  "github" (the night workflow). A script only posts the slots it owns, so
  both nodes can run at the same minute without racing.

Slot assignment is ledger-driven, not index-driven: shorts already published
today are dropped from the candidate list before slots are filled. The old
code assigned short[i] to slot[i], so once cleanup deleted s001 the remaining
shorts shifted down and one got silently skipped every day.

Ledger: state/uploads.json — keys "YYYY-MM-DD#<slot index>".
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

try:
    from dotenv import load_dotenv

    load_dotenv()
except Exception:
    pass

def _client_class():
    """Import instagrapi only when we really upload (keeps dry-run/check fast)."""
    try:
        from instagrapi import Client as _Client
        from instagrapi.exceptions import ClientThrottledError as _Throttled
    except ImportError as e:  # pragma: no cover - dependency guard
        print(f"ERROR: instagrapi is not installed ({e}). Run: pip install -r requirements.txt", flush=True)
        raise SystemExit(1)
    return _Client, _Throttled

IST = ZoneInfo("Asia/Kolkata")
NODE = os.getenv("PIPELINE_NODE", "local")

HERE = Path(__file__).resolve().parent
STATE_DIR = HERE / "state"
SHORTS_DIR = HERE / "shorts"
UPLOADS_PATH = STATE_DIR / "uploads.json"
PUBLISHER_SESSION = HERE / "publisher_session.json"
PUBLISHER_COOKIES = HERE / "publisher_cookies.json"
SLOTS_PATH = HERE / "slots.json"

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

DEFAULT_SLOTS = [
    {"time": "03:30", "label": "EST 5 PM - Pre-peak (CoD Gaming)", "node": "github"},
    {"time": "04:30", "label": "EST 6 PM - Early evening peak", "node": "github"},
    {"time": "05:30", "label": "EST 7 PM - Prime time start", "node": "github"},
    {"time": "06:30", "label": "EST 8 PM - Prime time peak", "node": "github"},
    {"time": "07:30", "label": "EST 9 PM - Late peak", "node": "github"},
]

RETRY_DELAY_SEC = int(os.getenv("UPLOAD_RETRY_DELAY_SEC", "10"))
MAX_UPLOAD_RETRIES = 2
BETWEEN_POSTS_SECS = int(os.getenv("UPLOAD_BETWEEN_POSTS_SECS", "600"))

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


# ═══════════════════════════════════════════════════════════════════════════════
# IO
# ═══════════════════════════════════════════════════════════════════════════════

def load_json(path: Path, default):
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            pass
    return default


def atomic_write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def send_telegram(text: str) -> bool:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return False
    import html
    import urllib.request

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = json.dumps(
        {
            "chat_id": TELEGRAM_CHAT_ID,
            "text": f"<pre>{html.escape(text)}</pre>",
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
    ).encode("utf-8")
    try:
        req = urllib.request.Request(
            url, data=payload, headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status == 200
    except Exception as e:
        print(f"telegram: send failed ({e})", flush=True)
        return False


def load_slots() -> list[dict]:
    data = load_json(SLOTS_PATH, None)
    if isinstance(data, dict) and data.get("slots"):
        return [dict(s) for s in data["slots"] if s.get("time")]
    return [dict(s) for s in DEFAULT_SLOTS]


SLOTS = load_slots()


# ═══════════════════════════════════════════════════════════════════════════════
# PLANNING
# ═══════════════════════════════════════════════════════════════════════════════

def collect_shorts(thumbs: bool = True) -> list[dict]:
    items = []
    if not SHORTS_DIR.exists():
        return items
    for v in sorted(SHORTS_DIR.glob("s*.mp4")):
        cover = v.with_suffix(".jpg")
        if thumbs and not cover.exists():
            cover = generate_thumbnail(v) or cover
        caption = v.with_suffix(".txt")
        items.append(
            {
                "short": v.stem,
                "video": str(v),
                "cover": str(cover) if cover.exists() else None,
                "caption_file": str(caption) if caption.exists() else None,
            }
        )
    return items


def due_window_min() -> int:
    raw = load_json(HERE / "config.json", {}).get("slot_due_window_min", 360)
    try:
        return max(0, int(raw))
    except Exception:
        return 360


def slot_due(slot_hm: str, now: datetime) -> bool:
    """A slot is due only for a window after its time, not all day.

    Without the window, an evening run treated 01:00 and 05:00 as "already
    passed" and published the overnight clips at 19:30. The window also gives
    a late run (machine off for a few hours) a chance to catch up.
    """
    try:
        hh, mm = map(int, str(slot_hm).split(":"))
    except Exception:
        return False
    slot_at = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
    delta_min = (now - slot_at).total_seconds() / 60
    return 0 <= delta_min <= due_window_min()


def slot_owner(slot: dict) -> str:
    return str(slot.get("node", "any")).lower()


def build_plan(node: str, date_str: str, now: datetime, *, any_node: bool,
               force_now: bool, only_slot: int | None = None,
               thumbs: bool = True) -> list[dict]:
    """Return one row per slot: index, slot, short item, state."""
    uploads = load_json(UPLOADS_PATH, {})
    # A short is posted once. Never pick it again, on this day or any later day.
    posted_all = {
        rec.get("short")
        for rec in uploads.values()
        if isinstance(rec, dict) and rec.get("status") == "posted" and rec.get("short")
    }
    candidates = [it for it in collect_shorts(thumbs=thumbs) if it["short"] not in posted_all]

    plan = []
    for i, slot in enumerate(SLOTS):
        if only_slot is not None and i != only_slot:
            continue

        key = f"{date_str}#{i}"
        rec = uploads.get(key)
        if rec and rec.get("status") == "posted":
            plan.append({"index": i, "slot": slot, "item": None, "state": "posted"})
            continue

        owner = slot_owner(slot)
        if not any_node and owner not in (node, "any"):
            plan.append({"index": i, "slot": slot, "item": None, "state": f"owner:{owner}"})
            continue

        if not force_now and not slot_due(slot["time"], now):
            plan.append({"index": i, "slot": slot, "item": None, "state": "waiting"})
            continue

        if not candidates:
            plan.append({"index": i, "slot": slot, "item": None, "state": "no-item"})
            continue

        plan.append({"index": i, "slot": slot, "item": candidates.pop(0), "state": "DUE"})
    return plan


def due_plan(node: str, now: datetime | None = None) -> list[dict]:
    """Slots this node may post right now (used by the local orchestrator)."""
    now = now or datetime.now(IST)
    date_str = now.strftime("%Y-%m-%d")
    return [
        row
        for row in build_plan(
            node, date_str, now, any_node=False, force_now=False, thumbs=False
        )
        if row["state"] == "DUE"
    ]


# ═══════════════════════════════════════════════════════════════════════════════
# INSTAGRAM
# ═══════════════════════════════════════════════════════════════════════════════

def _extract_sessionid(data) -> str | None:
    """Pull the sessionid value out of any cookie format we accept."""
    if isinstance(data, str):
        s = data.strip().strip('"').strip("'")
        if s.lower().startswith("sessionid="):
            s = s.split("=", 1)[1]
        s = s.split(";", 1)[0].strip()
        return s or None
    if isinstance(data, list):
        # browser export: [{"name": "sessionid", "value": "..."}, ...]
        for c in data:
            if isinstance(c, dict) and str(c.get("name", "")).lower() == "sessionid":
                v = c.get("value")
                if v:
                    return str(v)
        return None
    if isinstance(data, dict):
        # flat dict, instagrapi settings {"cookies": {...}}, or single cookie object
        v = data.get("sessionid")
        if isinstance(v, str) and v:
            return v
        if "cookies" in data:
            sid = _extract_sessionid(data["cookies"])
            if sid:
                return sid
        if str(data.get("name", "")).lower() == "sessionid" and data.get("value"):
            return str(data["value"])
    return None


def load_sessionid() -> tuple[str | None, str]:
    """Find the Instagram sessionid from env/secret or cookie files."""
    env_cookies = (os.environ.get("IG_PUBLISHER_COOKIES") or "").strip()
    if env_cookies:
        try:
            data = json.loads(env_cookies)
        except Exception:
            data = env_cookies  # raw sessionid string
        sid = _extract_sessionid(data)
        if sid:
            return sid, "IG_PUBLISHER_COOKIES env/secret"

    for path in (PUBLISHER_COOKIES, PUBLISHER_SESSION):
        if not path.exists():
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception as e:
            print(f"WARNING: could not read {path.name}: {e}", flush=True)
            continue
        sid = _extract_sessionid(data)
        if sid:
            return sid, path.name
    return None, ""


def login(expected_user: str | None = None):
    """Log in with Instagram cookies only (sessionid). No password login."""
    sid, source = load_sessionid()
    if not sid:
        print(
            "ERROR: no Instagram cookies found "
            "(publisher_cookies.json or IG_PUBLISHER_COOKIES secret). Password login is not used.",
            flush=True,
        )
        sys.exit(1)

    Client, ClientThrottledError = _client_class()
    cl = Client()
    try:
        cl.login_by_sessionid(sid)
    except ClientThrottledError:
        print("ERROR: Instagram is rate-limiting logins (429).", flush=True)
        sys.exit(3)
    except Exception as e:
        print(f"ERROR: cookie login failed ({source}): {str(e)[:200]}", flush=True)
        print(
            "       Refresh the cookies (publisher_cookies.json or the IG_PUBLISHER_COOKIES secret) "
            "with a new sessionid.",
            flush=True,
        )
        sys.exit(2)

    expected = (expected_user or os.environ.get("IG_PUBLISHER_USER") or "").strip().lower()
    if expected and cl.username and cl.username.lower() != expected:
        print(f"ERROR: logged in as @{cl.username}, expected @{expected}.", flush=True)
        sys.exit(4)
    print(f"logged in with cookies from {source} as @{getattr(cl, 'username', '?')}", flush=True)
    return cl


def generate_thumbnail(video_path: Path) -> Path | None:
    thumb_path = video_path.with_suffix(".jpg")
    if thumb_path.exists():
        return thumb_path
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        print("  WARNING: ffmpeg not found, cannot generate a thumbnail", flush=True)
        return None
    try:
        cmd = [
            ffmpeg, "-y", "-i", str(video_path),
            "-ss", "00:00:02", "-vframes", "1", "-q:v", "2",
            "-vf", "scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920",
            str(thumb_path),
        ]
        subprocess.run(cmd, capture_output=True, text=True, timeout=90)
        if thumb_path.exists():
            print(f"  generated thumbnail: {thumb_path.name}", flush=True)
            return thumb_path
    except Exception as e:
        print(f"  WARNING: thumbnail generation failed: {e}", flush=True)
    return None


# ═══════════════════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════════════════

def main() -> int:
    ap = argparse.ArgumentParser(description="Post omfplays shorts to Instagram.")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--trial", action="store_true", help="post as a trial reel")
    ap.add_argument("--now", action="store_true", help="ignore slot time (still respects ownership)")
    ap.add_argument("--any-node", action="store_true", help="post slots owned by the other node too")
    ap.add_argument("--slot", type=int, default=None, help="only this slot index")
    ap.add_argument("--code", default=None, help="ignored (cookie login only)")
    ap.add_argument("--publisher-user", default=None, help="expected username check (optional)")
    ap.add_argument("--max-posts", type=int, default=None, help="cap posts this run")
    ap.add_argument("--check-due", action="store_true", help="print due=N and exit (no login, no deps)")
    ap.add_argument("--node", default=NODE, help="node identity (local/github)")
    args = ap.parse_args()

    node = args.node.lower()
    now = datetime.now(IST)
    date_str = now.strftime("%Y-%m-%d")

    paused = bool(load_json(HERE / "config.json", {}).get("paused", False))
    if paused and not args.dry_run and not args.check_due:
        print("PAUSED - automation is off (config.json paused=true). Nothing uploaded.", flush=True)
        return 0

    plan = build_plan(
        node, date_str, now,
        any_node=args.any_node, force_now=args.now, only_slot=args.slot,
        thumbs=(not args.dry_run and not args.check_due),
    )

    print(
        f"node: {node} | date: {date_str} | now: {now.strftime('%H:%M IST')} "
        f"| shorts on disk: {len(collect_shorts(thumbs=False))}",
        flush=True,
    )
    for row in plan:
        item = row["item"]["short"] if row["item"] else "-"
        print(
            f"  slot {row['index']} [{row['slot']['time']} IST] "
            f"{str(row['slot'].get('label', ''))[:24]:24} {item:9} {row['state']}",
            flush=True,
        )

    due = [row for row in plan if row["state"] == "DUE"]
    if args.max_posts is not None:
        due = due[: max(0, args.max_posts)]
    elif due:
        cap = int(load_json(HERE / "config.json", {}).get("max_posts_per_run", 2) or 2)
        due = due[: max(1, cap)]

    if args.check_due:
        print(f"due={0 if paused else len(due)}", flush=True)
        return 0
    if args.dry_run:
        print(f"(dry run — {len(due)} slot(s) would be posted)", flush=True)
        return 0
    if not due:
        print("Nothing due for this node right now.", flush=True)
        return 0

    cl = login(args.publisher_user)
    print(f"logged in as @{getattr(cl, 'username', '?')}", flush=True)

    uploads = load_json(UPLOADS_PATH, {})
    posted_count = 0
    for n, row in enumerate(due):
        if n > 0:
            print(f"waiting {BETWEEN_POSTS_SECS // 60} min before the next post...", flush=True)
            time.sleep(BETWEEN_POSTS_SECS)

        item = row["item"]
        i = row["index"]
        caption = ""
        if item["caption_file"]:
            try:
                caption = Path(item["caption_file"]).read_text(encoding="utf-8", errors="replace").strip()[:2200]
            except Exception:
                pass

        print(f"posting slot {i} [{row['slot']['time']} IST]: {item['short']} (trial={args.trial})", flush=True)
        media = None
        for attempt in range(1, MAX_UPLOAD_RETRIES + 1):
            try:
                media = cl.clip_upload(
                    item["video"], caption,
                    thumbnail=item["cover"],
                    trial=args.trial,
                )
                break
            except Exception as e:
                print(f"  attempt {attempt} failed: {type(e).__name__}: {e}", flush=True)
                if attempt < MAX_UPLOAD_RETRIES:
                    time.sleep(RETRY_DELAY_SEC)

        if media is None:
            send_telegram(
                "UPLOAD FAILED\n"
                f"time : {datetime.now(IST).strftime('%Y-%m-%d %H:%M IST')}\n"
                f"node : {node}\n"
                f"slot : {row['slot']['time']} IST ({item['short']})\n"
                "state saved, next run retries this slot"
            )
            print("Stopping this run; progress is kept in state/uploads.json.", flush=True)
            return 1

        key = f"{date_str}#{i}"
        uploads[key] = {
            "status": "posted",
            "slot": row["slot"]["time"],
            "short": item["short"],
            "node": node,
            "media_pk": str(getattr(media, "pk", "?")),
            "media_code": getattr(media, "code", None),
            "trial": args.trial,
            "posted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        atomic_write_json(UPLOADS_PATH, uploads)
        posted_count += 1
        print(f"  POSTED media_pk={uploads[key]['media_pk']}", flush=True)

        # The reel is posted and the ledger is saved: delete the local copy now.
        # This runs right after a safe record, so a crash later in the run can
        # never post the same reel twice or leave it behind.
        files = [Path(item["video"])]
        if item.get("cover"):
            files.append(Path(item["cover"]))
        if item.get("caption_file"):
            files.append(Path(item["caption_file"]))
        for f in files:
            try:
                if f.exists():
                    f.unlink()
                    print(f"  deleted {f.name}", flush=True)
            except OSError as e:
                print(f"  WARNING: could not delete {f.name}: {e}", flush=True)

    totals = sum(
        1 for k, v in uploads.items()
        if k.startswith(date_str + "#") and v.get("status") == "posted"
    )
    send_telegram(
        "UPLOAD COMPLETE\n"
        f"time   : {datetime.now(IST).strftime('%Y-%m-%d %H:%M IST')}\n"
        f"node   : {node}\n"
        f"posted : {posted_count} this run\n"
        f"today  : {totals}/{len(SLOTS)} slots"
    )
    # Record the GitHub node run so pipeline_status shows it as alive.
    try:
        import pipeline_status as ps

        ps.record_node_run(
            "ok",
            note=f"posted {posted_count} slot(s), today {totals}/{len(SLOTS)}",
            posted=posted_count,
        )
    except Exception as e:
        print(f"WARNING: could not record node run: {e}", flush=True)
    print(f"\ndone: {posted_count} posted this run, {totals}/{len(SLOTS)} slots today", flush=True)
    print(f"ledger: {UPLOADS_PATH}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
