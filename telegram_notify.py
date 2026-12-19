#!/usr/bin/env python3
"""telegram_notify.py — human alerts for the omfplays pipeline.

Reliability notes
-----------------
* Every message body is plain text wrapped in ONE <pre> block. The previous
  version mixed <b>/<code> tags inside <pre> (and even closed <b> with
  </code>), which Telegram answers with HTTP 400 "can't parse entities" — so
  every alert silently vanished. Do not put HTML tags inside the box.
* Sends are retried (1 extra attempt, plus a pause on HTTP 429) and failures
  are printed to stdout so they land in logs/pipeline.log and Actions logs.
* A missing token/chat id is a warning, never an exception: notifications must
  never be able to kill the pipeline.
"""
import html
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

try:
    from dotenv import load_dotenv

    load_dotenv()
except Exception:
    pass

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

NOTIFY_COOLDOWN_SEC = int(os.getenv("TELEGRAM_NOTIFY_COOLDOWN_SEC", "300"))
_last_notify: dict[str, float] = {}

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


def _should_send(key: str) -> bool:
    """Suppress duplicate alerts within the cooldown window."""
    now = time.time()
    last = _last_notify.get(key, 0.0)
    if now - last >= NOTIFY_COOLDOWN_SEC:
        _last_notify[key] = now
        return True
    return False


# ════════════════════════════════════════════════════════════════════════════════
# SENDING
# ════════════════════════════════════════════════════════════════════════════════

def _send(text: str, key: str | None = None, reply_markup: dict | None = None) -> bool:
    """Send one HTML message. Never raises."""
    if key is not None and not _should_send(key):
        print(f"telegram: suppressed duplicate alert ({key})", flush=True)
        return False
    if not BOT_TOKEN or not CHAT_ID:
        print("telegram: TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID not set — skipping alert", flush=True)
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    body = {
        "chat_id": CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if reply_markup:
        body["reply_markup"] = reply_markup
    payload = json.dumps(body).encode("utf-8")

    for attempt in (1, 2):
        try:
            req = urllib.request.Request(
                url, data=payload, headers={"Content-Type": "application/json"}
            )
            with urllib.request.urlopen(req, timeout=20) as resp:
                if resp.status == 200:
                    return True
                print(f"telegram: unexpected status {resp.status}", flush=True)
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", "replace")[:300]
            except Exception:
                pass
            print(f"telegram: HTTP {e.code} {body}", flush=True)
            if e.code == 429:
                time.sleep(3)
                continue
            return False
        except Exception as e:
            print(f"telegram: send failed ({e})", flush=True)
            if attempt == 1:
                time.sleep(2)
    return False


def _pre(text: str, key: str | None = None) -> bool:
    return _send(f"<pre>{html.escape(text)}</pre>", key=key)


# ═══════════════════════════════════════════════════════════════════════════════
# FORMATTING HELPERS
# ═══════════════════════════════════════════════════════════════════════════════

def _box(title: str, lines: list[str], icon: str = "•") -> str:
    """Plain-text block. No markup allowed inside — it is escaped by _pre()."""
    rows = [f"{icon} {title}", "─" * 34]
    rows.extend(lines)
    return "\n".join(rows)


def _progress(done: int, total: int, width: int = 12) -> str:
    if total <= 0:
        return "▱" * width
    filled = max(0, min(width, int(round(done / total * width))))
    return "█" * filled + "▱" * (width - filled)


def _pct(done: int, total: int) -> str:
    return f"{(done / total * 100):.0f}%" if total else "0%"


# ═══════════════════════════════════════════════════════════════════════════════
# PIPELINE NOTIFICATIONS
# ═══════════════════════════════════════════════════════════════════════════════

def notify_pipeline_started(raw_status: dict, date_str: str, ist_now: str, node: str = "local") -> bool:
    total = raw_status.get("total", 0)
    consumed = raw_status.get("consumed", 0)
    remaining = raw_status.get("remaining", 0)
    lines = [
        f"node     : {node.upper()}",
        f"date     : {date_str}",
        f"time     : {ist_now} IST",
        f"raw total: {total}",
        f"consumed : {consumed}",
        f"remaining: {remaining}",
        f"progress : {_progress(consumed, max(1, total))} {_pct(consumed, max(1, total))}",
        "",
        "pipelines: build > meta > upload > push",
        "raw       : added by hand, never downloaded automatically",
    ]
    return _pre(_box("LOCAL PIPELINE STARTED", lines, "🌅"))


def notify_raw_empty() -> bool:
    return _pre(
        _box(
            "RAW EMPTY",
            [
                "raw/ has no videos at all",
                "nothing will be downloaded automatically",
                "",
                "add footage by hand when ready",
            ],
            "📭",
        )
    )


def notify_raw_budget(raw: dict) -> bool:
    """How many shorts of short_secs the raw footage can still produce.

    This is the plain answer to "how many reels are left in raw?": duration of
    every raw video divided by the reel length, minus the reels already sliced.
    Sent on every run so the number is always in the chat, not only when low.
    """
    left = int(raw.get("reels_left") or raw.get("slices_left") or 0)
    total = int(raw.get("reels_total") or raw.get("slices_total") or 0)
    used = int(raw.get("reels_used") or raw.get("slices_used") or 0)
    secs = int(raw.get("short_secs") or 40)
    per_batch = max(1, int(raw.get("per_batch") or 5))
    footage_h = (raw.get("footage_min") or 0) / 60

    lines = [
        f"reels left : {left} × {secs}s  ({left * secs // 60}m of reels)",
        f"reels used : {used} of {total}",
        f"footage    : {footage_h:.1f}h across {raw.get('total', 0)} raw video(s)",
        f"batches    : ~{raw.get('batches_left', left // per_batch)} of {per_batch} reels",
        f"progress   : {_progress(used, max(1, total))} {_pct(used, max(1, total))}",
        "",
    ]
    for row in (raw.get("slices") or [])[:6]:
        name = str(row.get("file", "?"))
        if len(name) > 32:
            name = name[:29] + "..."
        lines.append(name)
        lines.append(
            f"  {row.get('clips_total', 0)} reels · {row.get('clips_used', 0)} used"
            f" · {row.get('clips_left', 0)} left"
        )
    if left == 0:
        lines += ["0 reels left — the raw footage is used up.", "add new videos to raw/ by hand."]
    else:
        lines += ["nothing is downloaded automatically — raw/ is manual only"]
    return _pre(_box(f"RAW → REELS ({secs}s each)", lines, "🎞"))


def notify_raw_low(count: int, per_batch: int = 5, secs: int = 40) -> bool:
    return _pre(
        _box(
            "RAW RUNNING OUT",
            [
                f"only {count} reel(s) of {secs}s left to slice"
                + (f" ({count / per_batch:.1f} batches)" if per_batch else ""),
                "",
                "when they run out the pipeline stops building and alerts you",
                "nothing is downloaded automatically — add footage by hand",
            ],
            "📉",
        )
    )


def notify_raw_slices_exhausted(rows: list, secs: int = 40) -> bool:
    """Every reel has been sliced out of the raw footage: a human must add more."""
    lines = [f"0 reels of {secs}s left — every reel has been sliced out", ""]
    for row in (rows or [])[:6]:
        name = str(row.get("file", "?"))
        if len(name) > 34:
            name = name[:31] + "..."
        lines.append(name)
        lines.append(
            f"  {row.get('clips_total', 0)} reels · {row.get('clips_used', 0)} sliced · 0 left"
        )
    lines += [
        "",
        "shorts already built keep posting on schedule.",
        "add new raw videos to raw/ when you are ready.",
        "nothing is downloaded automatically.",
    ]
    return _pre(_box("RAW EXHAUSTED — ADD FOOTAGE", lines, "🪫"))


def notify_short_built(short_name: str, index: int, total: int, title: str = "") -> bool:
    lines = [f"short    : {short_name}", f"sequence : {index} / {total}"]
    if title:
        lines.append(f"title    : {title}")
    return _pre(_box("SHORT BUILT", lines, "🎬"))


def notify_meta_generated(count: int, skipped: int) -> bool:
    return _pre(
        _box(
            "META GENERATED",
            [f"new     : {count} short(s)", f"skipped : {skipped} short(s)", "", "powered by OpenRouter"],
            "✍️",
        )
    )


def notify_upload_started(total_due: int, date_str: str, ist_now: str, node: str = "local") -> bool:
    return _pre(
        _box(
            "UPLOAD STARTED",
            [
                f"node : {node.upper()}",
                f"date : {date_str}",
                f"time : {ist_now} IST",
                f"due  : {total_due} short(s)",
            ],
            "📤",
        )
    )


def notify_short_uploaded(short_name: str, slot_time: str, slot_label: str, media_pk: str) -> bool:
    return _pre(
        _box(
            "SHORT UPLOADED",
            [
                f"short : {short_name}",
                f"slot  : {slot_time} IST",
                f"label : {slot_label}",
                f"pk    : {media_pk}",
                "",
                "published to Instagram",
            ],
            "✅",
        ),
        key=f"short_uploaded:{short_name}",
    )


def notify_upload_complete(posted: int, remaining: int, total: int) -> bool:
    return _pre(
        _box(
            "UPLOAD COMPLETE",
            [
                f"posted this run : {posted}",
                f"still pending   : {remaining}",
                f"total shorts    : {total}",
                f"progress        : {_progress(posted, max(1, total))} {_pct(posted, max(1, total))}",
            ],
            "📋",
        )
    )


def notify_raw_fully_processed(shorts_count: int, daily_limit: int) -> bool:
    return _pre(
        _box(
            "RAW FULLY PROCESSED",
            [
                f"shorts built : {shorts_count}",
                f"daily limit  : {daily_limit}",
                "raw clips    : all consumed",
            ],
            "🏁",
        )
    )


def notify_upload_failed(short_name: str, error: str) -> bool:
    return _pre(
        _box(
            "UPLOAD FAILED",
            [
                f"short : {short_name}",
                f"error : {str(error)[:300]}",
                "",
                "progress saved in state/uploads.json",
                "retried on the next scheduled run",
            ],
            "🚨",
        )
    )


def notify_download_failed() -> bool:
    return _pre(
        _box(
            "DOWNLOAD FAILED",
            ["download from channels failed", "check logs/pipeline.log", "retried on the next run"],
            "⛔",
        )
    )


def notify_build_failed() -> bool:
    return _pre(
        _box(
            "BUILD FAILED",
            ["ffmpeg / build step failed", "check logs/pipeline.log", "retried on the next run"],
            "⛔",
        )
    )


def notify_meta_failed() -> bool:
    return _pre(
        _box(
            "META FAILED",
            ["OpenRouter metadata failed", "shorts built with fallback captions", "retried on the next run"],
            "⚠️",
        )
    )


def notify_fatal(message: str) -> bool:
    return _pre(
        _box(
            "FATAL ERROR",
            [str(message)[:500], "", "pipeline stopped immediately", "lock released, next run will retry"],
            "💀",
        )
    )


def notify_run_summary(summary: str) -> bool:
    """Free-form end-of-run summary (already plain text)."""
    return _pre(summary, key="run_summary")


HERE = Path(__file__).resolve().parent


def _repo_web_url() -> str | None:
    """GitHub web URL of this repo, from the git remote (for button links)."""
    try:
        remote = subprocess.run(
            ["git", "config", "--get", "remote.origin.url"],
            cwd=str(HERE), capture_output=True, text=True, timeout=10,
        ).stdout.strip()
    except Exception:
        return None
    if not remote:
        return None
    if remote.startswith("git@") and ":" in remote:
        host, path = remote[4:].split(":", 1)
        remote = f"https://{host}/{path}"
    remote = remote.rstrip("/")
    if remote.endswith(".git"):
        remote = remote[:-4]
    if remote.startswith("https://") or remote.startswith("http://"):
        return remote
    return None


def _bar(done: int, total: int, width: int = 10) -> str:
    if total <= 0:
        return "▱" * width
    filled = max(0, min(width, int(round(done / total * width))))
    return "▰" * filled + "▱" * (width - filled)


def _tag(action: str, ok: bool) -> str:
    a = str(action or "").lower()
    if "fail" in a:
        return "FAIL"
    if a.startswith("downloaded") or a.startswith("processed") or a == "pushed now":
        return "DONE"
    if a.startswith("skipped"):
        return "SKIP"
    return "OK" if ok else "NO"


def _slot_state_word(state: str) -> str:
    return {"posted": "done", "due": "DUE", "missed": "MISSED"}.get(state, "waiting")


def build_startup_card(entry: dict, ready: int = 0, goal: int = 5,
                       slices_left: int = 0, snap: dict | None = None) -> tuple[str, dict | None]:
    """Build the startup check message (HTML) and its button keyboard.

    Buttons are plain URL buttons, so no bot server or listener is needed.
    """
    esc = html.escape
    rule = "━" * 26
    failed = str(entry.get("result", "")) == "failed"
    pushed = bool(entry.get("github_pushed"))
    processed = bool(entry.get("reels_processed"))

    if failed:
        headline = "FAILED"
    elif processed and pushed:
        headline = "READY FOR UPLOAD"
    elif processed:
        headline = "READY - PUSH PENDING"
    elif not pushed:
        headline = "BUILD PENDING"
    else:
        headline = "BUILD PENDING"

    parts: list[str] = [
        "<b>OMFPLAYS</b>  |  <b>LOCAL CHECK</b>",
        f"<code>{esc(str(entry.get('time_ist', '')))}</code>",
        rule,
        "",
        "<b>BATCH STATUS</b>",
        f"<b>{headline}</b>",
        f"<code>{_bar(int(ready), int(goal or 5))}</code>  <code>{ready}/{goal}</code> reels ready",
        "for the next GitHub upload day",
        "",
        "<b>PIPELINE</b>",
    ]

    dl_tag = _tag(entry.get("downloads_action", ""), bool(entry.get("downloads_ok")))
    pr_tag = _tag(entry.get("reels_action", ""), processed)
    gh_tag = _tag(entry.get("github_action", ""), pushed)
    rows = [
        f"DOWNLOAD  [{dl_tag:<4}]  {entry.get('downloads_action', '') or '-'}",
        f"          {entry.get('downloads_detail', '')}",
        f"PROCESS   [{pr_tag:<4}]  {entry.get('reels_action', '') or '-'}",
        f"          {ready}/{goal} reels ready for the next upload day",
        f"PUSH      [{gh_tag:<4}]  {entry.get('github_action', '') or '-'}",
        f"          {entry.get('github_detail', '')}",
    ]
    parts.append(f"<pre>{esc(chr(10).join(rows))}</pre>")

    slots = (snap or {}).get("slots_today") or []
    if slots:
        parts += ["", "<b>TODAY'S UPLOAD SLOTS</b>  <i>GitHub node</i>"]
        srows = []
        for row in slots[:6]:
            state = _slot_state_word(str(row.get("state", "")))
            label = str(row.get("label", ""))[:26]
            extra = ""
            if row.get("state") == "posted" and row.get("short"):
                extra = "  " + str(row.get("short"))
            srows.append(f"{str(row.get('time', '')):>5}  {state:<7} {label}{extra}")
        parts.append(f"<pre>{esc(chr(10).join(srows))}</pre>")

    raw = (snap or {}).get("raw") or {}
    parts += ["", "<b>RAW LIBRARY</b>"]
    lrows = [
        f"videos   {raw.get('total', 0)}",
        f"slices   {raw.get('slices_left', slices_left)} left  "
        f"({raw.get('slices_used', 0)} used / {raw.get('slices_total', 0)} total)",
        f"batches  ~{raw.get('batches_left', 0)} of {raw.get('per_batch', goal)} reels",
    ]
    parts.append(f"<pre>{esc(chr(10).join(lrows))}</pre>")

    parts += ["", "<i>Local: download, process, push. GitHub: upload only.</i>"]
    text = "\n".join(parts)
    if len(text) > 4096:
        text = text[:4070].rstrip() + "\n..."

    markup = None
    repo = _repo_web_url()
    if repo:
        markup = {
            "inline_keyboard": [[
                {"text": "GitHub Actions", "url": f"{repo}/actions"},
                {"text": "Repository", "url": repo},
            ]]
        }
    return text, markup


def notify_startup_check(entry: dict, ready: int = 0, goal: int = 5,
                         slices_left: int = 0, snap: dict | None = None) -> bool:
    """Startup checker card with status sections and URL buttons."""
    text, markup = build_startup_card(entry, ready, goal, slices_left, snap)
    return _send(text, key=None, reply_markup=markup)


def notify_status_report(text: str) -> bool:
    """Command-centre status snapshot (already plain text)."""
    return _pre(text, key="status_report")


def notify_night_upload_complete(posted: int, remaining: int, total: int) -> bool:
    return _pre(
        _box(
            "NIGHT UPLOAD COMPLETE",
            [
                f"posted this run : {posted}",
                f"remaining       : {remaining}",
                f"total shorts    : {total}",
                f"progress        : {_progress(posted, max(1, total))} {_pct(posted, max(1, total))}",
            ],
            "🌙",
        )
    )


def notify_night_upload_failed(short_name: str, error: str) -> bool:
    return _pre(
        _box(
            "NIGHT UPLOAD FAILED",
            [f"short : {short_name}", f"error : {str(error)[:300]}", "", "progress saved — retried next night"],
            "💥",
        )
    )
