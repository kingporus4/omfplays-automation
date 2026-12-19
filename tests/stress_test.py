#!/usr/bin/env python3
"""Stress test for the omfplays pipeline.

Runs everything in a throwaway sandbox under temp/stress/ with a local bare
git remote. It never touches the real state, real shorts, raw or GitHub.

Usage: python tests/stress_test.py
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
HERE = Path(__file__).resolve().parent.parent
STRESS_DIR = HERE / "temp" / "stress"
PY = sys.executable

COPY_FILES = [
    "build_shorts_omf.py",
    "generate_meta.py",
    "run_local_pipeline.py",
    "pipeline_status.py",
    "checker.py",
    "upload_shorts.py",
    "cleanup_shorts.py",
    "telegram_notify.py",
    "config.json",
    "slots.json",
    ".gitignore",
    "requirements.txt",
    ".github/workflows/post_reels.yml",
]

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(cond), detail))
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f"  ({detail})" if detail and not cond else ""), flush=True)


def run(cmd: list[str], cwd: Path, env: dict | None = None, timeout: int = 300) -> subprocess.CompletedProcess:
    e = os.environ.copy()
    e["PYTHONIOENCODING"] = "utf-8"
    e["PYTHONUTF8"] = "1"
    # Never send real Telegram messages from stress tests.
    e["TELEGRAM_BOT_TOKEN"] = ""
    e["TELEGRAM_CHAT_ID"] = ""
    if env:
        e.update(env)
    return subprocess.run(cmd, cwd=str(cwd), env=e, capture_output=True, text=True, timeout=timeout)


def rmtree_force(path: Path) -> None:
    """Remove a folder even when git made files read-only on Windows."""
    def _onexc(func, p, exc):
        try:
            os.chmod(p, 0o700)
            func(p)
        except Exception:
            pass

    shutil.rmtree(path, onexc=_onexc)


def make_sandbox(name: str, git: bool = False) -> Path:
    box = STRESS_DIR / name
    if box.exists():
        rmtree_force(box)
    box.mkdir(parents=True)
    for rel in COPY_FILES:
        src = HERE / rel
        dst = box / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)

    cfg = json.loads((box / "config.json").read_text(encoding="utf-8"))
    cfg.update(
        paused=False,
        auto_download=False,
        daily_shorts=5,
        short_seconds=5,
        preset="ultrafast",
        crf=30,
        max_bitrate_kbps=0,
        audio_bitrate_kbps=64,
        step_retries=1,
        step_retry_delay_sec=0,
        max_lock_age_hours=6,
    )
    (box / "config.json").write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    (box / "state").mkdir(exist_ok=True)
    (box / "raw").mkdir(exist_ok=True)
    (box / "shorts").mkdir(exist_ok=True)

    if git:
        init_git(box)
    return box


def init_git(box: Path) -> Path:
    remote = STRESS_DIR / (box.name + "_remote.git")
    if remote.exists():
        rmtree_force(remote)
    subprocess.run(["git", "init", "--bare", str(remote)], capture_output=True, text=True, check=True)
    for args in (
        ["init"],
        ["checkout", "-b", "master"],
        ["config", "user.email", "test@example.com"],
        ["config", "user.name", "stress-test"],
    ):
        subprocess.run(["git", *args], cwd=str(box), capture_output=True, text=True, check=True)
    # baseline tracked files
    (box / "state" / "uploads.json").write_text("{}\n", encoding="utf-8")
    (box / "state" / "nodes.json").write_text("{}\n", encoding="utf-8")
    r = run(["git", "add", "-A"], box)
    r = run(["git", "commit", "-m", "init"], box)
    r = run(["git", "remote", "add", "origin", str(remote)], box)
    r = run(["git", "push", "-u", "origin", "master"], box)
    check(f"{box.name}: git sandbox init", r.returncode == 0, r.stderr[-300:])
    return remote


def make_raw(box: Path, name: str = "raw_test.mp4", seconds: int = 28) -> Path:
    """Create a small horizontal test raw video (320x180, with audio)."""
    out = box / "raw" / name
    out.parent.mkdir(parents=True, exist_ok=True)
    r = run(
        [
            "ffmpeg", "-y", "-loglevel", "error",
            "-f", "lavfi", "-i", f"testsrc=size=320x180:rate=15:duration={seconds}",
            "-f", "lavfi", "-i", f"sine=frequency=440:duration={seconds}",
            "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-b:a", "64k", "-shortest",
            str(out),
        ],
        box,
    )
    if r.returncode != 0 or not out.exists():
        raise RuntimeError("ffmpeg test raw failed: " + r.stderr[-500:])
    return out


def probe(box: Path, path: Path) -> dict:
    r = run(
        ["ffprobe", "-v", "error", "-show_entries",
         "format=duration:stream=codec_type,width,height", "-of", "json", str(path)],
        box,
    )
    return json.loads(r.stdout or "{}")


# ---------------------------------------------------------------------------
# 1. build + captions + thumbnails
# ---------------------------------------------------------------------------

def test_build_and_meta() -> None:
    print("\n=== 1. build_shorts_omf + generate_meta ===", flush=True)
    box = make_sandbox("build")
    # a corrupt raw file must be skipped, not crash the build
    (box / "raw" / "raw_broken.mp4").write_bytes(b"not a video" * 100)
    make_raw(box)

    r = run([PY, "-u", "build_shorts_omf.py"], box)
    shorts = sorted(p.name for p in (box / "shorts").glob("s*.mp4"))
    check("build: exit 0", r.returncode == 0, r.stdout[-300:] + r.stderr[-300:])
    check("build: 5 shorts built", len(shorts) == 5, str(shorts))
    check("build: names sYYYYMMDD_00N", all(s.startswith("s") and "_" in s for s in shorts), str(shorts))

    manifest = json.loads((box / "shorts" / "manifest.json").read_text(encoding="utf-8"))
    check("build: manifest 5 entries", len(manifest) == 5, str(len(manifest)))
    if shorts:
        info = probe(box, box / "shorts" / shorts[0])
        streams = info.get("streams") or []
        v = next((s for s in streams if s.get("codec_type") == "video"), {})
        dur = float((info.get("format") or {}).get("duration") or 0)
        check("build: transposed vertical 180x320", v.get("width") == 180 and v.get("height") == 320, str(v))
        check("build: duration ~5s", 4.5 <= dur <= 5.6, str(dur))
        check("build: audio kept", any(s.get("codec_type") == "audio" for s in streams))
        check("build: no temp files left", not list((box / "shorts").glob("*.tmp*")))

    r2 = run([PY, "-u", "build_shorts_omf.py"], box)
    shorts2 = sorted(p.name for p in (box / "shorts").glob("s*.mp4"))
    check("build: second run builds nothing", r2.returncode == 0 and shorts2 == shorts, r2.stdout[-200:])

    r3 = run([PY, "-u", "generate_meta.py"], box)
    txts = sorted(p.name for p in (box / "shorts").glob("s*.txt"))
    check("meta: 5 captions created", r3.returncode == 0 and len(txts) == 5, r3.stdout[-200:])
    content = (box / "shorts" / txts[0]).read_text(encoding="utf-8") if txts else ""
    check("meta: caption has Day/Reel title", "Day 1 Reel 1 of Modern Warfare" in content, content[:120])
    counter = json.loads((box / "state" / "meta_counter.json").read_text(encoding="utf-8"))
    check("meta: counter rolled to day 2 reel 1", counter.get("next_day") == 2 and counter.get("next_reel") == 1, str(counter))
    r4 = run([PY, "-u", "generate_meta.py"], box)
    check("meta: idempotent (0 new)", "0 new" in r4.stdout, r4.stdout[-200:])


# ---------------------------------------------------------------------------
# 2. full local pipeline + git push + checker timeline
# ---------------------------------------------------------------------------

def test_e2e_local_pipeline() -> None:
    print("\n=== 2. run_local_pipeline end to end + git push ===", flush=True)
    box = make_sandbox("e2e", git=True)
    remote = STRESS_DIR / "e2e_remote.git"
    make_raw(box)

    # --no-push run: builds, captions, thumbnails, dashboard, timeline, no push
    r = run([PY, "-u", "run_local_pipeline.py", "--no-push"], box)
    check("e2e: --no-push exit 0", r.returncode == 0, r.stdout[-400:] + r.stderr[-300:])
    shorts = sorted((box / "shorts").glob("s*.mp4"))
    jpgs = sorted((box / "shorts").glob("s*.jpg"))
    txts = sorted((box / "shorts").glob("s*.txt"))
    check("e2e: 5 shorts built", len(shorts) == 5, str(len(shorts)))
    check("e2e: 5 thumbnails", len(jpgs) == 5, str(len(jpgs)))
    check("e2e: 5 captions", len(txts) == 5, str(len(txts)))
    check("e2e: dashboard written", (box / "webapp" / "dashboard.html").exists())
    checker = json.loads((box / "state" / "checker.json").read_text(encoding="utf-8"))
    check("e2e: checker timeline 1 entry", len(checker.get("timeline", [])) == 1, str(checker)[:200])
    entry = checker["timeline"][-1] if checker.get("timeline") else {}
    check("e2e: reels now processed", entry.get("reels_processed") is True, str(entry))
    check("e2e: github not pushed yet (skipped)", entry.get("github_pushed") is False and "no-push" in entry.get("github_action", ""), str(entry))
    head_before = run(["git", "rev-parse", "HEAD"], box).stdout.strip()

    # normal run: push everything
    r2 = run([PY, "-u", "run_local_pipeline.py"], box, timeout=300)
    check("e2e: push run exit 0", r2.returncode == 0, r2.stdout[-500:] + r2.stderr[-300:])
    checker2 = json.loads((box / "state" / "checker.json").read_text(encoding="utf-8"))
    entry2 = checker2["timeline"][-1]
    check("e2e: reels processed skip", entry2.get("reels_processed") is True and "skipped" in entry2.get("reels_action", ""), str(entry2))
    check("e2e: github pushed now", entry2.get("github_pushed") is True, str(entry2))
    head_after = run(["git", "rev-parse", "HEAD"], box).stdout.strip()
    check("e2e: new commit made", head_after != head_before)
    ls = run(["git", "ls-tree", "-r", "--name-only", "HEAD"], box).stdout.splitlines()
    check("e2e: shorts pushed to remote", sum(1 for x in ls if x.endswith(".mp4")) == 5, str([x for x in ls if x.endswith('.mp4')]))
    check("e2e: workflow pushed to remote", ".github/workflows/post_reels.yml" in ls)
    check("e2e: checker.py pushed to remote", "checker.py" in ls)
    check("e2e: logs/pipeline.log pushed", "logs/pipeline.log" in ls)
    # bare remote has the commit
    rb = run(["git", "log", "--oneline", "-1", "master"], remote)
    check("e2e: bare remote received push", rb.returncode == 0 and rb.stdout.strip() != "")

    # third run: nothing to do, already pushed -> no new commit
    r3 = run([PY, "-u", "run_local_pipeline.py"], box, timeout=300)
    checker3 = json.loads((box / "state" / "checker.json").read_text(encoding="utf-8"))
    entry3 = checker3["timeline"][-1]
    head3 = run(["git", "rev-parse", "HEAD"], box).stdout.strip()
    check("e2e: third run exit 0", r3.returncode == 0, r3.stdout[-300:] + r3.stderr[-300:])
    ls3 = run(["git", "ls-tree", "-r", "--name-only", "HEAD"], box).stdout.splitlines()
    check("e2e: check state pushed on idle run", head3 != head_after and "state/local_check.json" in ls3, entry3.get("github_action", ""))
    lc = json.loads((box / "state" / "local_check.json").read_text(encoding="utf-8"))
    check("e2e: local_check has last check time", bool(lc.get("last_check_ist")), str(lc))
    check("e2e: checker timeline grew to 3", len(checker3.get("timeline", [])) == 3, str(len(checker3.get("timeline", []))))
    check("e2e: already pushed action", "already pushed" in entry3.get("github_action", ""), str(entry3))

    # 4th run: reels already processed, but an unpushed change still gets pushed
    dash = box / "webapp" / "dashboard.html"
    dash.write_text(dash.read_text(encoding="utf-8") + "\n<!-- stress change -->\n", encoding="utf-8")
    r4 = run([PY, "-u", "run_local_pipeline.py"], box, timeout=300)
    checker4 = json.loads((box / "state" / "checker.json").read_text(encoding="utf-8"))
    entry4 = checker4["timeline"][-1]
    head4 = run(["git", "rev-parse", "HEAD"], box).stdout.strip()
    check("e2e: skip reels but push pending change", r4.returncode == 0 and entry4.get("reels_processed") is True and entry4.get("github_action") == "pushed now" and head4 != head3, str(entry4))
    check("e2e: pushed change reached remote", run(["git", "rev-parse", "HEAD"], remote).returncode == 0)

    # lock released after runs
    check("e2e: lock released", not (box / "state" / "pipeline.lock").exists())


# ---------------------------------------------------------------------------
# 3. upload_shorts plan + cleanup
# ---------------------------------------------------------------------------

def test_upload_plan() -> None:
    print("\n=== 3. upload_shorts plan (day N+1 model) ===", flush=True)
    box = make_sandbox("upload")
    for i in range(1, 6):
        (box / "shorts" / f"s20261219_{i:03d}.mp4").write_bytes(b"x" * 2048)
    (box / "state" / "uploads.json").write_text("{}", encoding="utf-8")

    sys.path.insert(0, str(box))
    try:
        import importlib
        for m in ("upload_shorts", "pipeline_status", "checker", "cleanup_shorts"):
            sys.modules.pop(m, None)
        us = importlib.import_module("upload_shorts")
        check("upload: instagrapi imported lazily", "instagrapi" not in sys.modules)
        check("upload: slots loaded (5, all github)", len(us.SLOTS) == 5 and all(s.get("node") == "github" for s in us.SLOTS), str(us.SLOTS))
        check("upload: default slots also all github", all(s.get("node") == "github" for s in us.DEFAULT_SLOTS))

        d = "2026-12-20"
        now = datetime(2026, 12, 20, 3, 30, tzinfo=IST)
        plan = us.build_plan("github", d, now, any_node=False, force_now=False, thumbs=False)
        states = [row["state"] for row in plan]
        check("upload: 03:30 IST slot 0 due only", states == ["DUE", "waiting", "waiting", "waiting", "waiting"], str(states))
        first_item = plan[0]["item"]["short"] if plan[0]["item"] else None
        check("upload: slot 0 gets first reel", first_item == "s20261219_001", str(first_item))

        # local node must never post
        plan_local = us.build_plan("local", d, now, any_node=False, force_now=False, thumbs=False)
        check("upload: local node gets no due slot", all(row["state"] != "DUE" for row in plan_local), str([r["state"] for r in plan_local]))

        # after slot 0 posted, at 04:30 slot 1 gets next reel and not the posted one
        (box / "state" / "uploads.json").write_text(json.dumps({
            f"{d}#0": {"status": "posted", "short": "s20261219_001", "slot": "03:30", "node": "github"}
        }), encoding="utf-8")
        now2 = datetime(2026, 12, 20, 4, 30, tzinfo=IST)
        plan2 = us.build_plan("github", d, now2, any_node=False, force_now=False, thumbs=False)
        states2 = [row["state"] for row in plan2]
        check("upload: slot 0 posted, slot 1 due", states2 == ["posted", "DUE", "waiting", "waiting", "waiting"], str(states2))
        item2 = plan2[1]["item"]["short"] if plan2[1]["item"] else None
        check("upload: posted reel not reused", item2 == "s20261219_002", str(item2))

        # next day: all-time posted reels still excluded
        now3 = datetime(2026, 12, 21, 3, 30, tzinfo=IST)
        (box / "state" / "uploads.json").write_text(json.dumps({
            "2026-12-20#0": {"status": "posted", "short": "s20261219_001"},
            "2026-12-20#1": {"status": "posted", "short": "s20261219_002"},
        }), encoding="utf-8")
        plan3 = us.build_plan("github", "2026-12-21", now3, any_node=False, force_now=False, thumbs=False)
        item3 = plan3[0]["item"]["short"] if plan3[0]["item"] else None
        check("upload: never repost old reel next day", item3 == "s20261219_003", str(item3))

        # due window: 07:30 slot is due until 13:30 IST, not at 14:00
        now_edge = datetime(2026, 12, 20, 13, 30, tzinfo=IST)
        plan_edge = us.build_plan("github", d, now_edge, any_node=False, force_now=False, thumbs=False)
        check("upload: slot 4 due at window edge 13:30", plan_edge[4]["state"] == "DUE", plan_edge[4]["state"])
        now_late = datetime(2026, 12, 20, 14, 0, tzinfo=IST)
        plan_late = us.build_plan("github", d, now_late, any_node=False, force_now=False, thumbs=False)
        check("upload: slot 4 waiting after window", plan_late[4]["state"] == "waiting", plan_late[4]["state"])

        # no candidates on a clean day -> no-item
        for i in range(1, 6):
            (box / "shorts" / f"s20261219_{i:03d}.mp4").unlink()
        (box / "state" / "uploads.json").write_text("{}", encoding="utf-8")
        plan_none = us.build_plan("github", "2026-12-22", datetime(2026, 12, 22, 3, 30, tzinfo=IST), any_node=False, force_now=False, thumbs=False)
        check("upload: empty shorts -> no-item", plan_none[0]["state"] == "no-item", plan_none[0]["state"])
    finally:
        sys.path.remove(str(box))
        for m in ("upload_shorts", "pipeline_status", "checker", "cleanup_shorts"):
            sys.modules.pop(m, None)

    # cleanup deletes only posted reels
    for i in range(1, 6):
        stem = f"s20261219_{i:03d}"
        for ext in (".mp4", ".jpg", ".txt"):
            (box / "shorts" / f"{stem}{ext}").write_bytes(b"x" * 100)
    (box / "state" / "uploads.json").write_text(json.dumps({
        "2026-12-20#0": {"status": "posted", "short": "s20261219_001"},
        "2026-12-20#1": {"status": "posted", "short": "s20261219_002"},
    }), encoding="utf-8")
    rc = run([PY, "-u", "cleanup_shorts.py"], box)
    remaining = sorted(p.name for p in (box / "shorts").glob("s*.mp4"))
    check("cleanup: exit 0", rc.returncode == 0, rc.stderr[-200:])
    check("cleanup: deletes posted reels + sidecars", remaining == ["s20261219_003.mp4", "s20261219_004.mp4", "s20261219_005.mp4"], str(remaining))
    check("cleanup: sidecars of posted deleted", not (box / "shorts" / "s20261219_001.txt").exists())


# ---------------------------------------------------------------------------
# 4. checker unit scenarios
# ---------------------------------------------------------------------------

def test_checker() -> None:
    print("\n=== 4. checker logic ===", flush=True)
    box = make_sandbox("checker")
    sys.path.insert(0, str(box))
    try:
        import importlib
        for m in ("pipeline_status", "checker"):
            sys.modules.pop(m, None)
        checker = importlib.import_module("checker")
        cfg = json.loads((box / "config.json").read_text(encoding="utf-8"))

        r = checker.reels_check(cfg)
        check("checker: empty raw -> not processed, no build", not r["processed"] and not r["needed"], str(r))
        check("checker: mentions raw empty", "raw/" in r["detail"], r["detail"])

        # download step check
        cfg_no = dict(cfg)
        check("checker: auto download off -> no download", not checker.download_check(cfg_no)["needed"])
        cfg_dl = dict(cfg)
        cfg_dl.update(auto_download=True)
        d = checker.download_check(cfg_dl)
        check("checker: empty raw + auto download -> download needed", d["needed"] and not d["ok"], str(d))

        make_raw(box)
        r = checker.reels_check(cfg)
        check("checker: raw present -> build needed", r["needed"] and r["build"] == 5, str(r))
        d = checker.download_check(cfg_dl)
        check("checker: slices left -> no download", not d["needed"] and d["ok"], str(d))

        # 4 of 5 slices used: still 1 slice left, must NOT download yet
        manifest_path = box / "shorts" / "manifest.json"
        entries = [{"short": f"s20261219_{i+1:03d}.mp4", "source": "raw_test.mp4", "start": i * 5, "duration": 5} for i in range(4)]
        manifest_path.write_text(json.dumps(entries), encoding="utf-8")
        d = checker.download_check(cfg_dl)
        check("checker: 1 slice left -> no download", not d["needed"] and d["ok"], str(d))
        entries.append({"short": "s20261219_005.mp4", "source": "raw_test.mp4", "start": 20, "duration": 5})
        manifest_path.write_text(json.dumps(entries), encoding="utf-8")
        d = checker.download_check(cfg_dl)
        check("checker: 0 slices left -> download needed", d["needed"] and not d["ok"], str(d))
        manifest_path.unlink()

        for i in range(5):
            (box / "shorts" / f"s20261219_{i+1:03d}.mp4").write_bytes(b"x" * 2048)
        r = checker.reels_check(cfg)
        check("checker: mp4 only -> sidecars needed", not r["processed"] and r["needed"] and r.get("incomplete") == 5, str(r))
        for i in range(5):
            stem = f"s20261219_{i+1:03d}"
            (box / "shorts" / f"{stem}.jpg").write_bytes(b"j" * 512)
            (box / "shorts" / f"{stem}.txt").write_text("caption\n", encoding="utf-8")
        r = checker.reels_check(cfg)
        check("checker: 5 complete reels -> processed, no build", r["processed"] and not r["needed"], str(r))
        (box / "shorts" / "s20261219_001.txt").unlink()
        r = checker.reels_check(cfg)
        check("checker: missing caption -> fix needed", r["needed"] and r.get("incomplete") == 1, str(r))
        (box / "shorts" / "s20261219_001.txt").write_text("caption\n", encoding="utf-8")

        # all posted -> not processed, build needed again
        (box / "state" / "uploads.json").write_text(json.dumps({
            f"2026-12-20#{i}": {"status": "posted", "short": f"s20261219_{i+1:03d}"} for i in range(5)
        }), encoding="utf-8")
        r = checker.reels_check(cfg)
        check("checker: posted reels ignored -> build again", r["needed"] and r["waiting"] == 0, str(r))

        # timeline cap
        for i in range(105):
            checker.record(True, "d", "a", True, "d", "a", False)
        data = checker.load()
        check("checker: timeline capped at 100", len(data["timeline"]) == 100, str(len(data["timeline"])))
        check("checker: last check time saved", bool(data.get("last_check_ist")), str(data.get("last_check_ist")))
        facts = checker.facts()
        check("checker: facts include download fields", "downloads_ok" in facts and "downloads_action" in facts, str(facts.keys()))
        pub = json.loads((box / "state" / "local_check.json").read_text(encoding="utf-8"))
        check("checker: local_check state written", bool(pub.get("last_check_ist")) and "reels_action" in pub, str(pub.keys()))
    finally:
        sys.path.remove(str(box))
        for m in ("pipeline_status", "checker"):
            sys.modules.pop(m, None)


# ---------------------------------------------------------------------------
# 5. pipeline lock (concurrent + stale)
# ---------------------------------------------------------------------------

def test_lock() -> None:
    print("\n=== 5. pipeline lock ===", flush=True)
    box = make_sandbox("lock")
    script = (
        "import sys, time; sys.path.insert(0, r'%s'); "
        "from run_local_pipeline import PipelineLock; from pathlib import Path; "
        "lock = PipelineLock(Path(r'%s')); ok = lock.acquire(); "
        "print('ACQUIRED' if ok else 'BUSY', flush=True); time.sleep(4) if ok else None; lock.release()"
    ) % (str(box), str(box / "state" / "pipeline.lock"))

    p1 = subprocess.Popen([PY, "-c", script], cwd=str(box), stdout=subprocess.PIPE, text=True)
    time.sleep(1.0)
    p2 = subprocess.Popen([PY, "-c", script], cwd=str(box), stdout=subprocess.PIPE, text=True)
    out1 = p1.communicate(timeout=30)[0].strip()
    out2 = p2.communicate(timeout=30)[0].strip()
    check("lock: first process acquires", "ACQUIRED" in out1, out1)
    check("lock: second process is blocked", "BUSY" in out2, out2)

    # stale lock with dead pid is removed
    (box / "state" / "pipeline.lock").write_text('{"pid": 999999, "node": "local"}', encoding="utf-8")
    p3 = run([PY, "-c", script.replace("time.sleep(4) if ok else None; ", "")], box, timeout=30)
    check("lock: stale lock removed", "ACQUIRED" in p3.stdout, p3.stdout + p3.stderr)


# ---------------------------------------------------------------------------
# 6. slots <-> workflow cron consistency
# ---------------------------------------------------------------------------

def test_workflow_slots() -> None:
    print("\n=== 6. workflow <-> slots ===", flush=True)
    slots = json.loads((HERE / "slots.json").read_text(encoding="utf-8"))
    tz = slots.get("timezone")
    check("workflow: slots timezone is IST", tz == "IST", str(tz))
    check("workflow: 5 slots all github", len(slots["slots"]) == 5 and all(s["node"] == "github" for s in slots["slots"]))
    utc_hours = []
    for s in slots["slots"]:
        hh, mm = map(int, s["time"].split(":"))
        ist_dt = datetime(2026, 1, 1, hh, mm, tzinfo=IST)
        utc_dt = ist_dt.astimezone(ZoneInfo("UTC"))
        utc_hours.append((utc_dt.hour, utc_dt.minute))
    expected = {(22, 0), (23, 0), (0, 0), (1, 0), (2, 0)}
    check("workflow: IST slots match 22-02 UTC", set(utc_hours) == expected, str(sorted(utc_hours)))

    try:
        import yaml
    except Exception:
        check("workflow: yaml parser available", False, "PyYAML not installed")
        return
    wf = yaml.safe_load((HERE / ".github" / "workflows" / "post_reels.yml").read_text(encoding="utf-8"))
    crons = (wf.get(True) or wf.get("on", {})).get("schedule", [])
    check("workflow: schedule has 2 cron lines", len(crons) == 2, str(crons))
    text = (HERE / ".github" / "workflows" / "post_reels.yml").read_text(encoding="utf-8")
    check("workflow: runs --node github", "--node github" in text)
    check("workflow: commits ledger back", "git push" in text and "state/uploads.json" in text)
    check("workflow: uses cookie secret for Instagram", "IG_PUBLISHER_COOKIES" in text and "IG_PUBLISHER_PASSWORD" not in text)
    check("workflow: runs cleanup after post", "cleanup_shorts.py" in text)
    check("workflow: upload only, no build/meta/download", not any(k in text for k in ("build_shorts_omf", "generate_meta", "download_channels", "ffmpeg", "run_pipeline.py")))
    check("workflow: light dependency only", "pip install instagrapi python-dotenv" in text, "requirements.txt pip install still present")
    check("workflow: respects paused switch", "paused" in text and "gate" in text)
    check("workflow: skips install when nothing is due", "--check-due" in text and "steps.due.outputs.due" in text)
    check("workflow: commits ledger even on failed post (always)", "always()" in text, "always() condition missing")


def test_upload_run() -> None:
    print("\n=== 7. upload_shorts real run with fake Instagram ===", flush=True)

    def make_fake_ig(box: Path) -> None:
        pkg = box / "instagrapi"
        pkg.mkdir(parents=True, exist_ok=True)
        (pkg / "__init__.py").write_text(
            "from .exceptions import BadPassword, ChallengeRequired, ClientThrottledError\n"
            "import os\n"
            "class _Media:\n"
            "    def __init__(self, pk): self.pk = pk; self.code = 'code' + str(pk)\n"
            "class Client:\n"
            "    username = None\n"
            "    def login_by_sessionid(self, sid):\n"
            "        if sid == 'expired': raise RuntimeError('session expired')\n"
            "        self.username = 'tester'\n"
            "    def load_settings(self, p): pass\n"
            "    def dump_settings(self, p): pass\n"
            "    def login(self, u, p):\n"
            "        if p == 'bad': raise BadPassword('bad')\n"
            "        self.username = u\n"
            "    def challenge_resolve(self, c): pass\n"
            "    def clip_upload(self, video, caption, thumbnail=None, trial=False):\n"
            "        if os.environ.get('FAKE_FAIL_SECOND') and '002' in str(video):\n"
            "            raise RuntimeError('fake upload failure')\n"
            "        return _Media(os.path.basename(str(video)))\n",
            encoding="utf-8",
        )
        (pkg / "exceptions.py").write_text(
            "class BadPassword(Exception): pass\n"
            "class ChallengeRequired(Exception): pass\n"
            "class ClientThrottledError(Exception): pass\n",
            encoding="utf-8",
        )

    def seed_shorts(box: Path, n: int = 3) -> None:
        for i in range(1, n + 1):
            stem = f"s20261219_{i:03d}"
            (box / "shorts" / f"{stem}.mp4").write_bytes(b"v" * 2048)
            (box / "shorts" / f"{stem}.jpg").write_bytes(b"j" * 512)
            (box / "shorts" / f"{stem}.txt").write_text(f"caption {i}\n", encoding="utf-8")

    cookie_json = json.dumps([
        {"name": "ds_user_id", "value": "123"},
        {"name": "sessionid", "value": "1234567890_abcdefghijklmnopqrstuvwxyz"},
    ])
    env = {
        "IG_PUBLISHER_USER": "tester",
        "IG_PUBLISHER_PASSWORD": "",
        "IG_PUBLISHER_COOKIES": cookie_json,
        "TELEGRAM_BOT_TOKEN": "",
        "TELEGRAM_CHAT_ID": "",
        "UPLOAD_BETWEEN_POSTS_SECS": "0",
        "UPLOAD_RETRY_DELAY_SEC": "0",
    }

    # --- success: posts up to cap, deletes each reel right after upload ---
    box = make_sandbox("upload_run")
    make_fake_ig(box)
    seed_shorts(box, 3)
    r = run([PY, "-u", "upload_shorts.py", "--node", "github", "--now"], box, env=env)
    uploads = json.loads((box / "state" / "uploads.json").read_text(encoding="utf-8"))
    posted = [k for k, v in uploads.items() if v.get("status") == "posted"]
    check("upload run: exit 0", r.returncode == 0, r.stdout[-500:] + r.stderr[-300:])
    check("upload run: 2 slots posted (max_posts_per_run)", len(posted) == 2, str(posted))
    left = sorted(p.name for p in (box / "shorts").glob("*.mp4"))
    check("upload run: posted reels deleted immediately", left == ["s20261219_003.mp4"], str(left))
    check("upload run: posted sidecars deleted too", not (box / "shorts" / "s20261219_001.jpg").exists() and not (box / "shorts" / "s20261219_001.txt").exists())
    check("upload run: unposted reel untouched", (box / "shorts" / "s20261219_003.jpg").exists() and (box / "shorts" / "s20261219_003.txt").exists())

    # --- failure on second reel: first stays recorded and deleted, run exits 1 ---
    box2 = make_sandbox("upload_fail")
    make_fake_ig(box2)
    seed_shorts(box2, 3)
    env_fail = dict(env, FAKE_FAIL_SECOND="1")
    r2 = run([PY, "-u", "upload_shorts.py", "--node", "github", "--now"], box2, env=env_fail)
    uploads2 = json.loads((box2 / "state" / "uploads.json").read_text(encoding="utf-8"))
    posted2 = [v.get("short") for v in uploads2.values() if v.get("status") == "posted"]
    left2 = sorted(p.name for p in (box2 / "shorts").glob("*.mp4"))
    check("upload fail: exit 1", r2.returncode == 1, str(r2.returncode))
    check("upload fail: first reel saved in ledger", posted2 == ["s20261219_001"], str(posted2))
    check("upload fail: first reel deleted, failed kept", left2 == ["s20261219_002.mp4", "s20261219_003.mp4"], str(left2))

    # --- cookies only: password must never be used ---
    box3 = make_sandbox("upload_nocookie")
    make_fake_ig(box3)
    seed_shorts(box3, 1)
    env_pw = dict(env)
    env_pw.update(IG_PUBLISHER_PASSWORD="good", IG_PUBLISHER_USER="tester")
    env_pw.pop("IG_PUBLISHER_COOKIES", None)
    r3 = run([PY, "-u", "upload_shorts.py", "--node", "github", "--now"], box3, env=env_pw)
    check("cookies: password alone is rejected", r3.returncode == 1 and "no Instagram cookies" in r3.stdout, r3.stdout[-300:] + r3.stderr[-200:])
    up3 = box3 / "state" / "uploads.json"
    check("cookies: nothing posted without cookies", (not up3.exists()) or json.loads(up3.read_text(encoding="utf-8")) == {})

    # --- cookie file fallback (publisher_cookies.json) ---
    (box3 / "publisher_cookies.json").write_text(cookie_json, encoding="utf-8")
    r4 = run([PY, "-u", "upload_shorts.py", "--node", "github", "--now"], box3, env=env_pw)
    posted4 = [v.get("short") for v in json.loads((box3 / "state" / "uploads.json").read_text(encoding="utf-8")).values() if v.get("status") == "posted"]
    check("cookies: cookie file login works", r4.returncode == 0 and posted4 == ["s20261219_001"], r4.stdout[-300:] + r4.stderr[-200:])

    # --- expired sessionid gives a clear error ---
    box4 = make_sandbox("upload_expired")
    make_fake_ig(box4)
    seed_shorts(box4, 1)
    (box4 / "publisher_cookies.json").write_text(json.dumps({"cookies": {"sessionid": "expired"}}), encoding="utf-8")
    env_exp = dict(env)
    env_exp.pop("IG_PUBLISHER_COOKIES", None)
    r5 = run([PY, "-u", "upload_shorts.py", "--node", "github", "--now"], box4, env=env_exp)
    check("cookies: expired cookie clear error (exit 2)", r5.returncode == 2 and "cookie login failed" in r5.stdout, r5.stdout[-300:] + r5.stderr[-200:])

    # --- --check-due gate (uses no instagrapi, respects paused) ---
    box5 = make_sandbox("checkdue")
    make_fake_ig(box5)
    seed_shorts(box5, 1)
    r6 = run([PY, "-u", "upload_shorts.py", "--node", "github", "--check-due", "--now"], box5)
    check("check-due: reports due=1 with a waiting reel", r6.returncode == 0 and "due=1" in r6.stdout, r6.stdout[-200:] + r6.stderr[-200:])
    (box5 / "shorts" / "s20261219_001.mp4").unlink()
    r7 = run([PY, "-u", "upload_shorts.py", "--node", "github", "--check-due", "--now"], box5)
    check("check-due: reports due=0 with no reels", r7.returncode == 0 and "due=0" in r7.stdout, r7.stdout[-200:] + r7.stderr[-200:])
    cfg5 = json.loads((box5 / "config.json").read_text(encoding="utf-8"))
    cfg5["paused"] = True
    (box5 / "config.json").write_text(json.dumps(cfg5), encoding="utf-8")
    (box5 / "shorts" / "s20261219_001.mp4").write_bytes(b"v" * 2048)
    r8 = run([PY, "-u", "upload_shorts.py", "--node", "github", "--check-due", "--now"], box5)
    check("check-due: paused -> due=0", r8.returncode == 0 and "due=0" in r8.stdout, r8.stdout[-200:] + r8.stderr[-200:])

    # --- source check: no password login code anywhere ---
    src = (HERE / "upload_shorts.py").read_text(encoding="utf-8")
    wf = (HERE / ".github" / "workflows" / "post_reels.yml").read_text(encoding="utf-8")
    check("cookies: upload_shorts never uses password login", "cl.login(user, pw)" not in src and "IG_PUBLISHER_PASSWORD" not in src and "publisher_auth" not in src)
    check("cookies: workflow needs only cookie secret", "IG_PUBLISHER_COOKIES" in wf and "IG_PUBLISHER_PASSWORD" not in wf)


def test_telegram_card() -> None:
    print("\n=== 8. Telegram startup card ===", flush=True)
    box = make_sandbox("tgcard")
    sys.path.insert(0, str(box))
    try:
        import importlib
        for m in ("telegram_notify",):
            sys.modules.pop(m, None)
        tg = importlib.import_module("telegram_notify")
        entry = {
            "time_ist": "2026-12-19 14:10 IST",
            "downloads_ok": True, "downloads_detail": "12 slices left - no download needed",
            "downloads_action": "skipped (enough raw)",
            "reels_processed": True, "reels_detail": "5 reel(s) ready for the next GitHub upload day (goal 5 per day, 5 slots)",
            "reels_action": "skipped (already processed)",
            "github_pushed": True, "github_detail": "up to date with origin/master",
            "github_action": "already pushed", "result": "ok", "run_needed": False,
        }
        snap = {
            "slots_today": [
                {"time": "03:30", "label": "EST 5 PM - Pre-peak (CoD Gaming)", "state": "posted", "short": "s20261219_001", "owner": "github"},
                {"time": "04:30", "label": "EST 6 PM - Early evening peak", "state": "waiting", "owner": "github"},
            ],
            "raw": {"total": 1, "slices_left": 12, "slices_used": 5, "slices_total": 17, "batches_left": 2, "per_batch": 5},
        }
        text, markup = tg.build_startup_card(entry, ready=5, goal=5, slices_left=12, snap=snap)
        check("tg: card built under Telegram limit", 0 < len(text) <= 4096, str(len(text)))
        check("tg: card has all sections", all(k in text for k in ("OMFPLAYS", "BATCH STATUS", "PIPELINE", "DOWNLOAD", "PROCESS", "PUSH", "TODAY'S UPLOAD SLOTS", "RAW LIBRARY")))
        check("tg: ready headline", "READY FOR UPLOAD" in text, text[:300])
        check("tg: no emojis", not any(ord(ch) >= 0x2190 and ord(ch) not in (0x2500, 0x2501, 0x25B0, 0x25B1) for ch in text), repr(text))
        check("tg: buttons are URL only (no server needed)", bool(markup) and all("url" in b and "callback_data" not in b for row in markup["inline_keyboard"] for b in row), str(markup))
        check("tg: actions button points to workflow page", any("/actions" in b["url"] for row in markup["inline_keyboard"] for b in row), str(markup))

        # dynamic text must be HTML-escaped
        bad = dict(entry, downloads_detail="raw <bad> & stuff")
        text2, _ = tg.build_startup_card(bad, ready=5, goal=5)
        check("tg: html escaped", "&lt;bad&gt; &amp; stuff" in text2)

        # failure state
        fail_entry = dict(entry, result="failed", reels_action="processing failed", github_action="push failed")
        text3, _ = tg.build_startup_card(fail_entry, ready=0, goal=5)
        check("tg: failed headline and FAIL tags", "FAILED" in text3 and "[FAIL]" in text3, text3[:300])
    finally:
        sys.path.remove(str(box))
        sys.modules.pop("telegram_notify", None)


def main() -> int:
    if STRESS_DIR.exists():
        rmtree_force(STRESS_DIR)
    STRESS_DIR.mkdir(parents=True)
    t0 = time.time()
    try:
        test_build_and_meta()
        test_e2e_local_pipeline()
        test_upload_plan()
        test_upload_run()
        test_checker()
        test_lock()
        test_workflow_slots()
        test_telegram_card()
    finally:
        # keep sandboxes for inspection but they are under ignored temp/
        pass
    failed = [r for r in RESULTS if not r[1]]
    print("\n" + "=" * 66)
    print(f"STRESS RESULT: {len(RESULTS) - len(failed)}/{len(RESULTS)} passed in {time.time() - t0:.1f}s")
    for name, _, detail in failed:
        print(f"  FAILED: {name}  {detail[:300]}")
    print("=" * 66)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
