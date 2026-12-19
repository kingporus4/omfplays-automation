#!/usr/bin/env python3
"""build_shorts_omf.py — raw footage -> vertical shorts.

Simple processing only:
  * slice each raw video into clips of `short_seconds`
  * transpose horizontal footage to vertical (transpose=1: top -> right,
    bottom -> left)
  * encode at high quality using config.json settings (no scaling, no padding,
    no watermark filters)

Reliability:
  * writes each clip to a temp file, validates it with ffprobe, then renames
    it into place — a crashed/failed encode never leaves a half file that
    looks finished
  * manifest.json is appended to, never rebuilt; manifest entries drive resume
    so a long raw video continues from where the last run stopped
  * failed clips stay unclaimed and are retried next run
  * hidden/temp files are ignored
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
CONFIG_PATH = HERE / "config.json"
VIDEO_EXT = {".mp4", ".mov", ".mkv", ".avi", ".mxf", ".ts", ".webm", ".m4v"}
RETRY_DELAY_SEC = 15

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


def die(msg: str, code: int = 1):
    print(f"\nERROR: {msg}", flush=True)
    sys.exit(code)


def load_config() -> dict:
    if not CONFIG_PATH.exists():
        die(f"config.json not found at {CONFIG_PATH}")
    try:
        return json.loads(CONFIG_PATH.read_text(encoding="utf-8-sig"))
    except Exception as e:
        die(f"config.json invalid JSON: {e}")


def natural_key(name: str):
    return [int(t) if t.isdigit() else t.lower() for t in re.split(r"(\d+)", name)]


def list_videos(directory: Path) -> list[Path]:
    if not directory.is_dir():
        return []
    files = []
    for n in os.listdir(directory):
        if n.startswith("."):
            continue
        p = directory / n
        if p.is_file() and p.suffix.lower() in VIDEO_EXT:
            files.append(p)
    return sorted(files, key=lambda p: natural_key(p.name))


def atomic_write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def load_json(path: Path, default):
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def batch_prefix() -> str:
    return datetime.now().strftime("%Y%m%d")


def next_short_index(output_dir: Path, prefix: str) -> int:
    pattern = re.compile(rf"^s{prefix}_(\d+)\.mp4$", re.IGNORECASE)
    highest = 0
    if output_dir.is_dir():
        for n in os.listdir(output_dir):
            m = pattern.match(n)
            if m:
                highest = max(highest, int(m.group(1)))
    return highest + 1


def probe_duration(ffprobe: str, path: Path) -> float | None:
    try:
        out = subprocess.run(
            [ffprobe, "-v", "error", "-show_entries", "format=duration",
             "-of", "json", str(path)],
            capture_output=True, text=True, timeout=120,
        )
        return float(json.loads(out.stdout)["format"]["duration"])
    except Exception:
        return None


def video_is_valid(ffprobe: str, path: Path, min_duration: float = 0.5) -> bool:
    """True when path is a real video with a video stream and sane duration."""
    try:
        if not path.is_file() or path.stat().st_size <= 1024:
            return False
    except OSError:
        return False
    try:
        out = subprocess.run(
            [ffprobe, "-v", "error",
             "-show_entries", "format=duration:stream=codec_type",
             "-of", "json", str(path)],
            capture_output=True, text=True, timeout=60,
        )
        if out.returncode != 0:
            return False
        data = json.loads(out.stdout or "{}")
        streams = data.get("streams") or []
        if not any(s.get("codec_type") == "video" for s in streams):
            return False
        dur = float((data.get("format") or {}).get("duration") or 0)
        return dur >= min_duration
    except Exception:
        return False


def file_is_stable(path: Path) -> bool:
    try:
        s1 = os.path.getsize(path)
        time.sleep(2)
        return s1 == os.path.getsize(path) and s1 > 1024
    except OSError:
        return False


def get_video_dimensions(ffprobe: str, path: Path) -> tuple[int, int]:
    try:
        out = subprocess.run(
            [ffprobe, "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=width,height", "-of", "json", str(path)],
            capture_output=True, text=True, timeout=30,
        )
        streams = json.loads(out.stdout).get("streams") or []
        if streams:
            return int(streams[0]["width"]), int(streams[0]["height"])
    except Exception:
        pass
    return 0, 0


def build_filter_chain(src_w: int, src_h: int) -> str:
    """Transpose horizontal footage to vertical. Nothing else."""
    if src_w > src_h:
        # transpose=1 rotates clockwise: top -> right, bottom -> left
        return "transpose=1,format=yuv420p"
    return "format=yuv420p"


def temp_output_path(out_path: Path) -> Path:
    return out_path.parent / f".{out_path.stem}.{uuid.uuid4().hex[:8]}.tmp.mp4"


def build_cut_command(cfg: dict, src: Path, start: float, dur: float,
                      out_path: Path, ffmpeg: str, src_w: int, src_h: int) -> list[str]:
    cmd = [ffmpeg, "-y", "-ss", f"{start:.3f}", "-t", f"{dur:.3f}", "-i", str(src)]
    cmd += ["-vf", build_filter_chain(src_w, src_h)]
    if bool(cfg.get("keep_audio", True)):
        audio_bitrate = int(cfg.get("audio_bitrate_kbps", 256))
        cmd += ["-c:a", "aac", "-b:a", f"{audio_bitrate}k", "-ar", "44100", "-ac", "2"]
    else:
        cmd += ["-an"]
    cmd += [
        "-c:v", str(cfg.get("video_codec", "libx264")),
        "-preset", str(cfg.get("preset", "veryslow")),
        "-crf", str(cfg.get("crf", 18)),
    ]
    max_kbps = int(cfg.get("max_bitrate_kbps", 0) or 0)
    if max_kbps > 0:
        cmd += ["-maxrate", f"{max_kbps}k", "-bufsize", f"{max_kbps * 2}k"]
    threads = int(cfg.get("ffmpeg_threads", 0) or 0)
    if threads > 0:
        cmd += ["-threads", str(threads)]
    filter_threads = int(cfg.get("filter_threads", 0) or 0)
    if filter_threads > 0:
        cmd += ["-filter_threads", str(filter_threads)]
    cmd += ["-movflags", "+faststart", str(out_path)]
    return cmd


def cleanup_temp(out_path: Path) -> None:
    for f in out_path.parent.glob(f".{out_path.stem}.*.tmp.mp4*"):
        try:
            if f.is_file():
                f.unlink()
        except OSError:
            pass


def run_cut_with_retry(cfg, src, start, dur, out_path, ffmpeg, ffprobe,
                       src_w, src_h) -> bool:
    timeout = int(cfg.get("encode_timeout_sec", 900))
    retries = max(1, int(cfg.get("step_retries", 2) or 2))
    cleanup_temp(out_path)

    for attempt in range(1, retries + 1):
        tmp_path = temp_output_path(out_path)
        try:
            cmd = build_cut_command(cfg, src, start, dur, tmp_path,
                                    ffmpeg, src_w, src_h)
            proc = subprocess.run(
                cmd, capture_output=True, text=True,
                encoding="utf-8", errors="replace", timeout=timeout,
            )
            if proc.returncode == 0 and video_is_valid(ffprobe, tmp_path):
                os.replace(tmp_path, out_path)
                return True
            print(f"  ffmpeg attempt {attempt} failed (code {proc.returncode})", flush=True)
            if proc.stderr:
                err_lines = [
                    ln.strip() for ln in proc.stderr.splitlines()
                    if ln.strip() and "frame=" not in ln
                ]
                if err_lines:
                    print(f"  {err_lines[-1][:200]}", flush=True)
        except subprocess.TimeoutExpired:
            print(f"  ffmpeg attempt {attempt} hit the {timeout}s timeout", flush=True)
        except Exception as e:
            print(f"  ffmpeg attempt {attempt} error: {e}", flush=True)

        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except Exception:
            pass
        cleanup_temp(out_path)

        if attempt < retries:
            time.sleep(RETRY_DELAY_SEC)
    return False


def covered_seconds(manifest: list[dict], source_name: str) -> float:
    """How much of a raw video is already sliced by manifest entries."""
    end = 0.0
    for e in manifest:
        if not isinstance(e, dict) or e.get("source") != source_name:
            continue
        try:
            end = max(end, float(e.get("start", 0)) + float(e.get("duration", 0)))
        except (TypeError, ValueError):
            pass
    return end


def process_pending(cfg: dict, raw_dir: Path, output_dir: Path, ffmpeg: str,
                    ffprobe: str, dry_run: bool, max_shorts: int | None) -> tuple[list, int]:
    raw_dir.mkdir(parents=True, exist_ok=True)
    output_dir.mkdir(parents=True, exist_ok=True)

    short_seconds = float(cfg.get("short_seconds", 44))
    manifest = load_json(output_dir / "manifest.json", [])
    if not isinstance(manifest, list):
        manifest = []
    skip = set(cfg.get("skip_files", []))

    pending = []
    for p in list_videos(raw_dir):
        if p.name in skip:
            continue
        if file_is_stable(p):
            pending.append(p)
        else:
            print(f"(waiting: {p.name} is still being written)", flush=True)

    if not pending:
        print("No pending raw videos.", flush=True)
        return manifest, 0

    jobs = []
    planned: dict[str, list] = {}
    prefix = batch_prefix()
    idx = next_short_index(output_dir, prefix)

    for src in pending:
        dur = probe_duration(ffprobe, src)
        if dur is None:
            print(f"SKIP {src.name}: cannot read duration", flush=True)
            continue
        src_w, src_h = get_video_dimensions(ffprobe, src)
        if not src_w or not src_h:
            print(f"SKIP {src.name}: cannot read dimensions", flush=True)
            continue

        t = covered_seconds(manifest, src.name)
        if t >= dur - 1.0:
            continue  # this raw video is already fully sliced

        entries = []
        while t < dur:
            w = min(short_seconds, dur - t)
            if w < 1.0:
                print(f"  ({src.name}: dropping {w:.1f}s tail)", flush=True)
                break
            out_name = f"s{prefix}_{idx:03d}.mp4"
            idx += 1
            jobs.append((src, t, w, output_dir / out_name, src_w, src_h))
            entries.append(
                {"short": out_name, "source": src.name,
                 "start": round(t, 3), "duration": round(w, 3)}
            )
            t += w
            if max_shorts and len(jobs) >= max_shorts:
                break
        planned[src.name] = entries
        print(f"plan  {src.name}: {len(entries)} short(s) ({src_w}x{src_h})", flush=True)
        if max_shorts and len(jobs) >= max_shorts:
            break

    if not jobs:
        print("Nothing to encode.", flush=True)
        return manifest, 0

    total = len(jobs)
    done = 0
    lock = threading.Lock()
    workers = max(1, int(cfg.get("max_workers", 1)))
    failures: list[tuple[str, str]] = []
    made: list[str] = []
    reused: list[str] = []

    def run_cut(job):
        src, start, w, out_path, src_w, src_h = job
        if dry_run:
            return job, True, False
        if video_is_valid(ffprobe, out_path):
            return job, True, True
        return job, run_cut_with_retry(cfg, src, start, w, out_path, ffmpeg,
                                       ffprobe, src_w, src_h), False

    print(f"Encoding {total} short(s) with {workers} worker(s)...", flush=True)
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futures = [ex.submit(run_cut, j) for j in jobs]
        for fut in as_completed(futures):
            (src, start, w, out_path, _, _), success, existed = fut.result()
            with lock:
                done += 1
                label = out_path.name
                if success and existed:
                    reused.append(label)
                    print(f"  [{done:>3}/{total}] = {label} already encoded", flush=True)
                elif success and dry_run:
                    print(f"  [{done:>3}/{total}] (dry) {label} <- {src.name} @ {start:.0f}s", flush=True)
                elif success:
                    made.append(label)
                    print(f"  [{done:>3}/{total}] + {label} <- {src.name} @ {start:.0f}s", flush=True)
                else:
                    failures.append((label, src.name))
                    print(f"  [{done:>3}/{total}] x {label} <- {src.name} @ {start:.0f}s FAILED", flush=True)

    ok_names = set(made) | set(reused)
    if failures:
        print("\nFailed encodes (retried next run):", flush=True)
        for label, src_name in failures:
            print(f"    {label} (from {src_name})", flush=True)

    if not dry_run and ok_names:
        new_entries = [
            e for entries in planned.values() for e in entries if e["short"] in ok_names
        ]
        kept = [e for e in manifest if e.get("short") not in ok_names]
        merged = kept + new_entries
        merged.sort(key=lambda e: natural_key(str(e.get("short", ""))))
        atomic_write_json(output_dir / "manifest.json", merged)
        print(f"\n{len(made)} encoded, {len(reused)} reused — manifest now {len(merged)} entries.", flush=True)
        manifest = merged

    if failures and not ok_names:
        print("\nERROR: every encode failed.", flush=True)
        return manifest, 1

    return manifest, 0


def main() -> int:
    args = sys.argv[1:]
    dry_run = "--dry-run" in args
    force = "--force" in args
    max_shorts = None

    if "--max-shorts" in args:
        try:
            max_shorts = max(1, int(args[args.index("--max-shorts") + 1]))
        except Exception:
            die("--max-shorts requires a positive integer")

    cfg = load_config()
    raw_dir = HERE / cfg.get("raw_dir", "raw")
    output_dir = HERE / cfg.get("output_dir", "shorts")

    ffmpeg = shutil.which("ffmpeg")
    ffprobe = shutil.which("ffprobe")
    if not dry_run:
        if not ffmpeg:
            die("ffmpeg not found on PATH. Install it (winget install ffmpeg / apt-get install ffmpeg).")
        if not ffprobe:
            die("ffprobe not found on PATH (it ships with ffmpeg).")
        ffmpeg = os.path.abspath(ffmpeg)
        ffprobe = os.path.abspath(ffprobe)

    if force:
        p = output_dir / "manifest.json"
        if p.exists():
            p.unlink()

    daily_limit = int(cfg.get("daily_shorts", 5))
    if force:
        existing = 0
    elif output_dir.resolve() == (HERE / "shorts").resolve():
        # Only unposted shorts count: posted ones are cleaned up by the upload node.
        import pipeline_status as ps

        existing = len(ps.pending_shorts())
    else:
        existing = len(list(output_dir.glob("s*.mp4")))
    remaining = daily_limit - existing
    if remaining <= 0:
        print(f"Already {existing} short(s) waiting for upload (daily cap {daily_limit}). Nothing to build.", flush=True)
        return 0
    if max_shorts is None or max_shorts > remaining:
        max_shorts = remaining

    manifest, rc = process_pending(cfg, raw_dir, output_dir, ffmpeg, ffprobe, dry_run, max_shorts)
    if dry_run:
        print("\nDRY RUN — nothing written.", flush=True)
    else:
        print(f"\nDone: {len(manifest)} short(s) tracked in '{output_dir.name}'.", flush=True)
    return rc


if __name__ == "__main__":
    sys.exit(main())
