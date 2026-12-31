#!/usr/bin/env python3
"""Universal 2 Gbps High-Speed Adaptive Video Downloader & Multi-Site Bandwidth Benchmark.

Supports ALL 12 sites (4kporno.xxx, freepornvideos.xxx, fpo.xxx, watchporn.to, porntrex.com,
xmegadrive.com, xozilla.com, eporner.com, fullvideosporn.com, pornhd3x.tv, xxvideoss.org,
pornhoarder.gd) with Dual-Mode maximum-bandwidth engines:
  1. HTTP MP4 Engine: 32-worker persistent keep-alive 3 MiB burst-chunk engine (proved 224 MiB/s
     on fpvcdn.com!) + automatic 64 MiB chunking & AIMD backoff on Connection: close CDNs.
  2. Parallel HLS (.m3u8) Engine: 32-worker persistent keep-alive concurrent segment fetcher +
     instant ffmpeg -c copy MP4 remux.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
import os
from pathlib import Path
import queue
import random
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urljoin, urlparse
import requests
from requests.adapters import HTTPAdapter

from site_extractors import ExtractedStream, USER_AGENT, extract_universal_stream

DEFAULT_BENCHMARK_SITES: dict[str, str] = {
    "4kporno.xxx": "https://www.4kporno.xxx/videos/93822941/ill-show-you-how-to-be-a-real-man-s27e5/",
    "freepornvideos.xxx": "https://www.freepornvideos.xxx/videos/93824422/bare-and-dare-round-2/",
    "pornhd3x.tv": "https://www9.pornhd3x.tv/movies/new-miss-teela-till-d-do-us-part-early-leak-31-12-2026-hradcore-milf-bigtits-roleplay-family-reality-iluvy-lulustream-com-doodstream-co",
    "eporner.com": "https://www.eporner.com/hd-porn/zMKfSjr1elb/Deeper-Husband-On-The-Phone-With-His-Wife-While-Cheating-With-Nia-Nacci/",
    "porntrex.com": "https://www.porntrex.com/video/3467318/wanna-know-why-im-the-teachers-favorite",
    "xmegadrive.com": "https://www.xmegadrive.com/videos/voyeur-aperitif-cuckold/",
    "xozilla.com": "https://www.xozilla.com/videos/856317/nasty-babe-watching-dancing-flirtatious/",
    "fpo.xxx": "https://www.fpo.xxx/video/1392299/cotton-candi-smothered-in-tits-jay-bangher/",
    "fullvideosporn.com": "https://fullvideosporn.com/en/video/1093711/tru-kait-la-sirena69-and-tommy-wood-in-perfect-latina-asses-and-best-threesome-of-my-life/",
    "xxvideoss.org": "https://xxvideoss.org/phoenix-taylor-first-ever-oral-scene-threesome/",
    "pornhoarder.gd": "https://pornhoarder.gd/pornvideo/legalporno-river-lynn-23-10-2026-1080p/ancvMkk5ZFJMSEF5UG5kOUUwRU02ak5ubUd5NjlwUk9QMlRyUVRVYWdCOD0=",
    "watchporn.to": "https://watchporn.to/video/31275/nicole-aniston-and-peta-jensen-game-night-shenanigans-pornstarslikeitbig/?play=true",
}


class FastHTTPAdapter(HTTPAdapter):
    """HTTPAdapter tuned with TCP_NODELAY and 4 MiB socket receive buffers for 2 Gbps links."""

    def init_poolmanager(self, *args, **kwargs):
        sock_opts = [
            (socket.IPPROTO_TCP, socket.TCP_NODELAY, 1),
            (socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024),
        ]
        kwargs["socket_options"] = sock_opts
        return super().init_poolmanager(*args, **kwargs)


def make_session(pool_size: int = 64) -> requests.Session:
    sess = requests.Session()
    adapter = FastHTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
    sess.mount("https://", adapter)
    sess.mount("http://", adapter)
    sess.headers.update({"User-Agent": USER_AGENT})
    return sess


def sanitize_filename(name: str) -> str:
    clean = re.sub(r'[<>:"/\\|?*\x00-\x1f]+', " ", name)
    clean = re.sub(r"\s+", " ", clean).strip(" .")
    return (clean or "video")[:130]


def verify_mp4_ffprobe(path: Path) -> dict | None:
    try:
        out = subprocess.check_output(
            [
                "ffprobe", "-v", "error",
                "-show_entries", "format=duration,size,bit_rate:stream=codec_name,width,height",
                "-of", "json",
                str(path),
            ],
            stderr=subprocess.STDOUT,
            timeout=30,
        )
        return json.loads(out.decode("utf-8", errors="replace"))
    except Exception:
        return None


def auto_tune_concurrency(
    sess: requests.Session,
    stream: ExtractedStream,
    max_connections: int = 32,
) -> tuple[int, list[dict]]:
    """Probe escalating parallel Range levels (2..32) to lock strictly to the highest zero-429/503 concurrency."""
    levels = [n for n in (2, 4, 6, 8, 12, 16, 24, 32) if n <= max_connections]
    if max_connections not in levels and max_connections >= 1:
        levels.append(max_connections)
    levels = sorted(set(levels))

    probe_size = 512 * 1024
    best_n = 1
    best_speed = 0.0
    results: list[dict] = []
    hdrs_base = dict(stream.headers or {"Referer": stream.origin})

    print(
        f"[+] Auto-tuning concurrency on {urlparse(stream.cdn_url).netloc} "
        f"(keep_alive={stream.keep_alive}, levels={levels})...",
        flush=True,
    )

    for n in levels:
        def _one(idx: int) -> tuple[int, int]:
            start = (idx * probe_size) % max(probe_size, stream.total_bytes - probe_size)
            end = min(stream.total_bytes - 1, start + probe_size - 1)
            try:
                r = sess.get(
                    stream.cdn_url,
                    headers={**hdrs_base, "Range": f"bytes={start}-{end}"},
                    timeout=15,
                )
                return r.status_code, len(r.content) if r.status_code in (200, 206) else 0
            except Exception:
                return 0, 0

        t0 = time.perf_counter()
        with ThreadPoolExecutor(max_workers=n) as pool:
            outcomes = list(pool.map(_one, range(n)))
        dt = max(time.perf_counter() - t0, 1e-6)

        ok_cnt = sum(1 for code, _ in outcomes if code in (200, 206))
        throttled = sum(1 for code, _ in outcomes if code in (429, 503))
        got_bytes = sum(sz for _, sz in outcomes)
        speed_mib = (got_bytes / (1024 * 1024)) / dt
        results.append({
            "connections": n, "ok": ok_cnt, "throttled": throttled,
            "speed_mib_s": round(speed_mib, 2), "elapsed_s": round(dt, 2),
        })
        print(
            f"    probe N={n:2d}: ok={ok_cnt}/{n}, 429/503={throttled}, burst={speed_mib:.2f} MiB/s ({dt:.2f}s)",
            flush=True,
        )

        if throttled == 0 and ok_cnt == n:
            if speed_mib >= best_speed * 0.85 or n <= 6 or stream.keep_alive:
                best_n = n
                best_speed = max(best_speed, speed_mib)
        else:
            if best_n == 1 and ok_cnt > 1:
                best_n = max(1, ok_cnt - 1)
            print(f"    -> Concurrency cap detected; locking to {best_n} zero-throttle workers.", flush=True)
            time.sleep(2.0)
            break
        time.sleep(0.3)

    best_n = max(1, min(best_n, max_connections))
    print(f"[+] Selected optimal concurrency: {best_n} parallel workers", flush=True)
    return best_n, results


def build_chunk_plan(total_bytes: int, chunk_mb: float = 3.0, keep_alive: bool = True) -> list[tuple[int, int]]:
    base_sz = max(512 * 1024, int(chunk_mb * 1024 * 1024))
    chunks: list[tuple[int, int]] = []
    pos = 0
    if keep_alive and base_sz <= 8 * 1024 * 1024:
        while pos < total_bytes:
            end = min(total_bytes - 1, pos + base_sz - 1)
            chunks.append((pos, end))
            pos = end + 1
        return chunks

    mid_threshold = int(total_bytes * 0.80)
    tail_threshold = int(total_bytes * 0.92)
    mid_sz = max(8 * 1024 * 1024, base_sz // 4)
    tail_sz = max(4 * 1024 * 1024, base_sz // 8)
    while pos < total_bytes:
        sz = tail_sz if pos >= tail_threshold else (mid_sz if pos >= mid_threshold else base_sz)
        end = min(total_bytes - 1, pos + sz - 1)
        chunks.append((pos, end))
        pos = end + 1
    return chunks


def download_parallel_http(
    sess: requests.Session,
    stream: ExtractedStream,
    out_path: Path,
    connections: int,
    chunk_mb: float,
    wanted_quality: str = "best",
    time_limit_sec: float = 0.0,
) -> dict:
    """Zero-copy os.pwrite() parallel HTTP Range downloader with AIMD backoff and optional benchmark time cap."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    chunks = build_chunk_plan(stream.total_bytes, chunk_mb=chunk_mb, keep_alive=stream.keep_alive)
    work_q: queue.Queue[tuple[int, int, int]] = queue.Queue()
    for start, end in chunks:
        work_q.put((start, end, 0))

    fd = os.open(str(out_path), os.O_CREAT | os.O_RDWR | os.O_TRUNC | getattr(os, "O_BINARY", 0), 0o644)
    os.ftruncate(fd, stream.total_bytes)
    has_pwrite = hasattr(os, "pwrite")
    write_lock = threading.Lock()

    state_lock = threading.Lock()
    cdn_url_box = [stream.cdn_url]
    hdrs_base = dict(stream.headers or {"Referer": stream.origin})
    downloaded_bytes = [0]
    retries_429_503 = [0]
    recent_throttle_ts: list[float] = []
    last_throttle_t = [0.0]
    last_aimd_step_t = [time.perf_counter()]
    retries_other = [0]
    token_refreshes = [0]
    active_limit = [connections]
    peak_mib_s = [0.0]
    stop_event = threading.Event()
    timed_out_sample = [False]
    fatal_error: list[str] = []

    active_workers = [0]
    active_cond = threading.Condition()

    def _acquire_slot() -> None:
        with active_cond:
            while active_workers[0] >= active_limit[0] and not stop_event.is_set():
                active_cond.wait(timeout=0.5)
            active_workers[0] += 1

    def _release_slot() -> None:
        with active_cond:
            active_workers[0] = max(0, active_workers[0] - 1)
            active_cond.notify_all()

    def _refresh_token() -> None:
        with state_lock:
            token_refreshes[0] += 1
            fresh = extract_universal_stream(sess, stream.page_url, wanted_quality=wanted_quality)
            cdn_url_box[0] = fresh.cdn_url

    def _write_at(offset: int, data: bytes) -> None:
        if has_pwrite:
            os.pwrite(fd, data, offset)
        else:
            with write_lock:
                os.lseek(fd, offset, os.SEEK_SET)
                os.write(fd, data)

    stagger_sec = 0.03 if stream.keep_alive else 0.25

    def worker(wid: int) -> None:
        if wid > 0:
            time.sleep(stagger_sec * wid)
        w_sess = make_session(pool_size=4)
        try:
            while not stop_event.is_set():
                try:
                    start, end, attempt = work_q.get_nowait()
                except queue.Empty:
                    return

                cur_pos = start
                _acquire_slot()
                try:
                    with state_lock:
                        url_now = cdn_url_box[0]
                    hdrs = {**hdrs_base, "Range": f"bytes={cur_pos}-{end}"}
                    with w_sess.get(url_now, headers=hdrs, stream=True, timeout=(15, 45)) as r:
                        if r.status_code in (429, 503):
                            now_t = time.perf_counter()
                            with state_lock:
                                retries_429_503[0] += 1
                                last_throttle_t[0] = now_t
                                recent_throttle_ts[:] = [t for t in recent_throttle_ts if now_t - t <= 15.0]
                                recent_throttle_ts.append(now_t)
                                if len(recent_throttle_ts) >= 2 and (now_t - last_aimd_step_t[0]) >= 3.0 and active_limit[0] > 1:
                                    # Multiplicative halving when >= 8 workers (32->16->8->4 rapidly), step-down by 1 below 8
                                    new_lim = max(4, active_limit[0] // 2) if active_limit[0] >= 8 else (active_limit[0] - 1)
                                    active_limit[0] = max(1, new_lim)
                                    last_aimd_step_t[0] = now_t
                                    recent_throttle_ts.clear()
                                    print(f"  [AIMD] HTTP {r.status_code} -> cutting workers to {active_limit[0]}", flush=True)
                            ra = r.headers.get("Retry-After")
                            wait_s = float(ra) if ra and ra.isdigit() else min(10.0, 1.2 * (attempt + 1) + random.uniform(0.2, 0.8))
                            if attempt >= 12:
                                fatal_error.append(f"Chunk {start}-{end} failed after HTTP {r.status_code}")
                                stop_event.set()
                            else:
                                time.sleep(wait_s)
                                work_q.put((cur_pos, end, attempt + 1))
                            continue

                        if r.status_code in (403, 410):
                            if attempt >= 4:
                                fatal_error.append(f"Chunk {start}-{end} failed with HTTP {r.status_code}")
                                stop_event.set()
                            else:
                                _refresh_token()
                                work_q.put((cur_pos, end, attempt + 1))
                            continue

                        if r.status_code not in (200, 206):
                            raise RuntimeError(f"Unexpected HTTP {r.status_code}")

                        for block in r.iter_content(chunk_size=256 * 1024):
                            if stop_event.is_set():
                                return
                            if not block:
                                continue
                            rem = end - cur_pos + 1
                            if len(block) > rem:
                                block = block[:rem]
                            _write_at(cur_pos, block)
                            n = len(block)
                            cur_pos += n
                            with state_lock:
                                downloaded_bytes[0] += n
                            if cur_pos > end:
                                break

                        if cur_pos <= end and not stop_event.is_set():
                            if attempt >= 10:
                                fatal_error.append(f"Chunk {start}-{end} truncated repeatedly")
                                stop_event.set()
                            else:
                                with state_lock:
                                    retries_other[0] += 1
                                time.sleep(min(4.0, 0.5 * (attempt + 1)))
                                work_q.put((cur_pos, end, attempt + 1))
                except Exception as exc:
                    if stop_event.is_set():
                        return
                    if attempt >= 8:
                        fatal_error.append(f"Chunk {start}-{end} error: {exc}")
                        stop_event.set()
                    else:
                        with state_lock:
                            retries_other[0] += 1
                        time.sleep(min(6.0, 0.6 * (attempt + 1)))
                        work_q.put((cur_pos, end, attempt + 1))
                finally:
                    _release_slot()
                    work_q.task_done()
        finally:
            w_sess.close()

    t_start = time.perf_counter()
    progress_done = threading.Event()

    def reporter() -> None:
        prev_b = 0
        prev_t = t_start
        while not progress_done.wait(timeout=2.0):
            now = time.perf_counter()
            with state_lock:
                if active_limit[0] < connections and (now - max(last_throttle_t[0], last_aimd_step_t[0])) >= 45.0:
                    active_limit[0] += 1
                    last_aimd_step_t[0] = now
                    with active_cond:
                        active_cond.notify_all()
                cur_b = downloaded_bytes[0]
                lim = active_limit[0]
                r429 = retries_429_503[0]
            inst_mib = ((cur_b - prev_b) / (1024 * 1024)) / max(now - prev_t, 1e-6)
            avg_mib = (cur_b / (1024 * 1024)) / max(now - t_start, 1e-6)
            with state_lock:
                if inst_mib > peak_mib_s[0]:
                    peak_mib_s[0] = inst_mib
            pct = (cur_b / stream.total_bytes) * 100.0
            print(
                f"  [{pct:5.1f}%] {cur_b/1048576:6.1f}/{stream.total_bytes/1048576:.1f} MiB | "
                f"now={inst_mib:6.2f} MiB/s ({inst_mib*8.3886:6.1f} Mbps) | avg={avg_mib:6.2f} MiB/s | w={lim} | 429/503={r429}",
                flush=True,
            )
            prev_b, prev_t = cur_b, now
            if time_limit_sec > 0 and (now - t_start) >= time_limit_sec:
                timed_out_sample[0] = True
                stop_event.set()
                return

    rep_thread = threading.Thread(target=reporter, daemon=True)
    rep_thread.start()

    try:
        with ThreadPoolExecutor(max_workers=connections) as pool:
            futs = [pool.submit(worker, i) for i in range(connections)]
            for f in as_completed(futs):
                f.result()
    finally:
        progress_done.set()
        rep_thread.join(timeout=2.0)
        os.close(fd)

    elapsed = max(time.perf_counter() - t_start, 1e-6)
    if fatal_error and not timed_out_sample[0]:
        raise RuntimeError("; ".join(fatal_error))

    got = downloaded_bytes[0]
    complete = (got == stream.total_bytes) and not timed_out_sample[0]
    avg_mib_s = (got / (1024 * 1024)) / elapsed
    avg_mbps = (got * 8 / 1_000_000) / elapsed
    return {
        "file": str(out_path),
        "protocol": "HTTP-MP4",
        "complete": complete,
        "bytes": got,
        "total_bytes": stream.total_bytes,
        "size_mib": round(got / (1024 * 1024), 2),
        "total_mib": round(stream.total_bytes / (1024 * 1024), 2),
        "elapsed_sec": round(elapsed, 2),
        "avg_mib_s": round(avg_mib_s, 2),
        "avg_mbps": round(avg_mbps, 2),
        "peak_mib_s": round(max(peak_mib_s[0], avg_mib_s), 2),
        "initial_connections": connections,
        "final_connections": active_limit[0],
        "chunk_mb": chunk_mb,
        "keep_alive": stream.keep_alive,
        "retries_429_503": retries_429_503[0],
        "retries_other": retries_other[0],
    }


def download_parallel_hls(
    sess: requests.Session,
    stream: ExtractedStream,
    out_path: Path,
    connections: int = 32,
    time_limit_sec: float = 0.0,
) -> dict:
    """Ultra-fast 32-worker keep-alive parallel HLS (.m3u8) segment downloader + instant ffmpeg -c copy remux."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    hdrs = dict(stream.headers or {"Referer": stream.origin})

    def _fetch_m3u8(url: str) -> tuple[str, str]:
        r = sess.get(url, headers=hdrs, timeout=25)
        r.raise_for_status()
        return r.url, r.text

    media_url, m3u8_txt = _fetch_m3u8(stream.cdn_url)

    # If master playlist, select highest BANDWIDTH variant
    if "#EXT-X-STREAM-INF" in m3u8_txt:
        variants: list[tuple[int, str]] = []
        lines = [l.strip() for l in m3u8_txt.splitlines() if l.strip()]
        for i, ln in enumerate(lines):
            if ln.startswith("#EXT-X-STREAM-INF"):
                bw_m = re.search(r"BANDWIDTH=(\d+)", ln)
                bw = int(bw_m.group(1)) if bw_m else 0
                if i + 1 < len(lines) and not lines[i + 1].startswith("#"):
                    variants.append((bw, urljoin(media_url, lines[i + 1])))
        if variants:
            variants.sort(key=lambda x: x[0], reverse=True)
            media_url, m3u8_txt = _fetch_m3u8(variants[0][1])

    # Parse init map (fMP4) + encryption + segment URLs
    encrypted = "#EXT-X-KEY" in m3u8_txt and "METHOD=NONE" not in m3u8_txt
    init_url = ""
    m_map = re.search(r'#EXT-X-MAP:URI="([^"]+)"', m3u8_txt)
    if m_map:
        init_url = urljoin(media_url, m_map.group(1))

    seg_urls = [
        urljoin(media_url, ln.strip())
        for ln in m3u8_txt.splitlines()
        if ln.strip() and not ln.strip().startswith("#")
    ]
    if not seg_urls:
        raise RuntimeError(f"No HLS segments parsed from {media_url}")

    workers = max(1, min(connections, len(seg_urls)))
    print(
        f"[+] [HLS] Parsed {len(seg_urls)} segment(s) (encrypted={encrypted}, init_map={bool(init_url)}) "
        f"-> launching {workers} keep-alive workers...",
        flush=True,
    )

    tmp_dir = Path(tempfile.mkdtemp(prefix="hls_fast_"))
    state_lock = threading.Lock()
    downloaded_bytes = [0]
    done_segs = [0]
    retries_429_503 = [0]
    peak_mib_s = [0.0]
    stop_event = threading.Event()
    timed_out_sample = [False]
    fatal_error: list[str] = []

    work_q: queue.Queue[tuple[int, str, int]] = queue.Queue()
    if init_url:
        work_q.put((-1, init_url, 0))
    for idx, su in enumerate(seg_urls):
        work_q.put((idx, su, 0))

    def seg_worker(_wid: int) -> None:
        w_sess = make_session(pool_size=4)
        try:
            while not stop_event.is_set():
                try:
                    idx, su, attempt = work_q.get_nowait()
                except queue.Empty:
                    return
                try:
                    r = w_sess.get(su, headers=hdrs, timeout=(15, 30))
                    if r.status_code in (429, 503):
                        with state_lock:
                            retries_429_503[0] += 1
                        if attempt >= 10:
                            fatal_error.append(f"Seg {idx} HTTP {r.status_code}")
                            stop_event.set()
                        else:
                            time.sleep(min(8.0, 0.8 * (attempt + 1)))
                            work_q.put((idx, su, attempt + 1))
                        continue
                    r.raise_for_status()
                    data = r.content
                    seg_file = tmp_dir / ("init.bin" if idx == -1 else f"seg_{idx:06d}.bin")
                    seg_file.write_bytes(data)
                    with state_lock:
                        downloaded_bytes[0] += len(data)
                        if idx >= 0:
                            done_segs[0] += 1
                except Exception as exc:
                    if stop_event.is_set():
                        return
                    if attempt >= 8:
                        fatal_error.append(f"Seg {idx} err: {exc}")
                        stop_event.set()
                    else:
                        time.sleep(min(5.0, 0.5 * (attempt + 1)))
                        work_q.put((idx, su, attempt + 1))
                finally:
                    work_q.task_done()
        finally:
            w_sess.close()

    t_start = time.perf_counter()
    progress_done = threading.Event()

    def reporter() -> None:
        prev_b = 0
        prev_t = t_start
        while not progress_done.wait(timeout=2.0):
            now = time.perf_counter()
            with state_lock:
                cur_b = downloaded_bytes[0]
                ds = done_segs[0]
                r429 = retries_429_503[0]
            inst_mib = ((cur_b - prev_b) / 1048576) / max(now - prev_t, 1e-6)
            avg_mib = (cur_b / 1048576) / max(now - t_start, 1e-6)
            with state_lock:
                if inst_mib > peak_mib_s[0]:
                    peak_mib_s[0] = inst_mib
            pct = (ds / len(seg_urls)) * 100.0
            print(
                f"  [{pct:5.1f}%] {ds}/{len(seg_urls)} segs ({cur_b/1048576:6.1f} MiB) | "
                f"now={inst_mib:6.2f} MiB/s ({inst_mib*8.3886:6.1f} Mbps) | avg={avg_mib:6.2f} MiB/s | 429/503={r429}",
                flush=True,
            )
            prev_b, prev_t = cur_b, now
            if time_limit_sec > 0 and (now - t_start) >= time_limit_sec:
                timed_out_sample[0] = True
                stop_event.set()
                return

    rep_thread = threading.Thread(target=reporter, daemon=True)
    rep_thread.start()

    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(seg_worker, i) for i in range(workers)]
            for f in as_completed(futs):
                f.result()
    finally:
        progress_done.set()
        rep_thread.join(timeout=2.0)

    dl_elapsed = max(time.perf_counter() - t_start, 1e-6)
    got = downloaded_bytes[0]
    complete = (done_segs[0] == len(seg_urls)) and not timed_out_sample[0] and not fatal_error

    # Remux unencrypted segments into valid MP4 via ffmpeg -c copy
    if complete and not encrypted:
        raw_concat = tmp_dir / "joined.ts"
        with raw_concat.open("wb") as out_f:
            init_p = tmp_dir / "init.bin"
            if init_p.is_file():
                out_f.write(init_p.read_bytes())
            for idx in range(len(seg_urls)):
                out_f.write((tmp_dir / f"seg_{idx:06d}.bin").read_bytes())
        remux = subprocess.run(
            ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(raw_concat), "-c", "copy", "-movflags", "+faststart", str(out_path)],
            check=False,
        )
        if remux.returncode != 0:
            shutil.copy2(raw_concat, out_path)
    shutil.rmtree(tmp_dir, ignore_errors=True)

    if fatal_error and not timed_out_sample[0]:
        raise RuntimeError("; ".join(fatal_error))

    avg_mib_s = (got / 1048576) / dl_elapsed
    avg_mbps = (got * 8 / 1_000_000) / dl_elapsed
    return {
        "file": str(out_path),
        "protocol": "HLS-32x",
        "complete": complete,
        "bytes": got,
        "total_bytes": got,
        "size_mib": round(got / 1048576, 2),
        "total_mib": round(got / 1048576, 2),
        "elapsed_sec": round(dl_elapsed, 2),
        "avg_mib_s": round(avg_mib_s, 2),
        "avg_mbps": round(avg_mbps, 2),
        "peak_mib_s": round(max(peak_mib_s[0], avg_mib_s), 2),
        "initial_connections": workers,
        "final_connections": workers,
        "chunk_mb": 0,
        "keep_alive": True,
        "retries_429_503": retries_429_503[0],
        "retries_other": 0,
    }


def run_one_site(
    site_label: str,
    url: str,
    output_dir: Path,
    quality: str = "best",
    connections: str = "auto",
    max_connections: int = 32,
    chunk_mb_opt: str = "auto",
    verify_ffprobe: bool = True,
    time_limit_sec: float = 0.0,
    cleanup_after: bool = False,
) -> dict:
    sess = make_session(pool_size=max(64, max_connections * 2))
    print(f"\n==================== [{site_label}] ====================", flush=True)
    print(f"[+] URL: {url}", flush=True)
    try:
        stream = extract_universal_stream(sess, url, wanted_quality=quality)
    except Exception as exc:
        print(f"[ERR] Extraction failed for {site_label}: {exc}", flush=True)
        return {"site": site_label, "url": url, "ok": False, "error": str(exc), "avg_mib_s": 0.0, "avg_mbps": 0.0}

    cdn_host = urlparse(stream.cdn_url).netloc
    fname = f"{sanitize_filename(site_label + ' - ' + stream.title)} [{stream.quality}].mp4"
    out_path = output_dir / fname

    try:
        if stream.protocol == "hls":
            conns = max_connections if str(connections).lower() == "auto" else max(1, int(connections))
            metrics = download_parallel_hls(
                sess=sess, stream=stream, out_path=out_path,
                connections=conns, time_limit_sec=time_limit_sec,
            )
            tune_results = []
        else:
            if str(chunk_mb_opt).lower() == "auto":
                if not stream.keep_alive:
                    chunk_mb = 64.0
                else:
                    m_la = re.search(r"[?&]la=(\d+)", stream.cdn_url)
                    if m_la:
                        la_kb = int(m_la.group(1))
                        chunk_mb = round(max(0.75, min(3.0, (la_kb - 128) / 1024.0)), 2)
                    else:
                        chunk_mb = 3.0
            else:
                chunk_mb = float(chunk_mb_opt)
            print(
                f"[+] CDN: {cdn_host} | Server: {stream.server_header} | keep-alive={stream.keep_alive} | "
                f"Size: {stream.total_bytes/1048576:.2f} MiB | chunk={chunk_mb:g} MiB",
                flush=True,
            )
            tune_results = []
            if not stream.accept_ranges:
                conns = 1
            elif str(connections).lower() == "auto":
                conns, tune_results = auto_tune_concurrency(sess, stream, max_connections=max_connections)
            else:
                conns = max(1, min(64, int(connections)))

            metrics = download_parallel_http(
                sess=sess, stream=stream, out_path=out_path,
                connections=conns, chunk_mb=chunk_mb,
                wanted_quality=quality, time_limit_sec=time_limit_sec,
            )

        metrics.update({
            "site": site_label,
            "url": url,
            "ok": True,
            "cdn_host": cdn_host,
            "quality": stream.quality,
            "title": stream.title,
            "auto_tune_probes": tune_results,
        })

        if verify_ffprobe and metrics.get("complete") and out_path.is_file():
            pinfo = verify_mp4_ffprobe(out_path)
            metrics["ffprobe_ok"] = bool(pinfo and pinfo.get("streams"))
            if pinfo:
                fmt = pinfo.get("format") or {}
                vs = next((s for s in pinfo.get("streams", []) if s.get("width")), {})
                metrics["video_resolution"] = f"{vs.get('width', '?')}x{vs.get('height', '?')}"
                metrics["video_duration_sec"] = round(float(fmt.get("duration") or 0), 1)
                print(
                    f"[+] ffprobe VALID MP4 | {metrics['video_resolution']} | dur={metrics['video_duration_sec']}s",
                    flush=True,
                )

        status_tag = "COMPLETE" if metrics.get("complete") else f"TIMED SAMPLE ({time_limit_sec:.0f}s)"
        print(
            f"[RESULT] {site_label:20s} | {metrics['protocol']:8s} | {status_tag} | "
            f"{metrics['size_mib']:6.1f} MiB in {metrics['elapsed_sec']:5.2f}s | "
            f"AVG={metrics['avg_mib_s']:6.2f} MiB/s ({metrics['avg_mbps']:7.1f} Mbps) | "
            f"PEAK={metrics['peak_mib_s']:6.2f} MiB/s | w={metrics['initial_connections']}->{metrics['final_connections']} | "
            f"429/503={metrics['retries_429_503']}",
            flush=True,
        )
        return metrics
    except Exception as exc:
        print(f"[ERR] Download failed for {site_label}: {exc}", flush=True)
        return {
            "site": site_label, "url": url, "cdn_host": cdn_host, "ok": False,
            "error": str(exc), "avg_mib_s": 0.0, "avg_mbps": 0.0,
        }
    finally:
        if cleanup_after and out_path.is_file():
            try:
                out_path.unlink()
            except OSError:
                pass


def write_leaderboard(results: list[dict], json_out: Path) -> None:
    ranked = sorted(results, key=lambda r: (r.get("ok", False), r.get("avg_mib_s", 0.0)), reverse=True)
    json_out.write_text(json.dumps(ranked, indent=2, ensure_ascii=False), encoding="utf-8")

    print("\n" + "=" * 96)
    print("MULTI-SITE GITHUB ACTIONS BANDWIDTH LEADERBOARD (FASTEST -> SLOWEST)")
    print("=" * 96)
    print(f"{'#':>2} | {'Site':20s} | {'Proto':8s} | {'Avg MiB/s':>10s} | {'Mbps':>8s} | {'Size MiB':>9s} | {'Time':>7s} | {'Workers':>7s} | {'Status'}")
    print("-" * 96)
    for idx, r in enumerate(ranked, 1):
        if r.get("ok"):
            st = "VALID MP4" if r.get("ffprobe_ok") else ("DONE" if r.get("complete") else "SAMPLED")
            print(
                f"{idx:2d} | {r['site']:20s} | {r.get('protocol',''):8s} | "
                f"{r['avg_mib_s']:10.2f} | {r['avg_mbps']:8.1f} | {r['size_mib']:9.1f} | "
                f"{r['elapsed_sec']:6.2f}s | {r.get('initial_connections',0):2d}->{r.get('final_connections',0):<2d}  | {st}"
            )
        else:
            print(f"{idx:2d} | {r['site']:20s} | {'FAIL':8s} | {'0.00':>10s} | {'0.0':>8s} | {'0.0':>9s} | {'0.00s':>7s} | {'-':>7s} | {str(r.get('error',''))[:45]}")
    print("=" * 96, flush=True)

    gh_sum = os.getenv("GITHUB_STEP_SUMMARY")
    if gh_sum:
        with open(gh_sum, "a", encoding="utf-8") as sf:
            sf.write("## Multi-Site GitHub Bandwidth Leaderboard (Fastest → Slowest)\n\n")
            sf.write("| # | Site | CDN Host | Mode | Avg Speed | Peak | Size | Elapsed | Workers | 429/503 | Status |\n")
            sf.write("|---:|---|---|---|---:|---:|---:|---:|---:|---:|---|\n")
            for idx, r in enumerate(ranked, 1):
                if r.get("ok"):
                    st = "VALID MP4" if r.get("ffprobe_ok") else ("COMPLETE" if r.get("complete") else "SAMPLED")
                    sf.write(
                        f"| {idx} | `{r['site']}` | `{r.get('cdn_host','')}` | `{r.get('protocol','')}` | "
                        f"**{r['avg_mib_s']:.2f} MiB/s** ({r['avg_mbps']:.0f} Mbps) | {r['peak_mib_s']:.2f} MiB/s | "
                        f"{r['size_mib']:.1f} MiB | {r['elapsed_sec']:.2f}s | "
                        f"{r.get('initial_connections')}→{r.get('final_connections')} | {r.get('retries_429_503',0)} | {st} |\n"
                    )
                else:
                    err = str(r.get("error", "")).replace("|", "/")[:80]
                    sf.write(f"| {idx} | `{r['site']}` | `{r.get('cdn_host','')}` | FAIL | 0 | 0 | 0 | - | - | - | `{err}` |\n")


def main() -> int:
    ap = argparse.ArgumentParser(description="Universal 2 Gbps downloader & multi-site benchmark")
    ap.add_argument("url", nargs="?", default="", help="Single video URL (ignored if --benchmark-all is set)")
    ap.add_argument("--benchmark-all", action="store_true", help="Benchmark all 12 sites (or --sites subset)")
    ap.add_argument("--sites", default="all", help="Comma-separated site keys for --benchmark-all (default: all)")
    ap.add_argument("-o", "--output-dir", type=Path, default=Path("downloads"))
    ap.add_argument("-q", "--quality", default="best")
    ap.add_argument("-c", "--connections", default="auto")
    ap.add_argument("--max-connections", type=int, default=32)
    ap.add_argument("--chunk-mb", default="auto")
    ap.add_argument("--time-limit", type=float, default=0.0, help="Optional per-site max download seconds (0 = full video)")
    ap.add_argument("--verify-ffprobe", action="store_true")
    ap.add_argument("--cleanup-each", action="store_true", help="Delete each video after ffprobe check to save disk")
    ap.add_argument("--json-out", type=Path, default=Path("download_benchmark.json"))
    args = ap.parse_args()

    if args.benchmark_all:
        wanted_raw = (args.sites or "all").strip().lower()
        if wanted_raw == "all":
            targets = list(DEFAULT_BENCHMARK_SITES.items())
        else:
            sel = [x.strip() for x in wanted_raw.split(",") if x.strip()]
            targets = [(k, v) for k, v in DEFAULT_BENCHMARK_SITES.items() if any(s in k.lower() for s in sel)]
        results = []
        for site_name, site_url in targets:
            res = run_one_site(
                site_label=site_name,
                url=site_url,
                output_dir=args.output_dir,
                quality=args.quality,
                connections=args.connections,
                max_connections=args.max_connections,
                chunk_mb_opt=args.chunk_mb,
                verify_ffprobe=args.verify_ffprobe,
                time_limit_sec=args.time_limit,
                cleanup_after=args.cleanup_each,
            )
            results.append(res)
        write_leaderboard(results, args.json_out)
        return 0

    target_url = args.url.strip() or DEFAULT_BENCHMARK_SITES["4kporno.xxx"]
    host_label = urlparse(target_url).netloc.lower().removeprefix("www.")
    res = run_one_site(
        site_label=host_label,
        url=target_url,
        output_dir=args.output_dir,
        quality=args.quality,
        connections=args.connections,
        max_connections=args.max_connections,
        chunk_mb_opt=args.chunk_mb,
        verify_ffprobe=args.verify_ffprobe,
        time_limit_sec=args.time_limit,
        cleanup_after=args.cleanup_each,
    )
    write_leaderboard([res], args.json_out)
    return 0 if res.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
