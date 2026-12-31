#!/usr/bin/env python3
"""High-speed adaptive multi-connection HTTP Range video downloader for watchporn.to,
4kporno.xxx, and KVS / HTML5 MP4 sites.

Automatically adapts to each CDN's real behavior:
- Extracts both KVS flashvars (license_code decoded) and HTML5 <source label="2160p/1080p/720p"> tags.
- Resolves the redirect once to the direct CDN URL and detects Connection: keep-alive vs close.
- Auto-tunes optimal parallel Range concurrency (up to 32) with strict zero-throttle locking + AIMD recovery.
- Auto-selects optimal chunk size: 3 MiB on persistent keep-alive CDNs (maximizes buffer burst with zero TLS
  handshake cost) vs 64 MiB on Connection: close CDNs (minimizes fresh TLS handshakes).
- Writes zero-copy directly to disk offsets via os.pwrite() and verifies MP4 integrity with ffprobe.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
import hashlib
import html as html_lib
import json
import os
from pathlib import Path
import queue
import random
import re
import socket
import subprocess
import sys
import threading
import time
from urllib.parse import urlparse
import requests
from requests.adapters import HTTPAdapter

DEFAULT_URL = (
    "https://watchporn.to/video/31275/"
    "nicole-aniston-and-peta-jensen-game-night-shenanigans-pornstarslikeitbig/?play=true"
)
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


class FastHTTPAdapter(HTTPAdapter):
    """HTTPAdapter tuned with TCP_NODELAY and 4 MiB socket receive buffers for high-BDP links."""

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


def origin_of(url: str) -> str:
    p = urlparse(url)
    return f"{p.scheme}://{p.netloc}/" if p.scheme and p.netloc else url


def kvs_decode_url(video_url: str, license_code: str) -> str:
    """Decode KVS 'function/0/<url>' obfuscated video URLs using license_code."""
    if not video_url.startswith("function/0/"):
        return video_url
    raw = video_url[len("function/0/") :]
    parts = raw.split("/")
    if len(parts) < 6 or not license_code:
        return raw
    lc = re.sub(r"[^1-9]", "1", license_code.replace("$", ""))
    if not lc:
        return raw
    half = len(lc) // 2
    val = int(lc[:half]) + int(lc[half:]) if half else int(lc)
    digits = str(abs(val))
    step = sum(int(d) for d in digits)
    chars = list(parts[5])
    if len(chars) >= 32:
        swaps = []
        for idx in range(32):
            pos = (idx + int(digits[idx % len(digits)]) + step) % 32
            swaps.append((idx, pos))
        for a, b in reversed(swaps):
            chars[a], chars[b] = chars[b], chars[a]
        parts[5] = "".join(chars)
    return "/".join(parts)


def quality_rank(label: str, url: str) -> int:
    text = f"{label} {url}".lower()
    for q in (2160, 1440, 1080, 720, 480, 360, 240):
        if f"{q}p" in text or f"_{q}" in text or f"{q}m" in text:
            return q
    if "4k" in text or "uhd" in text:
        return 2160
    return 500


@dataclass
class StreamInfo:
    page_url: str
    origin: str
    title: str
    quality: str
    source_url: str
    cdn_url: str
    total_bytes: int
    accept_ranges: bool
    server_header: str
    keep_alive: bool


def extract_watchporn_stream(
    sess: requests.Session,
    page_url: str,
    wanted_quality: str = "best",
) -> StreamInfo:
    """Extract best (or requested) MP4 URL from watchporn.to, 4kporno.xxx, or similar KVS/HTML5 sites."""
    origin = origin_of(page_url)
    resp = sess.get(page_url, headers={"Referer": origin}, timeout=25)
    resp.raise_for_status()
    html = resp.text

    title_m = re.search(r"<title[^>]*>(.*?)</title>", html, re.I | re.S)
    title = html_lib.unescape(re.sub(r"\s+", " ", title_m.group(1)).strip()) if title_m else "video"
    title = re.sub(r"\s*[-|]\s*(?:watchporn\.to|4kporno\.xxx|fpo\.xxx).*$", "", title, flags=re.I).strip()

    lc_m = re.search(r"license_code\s*:\s*['\"]([^'\"]+)['\"]", html)
    license_code = lc_m.group(1) if lc_m else ""

    candidates: list[tuple[int, str, str]] = []
    seen_u: set[str] = set()

    def _add(raw_u: str, lbl: str) -> None:
        u = html_lib.unescape(raw_u.strip())
        u = kvs_decode_url(u, license_code)
        if not u.startswith(("http://", "https://")) or u in seen_u:
            return
        if "/preview/" in u.lower() or "preview_" in u.lower():
            return
        seen_u.add(u)
        candidates.append((quality_rank(lbl, u), lbl, u))

    # 1. HTML5 <source src="..." ... label="2160p/1080p/720p"> tags (4kporno.xxx, fpo.xxx, etc.)
    for tag in re.findall(r"<source\b[^>]+>", html, re.I):
        src_m = re.search(r"""src\s*=\s*['"]([^'"]+)['"]""", tag, re.I)
        if not src_m:
            continue
        lbl_m = re.search(r"""(?:label|title|data-res|size)\s*=\s*['"]([^'"]+)['"]""", tag, re.I)
        _add(src_m.group(1), lbl_m.group(1) if lbl_m else "mp4")

    # 2. KVS flashvars: video_url / video_alt_url* + optional *_text labels (watchporn.to, porntrex, etc.)
    raw_pairs = re.findall(r"(video_(?:alt_)?url\d*)\s*:\s*['\"]([^'\"]+)['\"]", html)
    labels = dict(re.findall(r"(video_(?:alt_)?url\d*)_text\s*:\s*['\"]([^'\"]+)['\"]", html))
    for key, raw_u in raw_pairs:
        _add(raw_u, labels.get(key, key))

    # 3. Fallback: direct /get_file/...mp4 links
    if not candidates:
        for u in re.findall(r"https?://[^\s'\"<>]+/get_file/[^\s'\"<>]+\.mp4[^\s'\"<>]*", html):
            _add(u, "mp4")

    if not candidates:
        raise RuntimeError(f"Could not extract any MP4 stream URL from {page_url}")

    candidates.sort(key=lambda x: x[0], reverse=True)
    chosen = candidates[0]
    wq = wanted_quality.strip().lower()
    if wq and wq != "best":
        for c in candidates:
            if wq in f"{c[0]}p {c[1]} {c[2]}".lower():
                chosen = c
                break

    q_num, q_lbl, src_url = chosen
    avail_str = ", ".join(f"{c[0]}p" for c in candidates)
    print(f"[+] Extracted {len(candidates)} stream(s) [{avail_str}]; selected: {q_num}p ({q_lbl})", flush=True)

    # Resolve redirect ONCE with a 1-byte Range probe to get direct CDN URL, size & Connection mode
    probe = sess.get(
        src_url,
        headers={"Referer": page_url, "Range": "bytes=0-0"},
        timeout=25,
        stream=True,
    )
    probe.raise_for_status()
    cdn_url = probe.url
    cr = probe.headers.get("Content-Range", "")
    m_cr = re.search(r"/(\d+)$", cr)
    if m_cr:
        total_bytes = int(m_cr.group(1))
        accept_ranges = True
    else:
        total_bytes = int(probe.headers.get("Content-Length") or 0)
        accept_ranges = probe.headers.get("Accept-Ranges", "").lower() == "bytes"
    server_hdr = probe.headers.get("Server", "unknown")
    conn_hdr = probe.headers.get("Connection", "").lower()
    keep_alive = conn_hdr != "close"
    probe.close()

    if total_bytes <= 0:
        raise RuntimeError(f"Could not determine file size from CDN headers ({cdn_url})")

    return StreamInfo(
        page_url=page_url,
        origin=origin,
        title=title,
        quality=f"{q_num}p",
        source_url=src_url,
        cdn_url=cdn_url,
        total_bytes=total_bytes,
        accept_ranges=accept_ranges,
        server_header=server_hdr,
        keep_alive=keep_alive,
    )


def auto_tune_concurrency(
    sess: requests.Session,
    stream: StreamInfo,
    max_connections: int = 32,
) -> tuple[int, list[dict]]:
    """Probe escalating parallel Range levels (2, 4, 6, 8, 12, 16, 24, 32) using 256 KiB slices
    to lock strictly to the highest zero-429/503 concurrency supported by the CDN.
    """
    levels = [n for n in (2, 4, 6, 8, 12, 16, 24, 32) if n <= max_connections]
    if max_connections not in levels and max_connections >= 1:
        levels.append(max_connections)
    levels = sorted(set(levels))

    probe_size = 256 * 1024
    best_n = 1
    best_speed = 0.0
    results: list[dict] = []

    print(
        f"[+] Auto-tuning optimal concurrency on {urlparse(stream.cdn_url).netloc} "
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
                    headers={"Referer": stream.origin, "Range": f"bytes={start}-{end}"},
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
            "connections": n,
            "ok": ok_cnt,
            "throttled": throttled,
            "speed_mib_s": round(speed_mib, 2),
            "elapsed_s": round(dt, 2),
        })
        print(
            f"    probe N={n:2d}: ok={ok_cnt}/{n}, throttled(429/503)={throttled}, "
            f"burst={speed_mib:.2f} MiB/s ({dt:.2f}s)",
            flush=True,
        )

        if throttled == 0 and ok_cnt == n:
            if speed_mib >= best_speed * 0.85 or n <= 6 or stream.keep_alive:
                best_n = n
                best_speed = max(best_speed, speed_mib)
        else:
            if best_n == 1 and ok_cnt > 1:
                best_n = max(1, ok_cnt - 1)
            print(
                f"    -> Server concurrency ceiling detected; locking to {best_n} zero-throttle parallel connections.",
                flush=True,
            )
            time.sleep(2.0)
            break
        time.sleep(0.35)

    best_n = max(1, min(best_n, max_connections))
    print(f"[+] Selected optimal concurrency: {best_n} parallel Range workers\n", flush=True)
    return best_n, results


def build_chunk_plan(total_bytes: int, chunk_mb: float = 3.0, keep_alive: bool = True) -> list[tuple[int, int]]:
    """Build byte-range chunks tuned for CDN connection style:
    - keep-alive CDNs (e.g. fpvcdn.com): uniform ~3 MiB chunks reuse warm TLS sockets and stay inside
      CDN burst buffers (~3.5 MiB) for maximum throughput!
    - Connection: close CDNs (e.g. zload.cc): large 64 MiB chunks with tapered tail chunks minimize TLS handshakes.
    """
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
        if pos >= tail_threshold:
            sz = tail_sz
        elif pos >= mid_threshold:
            sz = mid_sz
        else:
            sz = base_sz
        end = min(total_bytes - 1, pos + sz - 1)
        chunks.append((pos, end))
        pos = end + 1
    return chunks


def sanitize_filename(name: str) -> str:
    clean = re.sub(r'[<>:"/\\|?*\x00-\x1f]+', " ", name)
    clean = re.sub(r"\s+", " ", clean).strip(" .")
    return (clean or "video")[:140]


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


def download_parallel_range(
    sess: requests.Session,
    stream: StreamInfo,
    out_path: Path,
    connections: int,
    chunk_mb: float = 3.0,
    wanted_quality: str = "best",
) -> dict:
    """Download the entire MP4 in parallel via zero-copy os.pwrite() with true AIMD backoff & token refresh."""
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

    def _refresh_cdn_token() -> None:
        with state_lock:
            token_refreshes[0] += 1
            print(f"[!] Refreshing CDN token (refresh #{token_refreshes[0]})...", flush=True)
            fresh = extract_watchporn_stream(sess, stream.page_url, wanted_quality=wanted_quality)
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
        # Each worker uses its own keep-alive Session for lock-free persistent TCP+TLS socket reuse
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
                    hdrs = {
                        "Referer": stream.origin,
                        "Range": f"bytes={cur_pos}-{end}",
                    }
                    with w_sess.get(url_now, headers=hdrs, stream=True, timeout=(15, 45)) as r:
                        if r.status_code in (429, 503):
                            now_t = time.perf_counter()
                            with state_lock:
                                retries_429_503[0] += 1
                                last_throttle_t[0] = now_t
                                recent_throttle_ts[:] = [t for t in recent_throttle_ts if now_t - t <= 15.0]
                                recent_throttle_ts.append(now_t)
                                if len(recent_throttle_ts) >= 2 and (now_t - last_aimd_step_t[0]) >= 5.0 and active_limit[0] > 1:
                                    active_limit[0] -= 1
                                    last_aimd_step_t[0] = now_t
                                    recent_throttle_ts.clear()
                                    print(
                                        f"  [AIMD] Repeated HTTP {r.status_code} -> easing concurrency to {active_limit[0]}",
                                        flush=True,
                                    )
                            ra = r.headers.get("Retry-After")
                            wait_s = float(ra) if ra and ra.isdigit() else min(12.0, 1.5 * (attempt + 1) + random.uniform(0.3, 1.0))
                            if attempt >= 12:
                                fatal_error.append(f"Chunk {start}-{end} exceeded retries after HTTP {r.status_code}")
                                stop_event.set()
                            else:
                                time.sleep(wait_s)
                                work_q.put((cur_pos, end, attempt + 1))
                            continue

                        if r.status_code in (403, 410):
                            if attempt >= 5:
                                fatal_error.append(f"Chunk {start}-{end} failed with HTTP {r.status_code} after token refresh")
                                stop_event.set()
                            else:
                                _refresh_cdn_token()
                                work_q.put((cur_pos, end, attempt + 1))
                            continue

                        if r.status_code not in (200, 206):
                            raise RuntimeError(f"Unexpected HTTP {r.status_code} for bytes={cur_pos}-{end}")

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

                        if cur_pos <= end:
                            if attempt >= 12:
                                fatal_error.append(f"Chunk {start}-{end} truncated repeatedly at {cur_pos}")
                                stop_event.set()
                            else:
                                with state_lock:
                                    retries_other[0] += 1
                                time.sleep(min(5.0, 0.5 * (attempt + 1)))
                                work_q.put((cur_pos, end, attempt + 1))
                except Exception as exc:
                    if attempt >= 10:
                        fatal_error.append(f"Chunk {start}-{end} error: {exc}")
                        stop_event.set()
                    else:
                        with state_lock:
                            retries_other[0] += 1
                        time.sleep(min(8.0, 0.8 * (attempt + 1)))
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
                    print(f"  [AIMD] 45s clean -> restoring concurrency to {active_limit[0]}", flush=True)
                cur_b = downloaded_bytes[0]
                lim = active_limit[0]
                r429 = retries_429_503[0]
            inst_mib = ((cur_b - prev_b) / (1024 * 1024)) / max(now - prev_t, 1e-6)
            avg_mib = (cur_b / (1024 * 1024)) / max(now - t_start, 1e-6)
            with state_lock:
                if inst_mib > peak_mib_s[0]:
                    peak_mib_s[0] = inst_mib
            pct = (cur_b / stream.total_bytes) * 100.0
            eta_s = ((stream.total_bytes - cur_b) / (1024 * 1024)) / max(avg_mib, 0.01)
            print(
                f"  [{pct:5.1f}%] {cur_b/(1024*1024):6.1f}/{stream.total_bytes/(1024*1024):.1f} MiB | "
                f"now={inst_mib:6.2f} MiB/s ({inst_mib*8.3886:6.1f} Mbps) | "
                f"avg={avg_mib:6.2f} MiB/s | workers={lim} | 429/503={r429} | ETA={eta_s:.0f}s",
                flush=True,
            )
            prev_b, prev_t = cur_b, now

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
    if fatal_error:
        raise RuntimeError("; ".join(fatal_error))

    actual_size = out_path.stat().st_size
    if actual_size != stream.total_bytes or downloaded_bytes[0] != stream.total_bytes:
        raise RuntimeError(
            f"Size mismatch: expected {stream.total_bytes:,}, disk={actual_size:,}, written={downloaded_bytes[0]:,}"
        )

    avg_mib_s = (actual_size / (1024 * 1024)) / elapsed
    avg_mbps = (actual_size * 8 / 1_000_000) / elapsed
    return {
        "file": str(out_path),
        "bytes": actual_size,
        "size_mib": round(actual_size / (1024 * 1024), 2),
        "elapsed_sec": round(elapsed, 2),
        "avg_mib_s": round(avg_mib_s, 2),
        "avg_mbps": round(avg_mbps, 2),
        "peak_mib_s": round(max(peak_mib_s[0], avg_mib_s), 2),
        "initial_connections": connections,
        "final_connections": active_limit[0],
        "chunk_mb": chunk_mb,
        "keep_alive": stream.keep_alive,
        "chunks_total": len(chunks),
        "retries_429_503": retries_429_503[0],
        "retries_other": retries_other[0],
        "token_refreshes": token_refreshes[0],
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="High-speed adaptive multi-connection downloader (watchporn.to / 4kporno.xxx / KVS)")
    ap.add_argument("url", nargs="?", default=DEFAULT_URL, help="Video page URL")
    ap.add_argument("-o", "--output-dir", type=Path, default=Path("downloads"), help="Output directory")
    ap.add_argument("-q", "--quality", default="best", help="Quality selector (best, 2160p, 1080p, 720p)")
    ap.add_argument("-c", "--connections", default="auto", help="Parallel Range connections ('auto' or integer 1-32)")
    ap.add_argument("--max-connections", type=int, default=32, help="Max concurrency when --connections auto (default: 32)")
    ap.add_argument("--chunk-mb", default="auto", help="Chunk size in MiB ('auto' = 3 MiB on keep-alive CDNs, 64 MiB on Connection: close)")
    ap.add_argument("--verify-ffprobe", action="store_true", help="Verify downloaded MP4 integrity via ffprobe")
    ap.add_argument("--sha256", action="store_true", help="Compute SHA-256 checksum of downloaded video")
    ap.add_argument("--json-out", type=Path, default=Path("download_benchmark.json"), help="Write benchmark metrics JSON")
    args = ap.parse_args()

    sess = make_session(pool_size=max(64, args.max_connections * 2))
    print(f"[+] Target URL: {args.url}", flush=True)
    stream = extract_watchporn_stream(sess, args.url, wanted_quality=args.quality)
    cdn_host = urlparse(stream.cdn_url).netloc

    if str(args.chunk_mb).strip().lower() == "auto":
        chunk_mb = 3.0 if stream.keep_alive else 64.0
    else:
        chunk_mb = float(args.chunk_mb)

    print(
        f"[+] Title      : {stream.title}\n"
        f"[+] CDN Host   : {cdn_host} (Server: {stream.server_header}, Keep-Alive: {stream.keep_alive})\n"
        f"[+] Quality    : {stream.quality} | Size: {stream.total_bytes / (1024 * 1024):.2f} MiB ({stream.total_bytes:,} bytes)\n"
        f"[+] Chunk Size : {chunk_mb:g} MiB (Range Support: {stream.accept_ranges})",
        flush=True,
    )

    tune_results: list[dict] = []
    if not stream.accept_ranges:
        conns = 1
        print("[!] CDN does not advertise Accept-Ranges -> falling back to 1 connection.", flush=True)
    elif str(args.connections).strip().lower() == "auto":
        conns, tune_results = auto_tune_concurrency(sess, stream, max_connections=args.max_connections)
    else:
        conns = max(1, min(64, int(args.connections)))
        print(f"[+] Using fixed concurrency: {conns} parallel Range workers", flush=True)

    fname = f"{sanitize_filename(stream.title)} [{stream.quality}].mp4"
    out_path = args.output_dir / fname
    print(f"[+] Starting zero-copy parallel download -> {out_path}", flush=True)

    metrics = download_parallel_range(
        sess=sess,
        stream=stream,
        out_path=out_path,
        connections=conns,
        chunk_mb=chunk_mb,
        wanted_quality=args.quality,
    )
    metrics["page_url"] = stream.page_url
    metrics["cdn_host"] = cdn_host
    metrics["quality"] = stream.quality
    metrics["title"] = stream.title
    metrics["auto_tune_probes"] = tune_results

    if args.verify_ffprobe:
        probe_info = verify_mp4_ffprobe(out_path)
        metrics["ffprobe_ok"] = bool(probe_info and probe_info.get("streams"))
        if probe_info:
            fmt = probe_info.get("format") or {}
            vstream = next((s for s in probe_info.get("streams", []) if s.get("width")), {})
            metrics["video_resolution"] = f"{vstream.get('width', '?')}x{vstream.get('height', '?')}"
            metrics["video_duration_sec"] = round(float(fmt.get("duration") or 0), 1)
            print(
                f"[+] ffprobe verified: VALID MP4 | {metrics['video_resolution']} | "
                f"duration={metrics['video_duration_sec']}s",
                flush=True,
            )

    if args.sha256:
        h = hashlib.sha256()
        with out_path.open("rb") as fh:
            for blk in iter(lambda: fh.read(4 * 1024 * 1024), b""):
                h.update(blk)
        metrics["sha256"] = h.hexdigest()

    args.json_out.write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")

    print(
        "\n==================== DOWNLOAD BENCHMARK RESULT ====================\n"
        f"  File       : {out_path.name}\n"
        f"  CDN Server : {cdn_host} (keep-alive={stream.keep_alive})\n"
        f"  Size       : {metrics['size_mib']:.2f} MiB ({metrics['bytes']:,} bytes)\n"
        f"  Elapsed    : {metrics['elapsed_sec']:.2f} s\n"
        f"  Avg Speed  : {metrics['avg_mib_s']:.2f} MiB/s ({metrics['avg_mbps']:.2f} Mbps)\n"
        f"  Peak Speed : {metrics['peak_mib_s']:.2f} MiB/s\n"
        f"  Workers    : {metrics['initial_connections']} -> {metrics['final_connections']} "
        f"(chunk={chunk_mb:g} MiB, 429/503 retries={metrics['retries_429_503']})\n"
        "===================================================================",
        flush=True,
    )

    gh_sum = os.getenv("GITHUB_STEP_SUMMARY")
    if gh_sum:
        with open(gh_sum, "a", encoding="utf-8") as sf:
            sf.write("## High-Speed Download Benchmark Result\n\n")
            sf.write(f"- **Video:** `{stream.title}` (`{stream.quality}`)\n")
            sf.write(f"- **CDN Server:** `{cdn_host}` (`keep-alive={stream.keep_alive}`)\n")
            sf.write(f"- **File Size:** **{metrics['size_mib']:.2f} MiB**\n")
            sf.write(f"- **Elapsed Time:** **{metrics['elapsed_sec']:.2f} s**\n")
            sf.write(f"- **Average Speed:** **{metrics['avg_mib_s']:.2f} MiB/s ({metrics['avg_mbps']:.2f} Mbps)**\n")
            sf.write(f"- **Peak Speed:** **{metrics['peak_mib_s']:.2f} MiB/s**\n")
            sf.write(
                f"- **Parallel Workers:** `{metrics['initial_connections']}` "
                f"(final: `{metrics['final_connections']}`, chunk: `{chunk_mb:g} MiB`, 429/503 retries: `{metrics['retries_429_503']}`)\n"
            )
            if metrics.get("ffprobe_ok"):
                sf.write(f"- **Integrity (`ffprobe`):** VALID MP4 (`{metrics.get('video_resolution')}`, `{metrics.get('video_duration_sec')}s`)\n")
            if tune_results:
                sf.write("\n### Concurrency Auto-Tune Probe\n\n| Connections | OK | 429/503 | Burst Speed |\n|---:|---:|---:|---:|\n")
                for pr in tune_results:
                    sf.write(f"| {pr['connections']} | {pr['ok']} | {pr['throttled']} | {pr['speed_mib_s']:.2f} MiB/s |\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
