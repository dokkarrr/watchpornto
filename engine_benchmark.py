#!/usr/bin/env python3
"""Head-to-head Low -> Maximum High download engine benchmark on GitHub Actions.

Compares 8 sophisticated download libraries & engines on the exact same resolved CDN streams:
  1. requests (1x single-stream baseline)
  2. yt-dlp (native default baseline)
  3. aria2c (C++ multi-connection: 4x, 8x, 16x)
  4. curl --parallel (native C libcurl HTTP/2 multi-range: 16x, 32x)
  5. pycurl CurlMulti (C libcurl epoll event-loop in Python: 16x, 32x, 48x)
  6. httpx AsyncClient HTTP/2 (Python async HTTP/2: 16x, 32x)
  7. aiohttp + uvloop (C-loop Python async keep-alive: 16x, 32x, 64x)
  8. curl_cffi AsyncSession (libcurl-impersonate Chrome HTTP/2 + uvloop: 16x, 32x, 64x)
  9. Zero-copy os.pwrite() burst-chunk threaded engine (4x, 8x, 16x, 32x, 48x, 64x)
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlparse

from fast_watchporn_downloader import (
    DEFAULT_BENCHMARK_SITES,
    build_chunk_plan,
    download_parallel_http,
    make_session,
)
from site_extractors import ExtractedStream, USER_AGENT, extract_universal_stream


def _auto_chunk_mb(stream: ExtractedStream) -> float:
    if not stream.keep_alive:
        return 64.0
    m_la = re.search(r"[?&]la=(\d+)", stream.cdn_url)
    if m_la:
        return round(max(0.75, min(3.0, (int(m_la.group(1)) - 128) / 1024.0)), 2)
    return 3.0


def _fmt_result(
    engine: str,
    tier: str,
    conns: int,
    got_bytes: int,
    total_bytes: int,
    elapsed: float,
    complete: bool,
    retries: int = 0,
    note: str = "",
) -> dict:
    elapsed = max(elapsed, 1e-6)
    mib_s = (got_bytes / 1048576.0) / elapsed
    mbps = (got_bytes * 8.0 / 1_000_000.0) / elapsed
    status = "COMPLETE" if complete else (note or "SAMPLED")
    print(
        f"  [{tier:7s}] {engine:34s} | w={conns:2d} | {got_bytes/1048576:7.1f}/{total_bytes/1048576:6.1f} MiB "
        f"in {elapsed:5.2f}s | AVG={mib_s:7.2f} MiB/s ({mbps:7.1f} Mbps) | 429/503={retries} | {status}",
        flush=True,
    )
    return {
        "engine": engine,
        "tier": tier,
        "connections": conns,
        "ok": got_bytes > 0,
        "complete": complete,
        "size_mib": round(got_bytes / 1048576.0, 2),
        "total_mib": round(total_bytes / 1048576.0, 2),
        "elapsed_sec": round(elapsed, 2),
        "avg_mib_s": round(mib_s, 2),
        "avg_mbps": round(mbps, 1),
        "retries_429_503": retries,
        "status": status,
    }


# ---------------------------------------------------------------------------
# 1. requests 1x single-stream baseline
# ---------------------------------------------------------------------------
def bench_requests_single(stream: ExtractedStream, out_dir: Path, time_limit: float) -> dict:
    sess = make_session(4)
    hdrs = dict(stream.headers or {"Referer": stream.origin})
    out_p = out_dir / "req1x.mp4"
    t0 = time.perf_counter()
    got = 0
    timed_out = False
    try:
        with sess.get(stream.cdn_url, headers=hdrs, stream=True, timeout=(15, 30)) as r:
            r.raise_for_status()
            with out_p.open("wb") as fh:
                for blk in r.iter_content(chunk_size=256 * 1024):
                    if not blk:
                        continue
                    fh.write(blk)
                    got += len(blk)
                    if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                        timed_out = True
                        break
        elapsed = time.perf_counter() - t0
        return _fmt_result("requests (1x single)", "LOW", 1, got, stream.total_bytes, elapsed, (got == stream.total_bytes) and not timed_out, note=f"SAMPLED {time_limit:.0f}s")
    except Exception as exc:
        return _fmt_result("requests (1x single)", "LOW", 1, got, stream.total_bytes, time.perf_counter() - t0, False, note=f"ERR: {str(exc)[:35]}")
    finally:
        out_p.unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# 2. yt-dlp native 1x baseline (direct CDN URL)
# ---------------------------------------------------------------------------
def bench_ytdlp_native(stream: ExtractedStream, out_dir: Path, time_limit: float) -> dict:
    out_p = out_dir / "ytdlp_native.mp4"
    referer = (stream.headers or {}).get("Referer", stream.origin)
    cmd = [
        sys.executable, "-m", "yt_dlp",
        "--quiet", "--no-warnings", "--no-part",
        "--user-agent", USER_AGENT,
        "--referer", referer,
        "-o", str(out_p),
        stream.cdn_url,
    ]
    t0 = time.perf_counter()
    timed_out = False
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            proc.wait(timeout=time_limit if time_limit > 0 else 180)
        except subprocess.TimeoutExpired:
            timed_out = True
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except Exception:
                proc.kill()
        elapsed = time.perf_counter() - t0
        got = out_p.stat().st_size if out_p.is_file() else 0
        return _fmt_result("yt-dlp (native 1x)", "LOW", 1, got, stream.total_bytes, elapsed, (got == stream.total_bytes) and not timed_out, note=f"SAMPLED {time_limit:.0f}s")
    except Exception as exc:
        return _fmt_result("yt-dlp (native 1x)", "LOW", 1, 0, stream.total_bytes, time.perf_counter() - t0, False, note=f"ERR: {str(exc)[:35]}")
    finally:
        out_p.unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# 3. aria2c C++ multi-connection engine (4x, 8x, 16x)
# ---------------------------------------------------------------------------
def bench_aria2c(stream: ExtractedStream, out_dir: Path, conns: int, split_n: int, chunk_mb: str, tier: str, time_limit: float) -> dict:
    label = f"aria2c (-x {conns} -s {split_n} -k {chunk_mb})"
    if not shutil.which("aria2c"):
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, 0.01, False, note="aria2c not installed")
    out_p = out_dir / f"aria2c_{conns}_{split_n}.mp4"
    referer = (stream.headers or {}).get("Referer", stream.origin)
    cmd = [
        "aria2c",
        "--quiet=true",
        "--allow-overwrite=true",
        "--auto-file-renaming=false",
        "--file-allocation=none",
        "--max-connection-per-server", str(min(16, conns)),
        "--split", str(split_n),
        "--min-split-size", chunk_mb,
        "--max-tries=5",
        "--retry-wait=1",
        "--user-agent", USER_AGENT,
        "--referer", referer,
        "-d", str(out_dir),
        "-o", out_p.name,
        stream.cdn_url,
    ]
    t0 = time.perf_counter()
    timed_out = False
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            proc.wait(timeout=time_limit if time_limit > 0 else 180)
        except subprocess.TimeoutExpired:
            timed_out = True
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except Exception:
                proc.kill()
        elapsed = time.perf_counter() - t0
        aria_meta = Path(str(out_p) + ".aria2")
        complete = (not timed_out) and (proc.returncode == 0) and out_p.is_file() and (not aria_meta.exists())
        got = out_p.stat().st_size if out_p.is_file() else 0
        if not complete and aria_meta.exists():
            # For sparse/pre-written partial files, approximate via disk blocks on Linux (st_blocks * 512)
            st = out_p.stat()
            if hasattr(st, "st_blocks") and st.st_blocks > 0:
                got = min(got, st.st_blocks * 512)
        return _fmt_result(label, tier, split_n, got, stream.total_bytes, elapsed, complete, note=f"SAMPLED {time_limit:.0f}s" if timed_out else (f"EXIT {proc.returncode}" if not complete else ""))
    except Exception as exc:
        return _fmt_result(label, tier, split_n, 0, stream.total_bytes, time.perf_counter() - t0, False, note=f"ERR: {str(exc)[:35]}")
    finally:
        out_p.unlink(missing_ok=True)
        Path(str(out_p) + ".aria2").unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# 4. Native C curl --parallel (libcurl HTTP/2 multi-range chunks)
# ---------------------------------------------------------------------------
def bench_curl_parallel(stream: ExtractedStream, out_dir: Path, conns: int, chunk_mb: float, tier: str, time_limit: float) -> dict:
    label = f"curl --parallel ({conns}x, {chunk_mb:g}M)"
    if not shutil.which("curl"):
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, 0.01, False, note="curl not installed")
    tmp = Path(tempfile.mkdtemp(dir=out_dir, prefix="curlp_"))
    chunks = build_chunk_plan(stream.total_bytes, chunk_mb=chunk_mb, keep_alive=stream.keep_alive)
    referer = (stream.headers or {}).get("Referer", stream.origin)
    cfg = tmp / "curl_cfg.txt"
    lines = []
    for idx, (s, e) in enumerate(chunks):
        lines.append(f'url = "{stream.cdn_url}"')
        lines.append(f'range = "{s}-{e}"')
        lines.append(f'output = "{(tmp / f"p_{idx:05d}.bin").as_posix()}"')
        lines.append(f'user-agent = "{USER_AGENT}"')
        lines.append(f'referer = "{referer}"')
    cfg.write_text("\n".join(lines) + "\n", encoding="utf-8")

    cmd = [
        "curl", "-sS", "--parallel", "--parallel-immediate",
        "--parallel-max", str(conns),
        "--retry", "3", "--retry-delay", "1",
        "--connect-timeout", "15",
        "-K", str(cfg),
    ]
    t0 = time.perf_counter()
    timed_out = False
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            proc.wait(timeout=time_limit if time_limit > 0 else 180)
        except subprocess.TimeoutExpired:
            timed_out = True
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except Exception:
                proc.kill()
        elapsed = time.perf_counter() - t0
        got = sum(p.stat().st_size for p in tmp.glob("p_*.bin"))
        complete = (not timed_out) and (got == stream.total_bytes)
        return _fmt_result(label, tier, conns, got, stream.total_bytes, elapsed, complete, note=f"SAMPLED {time_limit:.0f}s" if timed_out else "")
    except Exception as exc:
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, time.perf_counter() - t0, False, note=f"ERR: {str(exc)[:35]}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------------------------------------------
# 5. pycurl CurlMulti (C libcurl epoll multi-handle + zero-copy os.pwrite)
# ---------------------------------------------------------------------------
def bench_pycurl_multi(stream: ExtractedStream, out_dir: Path, conns: int, chunk_mb: float, tier: str, time_limit: float) -> dict:
    label = f"pycurl CurlMulti ({conns}x, {chunk_mb:g}M)"
    try:
        import pycurl
    except ImportError:
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, 0.01, False, note="pycurl not installed")

    out_p = out_dir / f"pycurl_{conns}.mp4"
    chunks = build_chunk_plan(stream.total_bytes, chunk_mb=chunk_mb, keep_alive=stream.keep_alive)
    pending = [(s, e, 0) for s, e in chunks]
    referer = (stream.headers or {}).get("Referer", stream.origin)
    fd = os.open(str(out_p), os.O_CREAT | os.O_RDWR | os.O_TRUNC | getattr(os, "O_BINARY", 0), 0o644)
    os.ftruncate(fd, stream.total_bytes)
    has_pwrite = hasattr(os, "pwrite")

    multi = pycurl.CurlMulti()
    multi.setopt(pycurl.M_MAX_HOST_CONNECTIONS, conns)
    multi.setopt(pycurl.M_MAX_TOTAL_CONNECTIONS, conns)

    t0 = time.perf_counter()
    got = 0
    retries = 0
    timed_out = False
    active: dict[pycurl.Curl, list] = {}  # handle -> [start, end, cur_pos, attempt]

    def _spawn():
        nonlocal got
        while len(active) < conns and pending:
            s, e, att = pending.pop(0)
            c = pycurl.Curl()
            state = [s, e, s, att]
            def _write_cb(data, st=state):
                nonlocal got
                rem = st[1] - st[2] + 1
                if rem <= 0:
                    return len(data)
                if len(data) > rem:
                    data = data[:rem]
                if has_pwrite:
                    os.pwrite(fd, data, st[2])
                else:
                    os.lseek(fd, st[2], os.SEEK_SET)
                    os.write(fd, data)
                n = len(data)
                st[2] += n
                got += n
                return len(data)

            c.setopt(pycurl.URL, stream.cdn_url)
            c.setopt(pycurl.USERAGENT, USER_AGENT)
            c.setopt(pycurl.REFERER, referer)
            c.setopt(pycurl.RANGE, f"{s}-{e}")
            c.setopt(pycurl.FOLLOWLOCATION, 1)
            c.setopt(pycurl.NOSIGNAL, 1)
            c.setopt(pycurl.TCP_NODELAY, 1)
            c.setopt(pycurl.BUFFERSIZE, 512 * 1024)
            c.setopt(pycurl.CONNECTTIMEOUT, 15)
            c.setopt(pycurl.WRITEFUNCTION, _write_cb)
            active[c] = state
            multi.add_handle(c)

    try:
        _spawn()
        while active:
            if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                timed_out = True
                break
            ret, num_handles = multi.perform()
            if ret == pycurl.E_CALL_MULTI_PERFORM:
                continue
            num_q, ok_list, err_list = multi.info_read()
            for c in ok_list:
                code = c.getinfo(pycurl.RESPONSE_CODE)
                st = active.pop(c)
                multi.remove_handle(c)
                c.close()
                if code in (429, 503):
                    retries += 1
                    if st[3] < 6:
                        pending.append((st[2], st[1], st[3] + 1))
                elif st[2] <= st[1] and st[3] < 5:
                    pending.append((st[2], st[1], st[3] + 1))
            for c, errno, errmsg in err_list:
                st = active.pop(c)
                multi.remove_handle(c)
                c.close()
                if st[3] < 5:
                    pending.append((st[2], st[1], st[3] + 1))
            _spawn()
            if active:
                multi.select(0.05)
    finally:
        for c in list(active):
            try:
                multi.remove_handle(c)
                c.close()
            except Exception:
                pass
        multi.close()
        os.close(fd)
        out_p.unlink(missing_ok=True)

    elapsed = time.perf_counter() - t0
    return _fmt_result(label, tier, conns, got, stream.total_bytes, elapsed, (got == stream.total_bytes) and not timed_out, retries=retries, note=f"SAMPLED {time_limit:.0f}s" if timed_out else "")


# ---------------------------------------------------------------------------
# 6. aiohttp + uvloop (C-loop async HTTP/1.1 keep-alive + os.pwrite)
# ---------------------------------------------------------------------------
def bench_aiohttp(stream: ExtractedStream, out_dir: Path, conns: int, chunk_mb: float, tier: str, time_limit: float) -> dict:
    label = f"aiohttp+uvloop ({conns}x, {chunk_mb:g}M)"
    try:
        import aiohttp
    except ImportError:
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, 0.01, False, note="aiohttp not installed")

    out_p = out_dir / f"aiohttp_{conns}.mp4"
    chunks = build_chunk_plan(stream.total_bytes, chunk_mb=chunk_mb, keep_alive=stream.keep_alive)
    hdrs_base = dict(stream.headers or {"Referer": stream.origin})
    hdrs_base.setdefault("User-Agent", USER_AGENT)

    async def _run():
        fd = os.open(str(out_p), os.O_CREAT | os.O_RDWR | os.O_TRUNC | getattr(os, "O_BINARY", 0), 0o644)
        os.ftruncate(fd, stream.total_bytes)
        has_pwrite = hasattr(os, "pwrite")
        q: asyncio.Queue[tuple[int, int, int]] = asyncio.Queue()
        for s, e in chunks:
            q.put_nowait((s, e, 0))
        got = 0
        retries = 0
        stop = False
        t0 = time.perf_counter()

        connector = aiohttp.TCPConnector(limit=conns, limit_per_host=conns, ttl_dns_cache=300, enable_cleanup_closed=True)
        timeout = aiohttp.ClientTimeout(total=None, connect=15, sock_read=30)
        async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=hdrs_base) as sess:
            async def worker():
                nonlocal got, retries, stop
                while not stop:
                    try:
                        s, e, att = q.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    cur = s
                    if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                        stop = True
                        return
                    try:
                        async with sess.get(stream.cdn_url, headers={"Range": f"bytes={cur}-{e}"}) as r:
                            if r.status in (429, 503):
                                retries += 1
                                if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                                    stop = True
                                    return
                                if att < 4:
                                    await asyncio.sleep(min(2.0, 0.4 * (att + 1)))
                                    q.put_nowait((cur, e, att + 1))
                                continue
                            if r.status not in (200, 206):
                                continue
                            async for blk in r.content.iter_chunked(256 * 1024):
                                if stop:
                                    break
                                rem = e - cur + 1
                                if len(blk) > rem:
                                    blk = blk[:rem]
                                if has_pwrite:
                                    os.pwrite(fd, blk, cur)
                                else:
                                    os.lseek(fd, cur, os.SEEK_SET)
                                    os.write(fd, blk)
                                n = len(blk)
                                cur += n
                                got += n
                                if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                                    stop = True
                                    break
                                if cur > e:
                                    break
                            if not stop and cur <= e and att < 6:
                                q.put_nowait((cur, e, att + 1))
                    except Exception:
                        if not stop and att < 5:
                            await asyncio.sleep(0.3)
                            q.put_nowait((cur, e, att + 1))

            await asyncio.gather(*(worker() for _ in range(conns)))
        os.close(fd)
        return got, retries, time.perf_counter() - t0, stop

    try:
        try:
            import uvloop
            uvloop.install()
        except Exception:
            pass
        got, retries, elapsed, timed_out = asyncio.run(_run())
        return _fmt_result(label, tier, conns, got, stream.total_bytes, elapsed, (got == stream.total_bytes) and not timed_out, retries=retries, note=f"SAMPLED {time_limit:.0f}s" if timed_out else "")
    except Exception as exc:
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, 0.01, False, note=f"ERR: {str(exc)[:35]}")
    finally:
        out_p.unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# 7. httpx AsyncClient HTTP/2
# ---------------------------------------------------------------------------
def bench_httpx(stream: ExtractedStream, out_dir: Path, conns: int, chunk_mb: float, tier: str, time_limit: float) -> dict:
    label = f"httpx HTTP/2 ({conns}x, {chunk_mb:g}M)"
    try:
        import httpx
    except ImportError:
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, 0.01, False, note="httpx not installed")

    out_p = out_dir / f"httpx_{conns}.mp4"
    chunks = build_chunk_plan(stream.total_bytes, chunk_mb=chunk_mb, keep_alive=stream.keep_alive)
    hdrs_base = dict(stream.headers or {"Referer": stream.origin})
    hdrs_base.setdefault("User-Agent", USER_AGENT)

    async def _run():
        fd = os.open(str(out_p), os.O_CREAT | os.O_RDWR | os.O_TRUNC | getattr(os, "O_BINARY", 0), 0o644)
        os.ftruncate(fd, stream.total_bytes)
        has_pwrite = hasattr(os, "pwrite")
        q: asyncio.Queue[tuple[int, int, int]] = asyncio.Queue()
        for s, e in chunks:
            q.put_nowait((s, e, 0))
        got = 0
        retries = 0
        stop = False
        t0 = time.perf_counter()

        limits = httpx.Limits(max_connections=conns, max_keepalive_connections=conns)
        async with httpx.AsyncClient(http2=True, limits=limits, headers=hdrs_base, timeout=30.0, follow_redirects=True) as client:
            async def worker():
                nonlocal got, retries, stop
                while not stop:
                    try:
                        s, e, att = q.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    cur = s
                    if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                        stop = True
                        return
                    try:
                        async with client.stream("GET", stream.cdn_url, headers={"Range": f"bytes={cur}-{e}"}) as r:
                            if r.status_code in (429, 503):
                                retries += 1
                                if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                                    stop = True
                                    return
                                if att < 4:
                                    await asyncio.sleep(min(2.0, 0.4 * (att + 1)))
                                    q.put_nowait((cur, e, att + 1))
                                continue
                            if r.status_code not in (200, 206):
                                continue
                            async for blk in r.aiter_bytes(chunk_size=256 * 1024):
                                if stop:
                                    break
                                rem = e - cur + 1
                                if len(blk) > rem:
                                    blk = blk[:rem]
                                if has_pwrite:
                                    os.pwrite(fd, blk, cur)
                                else:
                                    os.lseek(fd, cur, os.SEEK_SET)
                                    os.write(fd, blk)
                                n = len(blk)
                                cur += n
                                got += n
                                if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                                    stop = True
                                    break
                                if cur > e:
                                    break
                            if not stop and cur <= e and att < 6:
                                q.put_nowait((cur, e, att + 1))
                    except Exception:
                        if not stop and att < 5:
                            await asyncio.sleep(0.3)
                            q.put_nowait((cur, e, att + 1))

            await asyncio.gather(*(worker() for _ in range(conns)))
        os.close(fd)
        return got, retries, time.perf_counter() - t0, stop

    try:
        got, retries, elapsed, timed_out = asyncio.run(_run())
        return _fmt_result(label, tier, conns, got, stream.total_bytes, elapsed, (got == stream.total_bytes) and not timed_out, retries=retries, note=f"SAMPLED {time_limit:.0f}s" if timed_out else "")
    except Exception as exc:
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, 0.01, False, note=f"ERR: {str(exc)[:35]}")
    finally:
        out_p.unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# 8. curl_cffi AsyncSession (libcurl-impersonate Chrome HTTP/2 + os.pwrite)
# ---------------------------------------------------------------------------
def bench_curl_cffi_async(stream: ExtractedStream, out_dir: Path, conns: int, chunk_mb: float, tier: str, time_limit: float) -> dict:
    label = f"curl_cffi async ({conns}x, {chunk_mb:g}M)"
    try:
        from curl_cffi.requests import AsyncSession
    except ImportError:
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, 0.01, False, note="curl_cffi not installed")

    out_p = out_dir / f"curlcffi_{conns}.mp4"
    chunks = build_chunk_plan(stream.total_bytes, chunk_mb=chunk_mb, keep_alive=stream.keep_alive)
    hdrs_base = {"Referer": (stream.headers or {}).get("Referer", stream.origin)}

    async def _run():
        fd = os.open(str(out_p), os.O_CREAT | os.O_RDWR | os.O_TRUNC | getattr(os, "O_BINARY", 0), 0o644)
        os.ftruncate(fd, stream.total_bytes)
        has_pwrite = hasattr(os, "pwrite")
        q: asyncio.Queue[tuple[int, int, int]] = asyncio.Queue()
        for s, e in chunks:
            q.put_nowait((s, e, 0))
        got = 0
        retries = 0
        stop = False
        t0 = time.perf_counter()

        async with AsyncSession(impersonate="chrome", max_clients=conns, timeout=30) as sess:
            async def worker():
                nonlocal got, retries, stop
                while not stop:
                    try:
                        s, e, att = q.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    cur = s
                    if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                        stop = True
                        return
                    try:
                        r = await sess.get(stream.cdn_url, headers={**hdrs_base, "Range": f"bytes={cur}-{e}"}, stream=True)
                        try:
                            if r.status_code in (429, 503):
                                retries += 1
                                if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                                    stop = True
                                    return
                                if att < 4:
                                    await asyncio.sleep(min(2.0, 0.4 * (att + 1)))
                                    q.put_nowait((cur, e, att + 1))
                                continue
                            if r.status_code not in (200, 206):
                                continue
                            async for blk in r.aiter_content():
                                if stop:
                                    break
                                if not blk:
                                    continue
                                rem = e - cur + 1
                                if len(blk) > rem:
                                    blk = blk[:rem]
                                if has_pwrite:
                                    os.pwrite(fd, blk, cur)
                                else:
                                    os.lseek(fd, cur, os.SEEK_SET)
                                    os.write(fd, blk)
                                n = len(blk)
                                cur += n
                                got += n
                                if time_limit > 0 and (time.perf_counter() - t0) >= time_limit:
                                    stop = True
                                    break
                                if cur > e:
                                    break
                            if not stop and cur <= e and att < 6:
                                q.put_nowait((cur, e, att + 1))
                        finally:
                            await r.aclose()
                    except Exception:
                        if not stop and att < 5:
                            await asyncio.sleep(0.3)
                            q.put_nowait((cur, e, att + 1))

            await asyncio.gather(*(worker() for _ in range(conns)))
        os.close(fd)
        return got, retries, time.perf_counter() - t0, stop

    try:
        got, retries, elapsed, timed_out = asyncio.run(_run())
        return _fmt_result(label, tier, conns, got, stream.total_bytes, elapsed, (got == stream.total_bytes) and not timed_out, retries=retries, note=f"SAMPLED {time_limit:.0f}s" if timed_out else "")
    except Exception as exc:
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, 0.01, False, note=f"ERR: {str(exc)[:35]}")
    finally:
        out_p.unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# 9. Our threaded requests + os.pwrite burst engine (Low -> Max sweep)
# ---------------------------------------------------------------------------
def bench_pwrite_threaded(stream: ExtractedStream, out_dir: Path, conns: int, chunk_mb: float, tier: str, time_limit: float) -> dict:
    label = f"requests+pwrite ({conns}x, {chunk_mb:g}M)"
    out_p = out_dir / f"pwrite_{conns}.mp4"
    sess = make_session(max(64, conns * 2))
    try:
        # Suppress verbose per-2s progress inside comparison sweep
        m = download_parallel_http(
            sess=sess, stream=stream, out_path=out_p,
            connections=conns, chunk_mb=chunk_mb, time_limit_sec=time_limit,
        )
        return _fmt_result(label, tier, conns, m["bytes"], stream.total_bytes, m["elapsed_sec"], m["complete"], retries=m["retries_429_503"], note=f"SAMPLED {time_limit:.0f}s" if not m["complete"] else "")
    except Exception as exc:
        return _fmt_result(label, tier, conns, 0, stream.total_bytes, 0.01, False, note=f"ERR: {str(exc)[:35]}")
    finally:
        out_p.unlink(missing_ok=True)


def run_suite_for_site(site_label: str, url: str, out_dir: Path, time_limit: float) -> dict:
    print(f"\n{'=' * 100}\nSITE ENGINE BENCHMARK: {site_label} -> {url}\n{'=' * 100}", flush=True)
    sess = make_session(32)
    stream = extract_universal_stream(sess, url, wanted_quality="best")
    if stream.protocol != "http":
        raise RuntimeError(f"Engine suite requires HTTP-MP4 stream (got {stream.protocol})")
    chunk_mb = _auto_chunk_mb(stream)
    cdn_host = urlparse(stream.cdn_url).netloc
    print(
        f"[+] Stream: {stream.title} ({stream.quality}) | CDN: {cdn_host} | "
        f"Size: {stream.total_bytes/1048576:.2f} MiB | keep-alive={stream.keep_alive} | auto_chunk={chunk_mb:g} MiB\n",
        flush=True,
    )

    rows: list[dict] = []
    # LOW (1x baselines)
    rows.append(bench_requests_single(stream, out_dir, min(time_limit, 20.0)))
    rows.append(bench_ytdlp_native(stream, out_dir, min(time_limit, 20.0)))

    # LOW-MID (4x - 8x: aria2c vs pwrite)
    rows.append(bench_aria2c(stream, out_dir, 4, 4, "1M", "LOW-MID", time_limit))
    rows.append(bench_pwrite_threaded(stream, out_dir, 4, chunk_mb, "LOW-MID", time_limit))
    rows.append(bench_aria2c(stream, out_dir, 8, 8, "1M", "MID", time_limit))
    rows.append(bench_pwrite_threaded(stream, out_dir, 8, chunk_mb, "MID", time_limit))

    # HIGH (16x: aria2c max vs curl vs pycurl vs httpx vs aiohttp vs curl_cffi vs pwrite)
    rows.append(bench_aria2c(stream, out_dir, 16, 16, "1M", "HIGH", time_limit))
    rows.append(bench_aria2c(stream, out_dir, 16, 32, "1M", "HIGH", time_limit))
    rows.append(bench_curl_parallel(stream, out_dir, 16, chunk_mb, "HIGH", time_limit))
    rows.append(bench_pycurl_multi(stream, out_dir, 16, chunk_mb, "HIGH", time_limit))
    rows.append(bench_httpx(stream, out_dir, 16, chunk_mb, "HIGH", time_limit))
    rows.append(bench_aiohttp(stream, out_dir, 16, chunk_mb, "HIGH", time_limit))
    rows.append(bench_curl_cffi_async(stream, out_dir, 16, chunk_mb, "HIGH", time_limit))
    rows.append(bench_pwrite_threaded(stream, out_dir, 16, chunk_mb, "HIGH", time_limit))

    # MAX HIGH (32x - 64x across async / C / threaded engines)
    rows.append(bench_curl_parallel(stream, out_dir, 32, chunk_mb, "MAX", time_limit))
    rows.append(bench_pycurl_multi(stream, out_dir, 32, chunk_mb, "MAX", time_limit))
    rows.append(bench_httpx(stream, out_dir, 32, chunk_mb, "MAX", time_limit))
    rows.append(bench_aiohttp(stream, out_dir, 32, chunk_mb, "MAX", time_limit))
    rows.append(bench_curl_cffi_async(stream, out_dir, 32, chunk_mb, "MAX", time_limit))
    rows.append(bench_pwrite_threaded(stream, out_dir, 32, chunk_mb, "MAX", time_limit))

    if stream.keep_alive:
        rows.append(bench_pycurl_multi(stream, out_dir, 48, chunk_mb, "ULTRA", time_limit))
        rows.append(bench_aiohttp(stream, out_dir, 64, chunk_mb, "ULTRA", time_limit))
        rows.append(bench_curl_cffi_async(stream, out_dir, 64, chunk_mb, "ULTRA", time_limit))
        rows.append(bench_pwrite_threaded(stream, out_dir, 48, chunk_mb, "ULTRA", time_limit))

    ranked = sorted(rows, key=lambda r: r["avg_mib_s"], reverse=True)
    print(f"\n--- RANKED WINNERS FOR {site_label} (FASTEST -> SLOWEST) ---")
    for i, r in enumerate(ranked, 1):
        print(f"  #{i:2d} | {r['tier']:7s} | {r['engine']:34s} | {r['avg_mib_s']:7.2f} MiB/s ({r['avg_mbps']:7.1f} Mbps) | {r['elapsed_sec']:5.2f}s | {r['status']}")

    return {
        "site": site_label,
        "url": url,
        "cdn_host": cdn_host,
        "size_mib": round(stream.total_bytes / 1048576.0, 2),
        "keep_alive": stream.keep_alive,
        "chunk_mb": chunk_mb,
        "results_low_to_high": rows,
        "results_ranked": ranked,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Low -> Maximum High multi-engine download benchmark")
    ap.add_argument("--sites", default="4kporno.xxx,eporner.com,fullvideosporn.com", help="Comma-separated sites to test")
    ap.add_argument("--url", default="", help="Optional single custom URL (overrides --sites)")
    ap.add_argument("--time-limit", type=float, default=30.0, help="Max seconds per engine run (default: 30s)")
    ap.add_argument("--json-out", type=Path, default=Path("engine_benchmark.json"))
    args = ap.parse_args()

    out_dir = Path("downloads_bench")
    out_dir.mkdir(parents=True, exist_ok=True)
    all_reports: list[dict] = []

    try:
        if args.url.strip():
            targets = [(urlparse(args.url).netloc.removeprefix("www."), args.url.strip())]
        else:
            sel = [x.strip().lower() for x in args.sites.split(",") if x.strip()]
            targets = [(k, v) for k, v in DEFAULT_BENCHMARK_SITES.items() if any(s in k.lower() for s in sel)]

        for site_name, site_url in targets:
            try:
                all_reports.append(run_suite_for_site(site_name, site_url, out_dir, args.time_limit))
            except Exception as exc:
                print(f"[ERR] Suite failed for {site_name}: {exc}", flush=True)
                all_reports.append({"site": site_name, "url": site_url, "error": str(exc)})
    finally:
        shutil.rmtree(out_dir, ignore_errors=True)

    args.json_out.write_text(json.dumps(all_reports, indent=2, ensure_ascii=False), encoding="utf-8")

    gh_sum = os.getenv("GITHUB_STEP_SUMMARY")
    if gh_sum:
        with open(gh_sum, "a", encoding="utf-8") as sf:
            sf.write("# Multi-Engine Download Benchmark (Low → Maximum High)\n\n")
            for rep in all_reports:
                sf.write(f"## `{rep['site']}` — `{rep.get('cdn_host', '')}` ({rep.get('size_mib', 0)} MiB)\n\n")
                if rep.get("error"):
                    sf.write(f"- Error: `{rep['error']}`\n\n")
                    continue
                sf.write("| Rank | Tier | Engine / Library | Workers | Avg Speed | Elapsed | Downloaded | 429/503 | Status |\n")
                sf.write("|---:|---|---|---:|---:|---:|---:|---:|---|\n")
                for i, r in enumerate(rep["results_ranked"], 1):
                    sf.write(
                        f"| {i} | `{r['tier']}` | `{r['engine']}` | {r['connections']} | "
                        f"**{r['avg_mib_s']:.2f} MiB/s** ({r['avg_mbps']:.0f} Mbps) | {r['elapsed_sec']:.2f}s | "
                        f"{r['size_mib']:.1f} MiB | {r['retries_429_503']} | {r['status']} |\n"
                    )
                sf.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
