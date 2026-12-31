#!/usr/bin/env python3
"""Universal fast stream extractor for all 12 benchmark sites:
4kporno.xxx, freepornvideos.xxx, fpo.xxx, watchporn.to, porntrex.com, xmegadrive.com,
xozilla.com, eporner.com, fullvideosporn.com, pornhd3x.tv, xxvideoss.org, pornhoarder.gd.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import html as html_lib
import json
import random
import re
import string
from urllib.parse import urljoin, urlparse, urlunparse
import requests

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def origin_of(url: str) -> str:
    p = urlparse(url)
    return f"{p.scheme}://{p.netloc}/" if p.scheme and p.netloc else url


def quality_rank(label: str, url: str = "") -> int:
    text = f"{label} {url}".lower()
    for q in (2160, 1440, 1080, 720, 480, 360, 240):
        if f"{q}p" in text or f"_{q}" in text or f"{q}m" in text:
            return q
    if "4k" in text or "uhd" in text:
        return 2160
    if "vhq" in text or "fhd" in text:
        return 1080
    if "hq" in text or "hd" in text:
        return 720
    if "lq" in text:
        return 360
    return 500


def kvs_decode_url(video_url: str, license_code: str) -> str:
    """Exact KVS 'function/0/<url>' license_code hash unshuffler."""
    if not video_url.startswith("function/0/"):
        return video_url
    url = video_url[len("function/0/") :]
    parts = url.split("/")
    if len(parts) < 6 or not license_code:
        return url
    hash_str = parts[5]
    if len(hash_str) < 32:
        return url

    lc = re.sub(r"[^1-9]", "1", license_code.replace("$", ""))
    if len(lc) < 16:
        return url
    half = len(lc) // 2
    n = int(lc[:half]) + int(lc[half:])
    digits = [int(ch) for ch in str(n)]
    shifts = [digits[i % len(digits)] for i in range(16)]

    chars = list(hash_str[:32])
    tail = hash_str[32:]
    indices = []
    for i in range(32):
        acc = i
        for j in range(i, 32):
            acc += shifts[j % len(shifts)]
        indices.append(acc % 32)
    for i in range(31, -1, -1):
        j = indices[i]
        chars[i], chars[j] = chars[j], chars[i]
    parts[5] = "".join(chars) + tail
    return "/".join(parts)


def unpack_packer_js(text: str) -> str:
    """Unpack Dean Edwards eval(function(p,a,c,k,e,d)...) blocks."""
    alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
    out: list[str] = []
    pat = re.compile(
        r"eval\(function\(p,a,c,k,e,[dr]\)\{.*?\}\('(.*?)',(\d+),(\d+),'(.*?)'\.split\('\|'\)",
        re.S,
    )
    for m in pat.finditer(text):
        payload, radix, symtab = m.group(1), int(m.group(2)), m.group(4).split("|")

        def _rep(match: re.Match) -> str:
            w = match.group(0)
            try:
                idx = 0
                for ch in w:
                    idx = idx * radix + alphabet.index(ch)
                if idx < len(symtab) and symtab[idx]:
                    return symtab[idx]
            except ValueError:
                pass
            return w

        out.append(re.sub(r"\b\w+\b", _rep, payload))
    return "\n".join(out)


@dataclass
class ExtractedStream:
    page_url: str
    origin: str
    title: str
    quality: str
    source_url: str
    cdn_url: str
    protocol: str  # "http" or "hls"
    total_bytes: int
    accept_ranges: bool
    server_header: str
    keep_alive: bool
    headers: dict[str, str] = field(default_factory=dict)


def _extract_title(html: str, fallback: str = "video") -> str:
    for pat in (
        r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)["\']',
        r"<title[^>]*>(.*?)</title>",
    ):
        m = re.search(pat, html, re.I | re.S)
        if m and m.group(1).strip():
            t = html_lib.unescape(re.sub(r"\s+", " ", m.group(1)).strip())
            t = re.sub(
                r"\s*[-|]\s*(?:watchporn\.to|4kporno\.xxx|fpo\.xxx|freepornvideos\.xxx|eporner|porntrex|xozilla|xmegadrive|pornhd3x|pornhoarder).*$",
                "",
                t,
                flags=re.I,
            ).strip()
            if t:
                return t
    return fallback


def _probe_http_stream(
    sess: requests.Session,
    page_url: str,
    title: str,
    quality: str,
    src_url: str,
    extra_headers: dict[str, str] | None = None,
) -> ExtractedStream:
    origin = origin_of(page_url)
    hdrs = {"User-Agent": USER_AGENT, "Referer": page_url}
    if extra_headers:
        hdrs.update(extra_headers)

    if ".m3u8" in src_url.lower():
        return ExtractedStream(
            page_url=page_url,
            origin=origin,
            title=title,
            quality=quality,
            source_url=src_url,
            cdn_url=src_url,
            protocol="hls",
            total_bytes=0,
            accept_ranges=False,
            server_header="hls",
            keep_alive=True,
            headers=hdrs,
        )

    probe_hdrs = {**hdrs, "Range": "bytes=0-0"}
    probe = sess.get(src_url, headers=probe_hdrs, timeout=25, stream=True)
    probe.raise_for_status()
    cdn_url = probe.url
    ctype = probe.headers.get("Content-Type", "").lower()
    if "mpegurl" in ctype or ".m3u8" in cdn_url.lower():
        probe.close()
        return ExtractedStream(
            page_url=page_url,
            origin=origin,
            title=title,
            quality=quality,
            source_url=src_url,
            cdn_url=cdn_url,
            protocol="hls",
            total_bytes=0,
            accept_ranges=False,
            server_header=probe.headers.get("Server", "hls"),
            keep_alive=probe.headers.get("Connection", "").lower() != "close",
            headers=hdrs,
        )

    cr = probe.headers.get("Content-Range", "")
    m_cr = re.search(r"/(\d+)$", cr)
    if m_cr:
        total_bytes = int(m_cr.group(1))
        accept_ranges = True
    else:
        total_bytes = int(probe.headers.get("Content-Length") or 0)
        accept_ranges = probe.headers.get("Accept-Ranges", "").lower() == "bytes"
    server_hdr = probe.headers.get("Server", "unknown")
    keep_alive = probe.headers.get("Connection", "").lower() != "close"
    probe.close()

    if total_bytes <= 0:
        raise RuntimeError(f"Could not determine Content-Length from CDN ({cdn_url})")

    return ExtractedStream(
        page_url=page_url,
        origin=origin,
        title=title,
        quality=quality,
        source_url=src_url,
        cdn_url=cdn_url,
        protocol="http",
        total_bytes=total_bytes,
        accept_ranges=accept_ranges,
        server_header=server_hdr,
        keep_alive=keep_alive,
        headers=hdrs,
    )


def _select_candidate(
    candidates: list[tuple[int, int, str, str, dict[str, str]]],
    wanted_quality: str = "best",
) -> tuple[int, int, str, str, dict[str, str]]:
    """Each item is (quality_num, is_http_mp4_flag, label, url, headers).
    Prefer highest resolution, and at equal resolution prefer direct HTTP MP4 (1) over HLS (0).
    """
    candidates.sort(key=lambda x: (x[0], x[1]), reverse=True)
    wq = wanted_quality.strip().lower()
    if wq and wq != "best":
        for c in candidates:
            if wq in f"{c[0]}p {c[2]} {c[3]}".lower():
                return c
    return candidates[0]


def _extract_pornhd3x(sess: requests.Session, page_url: str, wanted_quality: str) -> ExtractedStream:
    cookie_seed = (
        "n1sqcua67bcq9826avrbi6m49vd7shxkn985mhodk06twz87wwxtp3dqiicks2df"
        "yud213k6ygiomq01s94e4tr9v0k887bkyud213k6ygiomq01s94e4tr9v0k887bk"
        "qocxzw39esdyfhvtkpzq9n4e7at4kc6k8sxom08bl4dukp16h09oplu7zov4m5f8"
    )
    md5_salt = "98126avrbi6m49vd7shxkn985"
    r = sess.get(page_url, headers={"Accept-Language": "en-US,en;q=0.9"}, timeout=25)
    r.raise_for_status()
    html = r.text
    title = _extract_title(html, "pornhd3x_video")

    ep_ids = list(dict.fromkeys(re.findall(r'episode-id=["\']([^"\']+)["\']', html)))
    if not ep_ids:
        m_u = re.search(r'id=["\']uuid["\'][^>]+value=["\']([^"\']+)["\']', html)
        if m_u:
            ep_ids = [m_u.group(1)]
    if not ep_ids:
        raise RuntimeError("Could not find episode ID on pornhd3x")

    parsed = urlparse(page_url)
    origin = f"{parsed.scheme}://{parsed.netloc}"
    cands: list[tuple[int, int, str, str, dict[str, str]]] = []
    for ep_id in ep_ids:
        token = "".join(random.choices(string.ascii_lowercase + string.digits, k=6))
        cookie_name = cookie_seed[13:37] + ep_id + cookie_seed[40:64]
        sess.cookies.set(cookie_name, token, domain=parsed.netloc)
        digest = hashlib.md5((ep_id + token + md5_salt).encode()).hexdigest()
        api_url = f"{origin}/ajax/get_sources/{ep_id}/{digest}?count=1&mobile=0"
        dr = sess.get(
            api_url,
            headers={"Referer": page_url, "X-Requested-With": "XMLHttpRequest"},
            timeout=25,
        )
        if dr.status_code != 200:
            continue
        data = dr.json()
        for item in data.get("playlist") or []:
            for src in item.get("sources") or []:
                fu = str(src.get("file") or "").strip()
                if not fu:
                    continue
                lbl = str(src.get("label") or "")
                q = quality_rank(lbl, fu)
                is_mp4 = 0 if ".m3u8" in fu.lower() else 1
                cands.append((q, is_mp4, lbl or f"{q}p", fu, {"Referer": f"{origin}/"}))
        if cands:
            break
    if not cands:
        raise RuntimeError("No playable streams returned by pornhd3x")
    q_num, _, q_lbl, src_u, hdrs = _select_candidate(cands, wanted_quality)
    print(f"[+] [pornhd3x] Extracted {len(cands)} stream(s); selected: {q_num}p ({q_lbl})", flush=True)
    return _probe_http_stream(sess, page_url, title, f"{q_num}p", src_u, hdrs)


def _extract_fullvideosporn(sess: requests.Session, page_url: str, wanted_quality: str) -> ExtractedStream:
    from yt_dlp.extractor.txxx import decode_base64 as txxx_decode_base64

    m = re.search(r"/(?:[a-z]{2}/)?videos?/(\d+)", page_url)
    if not m:
        raise RuntimeError(f"Could not parse video ID from {page_url}")
    vid = m.group(1)
    host = urlparse(page_url).netloc
    origin = f"https://{host}"
    page_r = sess.get(page_url, timeout=25)
    title = _extract_title(page_r.text, f"fullvideosporn_{vid}") if page_r.status_code == 200 else f"fullvideosporn_{vid}"

    api_r = sess.get(
        f"{origin}/api/videofile.php?video_id={vid}&lifetime=8640000",
        headers={"Referer": page_url},
        timeout=25,
    )
    api_r.raise_for_status()
    items = api_r.json()
    cands: list[tuple[int, int, str, str, dict[str, str]]] = []
    for idx, it in enumerate(items or []):
        enc = it.get("video_url")
        if not enc:
            continue
        raw_u = txxx_decode_base64(enc)
        full_u = urljoin(origin, raw_u)
        lbl = str(it.get("format") or f"fmt_{idx}").replace(".mp4", "").lstrip("_")
        q = quality_rank(lbl, full_u)
        cands.append((q, 1, lbl, full_u, {"Referer": f"{origin}/"}))
    if not cands:
        raise RuntimeError("No playable formats returned by fullvideosporn API")
    q_num, _, q_lbl, src_u, hdrs = _select_candidate(cands, wanted_quality)
    print(f"[+] [txxx/fullvideosporn] Extracted {len(cands)} stream(s); selected: {q_num}p ({q_lbl})", flush=True)
    return _probe_http_stream(sess, page_url, title, f"{q_num}p", src_u, hdrs)


def _extract_embed_media(sess: requests.Session, embed_url: str, referer: str, depth: int = 0) -> list[tuple[int, int, str, str, dict[str, str]]]:
    if depth > 2:
        return []
    r = sess.get(embed_url, headers={"Referer": referer}, timeout=25)
    if r.status_code != 200:
        return []
    html = r.text
    emb_origin = origin_of(r.url)
    hdrs = {"Referer": emb_origin, "Origin": emb_origin.rstrip("/")}

    # Follow JS mirror redirects (e.g. VOE / stream.pornflicks.tv: var MIRROR = 'https://...')
    m_mir = re.search(r"""(?:MIRROR|window\.location\.href)\s*=\s*['"](https?://[^'"]+)['"]""", html)
    if m_mir and m_mir.group(1) != r.url:
        sub = _extract_embed_media(sess, m_mir.group(1), r.url, depth + 1)
        if sub:
            return sub

    # DoodStream / my3cloud pass_md5 resolver
    m_dood = re.search(r"""['"](/pass_md5/[^'"]+)['"]""", html)
    if m_dood:
        m_tok = re.search(r"""\?token=([A-Za-z0-9_-]+)""", html)
        pass_url = urljoin(emb_origin, m_dood.group(1))
        pr = sess.get(pass_url, headers={"Referer": r.url}, timeout=20)
        if pr.status_code == 200 and pr.text.strip().startswith("http"):
            rnd = "".join(random.choices(string.ascii_letters + string.digits, k=10))
            tok = m_tok.group(1) if m_tok else m_dood.group(1).rstrip("/").split("/")[-1]
            final_mp4 = f"{pr.text.strip()}{rnd}?token={tok}&expiry={int(random.random() * 1000000 + 1700000000000)}"
            return [(720, 1, "dood-mp4", final_mp4, {"Referer": emb_origin})]

    blob = unpack_packer_js(html) + "\n" + html
    cands: list[tuple[int, int, str, str, dict[str, str]]] = []
    seen: set[str] = set()
    for mu in re.findall(r"https?://[^\s\"'<>\\]+(?:\.mp4|\.m3u8)[^\s\"'<>\\]*", blob, re.I):
        mu = html_lib.unescape(mu.replace("\\/", "/"))
        if mu in seen or "/preview" in mu.lower():
            continue
        seen.add(mu)
        is_mp4 = 0 if ".m3u8" in mu.lower() else 1
        q = quality_rank("", mu)
        cands.append((q, is_mp4, "mp4" if is_mp4 else "hls", mu, hdrs))
    return cands


def _extract_xxvideoss(sess: requests.Session, page_url: str, wanted_quality: str) -> ExtractedStream:
    r = sess.get(page_url, headers={"Accept-Language": "en-US,en;q=0.9"}, timeout=25)
    r.raise_for_status()
    title = _extract_title(r.text, "xxvideoss_video")
    iframes = re.findall(r'<iframe[^>]+src=["\']([^"\']+)["\']', r.text, re.I)
    cands: list[tuple[int, int, str, str, dict[str, str]]] = []
    for emb in iframes:
        if not emb.startswith("http"):
            continue
        cands.extend(_extract_embed_media(sess, emb, page_url))
        if cands:
            break
    if not cands:
        raise RuntimeError("No playable streams found in xxvideoss.org embeds")
    q_num, _, q_lbl, src_u, hdrs = _select_candidate(cands, wanted_quality)
    print(f"[+] [xxvideoss] Extracted {len(cands)} stream(s); selected: {q_num}p ({q_lbl})", flush=True)
    return _probe_http_stream(sess, page_url, title, f"{q_num}p", src_u, hdrs)


def _extract_pornhoarder(sess: requests.Session, page_url: str, wanted_quality: str) -> ExtractedStream:
    parsed = urlparse(page_url)
    if parsed.netloc.lower().replace("www.", "") in ("pornhoarder.tv", "pornhoarder.st"):
        page_url = urlunparse(parsed._replace(netloc="pornhoarder.gd"))
    r = sess.get(page_url, headers={"Accept-Language": "en-US,en;q=0.9"}, timeout=25)
    r.raise_for_status()
    title = _extract_title(r.text, "pornhoarder_video")
    m = re.search(r'(?:<iframe[^>]+src=["\']|"embedUrl"\s*:\s*")(https?://[^"\']+player\.php\?[^"\']+)', r.text, re.I)
    if not m:
        raise RuntimeError("player.php URL not found on pornhoarder")
    player_url = m.group(1).replace("\\/", "/")
    pp = urlparse(player_url)
    pr = sess.post(
        player_url,
        data="play=",
        headers={
            "Referer": page_url,
            "Origin": f"{pp.scheme}://{pp.netloc}",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        timeout=25,
    )
    pr.raise_for_status()
    embed_url = ""
    for im in re.finditer(r'<iframe[^>]+src=["\'](https?://[^"\']+)["\']', pr.text, re.I):
        if "player.php" not in im.group(1):
            embed_url = im.group(1)
            break
    if not embed_url:
        raise RuntimeError("No embed iframe returned by pornhoarder player.php")
    # Try direct packed-JS embed extraction first, then yt-dlp on the resolved embed URL
    cands = _extract_embed_media(sess, embed_url, player_url)
    if cands:
        q_num, _, q_lbl, src_u, hdrs = _select_candidate(cands, wanted_quality)
        print(f"[+] [pornhoarder] Resolved embed {urlparse(embed_url).netloc} -> {q_num}p ({q_lbl})", flush=True)
        return _probe_http_stream(sess, page_url, title, f"{q_num}p", src_u, hdrs)
    return _extract_via_ytdlp(sess, embed_url, wanted_quality, override_title=title, orig_page_url=page_url)


def _extract_native_html_kvs(sess: requests.Session, page_url: str, wanted_quality: str) -> ExtractedStream:
    origin = origin_of(page_url)
    resp = sess.get(page_url, headers={"Referer": origin}, timeout=25)
    resp.raise_for_status()
    html = resp.text
    title = _extract_title(html, "video")

    lc_m = re.search(r"license_code\s*:\s*['\"]([^'\"]+)['\"]", html)
    license_code = lc_m.group(1) if lc_m else ""

    cands: list[tuple[int, int, str, str, dict[str, str]]] = []
    seen_u: set[str] = set()

    def _add(raw_u: str, lbl: str) -> None:
        u = html_lib.unescape(raw_u.strip())
        u = kvs_decode_url(u, license_code)
        if not u.startswith(("http://", "https://")) or u in seen_u:
            return
        low = u.lower()
        if "/preview/" in low or "preview_" in low or low.endswith((".jpg", ".png", ".webp")):
            return
        seen_u.add(u)
        is_mp4 = 0 if ".m3u8" in low else 1
        cands.append((quality_rank(lbl, u), is_mp4, lbl, u, {"Referer": page_url}))

    for tag in re.findall(r"<source\b[^>]+>", html, re.I):
        src_m = re.search(r"""src\s*=\s*['"]([^'"]+)['"]""", tag, re.I)
        if not src_m:
            continue
        lbl_m = re.search(r"""(?:label|title|data-res|size)\s*=\s*['"]([^'"]+)['"]""", tag, re.I)
        _add(src_m.group(1), lbl_m.group(1) if lbl_m else "mp4")

    raw_pairs = re.findall(r"(video_(?:alt_)?url\d*)\s*:\s*['\"]([^'\"]+)['\"]", html)
    labels = dict(re.findall(r"(video_(?:alt_)?url\d*)_text\s*:\s*['\"]([^'\"]+)['\"]", html))
    for key, raw_u in raw_pairs:
        _add(raw_u, labels.get(key, key))

    if not cands:
        for u in re.findall(r"https?://[^\s'\"<>]+/get_file/[^\s'\"<>]+\.mp4[^\s'\"<>]*", html):
            _add(u, "mp4")

    if not cands:
        raise RuntimeError(f"No native HTML5/KVS streams on {page_url}")

    q_num, _, q_lbl, src_u, hdrs = _select_candidate(cands, wanted_quality)
    avail_str = ", ".join(f"{c[0]}p" for c in sorted(cands, key=lambda x: x[0], reverse=True))
    print(f"[+] [native] Extracted {len(cands)} stream(s) [{avail_str}]; selected: {q_num}p ({q_lbl})", flush=True)
    return _probe_http_stream(sess, page_url, title, f"{q_num}p", src_u, hdrs)


def _extract_via_ytdlp(
    sess: requests.Session,
    url: str,
    wanted_quality: str = "best",
    override_title: str = "",
    orig_page_url: str = "",
) -> ExtractedStream:
    import yt_dlp

    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "http_headers": {"User-Agent": USER_AGENT},
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=False)
    if not info:
        raise RuntimeError(f"yt-dlp returned empty info for {url}")
    if info.get("entries"):
        info = next((e for e in info["entries"] if e), info)

    title = override_title or str(info.get("title") or "video")
    fmts = info.get("formats") or []
    cands: list[tuple[int, int, str, str, dict[str, str]]] = []
    for f in fmts:
        fu = f.get("url")
        if not fu or not str(fu).startswith("http"):
            continue
        # Require video+audio muxed format (skip video-only or audio-only DASH unless no muxed exists)
        ac = f.get("acodec")
        vc = f.get("vcodec")
        if vc == "none":
            continue
        if ac == "none":
            continue
        proto = str(f.get("protocol") or "").lower()
        is_hls = "m3u8" in proto or ".m3u8" in str(fu).lower()
        if "dash" in proto or ".mpd" in str(fu).lower():
            continue
        h = int(f.get("height") or 0) or quality_rank(str(f.get("format_id") or ""), str(fu))
        lbl = f"{h}p" if h else str(f.get("format_id") or "best")
        hdrs = dict(f.get("http_headers") or {})
        cands.append((h, 0 if is_hls else 1, lbl, str(fu), hdrs))

    if not cands and info.get("url"):
        fu = str(info["url"])
        is_hls = ".m3u8" in fu.lower()
        h = int(info.get("height") or 0) or quality_rank("", fu)
        cands.append((h, 0 if is_hls else 1, f"{h}p", fu, dict(info.get("http_headers") or {})))

    if not cands:
        raise RuntimeError(f"yt-dlp found no playable HTTP/HLS formats for {url}")

    q_num, is_mp4, q_lbl, src_u, hdrs = _select_candidate(cands, wanted_quality)
    print(f"[+] [yt-dlp] Extracted {len(cands)} format(s); selected: {q_num}p ({'MP4' if is_mp4 else 'HLS'})", flush=True)
    return _probe_http_stream(sess, orig_page_url or url, title, f"{q_num}p", src_u, hdrs)


def extract_universal_stream(
    sess: requests.Session,
    page_url: str,
    wanted_quality: str = "best",
) -> ExtractedStream:
    """Route to the fastest dedicated extractor first, falling back seamlessly to yt-dlp."""
    host = urlparse(page_url).netloc.lower().removeprefix("www.")
    errors: list[str] = []

    if "pornhd3x." in host or "brazzers3x." in host:
        try:
            return _extract_pornhd3x(sess, page_url, wanted_quality)
        except Exception as exc:
            errors.append(f"pornhd3x: {exc}")
    elif "fullvideosporn.com" in host:
        try:
            return _extract_fullvideosporn(sess, page_url, wanted_quality)
        except Exception as exc:
            errors.append(f"fullvideosporn: {exc}")
    elif "xxvideoss.org" in host:
        try:
            return _extract_xxvideoss(sess, page_url, wanted_quality)
        except Exception as exc:
            errors.append(f"xxvideoss: {exc}")
    elif "pornhoarder." in host:
        try:
            return _extract_pornhoarder(sess, page_url, wanted_quality)
        except Exception as exc:
            errors.append(f"pornhoarder: {exc}")

    # Fast native HTML5 <source> + KVS flashvars extractor (4kporno, freepornvideos, fpo, watchporn, porntrex, xozilla, xmegadrive)
    if "eporner.com" not in host:
        try:
            return _extract_native_html_kvs(sess, page_url, wanted_quality)
        except Exception as exc:
            errors.append(f"native: {exc}")

    # Universal yt-dlp fallback (eporner.com + 1800+ other sites)
    try:
        return _extract_via_ytdlp(sess, page_url, wanted_quality)
    except Exception as exc:
        errors.append(f"yt-dlp: {exc}")
        raise RuntimeError(f"All extractors failed for {page_url}: {' | '.join(errors)}")
