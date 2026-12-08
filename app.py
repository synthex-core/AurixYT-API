import asyncio
import os
import re
import shutil
import time
from typing import Dict, List, Optional, Tuple

import aiohttp
import yt_dlp
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse, Response, StreamingResponse

load_dotenv(".env.local")
load_dotenv()

app = FastAPI(title="AurixYT-API", version="6.2")

API_KEY = os.getenv("API_KEY", "").strip()
COOKIES_SRC = "cookies.txt"
COOKIES_WORK = "/tmp/aurix_cookies.txt"
CACHE_DIR = "cache"
MAX_CACHE_FILES = int(os.getenv("MAX_CACHE_FILES", "80"))
MAX_CACHE_BYTES = int(os.getenv("MAX_CACHE_MB", "500")) * 1024 * 1024

FREE_PIPED_APIS = [
    "https://pipedapi.kavin.rocks",
    "https://api.piped.private.coffee",
    "https://pipedapi.adminforge.de",
]

FREE_INVIDIOUS_APIS = [
    "https://inv.nadeko.net",
    "https://invidious.nerdvpn.de",
    "https://yt.artemislena.eu",
]

_HTTP_SESSION: Optional[aiohttp.ClientSession] = None
_DL_LOCKS: Dict[str, asyncio.Lock] = {}
_URL_CACHE: Dict[str, tuple] = {}
_START_TIME = time.time()

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
}


def _get_writable_cookies() -> Optional[str]:
    if not os.path.isfile(COOKIES_SRC) or os.path.getsize(COOKIES_SRC) <= 30:
        return None
    try:
        if not os.path.isfile(COOKIES_WORK) or os.path.getsize(COOKIES_WORK) <= 30:
            shutil.copyfile(COOKIES_SRC, COOKIES_WORK)
        return COOKIES_WORK
    except Exception:
        return COOKIES_SRC


def _rss_mb() -> float:
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return round(int(line.split()[1]) / 1024.0, 1)
    except Exception:
        pass
    return 0.0


async def _get_session() -> aiohttp.ClientSession:
    global _HTTP_SESSION
    if _HTTP_SESSION is None or _HTTP_SESSION.closed:
        conn = aiohttp.TCPConnector(
            limit=40,
            ttl_dns_cache=900,
            keepalive_timeout=90,
            enable_cleanup_closed=True,
        )
        _HTTP_SESSION = aiohttp.ClientSession(connector=conn, headers=BROWSER_HEADERS)
    return _HTTP_SESSION


def _verify_key(api_key: Optional[str], x_api_key: Optional[str]):
    if not API_KEY:
        return
    if (api_key or x_api_key or "").strip() != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid API key")


def _extract_vidid(url_or_id: str) -> str:
    s = (url_or_id or "").strip()
    m = re.search(r"(?:v=|youtu\.be/|shorts/|embed/|live/)([A-Za-z0-9_-]{11})", s)
    if m:
        return m.group(1)
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", s):
        return s
    return s


def _full_url(url_or_id: str) -> str:
    vid = _extract_vidid(url_or_id)
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
        return f"https://www.youtube.com/watch?v={vid}"
    return url_or_id


def _prune_cache():
    if not os.path.isdir(CACHE_DIR):
        return
    files = []
    total = 0
    for fn in os.listdir(CACHE_DIR):
        if fn.endswith(".part"):
            continue
        p = os.path.join(CACHE_DIR, fn)
        if os.path.isfile(p):
            st = os.stat(p)
            files.append((st.st_mtime, st.st_size, p))
            total += st.st_size
    files.sort(key=lambda x: x[0])
    while files and (len(files) > MAX_CACHE_FILES or total > MAX_CACHE_BYTES):
        _mt, sz, p = files.pop(0)
        try:
            os.remove(p)
            total -= sz
        except Exception:
            pass


async def _fast_remux_clean(path: str, is_video: bool = False) -> str:
    if is_video or not path or not os.path.isfile(path):
        return path
    base, ext = os.path.splitext(path)
    ext_l = ext.lower()
    if ext_l not in (".m4a", ".mp4", ".webm", ".opus", ".ogg"):
        return path
    target_ext = ".m4a" if ext_l == ".mp4" else ext_l
    final_path = f"{base}{target_ext}"
    fixed = f"{base}_clean{target_ext}"
    try:
        cmd = ["ffmpeg", "-y", "-v", "error", "-i", path, "-vn", "-c:a", "copy"]
        if target_ext == ".m4a":
            cmd += ["-movflags", "+faststart"]
        cmd.append(fixed)
        proc = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL
        )
        await asyncio.wait_for(proc.wait(), timeout=5.0)
        if proc.returncode == 0 and os.path.isfile(fixed) and os.path.getsize(fixed) > 10240:
            os.replace(fixed, final_path)
            if final_path != path and os.path.isfile(path):
                try:
                    os.remove(path)
                except Exception:
                    pass
            return final_path
    except Exception:
        pass
    finally:
        if os.path.isfile(fixed):
            try:
                os.remove(fixed)
            except Exception:
                pass
    return path


async def _piped_invidious_race(vidid: str, is_video: bool) -> Optional[str]:
    """Exact same YouTube video ID mirrors only (never searches by title!)."""
    if not vidid or len(vidid) != 11:
        return None
    sess = await _get_session()

    async def _piped(base: str):
        try:
            async with sess.get(f"{base}/streams/{vidid}", timeout=aiohttp.ClientTimeout(total=3.5)) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json(content_type=None)
            streams = data.get("videoStreams" if is_video else "audioStreams") or []
            if is_video:
                for s in streams:
                    if not s.get("videoOnly") and s.get("url"):
                        return s["url"]
            else:
                best_u, best_br = None, -1
                for s in streams:
                    u = s.get("url")
                    br = int(s.get("bitrate") or 0)
                    if u and br > best_br:
                        best_br, best_u = br, u
                return best_u
        except Exception:
            return None

    async def _inv(base: str):
        try:
            async with sess.get(f"{base}/api/v1/videos/{vidid}", timeout=aiohttp.ClientTimeout(total=3.5)) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json(content_type=None)
            if is_video:
                for fm in data.get("formatStreams") or []:
                    u = fm.get("url")
                    if u and str(u).startswith("http"):
                        return u
            else:
                best_u, best_br = None, -1
                for fm in data.get("adaptiveFormats") or []:
                    t = (fm.get("type") or "").lower()
                    u = fm.get("url")
                    if u and "audio/" in t:
                        br = int(fm.get("bitrate") or 0)
                        if br > best_br:
                            best_br, best_u = br, u
                return best_u
        except Exception:
            return None

    tasks = {asyncio.create_task(_piped(b)) for b in FREE_PIPED_APIS} | {
        asyncio.create_task(_inv(b)) for b in FREE_INVIDIOUS_APIS
    }
    try:
        while tasks:
            done, tasks = await asyncio.wait(tasks, timeout=4.0, return_when=asyncio.FIRST_COMPLETED)
            if not done:
                break
            for t in done:
                res = t.result() if not t.cancelled() else None
                if res:
                    for p in tasks:
                        p.cancel()
                    return res
    finally:
        for p in tasks:
            p.cancel()
    return None


def _base_ytdlp_opts(is_video: bool, outtmpl: Optional[str] = None, use_js: bool = False) -> dict:
    fmt = (
        "bestvideo[height<=?720][ext=mp4]+bestaudio[ext=m4a]/best[height<=?720]/best"
        if is_video
        else "bestaudio[ext=m4a]/bestaudio[acodec^=mp4a]/bestaudio[ext=webm]/bestaudio/best"
    )
    opts = {
        "format": fmt,
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "geo_bypass": True,
        "nocheckcertificate": True,
        "socket_timeout": 10,
        "retries": 1,
        "source_address": "0.0.0.0",
    }
    if use_js:
        opts["js_runtimes"] = {"quickjs": {}}
    if outtmpl:
        opts["outtmpl"] = outtmpl
    if is_video:
        opts["merge_output_format"] = "mp4"
    return opts


def _client_attempts(ck_path: Optional[str]) -> List[tuple]:
    """
    Order matters hugely on Render 0.1 vCPU:
    1-3: Zero-JS fast clients (~1-2s, no QuickJS AST overhead!)
    4:   Cookies + QuickJS-NG (slower on 0.1 vCPU, used only if zero-JS clients fail)
    """
    attempts = [
        ("android_vr", {"youtube": {"player_client": ["android_vr"]}}, False, False),
        ("visionos", {"youtube": {"player_client": ["visionos"]}}, False, False),
        ("web_embedded", {"youtube": {"player_client": ["web_embedded"]}}, False, False),
    ]
    if ck_path:
        attempts.append(("cookies+quickjs", None, True, True))
    return attempts


async def _ytdlp_extract_url(url_or_id: str, is_video: bool) -> Tuple[Optional[str], str, Optional[str], List[str]]:
    ck_path = _get_writable_cookies()
    target = _full_url(url_or_id)

    def _run():
        logs: List[str] = []
        for label, ext_args, use_ck, use_js in _client_attempts(ck_path):
            t0 = time.perf_counter()
            opts = _base_ytdlp_opts(is_video, use_js=use_js)
            if is_video:
                opts["format"] = "best[height<=?720][ext=mp4]/best[height<=?720]/best"
            if ext_args:
                opts["extractor_args"] = ext_args
            if use_ck and ck_path:
                opts["cookiefile"] = ck_path
            try:
                with yt_dlp.YoutubeDL(opts) as ydl:
                    info = ydl.extract_info(target, download=False)
                    u = info.get("url") if info else None
                    ext = (info.get("ext") or ("mp4" if is_video else "m4a")).lower() if info else ("mp4" if is_video else "m4a")
                    if not u and info:
                        for f in reversed(info.get("formats") or []):
                            if f.get("url") and (is_video or f.get("acodec") not in (None, "none")):
                                u = f["url"]
                                ext = (f.get("ext") or ext).lower()
                                break
                    if u:
                        if ext not in ("m4a", "webm", "opus", "ogg", "mp3", "mp4"):
                            ext = "mp4" if is_video else "m4a"
                        ms = int((time.perf_counter() - t0) * 1000)
                        logs.append(f"{label}: OK ({ms}ms, ext={ext})")
                        return u, ext, label, logs
                    logs.append(f"{label}: no url ({int((time.perf_counter() - t0) * 1000)}ms)")
            except Exception as e:
                ms = int((time.perf_counter() - t0) * 1000)
                msg = f"{label} ({ms}ms): {str(e)[:150]}"
                logs.append(msg)
                print(f"[yt-dlp-url] {url_or_id} {msg}")
        return None, ("mp4" if is_video else "m4a"), None, logs

    try:
        return await asyncio.wait_for(asyncio.to_thread(_run), timeout=45.0)
    except Exception as e:
        return None, ("mp4" if is_video else "m4a"), None, [f"outer_timeout: {e}"]


async def _ytdlp_download_exact(url_or_id: str, vid: str, is_video: bool) -> Optional[str]:
    ck_path = _get_writable_cookies()
    kind = "video" if is_video else "audio"
    target = _full_url(url_or_id)
    outtmpl = os.path.join(CACHE_DIR, f"{vid}_{kind}.%(ext)s")

    def _run():
        for label, ext_args, use_ck, use_js in _client_attempts(ck_path):
            opts = _base_ytdlp_opts(is_video, outtmpl=outtmpl, use_js=use_js)
            if ext_args:
                opts["extractor_args"] = ext_args
            if use_ck and ck_path:
                opts["cookiefile"] = ck_path
            try:
                with yt_dlp.YoutubeDL(opts) as ydl:
                    info = ydl.extract_info(target, download=True)
                    done = (info or {}).get("requested_downloads") or []
                    path = done[0].get("filepath") if done else ydl.prepare_filename(info)
                    if path and os.path.isfile(path) and os.path.getsize(path) > 10240:
                        return path
            except Exception as e:
                print(f"[yt-dlp-dl] {vid} ({label}) failed: {str(e)[:150]}")
                continue
        return None

    try:
        path = await asyncio.wait_for(asyncio.to_thread(_run), timeout=50.0)
        if path:
            path = await _fast_remux_clean(path, is_video=is_video)
            _prune_cache()
            return path
    except Exception:
        pass
    return None


@app.head("/")
@app.head("/health")
async def head_ok():
    return Response(status_code=200)


@app.get("/")
@app.get("/health")
async def health():
    cached = len([f for f in os.listdir(CACHE_DIR) if not f.endswith(".part")]) if os.path.isdir(CACHE_DIR) else 0
    return {
        "status": "ok",
        "service": "AurixYT-API v6.2 Audio-Fix",
        "uptime_sec": int(time.time() - _START_TIME),
        "ram_mb": _rss_mb(),
        "qjs_ready": bool(shutil.which("qjs")),
        "cached_files": cached,
        "url_cache": len(_URL_CACHE),
        "auth_enabled": bool(API_KEY),
        "cookies_configured": bool(_get_writable_cookies()),
    }


@app.get("/debug")
async def debug_endpoint(
    url: str = Query(..., description="YouTube video ID or URL"),
    api_key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _verify_key(api_key, x_api_key)
    t0 = time.perf_counter()
    vid = _extract_vidid(url)
    yt_u, _ext, client_used, attempts = await _ytdlp_extract_url(url, is_video=False)
    return {
        "vid": vid,
        "ram_mb": _rss_mb(),
        "qjs_ready": bool(shutil.which("qjs")),
        "cookies_file": bool(_get_writable_cookies()),
        "ytdlp_ok": bool(yt_u),
        "ytdlp_client": client_used,
        "attempts": attempts,
        "elapsed_ms": int((time.perf_counter() - t0) * 1000),
    }


@app.get("/stream-url")
async def stream_url_endpoint(
    url: str = Query(..., description="YouTube video ID or URL"),
    type: str = Query("audio", description="audio or video"),
    api_key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _verify_key(api_key, x_api_key)
    is_video = type.lower() == "video"
    vid = _extract_vidid(url)
    if not vid:
        raise HTTPException(status_code=400, detail="Invalid video ID")

    cache_key = f"{vid}:{'v' if is_video else 'a'}"
    cached = _URL_CACHE.get(cache_key)
    if cached and (time.time() - cached[2]) < 1500:
        return {"status": "ok", "url": cached[0], "ext": cached[1], "source": "cache"}

    yt_u, real_ext, client_used, _logs = await _ytdlp_extract_url(url, is_video=is_video)
    if yt_u:
        _URL_CACHE[cache_key] = (yt_u, real_ext, time.time())
        return {"status": "ok", "url": yt_u, "ext": real_ext, "source": f"youtube:{client_used}"}

    mirror_u = await _piped_invidious_race(vid, is_video)
    if mirror_u:
        m_ext = "mp4" if is_video else "m4a"
        _URL_CACHE[cache_key] = (mirror_u, m_ext, time.time())
        return {"status": "ok", "url": mirror_u, "ext": m_ext, "source": "youtube:mirror"}

    raise HTTPException(status_code=502, detail="Failed to extract exact YouTube stream")


@app.get("/download")
async def download_endpoint(
    url: str = Query(..., description="YouTube video ID or URL"),
    type: str = Query("audio", description="audio or video"),
    api_key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _verify_key(api_key, x_api_key)
    is_video = type.lower() == "video"
    vid = _extract_vidid(url)
    if not vid:
        raise HTTPException(status_code=400, detail="Invalid video ID")
    kind = "video" if is_video else "audio"

    os.makedirs(CACHE_DIR, exist_ok=True)
    exts = ("mp4",) if is_video else ("m4a", "opus", "webm", "mp3")
    for ext in exts:
        cand = os.path.join(CACHE_DIR, f"{vid}_{kind}.{ext}")
        if os.path.isfile(cand) and os.path.getsize(cand) > 10240:
            os.utime(cand, None)
            mt = "video/mp4" if is_video else ("audio/mp4" if ext in ("m4a", "mp4") else "audio/webm")
            return FileResponse(cand, media_type=mt, filename=os.path.basename(cand))

    lock = _DL_LOCKS.setdefault(f"{vid}:{kind}", asyncio.Lock())
    async with lock:
        for ext in exts:
            cand = os.path.join(CACHE_DIR, f"{vid}_{kind}.{ext}")
            if os.path.isfile(cand) and os.path.getsize(cand) > 10240:
                mt = "video/mp4" if is_video else ("audio/mp4" if ext in ("m4a", "mp4") else "audio/webm")
                return FileResponse(cand, media_type=mt, filename=os.path.basename(cand))

        file_path = await _ytdlp_download_exact(url, vid, is_video)
        if file_path:
            ext_low = os.path.splitext(file_path)[1].lower()
            if is_video:
                media_type = "video/mp4"
            elif ext_low in (".m4a", ".mp4", ".aac"):
                media_type = "audio/mp4"
            elif ext_low == ".webm":
                media_type = "audio/webm"
            elif ext_low in (".ogg", ".opus"):
                media_type = "audio/ogg"
            else:
                media_type = "audio/mpeg"
            return FileResponse(file_path, media_type=media_type, filename=os.path.basename(file_path))

    mirror_u = await _piped_invidious_race(vid, is_video)
    if mirror_u:
        sess = await _get_session()
        try:
            resp = await sess.get(mirror_u, timeout=aiohttp.ClientTimeout(total=30))
            if resp.status == 200:
                out_ext = "mp4" if is_video else "m4a"
                cache_path = os.path.join(CACHE_DIR, f"{vid}_{kind}.{out_ext}")
                part_path = f"{cache_path}.{int(time.time() * 1000)}.part"
                headers = {"Content-Disposition": f'inline; filename="{vid}_{kind}.{out_ext}"'}
                cl = resp.headers.get("Content-Length")
                if cl:
                    headers["Content-Length"] = cl

                async def _stream_and_cache():
                    wrote = 0
                    fp = None
                    try:
                        fp = open(part_path, "wb")
                        async for chunk in resp.content.iter_chunked(524288):
                            if chunk:
                                fp.write(chunk)
                                wrote += len(chunk)
                                yield chunk
                        fp.close()
                        fp = None
                        if wrote > 10240:
                            os.replace(part_path, cache_path)
                            _prune_cache()
                    finally:
                        if fp:
                            try:
                                fp.close()
                            except Exception:
                                pass
                        if os.path.isfile(part_path):
                            try:
                                os.remove(part_path)
                            except Exception:
                                pass
                        resp.release()

                return StreamingResponse(
                    _stream_and_cache(),
                    media_type="video/mp4" if is_video else "audio/mp4",
                    headers=headers,
                )
            resp.release()
        except Exception as e:
            print(f"[stream-passthrough] failed: {e}")

    raise HTTPException(status_code=502, detail="Failed to fetch exact YouTube media")
