"""OmniDL - Multi Social Media Downloader (web app)
Run:  python app.py   ->  open http://localhost:8000 in Chrome (PC) or http://<PC-IP>:8000 (phone, same wifi)
Engine: yt-dlp (video/audio, 1000+ sites) + gallery-dl (photos/stories) + ffmpeg.
Use only for content you own or have permission to download.
"""
import json, os, re, shutil, socket, subprocess, sys, threading, time, uuid, zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import List, Optional

from fastapi import FastAPI, HTTPException, UploadFile, File, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import yt_dlp

BASE = Path(__file__).parent
DATA = Path(os.environ.get("OMNIDL_DATA", BASE / "data"))
DL = DATA / "downloads"
DL.mkdir(parents=True, exist_ok=True)
SETTINGS_F = DATA / "settings.json"
HISTORY_F = DATA / "history.json"
COOKIES_F = DATA / "cookies.txt"
ARCHIVE_F = DATA / "archive.txt"
FILE_TTL_HOURS = float(os.environ.get("OMNIDL_FILE_TTL_HOURS", "6"))  # public server cleanup

DEFAULT_SETTINGS = {
    "concurrency": 3,
    "rate_limit": "",            # e.g. "2M" ; empty = unlimited
    "retries": 10,
    "name_template": "%(title).80s [%(id)s].%(ext)s",
    "folder_by_creator": True,
    "skip_duplicates": True,
}

def load_json(p, d):
    try:
        return json.loads(Path(p).read_text())
    except Exception:
        return d

settings = {**DEFAULT_SETTINGS, **load_json(SETTINGS_F, {})}
history = load_json(HISTORY_F, [])
lock = threading.Lock()
jobs = {}
pool = ThreadPoolExecutor(max_workers=8)
sem = threading.Semaphore(int(settings["concurrency"]))

def save_settings():
    SETTINGS_F.write_text(json.dumps(settings, indent=2))

def save_history():
    HISTORY_F.write_text(json.dumps(history[-2000:], indent=1))

def platform_of(url: str) -> str:
    u = url.lower()
    for k, n in [("youtu", "YouTube"), ("instagram", "Instagram"), ("facebook", "Facebook"), ("fb.watch", "Facebook"),
                 ("tiktok", "TikTok"), ("twitter", "X"), ("x.com", "X"), ("pinterest", "Pinterest"), ("pin.it", "Pinterest"),
                 ("vimeo", "Vimeo"), ("reddit", "Reddit"), ("threads", "Threads"), ("snapchat", "Snapchat")]:
        if k in u:
            return n
    return "Web"

def base_opts():
    o = {"quiet": True, "no_warnings": True, "noplaylist": True, "retries": int(settings["retries"]),
         "fragment_retries": int(settings["retries"]), "socket_timeout": 30,
         "js_runtimes": {"node": {}, "deno": {}}}
    if COOKIES_F.exists():
        o["cookiefile"] = str(COOKIES_F)
    if settings.get("rate_limit"):
        o["ratelimit"] = parse_rate(settings["rate_limit"])
    return o

def parse_rate(s):
    m = re.match(r"^\s*([\d.]+)\s*([KkMm]?)", str(s))
    if not m:
        return None
    v = float(m.group(1)) * {"": 1, "k": 1024, "m": 1024 * 1024}[m.group(2).lower()]
    return int(v)

def ts(s):
    """'1:20' -> 80 seconds"""
    if s in (None, ""):
        return None
    parts = [float(x) for x in str(s).split(":")]
    v = 0
    for p in parts:
        v = v * 60 + p
    return v

app = FastAPI(title="OmniDL")

# ---------------- models ----------------
class InfoReq(BaseModel):
    url: str

class DlOpts(BaseModel):
    mode: str = "video"          # video | audio | video_only | image
    quality: str = "1080"        # best | 2160 | 1440 | 1080 | 720 | 480 | 360
    audio_format: str = "mp3"    # mp3 | m4a | opus | wav
    audio_bitrate: str = "192"
    container: str = "mp4"       # mp4 | mkv | webm
    subtitles: bool = False
    thumbnail: bool = False
    description: bool = False
    trim_start: Optional[str] = None
    trim_end: Optional[str] = None
    compress: bool = False

class DlReq(DlOpts):
    url: str
    title: Optional[str] = None
    creator: Optional[str] = None

class BatchReq(DlOpts):
    urls: List[str]
    trims: Optional[dict] = None   # url -> {"trim_start": "0:10", "trim_end": "1:20"}

def with_trim(r, t):
    d = {k: getattr(r, k) for k in DlOpts.model_fields}
    if t:
        d["trim_start"] = t.get("trim_start") or None
        d["trim_end"] = t.get("trim_end") or None
    return DlOpts(**d)

class CreatorReq(BaseModel):
    url: str
    tab: str = "all"             # videos | shorts | streams | playlists | photos | stories | highlights | all
    limit: int = 200
    only_new: bool = False

class SettingsReq(BaseModel):
    concurrency: Optional[int] = None
    rate_limit: Optional[str] = None
    retries: Optional[int] = None
    name_template: Optional[str] = None
    folder_by_creator: Optional[bool] = None
    skip_duplicates: Optional[bool] = None

# ---------------- info ----------------
@app.post("/api/info")
def info(r: InfoReq):
    url = r.url.strip()
    try:
        with yt_dlp.YoutubeDL({**base_opts(), "skip_download": True}) as y:
            i = y.extract_info(url, download=False)
    except Exception as e:
        # maybe an image post -> try gallery-dl
        g = gallery_list(url, 50)
        if g:
            return {"type": "gallery", "platform": platform_of(url), "title": "Photos / Post", "items": g}
        raise HTTPException(400, clean_err(e))
    if i.get("_type") == "playlist" or i.get("entries"):
        ents = [entry_card(e, url) for e in (i.get("entries") or []) if e][:500]
        return {"type": "playlist", "platform": platform_of(url), "title": i.get("title"), "count": len(ents), "items": ents}
    fmts = i.get("formats") or []
    dur = i.get("duration") or 0
    best_audio = max([f.get("filesize") or f.get("filesize_approx") or 0 for f in fmts if f.get("vcodec") == "none"] or [0])
    q = {}
    for f in fmts:
        h = f.get("height")
        if not h or f.get("vcodec") in (None, "none"):
            continue
        size = f.get("filesize") or f.get("filesize_approx") or ((f.get("tbr") or 0) * 1000 / 8 * dur)
        if f.get("acodec") in (None, "none"):
            size += best_audio
        cur = q.get(h)
        if not cur or size > cur:
            q[h] = size
    qualities = [{"height": h, "label": f"{h}p", "size": int(s)} for h, s in sorted(q.items(), reverse=True)]
    preview = make_preview(i, fmts)
    return {"preview": preview, "type": "video", "platform": platform_of(url), "id": i.get("id"), "title": i.get("title"),
            "uploader": i.get("uploader") or i.get("channel"), "thumbnail": i.get("thumbnail"),
            "duration": dur, "qualities": qualities, "audio_size": int(best_audio),
            "has_subs": bool(i.get("subtitles") or i.get("automatic_captions")), "url": i.get("webpage_url") or url}

PREVIEWS = {}

def make_preview(i, fmts):
    """Preview player source: YouTube -> official embed; others -> progressive file proxied by this server."""
    if (i.get("extractor_key") or "").lower().startswith("youtube") and i.get("id"):
        return {"kind": "youtube", "id": i["id"]}
    prog = [f for f in fmts if f.get("url") and f.get("vcodec") not in (None, "none") and f.get("acodec") not in (None, "none")
            and (f.get("protocol") or "http").startswith("http") and "m3u8" not in (f.get("protocol") or "")]
    if not prog and i.get("url") and (i.get("protocol") or "http").startswith("http"):
        prog = [i]
    if not prog:
        return None
    prog.sort(key=lambda f: (f.get("ext") == "mp4", min(f.get("height") or 0, 720), -(f.get("height") or 0) if (f.get("height") or 0) > 720 else 0))
    f = prog[-1]
    tok = uuid.uuid4().hex[:16]
    PREVIEWS[tok] = {"url": f["url"], "headers": f.get("http_headers") or i.get("http_headers") or {}, "at": time.time()}
    for k in [k for k, v in PREVIEWS.items() if time.time() - v["at"] > 3 * 3600]:
        PREVIEWS.pop(k, None)
    return {"kind": "video", "src": f"/api/preview/{tok}"}

@app.get("/api/preview/{tok}")
def preview_stream(tok: str, request: Request):
    import urllib.request
    p = PREVIEWS.get(tok)
    if not p:
        raise HTTPException(404, "Preview expire ho gaya, dobara Fetch karo")
    h = dict(p["headers"])
    if request.headers.get("range"):
        h["Range"] = request.headers["range"]
    try:
        up = urllib.request.urlopen(urllib.request.Request(p["url"], headers=h), timeout=30)
    except Exception as e:
        code = getattr(e, "code", 502)
        if code != 206:
            raise HTTPException(502, "Preview load nahi hua")
        up = e
    out = {k: up.headers[k] for k in ("Content-Type", "Content-Length", "Content-Range", "Accept-Ranges") if up.headers.get(k)}
    out.setdefault("Accept-Ranges", "bytes")
    def gen():
        try:
            while True:
                b = up.read(65536)
                if not b:
                    break
                yield b
        finally:
            up.close()
    return StreamingResponse(gen(), status_code=getattr(up, "status", 200) or 200, headers=out,
                             media_type=up.headers.get("Content-Type") or "video/mp4")

def entry_card(e, parent_url=""):
    url = e.get("url") or e.get("webpage_url") or ""
    if url and not url.startswith("http"):
        if "youtu" in parent_url:
            url = f"https://www.youtube.com/watch?v={url}"
    thumb = e.get("thumbnail")
    if not thumb and e.get("thumbnails"):
        thumb = e["thumbnails"][-1].get("url")
    if "youtu" in (url + parent_url) and e.get("id") and len(str(e["id"])) == 11:
        thumb = f"https://i.ytimg.com/vi/{e['id']}/mqdefault.jpg"
    kind = "short" if "/shorts/" in url else ("reel" if "/reel" in url else "video")
    return {"id": e.get("id"), "title": e.get("title") or e.get("id"), "url": url, "thumbnail": thumb,
            "duration": e.get("duration"), "views": e.get("view_count"), "date": e.get("upload_date"),
            "type": kind}

# ---------------- gallery-dl (photos / stories) ----------------
def gallery_bin():
    return [sys.executable, "-m", "gallery_dl"]

def gallery_list(url, limit=200):
    cmd = gallery_bin() + ["-j", "--range", f"1-{limit}", url]
    if COOKIES_F.exists():
        cmd[3:3] = ["--cookies", str(COOKIES_F)]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=120).stdout
        data = json.loads(out or "[]")
    except Exception:
        return []
    items = []
    for row in data:
        if isinstance(row, list) and len(row) >= 3 and row[0] == 3:
            u, meta = row[1], row[2] or {}
            ext = (meta.get("extension") or "").lower()
            items.append({"id": str(meta.get("media_id") or meta.get("id") or len(items)),
                          "title": (meta.get("description") or meta.get("content") or meta.get("filename") or "")[:80],
                          "url": u, "thumbnail": u if ext in ("jpg", "jpeg", "png", "webp") else meta.get("display_url"),
                          "type": "video" if ext in ("mp4", "webm", "mov") else "photo",
                          "date": str(meta.get("date") or ""), "direct": True,
                          "post_url": meta.get("post_url") or url})
    return items

# ---------------- creator hub ----------------
@app.post("/api/creator")
def creator(r: CreatorReq):
    url = r.url.strip().rstrip("/")
    plat = platform_of(url)
    tab = r.tab
    if plat == "YouTube":
        if "watch?" not in url and "list=" not in url:
            url = url.split("?")[0].split("#")[0].rstrip("/")
        lim = r.limit if r.limit and r.limit > 0 else None
        base = re.sub(r"/(videos|shorts|streams|playlists|featured)$", "", url)
        is_channel = bool(re.search(r"youtube\.com/(@|c/|channel/|user/)", base))
        if tab == "all" and is_channel and not re.search(r"/(videos|shorts|streams|playlists)$", url):
            subs = ["videos", "shorts"]
        elif tab in ("videos", "shorts", "streams", "playlists") and is_channel and not re.search(r"/(videos|shorts|streams|playlists)$", url):
            subs = [tab]
        else:
            subs = [None]
        items, name, errs, seen = [], None, [], set()
        for sub in subs:
            u = f"{base}/{sub}" if sub else url
            try:
                with yt_dlp.YoutubeDL({**base_opts(), "extract_flat": "in_playlist", "noplaylist": False,
                                       "playlistend": lim}) as y:
                    i = y.extract_info(u, download=False)
            except Exception as e:
                errs.append(clean_err(e)); continue
            name = name or i.get("channel") or i.get("uploader") or i.get("title")
            for e in (i.get("entries") or []):
                if not e: continue
                c = entry_card(e, u)
                if sub == "shorts" or "/shorts/" in (c.get("url") or ""): c["type"] = "short"
                k = c.get("id") or c.get("url")
                if k in seen: continue
                seen.add(k); items.append(c)
        if not items and errs:
            raise HTTPException(400, errs[0])
    else:
        target = url
        if plat == "Instagram":
            handle = url.split("instagram.com/")[-1].split("/")[0]
            sub = {"stories": "stories/", "highlights": "highlights/", "reels": "reels/", "photos": "", "videos": "reels/", "all": ""}.get(tab, "")
            target = (f"https://www.instagram.com/stories/{handle}/" if tab == "stories"
                      else f"https://www.instagram.com/{handle}/{sub}")
            name = handle
        else:
            name = url.split("/")[-1]
        items = gallery_list(target, r.limit or 1000)
        if not items:
            # fall back to yt-dlp flat playlist (Facebook / TikTok / X profiles)
            try:
                with yt_dlp.YoutubeDL({**base_opts(), "extract_flat": "in_playlist", "noplaylist": False,
                                       "playlistend": r.limit or None}) as y:
                    i = y.extract_info(url, download=False)
                items = [entry_card(e, url) for e in (i.get("entries") or []) if e]
                name = i.get("uploader") or i.get("title") or name
            except Exception as e:
                hint = " (Private/story content ke liye Settings me apni cookies.txt upload karo)" if plat in ("Instagram", "Facebook") else ""
                raise HTTPException(400, clean_err(e) + hint)
        if tab == "photos":
            items = [x for x in items if x["type"] == "photo"]
        elif tab in ("videos", "reels"):
            items = [x for x in items if x["type"] != "photo"] or items
    if r.only_new and ARCHIVE_F.exists():
        done = ARCHIVE_F.read_text()
        items = [x for x in items if not x.get("id") or f" {x['id']}" not in done]
    return {"platform": plat, "creator": name, "tab": tab, "count": len(items), "items": items}

# ---------------- jobs ----------------
class Cancelled(Exception):
    pass

def new_job(url, opts: DlOpts, title=None, creator=None, direct=False):
    jid = uuid.uuid4().hex[:10]
    jobs[jid] = {"id": jid, "url": url, "title": title or url, "platform": platform_of(url), "status": "queued",
                 "progress": 0.0, "speed": "", "eta": "", "size": 0, "file": None, "error": None,
                 "opts": opts.dict(), "creator": creator, "cancel": False, "paused": False, "created": time.time(),
                 "direct": direct}
    pool.submit(run_job, jid)
    return jobs[jid]

def run_job(jid):
    j = jobs[jid]
    with sem:
        if j["cancel"]:
            j["status"] = "cancelled"; return
        j["status"] = "downloading"
        try:
            if j.get("direct") or j["opts"]["mode"] == "image":
                do_gallery(j)
            else:
                do_ytdlp(j)
            if j["opts"].get("compress") and j["file"] and j["file"].endswith((".mp4", ".mkv", ".webm")):
                do_compress(j)
            j["status"] = "done"; j["progress"] = 100
            with lock:
                history.append({k: j[k] for k in ("id", "url", "title", "platform", "file", "size", "creator")} | {"at": time.time()})
                save_history()
        except Cancelled:
            j["status"] = "cancelled"
        except Exception as e:
            j["status"] = "error"; j["error"] = clean_err(e)

def outdir(j):
    d = DL / j["id"]
    d.mkdir(parents=True, exist_ok=True)
    return d

def do_ytdlp(j):
    o = j["opts"]; mode = o["mode"]; q = o["quality"]
    hcap = "" if q == "best" else f"[height<={q}]"
    opts = base_opts()
    d = outdir(j)
    opts["outtmpl"] = str(d / settings["name_template"])
    if settings.get("skip_duplicates"):
        opts["download_archive"] = str(ARCHIVE_F)
    pp = []
    if mode == "audio":
        opts["format"] = "bestaudio/best"
        pp.append({"key": "FFmpegExtractAudio", "preferredcodec": o["audio_format"], "preferredquality": o["audio_bitrate"]})
    elif mode == "video_only":
        opts["format"] = f"bestvideo{hcap}/best{hcap}/best"
        opts["merge_output_format"] = o["container"]
    else:
        if o["container"] == "mp4":
            opts["format"] = (f"bestvideo{hcap}[vcodec^=avc1]+bestaudio[ext=m4a]/bestvideo{hcap}+bestaudio/best{hcap}/best")
        else:
            opts["format"] = f"bestvideo{hcap}+bestaudio/best{hcap}/best"
        opts["merge_output_format"] = o["container"]
    if o.get("subtitles"):
        opts.update({"writesubtitles": True, "writeautomaticsub": True, "subtitleslangs": ["en.*", "hi.*"], "subtitlesformat": "srt/best"})
        if mode != "audio": pp.append({"key": "FFmpegEmbedSubtitle"})
    if o.get("thumbnail"):
        opts["writethumbnail"] = True
        pp.append({"key": "EmbedThumbnail"})
    if o.get("description"):
        opts["writedescription"] = True
    pp.append({"key": "FFmpegMetadata"})
    if mode == "video_only":
        pp.append({"key": "FFmpegVideoRemuxer", "preferedformat": o["container"]})
    opts["postprocessors"] = pp
    s, e = ts(o.get("trim_start")), ts(o.get("trim_end"))
    if s is not None or e is not None:
        from yt_dlp.utils import download_range_func
        opts["download_ranges"] = download_range_func(None, [(s or 0, e or float("inf"))])
        opts["force_keyframes_at_cuts"] = True

    def hook(h):
        if j["cancel"]:
            raise Cancelled()
        while j["paused"] and not j["cancel"]:
            time.sleep(0.5)
        if h["status"] == "downloading":
            tot = h.get("total_bytes") or h.get("total_bytes_estimate") or 0
            if tot:
                j["progress"] = round(h.get("downloaded_bytes", 0) * 100 / tot, 1)
            j["speed"] = (h.get("_speed_str") or "").strip()
            j["eta"] = (h.get("_eta_str") or "").strip()
            j["size"] = tot
        elif h["status"] == "finished":
            j["status"] = "processing"
    opts["progress_hooks"] = [hook]
    with yt_dlp.YoutubeDL(opts) as y:
        info = y.extract_info(j["url"], download=True)
        if info:
            j["title"] = info.get("title") or j["title"]
            j["creator"] = j["creator"] or info.get("uploader") or info.get("channel")
    finalize(j, d)

def do_gallery(j):
    d = outdir(j)
    cmd = gallery_bin() + ["-D", str(d), j["url"]]
    if COOKIES_F.exists():
        cmd[3:3] = ["--cookies", str(COOKIES_F)]
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    while p.poll() is None:
        if j["cancel"]:
            p.kill(); raise Cancelled()
        j["progress"] = min(95, j["progress"] + 5)
        time.sleep(0.5)
    if p.returncode != 0 and not any(d.iterdir()):
        # direct media url fallback
        import urllib.request
        name = re.sub(r"[?#].*", "", j["url"].split("/")[-1]) or "media.jpg"
        urllib.request.urlretrieve(j["url"], d / name)
    finalize(j, d)

def do_compress(j):
    j["status"] = "compressing"
    src = Path(j["file"]); dst = src.with_name(src.stem + "_compressed.mp4")
    subprocess.run(["ffmpeg", "-y", "-i", str(src), "-c:v", "libx264", "-crf", "28", "-preset", "veryfast",
                    "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart", str(dst)], capture_output=True)
    if dst.exists() and dst.stat().st_size > 0:
        src.unlink(); j["file"] = str(dst); j["size"] = dst.stat().st_size

def finalize(j, d):
    files = [f for f in d.rglob("*") if f.is_file() and not f.name.endswith((".part", ".ytdl", ".json"))]
    if not files:
        if settings.get("skip_duplicates"):
            raise Exception("Already downloaded pehle (duplicate skip). Settings me 'Skip duplicates' band karo.")
        raise Exception("Koi file nahi mili")
    media = [f for f in files if f.suffix.lower() not in (".srt", ".vtt", ".description", ".webp", ".jpg", ".png")] or files
    if len(files) > 1 and (j.get("direct") or j["opts"]["mode"] == "image" or len(media) > 1):
        z = d / (safe(j["title"])[:60] + ".zip")
        with zipfile.ZipFile(z, "w") as zf:
            for f in files:
                zf.write(f, f.relative_to(d))
        j["file"] = str(z)
    else:
        j["file"] = str(max(media, key=lambda f: f.stat().st_size))
    j["size"] = Path(j["file"]).stat().st_size

def safe(s):
    return re.sub(r'[\\/:*?"<>|]+', "_", s or "file")

def clean_err(e):
    s = re.sub(r"\x1b\[[0-9;]*m", "", str(e)).replace("ERROR: ", "")
    if "unable to obtain file audio codec" in s:
        return "Is video me audio track hi nahi hai."
    if "[youtube]" in s and ("player response" in s or "No player URL" in s or "Sign in to confirm" in s or "not a bot" in s):
        return "YouTube ne is online server ko download se block kiya hai (cloud IP). Fix: Settings me apni YouTube cookies.txt daalo, ya OmniDL ko apne phone (Termux) / PC pe chalao — wahan YouTube chalta hai."
    if "Sign in to confirm" in s or "not a bot" in s:
        s += " | Tip: Settings me apni cookies.txt upload karo, ya app ko apne ghar ke PC pe chalao."
    return s[:400]

def public(j):
    return {k: v for k, v in j.items() if k not in ("cancel",)} | {"filename": Path(j["file"]).name if j["file"] else None}

@app.post("/api/download")
def download(r: DlReq):
    return public(new_job(r.url.strip(), r, r.title, r.creator))

@app.post("/api/batch")
def batch(r: BatchReq):
    urls = [u.strip() for u in r.urls if u.strip().startswith("http")]
    seen, out = set(), []
    for u in urls:
        if u in seen: continue
        seen.add(u)
        out.append(public(new_job(u, with_trim(r, (r.trims or {}).get(u)))))
    return {"count": len(out), "jobs": out}

class CreatorDl(DlOpts):
    items: List[dict]
    creator: Optional[str] = None

@app.post("/api/creator/download")
def creator_download(r: CreatorDl):
    out = []
    for it in r.items:
        direct = bool(it.get("direct")) or it.get("type") == "photo"
        t = {"trim_start": it.get("trim_start"), "trim_end": it.get("trim_end")} if (it.get("trim_start") or it.get("trim_end")) else None
        out.append(public(new_job(it["url"], with_trim(r, t), it.get("title"), r.creator, direct=direct)))
    return {"count": len(out), "jobs": out}

@app.get("/api/diag")
def diag(v: str = "b62QGoLe4gg"):
    import io, contextlib
    buf = io.StringIO()
    class L:
        def debug(self, m): buf.write(m + "\n")
        info = warning = error = debug
    try:
        with yt_dlp.YoutubeDL({**base_opts(), "verbose": True, "quiet": False, "simulate": True, "logger": L()}) as y:
            i = y.extract_info(f"https://www.youtube.com/watch?v={v}", download=False)
        ok = bool(i.get("formats"))
    except Exception as e:
        buf.write("EXC " + str(e)); ok = False
    pot = Path("/tmp/pot.log").read_text()[-1500:] if Path("/tmp/pot.log").exists() else ""
    lines = [l for l in buf.getvalue().splitlines() if "Proxy map" not in l]
    return {"ok": ok, "log": "\n".join(lines)[-6000:], "pot": pot}

@app.get("/api/jobs")
def list_jobs():
    return sorted([public(j) for j in jobs.values()], key=lambda x: -x["created"])

@app.post("/api/jobs/{jid}/{action}")
def job_action(jid: str, action: str):
    j = jobs.get(jid)
    if not j: raise HTTPException(404, "job not found")
    if action == "cancel": j["cancel"] = True; j["paused"] = False
    elif action == "pause": j["paused"] = True; j["status"] = "paused"
    elif action == "resume": j["paused"] = False; j["status"] = "downloading"
    elif action == "retry":
        o = DlOpts(**j["opts"]); jobs.pop(jid); return public(new_job(j["url"], o, j["title"], j["creator"], j["direct"]))
    elif action == "remove":
        j["cancel"] = True; jobs.pop(jid); shutil.rmtree(DL / jid, ignore_errors=True)
    return {"ok": True}

@app.post("/api/jobs/clear")
def clear_jobs():
    for jid in [k for k, v in jobs.items() if v["status"] in ("done", "error", "cancelled")]:
        jobs.pop(jid)
    return {"ok": True}

@app.get("/api/file/{jid}")
def get_file(jid: str):
    j = jobs.get(jid)
    path = j and j.get("file")
    if not path:
        h = next((x for x in history if x["id"] == jid), None)
        path = h and h.get("file")
    if not path or not Path(path).exists():
        raise HTTPException(404, "File nahi mili (shayad server ne purani files saaf kar di)")
    return FileResponse(path, filename=Path(path).name, media_type="application/octet-stream")

@app.get("/api/play/{jid}")
def play_file(jid: str):
    import mimetypes
    j = jobs.get(jid)
    path = j and j.get("file")
    if not path:
        h = next((x for x in history if x["id"] == jid), None)
        path = h and h.get("file")
    if not path or not Path(path).exists():
        raise HTTPException(404, "File nahi mili")
    mt = mimetypes.guess_type(path)[0] or "video/mp4"
    return FileResponse(path, media_type=mt, content_disposition_type="inline", filename=Path(path).name)

@app.get("/api/zip")
def zip_all(ids: str):
    files = []
    for jid in ids.split(","):
        j = jobs.get(jid)
        if j and j.get("file") and Path(j["file"]).exists(): files.append(Path(j["file"]))
    if not files: raise HTTPException(404, "No files")
    z = DL / f"omnidl_{int(time.time())}.zip"
    with zipfile.ZipFile(z, "w", zipfile.ZIP_STORED) as zf:
        for f in files: zf.write(f, f.name)
    return FileResponse(z, filename=z.name, media_type="application/zip")

@app.get("/api/history")
def get_history():
    return list(reversed(history[-500:]))

@app.delete("/api/history")
def del_history():
    history.clear(); save_history(); return {"ok": True}

@app.get("/api/settings")
def get_settings():
    return settings | {"has_cookies": COOKIES_F.exists(), "engine": yt_dlp.version.__version__}

@app.post("/api/settings")
def set_settings(r: SettingsReq):
    global sem
    for k, v in r.dict().items():
        if v is not None: settings[k] = v
    sem = threading.Semaphore(max(1, min(8, int(settings["concurrency"]))))
    save_settings(); return get_settings()

@app.post("/api/cookies")
async def upload_cookies(f: UploadFile = File(...)):
    COOKIES_F.write_bytes(await f.read()); return {"ok": True}

@app.delete("/api/cookies")
def delete_cookies():
    COOKIES_F.unlink(missing_ok=True); return {"ok": True}

@app.post("/api/update-engine")
def update_engine():
    r = subprocess.run([sys.executable, "-m", "pip", "install", "-U", "yt-dlp", "gallery-dl"], capture_output=True, text=True)
    return {"ok": r.returncode == 0, "log": r.stdout[-500:] + r.stderr[-500:], "note": "Server restart karo naya version load karne ke liye"}

def cleaner():
    while True:
        cutoff = time.time() - FILE_TTL_HOURS * 3600
        for d in DL.iterdir():
            try:
                if d.stat().st_mtime < cutoff:
                    shutil.rmtree(d, ignore_errors=True) if d.is_dir() else d.unlink()
            except Exception:
                pass
        time.sleep(600)

threading.Thread(target=cleaner, daemon=True).start()
app.mount("/", StaticFiles(directory=BASE / "static", html=True), name="static")

def lan_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.connect(("8.8.8.8", 80)); ip = s.getsockname()[0]; s.close(); return ip
    except Exception:
        return "127.0.0.1"

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    print("\n  OmniDL chal raha hai!")
    print(f"  PC pe Chrome:      http://localhost:{port}")
    print(f"  Phone (same WiFi): http://{lan_ip()}:{port}\n")
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="warning")
