from __future__ import annotations

import json
import queue
import re
import shutil
import subprocess
import threading
import uuid
import webbrowser
from collections import deque
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from zotify.config import Config, LoginHandler, Zotify
from zotify.const import (
    ALBUMS,
    ARTISTS,
    CONFIG_FILE,
    DISPLAY_NAME,
    EPISODES,
    EXPLICIT,
    IMAGES,
    LIMIT,
    MARKET_APPEND,
    NAME,
    OWNER,
    PLAYLISTS,
    PREMIUM,
    PUBLISHER,
    SEARCH_QUERY_SIZE,
    SEARCH_URL,
    SHOW,
    SHOWS,
    TRACKS,
    TYPE,
    URI,
    URL,
)
from zotify.termoutput import PrintChannel, Printer
from zotify.utils import ensure_path_is_file, safe_json_dump, safe_typecast

ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")

EDITABLE_CONFIG_KEYS: dict[str, type] = {
    "ROOT_PATH": str,
    "ROOT_PODCAST_PATH": str,
    "API_CLIENT_ID": str,
    "DOWNLOAD_QUALITY": str,
    "DOWNLOAD_FORMAT": str,
    "DOWNLOAD_REAL_TIME": bool,
    "SKIP_EXISTING": bool,
    "SKIP_PREVIOUSLY_DOWNLOADED": bool,
    "LYRICS_TO_FILE": bool,
    "LYRICS_TO_METADATA": bool,
    "EXPORT_M3U8": bool,
    "BULK_WAIT_TIME": float,
}


SPOTDL_FORMAT_MAP: dict[str, str] = {
    "copy": "mp3",
    "mp3": "mp3",
    "ogg": "ogg",
    "vorbis": "ogg",
    "opus": "opus",
    "aac": "m4a",
    "fdk_aac": "m4a",
    "m4a": "m4a",
    "flac": "flac",
    "wav": "wav",
}


def _find_spotdl() -> str | None:
    found = shutil.which("spotdl")
    if found:
        return found
    candidate = Path.home() / ".local" / "bin" / "spotdl"
    return str(candidate) if candidate.is_file() else None


def _run_spotdl(uris: list[str], state: GuiState, job_id: str) -> None:
    spotdl_bin = _find_spotdl()
    if not spotdl_bin:
        raise RuntimeError("spotdl executable not found. Install it with: pipx install spotdl")

    root_path = Path(str(Zotify.CONFIG.get_root_path())).expanduser()
    root_path.mkdir(parents=True, exist_ok=True)

    fmt = SPOTDL_FORMAT_MAP.get(str(Zotify.CONFIG.get_download_format()).lower(), "mp3")
    overwrite = "skip" if Zotify.CONFIG.get_skip_existing() else "force"

    cmd = [
        spotdl_bin,
        "download",
        *uris,
        "--format",
        fmt,
        "--overwrite",
        overwrite,
        "--threads",
        "2",
        "--simple-tui",
        "--output",
        str(root_path / "{list-name}/{artists} - {title}.{output-ext}"),
    ]
    if Zotify.CONFIG.get_skip_existing():
        cmd.append("--scan-for-songs")
    if Zotify.CONFIG.get_skip_previously_downloaded():
        archive_path = Config.def_sys_path() / "spotdl_archive.txt"
        archive_path.parent.mkdir(parents=True, exist_ok=True)
        cmd.extend(["--archive", str(archive_path)])
    if Zotify.CONFIG.get_lyrics_to_file() or Zotify.CONFIG.get_lyrics_to_metadata():
        cmd.extend(["--lyrics", "synced"])

    state.update_job(job_id, current_item="Resolving Spotify metadata...")
    state.add_log("INFO", f"Running spotDL ({fmt}) -> {root_path}")
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    assert proc.stdout is not None
    found_re = re.compile(r"Found\s+(\d+)\s+songs?", re.IGNORECASE)
    dl_re = re.compile(r'^Downloaded\s+"([^"]+)"')
    skip_re = re.compile(r"^Skipping\s+(.+?)(?:\s+\(|$)")
    for raw_line in proc.stdout:
        clean = ANSI_RE.sub("", raw_line).strip()
        if not clean:
            continue
        level = "ERROR" if "error" in clean.lower() else "INFO"
        state.add_log(level, clean)

        if m := found_re.search(clean):
            total = int(m.group(1))
            state.update_job(job_id, total_count=total, current_item=f"Downloading 0 / {total}...")
        elif m := dl_re.search(clean):
            state.advance_job(job_id, m.group(1))
        elif m := skip_re.search(clean):
            state.advance_job(job_id, f"Skipped: {m.group(1)}")
        elif any(err in clean for err in ("LookupError:", "AudioProviderError:", "FFmpegError:")):
            state.advance_job(job_id, "Skipped (unavailable)")

    ret = proc.wait()
    if ret != 0:
        raise RuntimeError(f"spotDL exited with code {ret}")


class GuiState:
    """Thread-safe state for the Zotify local web UI."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.logs: deque[dict[str, str]] = deque(maxlen=400)
        self.jobs: list[dict[str, Any]] = []
        self.job_queue: queue.Queue[str] = queue.Queue()
        self._hook_installed = False
        self.engine: str = self._load_engine_pref()

    @staticmethod
    def _prefs_path() -> Path:
        return Config.def_sys_path() / "gui_prefs.json"

    @classmethod
    def _load_engine_pref(cls) -> str:
        try:
            data = json.loads(cls._prefs_path().read_text(encoding="utf-8"))
            if data.get("DOWNLOAD_ENGINE") in {"spotdl", "zotify"}:
                return data["DOWNLOAD_ENGINE"]
        except Exception:
            pass
        return "spotdl"

    @classmethod
    def _save_engine_pref(cls, engine: str) -> None:
        path = cls._prefs_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"DOWNLOAD_ENGINE": engine}, indent=2), encoding="utf-8")

    def install_printer_hook(self) -> None:
        if self._hook_installed:
            return
        self._hook_installed = True
        orig_new_print = Printer.new_print
        state = self

        def hooked_new_print(channel: PrintChannel, msg: Any, *args: Any, **kwargs: Any) -> None:
            try:
                text = str(msg) if not isinstance(msg, str) else msg
                clean = ANSI_RE.sub("", text).strip()
                if clean:
                    state.add_log(channel.name, clean)
            except Exception:
                pass
            return orig_new_print(channel, msg, *args, **kwargs)

        Printer.new_print = staticmethod(hooked_new_print)

    def add_log(self, level: str, message: str) -> None:
        with self.lock:
            self.logs.append(
                {
                    "time": datetime.now().strftime("%H:%M:%S"),
                    "level": level,
                    "message": message,
                }
            )

    def enqueue(self, mode: str, label: str, uris: list[str] | None = None) -> dict[str, Any]:
        job = {
            "id": uuid.uuid4().hex[:8],
            "mode": mode,
            "label": label,
            "uris": uris or [],
            "status": "queued",
            "progress": 0,
            "done_count": 0,
            "total_count": 0,
            "current_item": "",
            "created_at": datetime.now().strftime("%H:%M:%S"),
            "finished_at": None,
            "error": None,
        }
        with self.lock:
            self.jobs.insert(0, job)
            if len(self.jobs) > 100:
                self.jobs = self.jobs[:100]
        self.job_queue.put(job["id"])
        self.add_log("INFO", f"Queued: {label}")
        return job

    def update_job(self, job_id: str, **fields: Any) -> None:
        with self.lock:
            job = self._find_job(job_id)
            if job:
                job.update(fields)

    def advance_job(self, job_id: str, item_label: str) -> None:
        with self.lock:
            job = self._find_job(job_id)
            if not job:
                return
            job["done_count"] += 1
            total = job["total_count"]
            if total > 0:
                job["progress"] = min(100, round(job["done_count"] / total * 100))
            job["current_item"] = item_label

    def _find_job(self, job_id: str) -> dict[str, Any] | None:
        for job in self.jobs:
            if job["id"] == job_id:
                return job
        return None

    def worker_loop(self) -> None:
        while True:
            job_id = self.job_queue.get()
            try:
                with self.lock:
                    job = self._find_job(job_id)
                    if not job:
                        continue
                    job["status"] = "running"

                Zotify.start_stats()
                from zotify.api import LikedSong, Query, VerifyLibrary
                mode = job["mode"]
                if mode == "urls":
                    if self.engine == "spotdl":
                        _run_spotdl(job["uris"], self, job_id)
                    else:
                        uri_str = " ".join(job["uris"])
                        Query(Zotify.DATETIME_LAUNCH).request(uri_str).execute()
                elif mode == "liked":
                    LikedSong(Zotify.DATETIME_LAUNCH).execute()
                elif mode == "verify":
                    VerifyLibrary(Zotify.DATETIME_LAUNCH).execute()
                else:
                    raise ValueError(f"Unsupported job mode: {mode}")

                with self.lock:
                    job["status"] = "done"
                    job["progress"] = 100
                    job["finished_at"] = datetime.now().strftime("%H:%M:%S")
                self.add_log("INFO", f"Finished: {job['label']}")
            except Exception as exc:
                with self.lock:
                    job = self._find_job(job_id)
                    if job:
                        job["status"] = "error"
                        job["error"] = str(exc)
                        job["finished_at"] = datetime.now().strftime("%H:%M:%S")
                self.add_log("ERROR", f"Failed ({job['label'] if job else job_id}): {exc}")
            finally:
                self.job_queue.task_done()


GUI_STATE = GuiState()


def _first_image(obj: dict[str, Any]) -> str:
    imgs = obj.get(IMAGES) or []
    if imgs and isinstance(imgs, list):
        return imgs[0].get(URL, "")
    return ""


def _search_spotify(query_str: str) -> dict[str, list[dict[str, Any]]]:
    from zotify.app import filter_search_query
    table_headers = (TRACKS, ALBUMS, ARTISTS, PLAYLISTS, EPISODES, SHOWS)
    params = filter_search_query(query_str, tuple(t[:-1] for t in table_headers))
    search_url = f"{SEARCH_URL}?{MARKET_APPEND}"
    params[LIMIT] = 50 if Zotify.CONFIG.permit_legacy_api() else 10
    items: dict[str, list[dict]] = Zotify.invoke_url_nextable(
        search_url,
        stripper=tuple(t for t in table_headers if t[:-1] in params[TYPE]),
        max=params.pop(SEARCH_QUERY_SIZE),
        params=params,
    )

    results: dict[str, list[dict[str, Any]]] = {}
    for item_type in table_headers:
        raw_list = [i for i in items.get(item_type, []) if i is not None]
        if not raw_list:
            continue
        formatted = []
        for entry in raw_list:
            subtitle = ""
            image = _first_image(entry)
            if item_type == TRACKS:
                subtitle = ", ".join(a[NAME] for a in entry.get(ARTISTS, []))
                image = _first_image(entry.get("album", {}))
            elif item_type == ALBUMS:
                subtitle = ", ".join(a[NAME] for a in entry.get(ARTISTS, []))
            elif item_type == PLAYLISTS:
                subtitle = entry.get(OWNER, {}).get(DISPLAY_NAME, "")
            elif item_type == EPISODES:
                subtitle = entry.get(SHOW, {}).get(NAME, "")
            elif item_type == SHOWS:
                subtitle = entry.get(PUBLISHER, "")
            formatted.append(
                {
                    "uri": entry.get(URI, ""),
                    "name": entry.get(NAME, ""),
                    "subtitle": subtitle,
                    "explicit": bool(entry.get(EXPLICIT, False)),
                    "image": image,
                }
            )
        results[item_type] = formatted
    return results


def _fetch_library(kind: str) -> list[dict[str, Any]]:
    from zotify.api import FollowedArtist, SavedAlbum, UserPlaylist
    Zotify.start_stats()
    if kind == "playlists":
        raw = UserPlaylist(Zotify.DATETIME_LAUNCH).fetch_user_items()
        return [
            {
                "uri": item.get(URI, ""),
                "name": item.get(NAME, ""),
                "subtitle": item.get(OWNER, {}).get(DISPLAY_NAME, ""),
                "image": _first_image(item),
                "tracks": item.get("tracks", {}).get("total"),
            }
            for item in raw
            if item
        ]
    if kind == "albums":
        raw = SavedAlbum(Zotify.DATETIME_LAUNCH).fetch_user_items()
        out = []
        for resp in raw:
            alb = resp.get("album", resp)
            out.append(
                {
                    "uri": alb.get(URI, ""),
                    "name": alb.get(NAME, ""),
                    "subtitle": ", ".join(a[NAME] for a in alb.get(ARTISTS, [])),
                    "image": _first_image(alb),
                }
            )
        return out
    if kind == "artists":
        raw = FollowedArtist(Zotify.DATETIME_LAUNCH).fetch_user_items()
        return [
            {
                "uri": item.get(URI, ""),
                "name": item.get(NAME, ""),
                "subtitle": "Followed Artist",
                "image": _first_image(item),
            }
            for item in raw
            if item
        ]
    raise ValueError(f"Unknown library kind: {kind}")


def _get_config_snapshot() -> dict[str, Any]:
    snap = {
        key: str(Zotify.CONFIG.Values.get(key, "")) if val_type is str else Zotify.CONFIG.Values.get(key)
        for key, val_type in EDITABLE_CONFIG_KEYS.items()
    }
    snap["DOWNLOAD_ENGINE"] = GUI_STATE.engine
    return snap


def _update_config(updates: dict[str, Any]) -> dict[str, Any]:
    if "DOWNLOAD_ENGINE" in updates and updates["DOWNLOAD_ENGINE"] in {"spotdl", "zotify"}:
        GUI_STATE.engine = updates["DOWNLOAD_ENGINE"]
        GUI_STATE._save_engine_pref(GUI_STATE.engine)
    for key, val_type in EDITABLE_CONFIG_KEYS.items():
        if key not in updates:
            continue
        Zotify.CONFIG.Values[key] = safe_typecast(updates, key, val_type)

    # Refresh quality/bitrate if changed
    _, quality, bitrate = Zotify.parse_dl_quality(Zotify.CONFIG.get_download_qual_pref())
    Zotify.DOWNLOAD_QUALITY = quality
    Zotify.DOWNLOAD_BITRATE = bitrate

    config_path = ensure_path_is_file(Config.def_sys_path(), CONFIG_FILE)
    safe_json_dump(config_path, {k: str(v) for k, v in Zotify.CONFIG.Values.items()})
    GUI_STATE.add_log("INFO", f"Saved settings to {config_path}")
    return _get_config_snapshot()


def _status_payload() -> dict[str, Any]:
    username = ""
    is_premium = False
    if Zotify.SESSION:
        username = Zotify.SESSION.username()
        is_premium = Zotify.SESSION.get_user_attribute(TYPE) == PREMIUM
    with GUI_STATE.lock:
        jobs = list(GUI_STATE.jobs)
        logs = list(GUI_STATE.logs)
    return {
        "version": Zotify.VERSION,
        "username": username,
        "premium": is_premium,
        "bitrate": Zotify.DOWNLOAD_BITRATE or "lossless",
        "client_api": Zotify.CONFIG.permit_client_api(),
        "oauth_ready": bool(LoginHandler.OAUTH),
        "root_path": str(Zotify.CONFIG.get_root_path()),
        "jobs": jobs,
        "logs": logs,
    }


def _enqueue_download(data: dict[str, Any]) -> dict[str, Any]:
    mode = data.get("mode", "urls")
    if mode == "urls":
        uris = data.get("uris") or []
        if isinstance(uris, str):
            uris = uris.split()
        uris = [u.strip() for u in uris if u and u.strip()]
        if not uris:
            raise ValueError("No URLs or URIs provided.")
        label = data.get("label") or (uris[0] if len(uris) == 1 else f"{len(uris)} items")
        return {"job": GUI_STATE.enqueue("urls", label, uris)}
    if mode == "liked":
        return {"job": GUI_STATE.enqueue("liked", "Liked Songs")}
    if mode == "verify":
        return {"job": GUI_STATE.enqueue("verify", "Verify Local Library")}
    raise ValueError(f"Unknown mode: {mode}")


class ZotifyJsApi:
    """Direct Python-JS bridge for pywebview (no localhost HTTP server)."""

    def get_status(self) -> dict[str, Any]:
        return _status_payload()

    def search(self, q: str) -> dict[str, Any]:
        q = (q or "").strip()
        if not q:
            return {"results": {}}
        if not Zotify.CONFIG.permit_client_api():
            raise RuntimeError("Client API is disabled in config.")
        return {"results": _search_spotify(q)}

    def get_library(self, kind: str) -> dict[str, Any]:
        if not Zotify.CONFIG.permit_client_api():
            raise RuntimeError("Client API is disabled in config.")
        return {"items": _fetch_library(kind)}

    def get_local_tracks(self) -> dict[str, Any]:
        audio_exts = {".mp3", ".m4a", ".ogg", ".opus", ".flac", ".wav"}
        root_path = Path(str(Zotify.CONFIG.get_root_path())).expanduser()
        tracks: list[dict[str, Any]] = []
        if root_path.exists():
            for p in root_path.rglob("*"):
                if p.is_file() and p.suffix.lower() in audio_exts:
                    stat = p.stat()
                    tracks.append(
                        {
                            "name": p.stem,
                            "folder": str(p.parent.relative_to(root_path)) if p.parent != root_path else "",
                            "ext": p.suffix.lstrip(".").upper(),
                            "size_mb": round(stat.st_size / (1024 * 1024), 1),
                            "mtime": stat.st_mtime,
                            "path": str(p),
                        }
                    )
        tracks.sort(key=lambda t: t["mtime"], reverse=True)
        return {"root": str(root_path), "tracks": tracks[:500]}

    def reveal_file(self, path: str) -> dict[str, bool]:
        target = Path(path).expanduser()
        if target.exists():
            subprocess.Popen(["open", "-R", str(target)])
            return {"ok": True}
        return {"ok": False}

    def get_audio_data(self, path: str) -> dict[str, str]:
        import base64
        import mimetypes

        target = Path(path).expanduser()
        if not target.is_file():
            raise FileNotFoundError(f"File not found: {path}")
        mime, _ = mimetypes.guess_type(str(target))
        mime = mime or "audio/mpeg"
        b64 = base64.b64encode(target.read_bytes()).decode("ascii")
        return {"data_url": f"data:{mime};base64,{b64}", "name": target.stem}

    def clear_finished_jobs(self) -> dict[str, bool]:
        with GUI_STATE.lock:
            GUI_STATE.jobs = [j for j in GUI_STATE.jobs if j["status"] in {"queued", "running"}]
        return {"ok": True}

    def download(self, data: dict[str, Any]) -> dict[str, Any]:
        return _enqueue_download(data)

    def get_config(self) -> dict[str, Any]:
        return {"config": _get_config_snapshot()}

    def save_config(self, data: dict[str, Any]) -> dict[str, Any]:
        return {"config": _update_config(data)}

    def open_music_folder(self) -> dict[str, str]:
        import subprocess
        path = Path(str(Zotify.CONFIG.get_root_path())).expanduser()
        path.mkdir(parents=True, exist_ok=True)
        subprocess.Popen(["open", str(path)])
        return {"path": str(path)}


class ZotifyGuiHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        try:
            if parsed.path == "/":
                html_path = Path(__file__).with_name("web_ui.html")
                content = html_path.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)
                return

            if parsed.path == "/api/status":
                self._send_json(_status_payload())
                return

            if parsed.path == "/api/search":
                qs = parse_qs(parsed.query)
                q = (qs.get("q") or [""])[0].strip()
                if not q:
                    self._send_json({"results": {}})
                    return
                if not Zotify.CONFIG.permit_client_api():
                    self._send_json({"error": "Client API is disabled in config."}, status=HTTPStatus.BAD_REQUEST)
                    return
                self._send_json({"results": _search_spotify(q)})
                return

            if parsed.path == "/api/library":
                qs = parse_qs(parsed.query)
                kind = (qs.get("type") or ["playlists"])[0]
                if not Zotify.CONFIG.permit_client_api():
                    self._send_json({"error": "Client API is disabled in config."}, status=HTTPStatus.BAD_REQUEST)
                    return
                self._send_json({"items": _fetch_library(kind)})
                return

            if parsed.path == "/api/config":
                self._send_json({"config": _get_config_snapshot()})
                return

            if parsed.path == "/api/local-tracks":
                self._send_json(ZotifyJsApi().get_local_tracks())
                return

            self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)
        except Exception as exc:
            self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        try:
            data = self._read_json()

            if parsed.path == "/api/download":
                try:
                    self._send_json(_enqueue_download(data))
                except ValueError as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return

            if parsed.path == "/api/config":
                updated = _update_config(data)
                self._send_json({"config": updated})
                return

            self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)
        except Exception as exc:
            self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)


def _start_server(port: int) -> ThreadingHTTPServer:
    try:
        return ThreadingHTTPServer(("127.0.0.1", port), ZotifyGuiHandler)
    except OSError:
        return ThreadingHTTPServer(("127.0.0.1", 0), ZotifyGuiHandler)


def _try_silent_login() -> None:
    """Attempt non-blocking login from saved credentials without opening OAuth port 4381."""
    try:
        creds = LoginHandler.get_creds_from_file(Zotify.CONFIG.get_credentials_location())
        LoginHandler.login5_cred_login(creds)
        if LoginHandler.SESSION:
            Zotify.SESSION = LoginHandler.SESSION
            _, quality, bitrate = Zotify.parse_dl_quality(Zotify.CONFIG.get_download_qual_pref())
            Zotify.DOWNLOAD_QUALITY = quality
            Zotify.DOWNLOAD_BITRATE = bitrate
    except Exception:
        pass
    try:
        if Zotify.CONFIG.permit_client_api():
            api_creds = LoginHandler.get_creds_from_file(Zotify.CONFIG.get_api_credentials_location())
            LoginHandler.oauth_cred_login(api_creds)
    except Exception:
        pass


def run_gui(port: int = 8765, open_browser: bool = True, web_only: bool = False) -> None:
    GUI_STATE.install_printer_hook()
    threading.Thread(target=_try_silent_login, daemon=True).start()
    worker = threading.Thread(target=GUI_STATE.worker_loop, daemon=True)
    worker.start()

    if not web_only:
        try:
            import webview

            html_content = Path(__file__).with_name("web_ui.html").read_text(encoding="utf-8")
            GUI_STATE.add_log("INFO", "Zotify desktop app started (direct bridge)")
            print("\nLaunching Zotify desktop window...")
            webview.create_window(
                "Zotify",
                html=html_content,
                js_api=ZotifyJsApi(),
                width=1240,
                height=820,
                min_size=(960, 640),
                text_select=True,
            )
            webview.start()
            Zotify.end()
            return
        except Exception as exc:
            print(f"Native window unavailable ({exc}); falling back to browser.")

    server = _start_server(port)
    actual_port = server.server_address[1]
    url = f"http://127.0.0.1:{actual_port}"
    GUI_STATE.add_log("INFO", f"Web UI started at {url}")
    print(f"\nZotify Web UI running at {url} (Press Ctrl+C to stop)")
    if open_browser:
        threading.Timer(0.4, lambda: webbrowser.open(url)).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down Zotify Web UI...")
    finally:
        server.server_close()
        Zotify.end()
