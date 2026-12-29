#!/usr/bin/env python3
"""
companycam-export — full-account CompanyCam exporter.

Pulls every project (active, archived, deleted) with its photos (original +
annotated), photo tags and comments, project comments, labels, assigned users,
documents, checklists and notepad, and writes them to an organized folder tree
with human-readable notes in every folder.

Safe to stop and re-run: finished files are skipped, so a second run only
fetches what is new or failed.

Configuration is entirely by environment variable (see companycam-export.env).
"""
from __future__ import annotations

import csv
import html
import json
import logging
import mimetypes
import os
import re
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import requests

VERSION = "1.6.1"

# ---------------------------------------------------------------- settings --


def env_bool(name: str, default: bool) -> bool:
    v = os.environ.get(name)
    if v is None or v.strip() == "":
        return default
    return v.strip().lower() in ("1", "true", "yes", "y", "on")


def env_int(name: str, default: int) -> int:
    v = os.environ.get(name, "").strip()
    return int(v) if v else default


API_BASE = os.environ.get("COMPANYCAM_API_BASE", "https://api.companycam.com/v2").rstrip("/")
API_HOST = urlparse(API_BASE).netloc
TOKEN = os.environ.get("COMPANYCAM_TOKEN", "").strip()
EXPORT_DIR = Path(os.environ.get("EXPORT_DIR", "/export"))
TZ = ZoneInfo(os.environ.get("TZ", "America/New_York"))
PER_PAGE = env_int("PER_PAGE", 100)
API_RATE_PER_MIN = env_int("API_RATE_PER_MIN", 200)   # CompanyCam allows ~240 GET/min
DOWNLOAD_WORKERS = env_int("DOWNLOAD_WORKERS", 6)
PHOTO_DETAILS = env_bool("PHOTO_DETAILS", True)        # per-photo tags + comments (2 calls/photo)
INCLUDE_ANNOTATED = env_bool("INCLUDE_ANNOTATED", True)
INCLUDE_DELETED = env_bool("INCLUDE_DELETED", True)
RECHECK_ALL = False                                    # this run re-scans finished projects (set on the status page)
DRY_RUN = env_bool("DRY_RUN", False)                   # list + write notes, no downloads
DEFAULT_LIMIT = 5                                      # first run is a test; change it on the status page (0 = all)
PROJECT_IDS = [x.strip() for x in os.environ.get("PROJECT_IDS", "").split(",") if x.strip()]
PROJECT_QUERY = os.environ.get("PROJECT_QUERY", "").strip()

# ---- storage: USB drive first, server only as a holding area ----
USB_PATH_SET = bool(os.environ.get("USB_PATH", "").strip())   # host path given in Dockhand?
USB_ROOT = Path(os.environ.get("USB_ROOT", "/usb"))           # where the drive is mounted in the container
USB_SUBDIR = os.environ.get("USB_SUBDIR", "CompanyCam-Export").strip() or "CompanyCam-Export"
USB_MIN_DISK_GB = env_int("USB_MIN_DISK_GB", 32)              # smaller = "drive not really there"
KEEP_SERVER_COPY = env_bool("KEEP_SERVER_COPY", False)        # true = keep a full copy on the server too
PUSH_ONLY = env_bool("PUSH_ONLY", False)                      # skip CompanyCam; just push held files to USB
WAIT_FOR_USB_MINUTES = env_int("WAIT_FOR_USB_MINUTES", 10)    # how often to look for the drive; 0 = don't wait

USB_MIN_FREE_PERCENT = env_int("USB_MIN_FREE_PERCENT", 10)    # starting value; change it on the status page
SERVER_MIN_FREE_GB = env_int("SERVER_MIN_FREE_GB", 50)        # never fill the SoFlo server past this
UI_ENABLED = env_bool("UI_ENABLED", True)                     # web status page
UI_PORT = env_int("UI_PORT_INTERNAL", 8080)                   # port inside the container
UI_PASSWORD = os.environ.get("UI_PASSWORD", "").strip()      # optional; blank = no password
CHECK_EVERY_MINUTES = env_int("CHECK_EVERY_MINUTES", 30)      # after a run, idle this long, then restart
                                                               # (Docker reconnects the USB drive on restart)

SERVER_DIR = EXPORT_DIR          # holding area on the server (always keeps _state)
STATE_DIR = SERVER_DIR / "_state"
STATUS_FOLDERS = {"active": "Active Projects", "archived": "Archived Projects", "deleted": "Deleted Projects"}

# ----------------------------------------------------------------- logging --

log = logging.getLogger("ccexport")


def setup_logging() -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%Y-%m-%d %H:%M:%S")
    log.setLevel(logging.INFO)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    fh = logging.FileHandler(STATE_DIR / "export.log", encoding="utf-8")
    fh.setFormatter(fmt)
    log.addHandler(sh)
    log.addHandler(fh)
    rh = _RingHandler()
    rh.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%H:%M:%S"))
    log.addHandler(rh)


class _RingHandler(logging.Handler):
    """Keeps the last few hundred log lines for the status page."""
    def emit(self, record):
        try:
            LOG_LINES.append(self.format(record))
        except Exception:
            pass


import collections  # noqa: E402

LOG_LINES: collections.deque = collections.deque(maxlen=300)
STATUS: dict = {"phase": "starting", "detail": "", "target": "", "project_index": 0,
                "project_total": 0, "project_name": "", "photos": 0, "annotated": 0,
                "documents": 0, "problems": 0, "api_calls": 0, "started": time.time(),
                "phase_started": time.time(), "push_done": 0, "push_total": 0, "exit_code": None, "disk_full": ""}


def set_phase(phase: str, detail: str = "") -> None:
    STATUS["phase"], STATUS["detail"], STATUS["phase_started"] = phase, detail, time.time()


STOP = threading.Event()
WAKE = threading.Event()     # wakes the drive-wait loop early (Push now / Stop)
CLOSE = threading.Event()    # (unused; kept for compatibility)
RESTART = threading.Event()  # end this cycle: exit so Docker restarts us (fresh USB mount)
TERMINATING = threading.Event()  # Docker/Dockhand is stopping the container
DISK_FULL = threading.Event()  # set when the target disk reaches its reserve; the run stops cleanly


def free_bytes(path: Path) -> int | None:
    try:
        fs = os.statvfs(path)
        return fs.f_bavail * fs.f_frsize
    except OSError:
        return None


RERUN = threading.Event()    # start another cycle as soon as the current run is done

# Changed on the status page and saved in _state/settings.json
SETTINGS: dict = {"usb_reserve_pct": USB_MIN_FREE_PERCENT, "paused": False,
                  "limit_projects": DEFAULT_LIMIT, "recheck": False}


def load_settings() -> None:
    saved = read_json(STATE_DIR / "settings.json", {})
    try:
        pct = int(saved.get("usb_reserve_pct", SETTINGS["usb_reserve_pct"]))
        if 1 <= pct <= 50:
            SETTINGS["usb_reserve_pct"] = pct
    except (TypeError, ValueError):
        pass
    SETTINGS["paused"] = bool(saved.get("paused", False))
    SETTINGS["recheck"] = bool(saved.get("recheck", False))
    limit = saved.get("limit_projects")
    if valid_limit(limit):
        SETTINGS["limit_projects"] = limit


def valid_limit(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and 0 <= v <= 1_000_000


def test_run() -> bool:
    """True if the project limit is leaving some projects out."""
    return 0 < SETTINGS["limit_projects"] < STATUS.get("project_count", 0)


def save_settings() -> None:
    write_json(STATE_DIR / "settings.json", SETTINGS)


def disk_total(path: Path) -> int | None:
    try:
        fs = os.statvfs(path)
        return fs.f_blocks * fs.f_frsize
    except OSError:
        return None


def usb_reserve_bytes() -> int:
    total = disk_total(USB_ROOT) or 0
    return int(total * SETTINGS["usb_reserve_pct"] / 100)


def reserve_for(path: Path) -> tuple[int, str]:
    """Bytes that must stay free on the disk holding `path`, and a label for messages."""
    try:
        on_server = os.stat(path).st_dev == os.stat(SERVER_DIR).st_dev
    except OSError:
        on_server = True
    if on_server:
        return SERVER_MIN_FREE_GB * 10**9, "SoFlo server"
    return usb_reserve_bytes(), "USB drive"


_disk_lock = threading.Lock()


def flag_disk_full(path: Path, why: str = "") -> None:
    with _disk_lock:  # parallel downloads may all hit it at once; report it once
        if DISK_FULL.is_set():
            return
        DISK_FULL.set()
    reserve, label = reserve_for(path)
    free = free_bytes(path) or 0
    if why:
        msg = (f"Stopped: the {label} ran out of space while saving a file ({free / 1e9:.1f} GB "
               f"reported free). Free up space or connect a bigger drive, then press Start — "
               f"it picks up where it left off.")
    else:
        keep = (f"{SETTINGS['usb_reserve_pct']}% = {reserve / 1e9:.1f} GB" if label == "USB drive"
                else f"{reserve / 1e9:.0f} GB")
        msg = (f"Stopped: the {label} is almost full ({free / 1e9:.1f} GB free; the exporter keeps "
               f"{keep} free). Free up space, connect a bigger drive, or lower the reserve on the "
               f"status page, then press Start — it picks up where it left off.")
    STATUS["disk_full"] = msg
    log.error(STATUS["disk_full"])


def space_ok(path: Path, incoming: int = 0) -> bool:
    """True if `incoming` more bytes fit on the disk holding `path` and leave the reserve free."""
    free = free_bytes(path)
    if free is None:
        return True  # can't tell; the write itself will fail safely if the disk is full
    reserve, _ = reserve_for(path)
    return free - incoming > reserve


def _on_signal(signum, _frame):
    log.warning("Stop requested (signal %s) — finishing the current project, then exiting.", signum)
    STOP.set()
    WAKE.set()
    CLOSE.set()
    RESTART.set()
    TERMINATING.set()


signal.signal(signal.SIGTERM, _on_signal)
signal.signal(signal.SIGINT, _on_signal)

# ----------------------------------------------------------------- helpers --

_INVALID = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}


def safe_name(text, maxlen: int = 80) -> str:
    """Windows/SMB-safe file or folder name."""
    s = _INVALID.sub("-", str(text or ""))
    s = re.sub(r"\s+", " ", s).strip(" .")
    s = s[:maxlen].rstrip(" .")
    if not s or s.upper() in _RESERVED:
        s = (s + "_") if s else "Untitled"
    return s


def to_dt(value) -> datetime | None:
    """CompanyCam returns Unix seconds in v2; tolerate ISO strings too."""
    if value in (None, "", 0):
        return None
    try:
        if isinstance(value, (int, float)) or (isinstance(value, str) and value.isdigit()):
            return datetime.fromtimestamp(int(value), tz=timezone.utc).astimezone(TZ)
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(TZ)
    except (ValueError, OSError, OverflowError):
        return None


def fmt_dt(value, pattern: str = "%Y-%m-%d %I:%M %p") -> str:
    d = to_dt(value)
    return d.strftime(pattern) if d else ""


def write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    tmp.replace(path)


def read_json(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def write_csv(path: Path, header: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # utf-8-sig so Excel opens accents/emoji correctly
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=header, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def md_escape(text) -> str:
    return str(text or "").replace("|", "\\|").replace("\n", " ").strip()


_TEXT_KEYS = ("plain_text", "plain_text_content", "text_content", "text", "content", "body", "value",
              "description", "notepad", "notes", "comment", "markdown", "html", "html_content")


def plain_text(v) -> str:
    """Text of a note field. The API docs say these are strings, but some come back as objects."""
    if v is None or isinstance(v, bool):
        return ""
    if isinstance(v, list):
        return "\n".join(t for t in map(plain_text, v) if t)
    if isinstance(v, dict):
        for k in _TEXT_KEYS:
            t = plain_text(v.get(k))
            if t and k.startswith("html"):
                t = re.sub(r"(?i)<br\s*/?>|</(p|div|li|h\d)>", "\n", t)
                t = html.unescape(re.sub(r"<[^>]+>", "", t)).strip()
            if t:
                return t
        # Unknown layout: keep the raw content rather than lose a note.
        if v and not any(k in v for k in _TEXT_KEYS):
            return json.dumps(v, ensure_ascii=False, default=str)
        return ""
    return str(v).strip()


def person_name(u: dict | None) -> str:
    if not u:
        return ""
    name = u.get("name") or " ".join(x for x in (u.get("first_name"), u.get("last_name")) if x)
    return name.strip() or u.get("email_address") or u.get("email") or ""


def address_line(addr: dict | None) -> str:
    if not addr:
        return ""
    street = ", ".join(x for x in (addr.get("street_address_1"), addr.get("street_address_2")) if x)
    tail = " ".join(x for x in (addr.get("state"), addr.get("postal_code")) if x)
    return ", ".join(x for x in (street, addr.get("city"), tail) if x)


def project_status(p: dict) -> str:
    if str(p.get("status", "")).lower() == "deleted" or p.get("deleted_at"):
        return "deleted"
    if p.get("archived") or str(p.get("status", "")).lower() == "archived":
        return "archived"
    return "active"


# ------------------------------------------------------------- API client --


class RateLimiter:
    def __init__(self, per_minute: int):
        self.interval = 60.0 / max(per_minute, 1)
        self.lock = threading.Lock()
        self.next_at = 0.0

    def wait(self) -> None:
        with self.lock:
            now = time.monotonic()
            if self.next_at > now:
                time.sleep(self.next_at - now)
                now = self.next_at
            self.next_at = now + self.interval


class FatalAuthError(RuntimeError):
    pass


class CompanyCam:
    def __init__(self, token: str):
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "User-Agent": f"companycam-export/{VERSION}",
        })
        self.limiter = RateLimiter(API_RATE_PER_MIN)
        self.calls = 0

    def get(self, path: str, params: dict | None = None):
        url = path if path.startswith("http") else f"{API_BASE}/{path.lstrip('/')}"
        delay = 2.0
        for attempt in range(1, 8):
            self.limiter.wait()
            try:
                r = self.session.get(url, params=params, timeout=60)
                self.calls += 1
            except requests.RequestException as e:
                log.warning("Network error on %s (%s) — retry %d", path, e, attempt)
                time.sleep(delay)
                delay = min(delay * 2, 120)
                continue
            if r.status_code == 200:
                try:
                    return r.json()
                except ValueError:
                    log.warning("Non-JSON response from %s", path)
                    return None
            if r.status_code == 401:
                raise FatalAuthError("CompanyCam rejected the token (401). Check COMPANYCAM_TOKEN.")
            if r.status_code in (403, 404):
                log.info("  %s → HTTP %s (skipped)", path, r.status_code)
                return None
            if r.status_code == 429 or r.status_code >= 500:
                wait = float(r.headers.get("Retry-After") or delay)
                log.warning("HTTP %s on %s — waiting %.0fs (retry %d)", r.status_code, path, wait, attempt)
                time.sleep(wait)
                delay = min(delay * 2, 120)
                continue
            log.warning("HTTP %s on %s: %s", r.status_code, path, r.text[:200])
            return None
        log.error("Giving up on %s after repeated failures", path)
        return None

    def paginate(self, path: str, params: dict | None = None):
        """Yield every item. Stops on an empty page or a page with nothing new,
        so it works whatever the server's real per_page cap is."""
        page, seen = 1, set()
        while not STOP.is_set():
            data = self.get(path, {**(params or {}), "page": page, "per_page": PER_PAGE})
            if isinstance(data, dict):  # tolerate {"projects": [...]} style wrappers
                data = next((v for v in data.values() if isinstance(v, list)), [])
            if not data:
                return
            fresh = [x for x in data if str(x.get("id")) not in seen]
            if not fresh:
                return
            for x in fresh:
                seen.add(str(x.get("id")))
                yield x
            page += 1

    def get_list(self, path: str) -> list:
        data = self.get(path)
        if isinstance(data, dict):
            data = next((v for v in data.values() if isinstance(v, list)), [])
        return data or []


# --------------------------------------------------------------- downloads --

_dl_session = requests.Session()
_dl_session.headers.update({"User-Agent": f"companycam-export/{VERSION}"})


def _ext_from(url: str, content_type: str | None) -> str:
    ext = Path(urlparse(url).path).suffix.lower()
    if ext and len(ext) <= 6 and ext[1:].isalnum():
        return ".jpg" if ext == ".jpeg" else ext
    if content_type:
        guess = mimetypes.guess_extension(content_type.split(";")[0].strip())
        if guess:
            return ".jpg" if guess in (".jpe", ".jpeg") else guess
    return ".bin"


def existing_file(folder: Path, stem: str) -> Path | None:
    if not folder.exists():
        return None
    for f in folder.glob(f"{glob_escape(stem)}.*"):
        if not f.name.endswith((".part", ".tmp")) and f.stat().st_size > 0:
            return f
    return None


def glob_escape(s: str) -> str:
    return re.sub(r"([\[\]*?])", r"[\1]", s)


def download(url: str, folder: Path, stem: str, mtime: datetime | None = None,
             auth_header: str | None = None) -> tuple[Path | None, str | None]:
    """Download url to folder/stem.<ext>. Returns (path, error)."""
    found = existing_file(folder, stem)
    if found:
        return found, None
    if DRY_RUN:
        return None, None
    if DISK_FULL.is_set():
        return None, "skipped: disk full"
    folder.mkdir(parents=True, exist_ok=True)
    if not space_ok(folder):
        flag_disk_full(folder)
        return None, "skipped: disk full"
    headers = {}
    if auth_header and urlparse(url).netloc == API_HOST:
        headers["Authorization"] = auth_header  # never send the token to the CDN
    delay, last_err = 2.0, None
    for attempt in range(1, 6):
        if STOP.is_set() and attempt > 1:
            break
        try:
            with _dl_session.get(url, headers=headers, stream=True, timeout=(20, 300)) as r:
                if r.status_code == 429 or r.status_code >= 500:
                    last_err = f"HTTP {r.status_code}"
                    time.sleep(float(r.headers.get("Retry-After") or delay))
                    delay = min(delay * 2, 60)
                    continue
                if r.status_code != 200:
                    return None, f"HTTP {r.status_code}"
                dest = folder / f"{stem}{_ext_from(url, r.headers.get('Content-Type'))}"
                part = dest.with_name(dest.name + ".part")
                with part.open("wb") as f:
                    for chunk in r.iter_content(1024 * 256):
                        f.write(chunk)
                if part.stat().st_size == 0:
                    part.unlink(missing_ok=True)
                    last_err = "empty file"
                    continue
                part.replace(dest)
                if mtime:
                    ts = mtime.timestamp()
                    os.utime(dest, (ts, ts))
                return dest, None
        except requests.RequestException as e:
            last_err = str(e)
            time.sleep(delay)
            delay = min(delay * 2, 60)
        except OSError as e:  # disk full, drive pulled, permissions…
            import errno
            try:
                part.unlink(missing_ok=True)  # type: ignore[possibly-undefined]
            except (OSError, NameError):
                pass
            if e.errno in (errno.ENOSPC, errno.EDQUOT):
                flag_disk_full(folder, "write failed: disk full")
                return None, "disk full"
            return None, f"write error: {e}"
    return None, last_err or "download failed"


# ------------------------------------------------------------ photo fields --


def pick_uris(photo: dict) -> tuple[str | None, str | None]:
    """Return (original_url, annotated_url)."""
    uris = photo.get("uris") or []
    by_type: dict[str, str] = {}
    for u in uris:
        t = str(u.get("type", "")).lower()
        link = u.get("uri") or u.get("url")
        if t and link:
            by_type[t] = link
    original = by_type.get("original") or by_type.get("large") or by_type.get("web") or photo.get("photo_url")
    annotated = None
    for key in ("original_annotation", "annotation", "large_annotation", "web_annotation"):
        if key in by_type:
            annotated = by_type[key]
            break
    if not annotated:
        annotated = next((v for k, v in by_type.items() if "annotat" in k), None)
    if annotated == original:
        annotated = None
    return original, annotated


def tag_names(tags) -> list[str]:
    out = []
    for t in tags or []:
        if isinstance(t, dict):
            out.append(t.get("display_value") or t.get("value") or t.get("name") or "")
        else:
            out.append(str(t))
    return [x for x in out if x]


def comment_lines(comments) -> list[str]:
    lines = []
    for c in comments or []:
        who = c.get("creator_name") or person_name(c.get("creator")) or "Unknown"
        when = fmt_dt(c.get("created_at"))
        text = plain_text(c.get("content")) or plain_text(c.get("comment"))
        if text:
            lines.append(f"{when} — {who}: {text}")
    return lines


# ----------------------------------------------------------- checklists --


def render_checklist(cl: dict) -> str:
    """Best-effort Markdown rendering; the raw JSON is saved alongside."""
    title = cl.get("name") or cl.get("title") or f"Checklist {cl.get('id')}"
    out = [f"# {title}", ""]
    done = cl.get("completed_at")
    out.append(f"**Status:** {'Completed ' + fmt_dt(done) if done else 'Not completed'}")
    if cl.get("creator_name"):
        out.append(f"**Created by:** {cl['creator_name']} on {fmt_dt(cl.get('created_at'))}")
    out.append("")

    def task_line(t: dict) -> str:
        mark = "x" if t.get("completed_at") or t.get("completed") else " "
        label = t.get("title") or t.get("name") or t.get("label") or "(untitled item)"
        extra = []
        if t.get("completed_by_name"):
            extra.append(f"by {t['completed_by_name']}")
        if t.get("completed_at"):
            extra.append(fmt_dt(t["completed_at"]))
        note = plain_text(t.get("notes")) or plain_text(t.get("description"))
        if note:
            extra.append(f"— {note}")
        return f"- [{mark}] {label}" + (f" ({' '.join(extra)})" if extra else "")

    for t in cl.get("sectionless_tasks") or cl.get("tasks") or cl.get("items") or []:
        if isinstance(t, dict):
            out.append(task_line(t))
    for s in cl.get("sections") or []:
        out += ["", f"## {s.get('title') or s.get('name') or 'Section'}"]
        for t in s.get("tasks") or s.get("items") or []:
            if isinstance(t, dict):
                out.append(task_line(t))
    return "\n".join(out) + "\n"


# --------------------------------------------------------------- exporter --


class Exporter:
    def __init__(self, cc: CompanyCam):
        self.cc = cc
        self.auth_header = cc.session.headers["Authorization"]
        self.folders: dict[str, str] = read_json(STATE_DIR / "folders.json", {})
        self.done: dict[str, dict] = read_json(STATE_DIR / "done.json", {})
        self.summary_rows: list[dict] = []
        self.failures: list[str] = []
        self.totals = {"projects": 0, "photos": 0, "annotated": 0, "documents": 0,
                       "checklists": 0, "skipped_unchanged": 0}
        self.users: dict[str, dict] = {}
        self.pool = ThreadPoolExecutor(max_workers=DOWNLOAD_WORKERS)

    # ---- state
    def save_state(self) -> None:
        write_json(STATE_DIR / "folders.json", self.folders)
        write_json(STATE_DIR / "done.json", self.done)

    def project_dir(self, p: dict) -> Path:
        pid = str(p["id"])
        if pid in self.folders:          # keep the same folder even if renamed in CompanyCam
            return EXPORT_DIR / self.folders[pid]
        # Folder = "123 Oak St [ID]" to keep paths short; the project name lives in _PROJECT_NOTES.md.
        # Projects with no street address fall back to the project name.
        street = ((p.get("address") or {}).get("street_address_1") or "").strip()
        label = street or (p.get("name") or "").strip() or "No address"
        rel = Path(STATUS_FOLDERS[project_status(p)]) / f"{safe_name(label, 60)} [{pid}]"
        self.folders[pid] = rel.as_posix()
        return EXPORT_DIR / rel

    # ---- company-level data
    def export_company(self) -> None:
        log.info("Exporting company-level data (company, users, tags, groups)…")
        set_phase("exporting", "Reading company data and the project list…")
        cdir = EXPORT_DIR / "_Company"
        company = self.cc.get("company") or {}
        users = list(self.cc.paginate("users"))
        tags = list(self.cc.paginate("tags"))
        groups = list(self.cc.paginate("groups"))
        self.users = {str(u.get("id")): u for u in users}
        write_json(cdir / "company.json", company)
        write_json(cdir / "users.json", users)
        write_json(cdir / "tags.json", tags)
        write_json(cdir / "groups.json", groups)
        write_csv(cdir / "users.csv", ["id", "name", "email", "phone", "role", "status"], [
            {"id": u.get("id"), "name": person_name(u), "email": u.get("email_address"),
             "phone": u.get("phone_number"), "role": u.get("user_role"), "status": u.get("status")}
            for u in users])
        write_text(cdir / "_README.md",
                   f"# Company data\n\nExported {datetime.now(TZ):%Y-%m-%d %I:%M %p}.\n\n"
                   f"- company.json — account profile ({company.get('name', '')})\n"
                   f"- users.json / users.csv — {len(users)} users\n"
                   f"- tags.json — {len(tags)} photo tags\n"
                   f"- groups.json — {len(groups)} user groups\n")

    # ---- one project
    def export_project(self, p: dict) -> None:
        pid = str(p["id"])
        pdir = self.project_dir(p)
        status = project_status(p)
        updated = str(p.get("updated_at") or "")
        prev = self.done.get(pid)
        # Finished before? Skip it — even if its files now live on a USB drive that is unplugged.
        if prev and not RECHECK_ALL and prev.get("updated_at") == updated and (
                pdir.exists() or prev.get("location") == "usb"):
            self.totals["skipped_unchanged"] += 1
            self.summary_rows.append(prev["row"])
            return

        log.info("Project %s — %s", pid, p.get("name"))
        data_dir = pdir / "_data"
        write_json(data_dir / "project.json", p)

        labels = self.cc.get_list(f"projects/{pid}/labels")
        assigned = self.cc.get_list(f"projects/{pid}/assigned_users")
        collaborators = self.cc.get_list(f"projects/{pid}/collaborators")
        comments = list(self.cc.paginate(f"projects/{pid}/comments"))
        documents = list(self.cc.paginate(f"projects/{pid}/documents"))
        checklists = self.cc.get_list(f"projects/{pid}/checklists")
        photos = list(self.cc.paginate(f"projects/{pid}/photos"))
        for name, obj in (("labels", labels), ("assigned_users", assigned), ("collaborators", collaborators),
                          ("comments", comments), ("documents", documents)):
            write_json(data_dir / f"{name}.json", obj)

        # -- photo details (cached between runs)
        cache_path = data_dir / "photos.json"
        cache = {str(x["id"]): x for x in read_json(cache_path, [])}
        records = []
        for ph in photos:
            phid = str(ph.get("id"))
            rec = dict(ph)
            old = cache.get(phid, {})
            if PHOTO_DETAILS:
                if "_tags" in old and "_comments" in old:
                    rec["_tags"], rec["_comments"] = old["_tags"], old["_comments"]
                else:
                    rec["_tags"] = self.cc.get_list(f"photos/{phid}/tags")
                    rec["_comments"] = self.cc.get_list(f"photos/{phid}/comments")
            else:
                rec["_tags"] = ph.get("tags") or old.get("_tags") or []
                rec["_comments"] = old.get("_comments") or []
            records.append(rec)
            if STOP.is_set():
                break
        write_json(cache_path, records)

        # -- downloads
        jobs = {}
        failed: list[str] = []
        photo_dir = pdir / "Photos"
        for rec in records:
            phid = str(rec.get("id"))
            taken = to_dt(rec.get("captured_at") or rec.get("created_at"))
            day = taken.strftime("%Y-%m-%d") if taken else "Undated"
            stem = f"{taken:%Y-%m-%d_%H%M%S}_{phid}" if taken else phid
            orig, ann = pick_uris(rec)
            rec["_folder"], rec["_stem"] = day, stem
            if orig:
                jobs[self.pool.submit(download, orig, photo_dir / day, stem, taken, self.auth_header)] = (rec, "_file")
            else:
                failed.append(f"photo {phid}: no download URL")
            if INCLUDE_ANNOTATED and ann:
                jobs[self.pool.submit(download, ann, photo_dir / day, f"{stem}_annotated", taken,
                                      self.auth_header)] = (rec, "_annotated_file")

        doc_dir = pdir / "Documents"
        used: set[str] = set()
        for d in documents:
            base = safe_name(Path(d.get("name") or f"document_{d.get('id')}").stem, 80)
            if base.lower() in used:
                base = f"{base} ({d.get('id')})"
            used.add(base.lower())
            url = d.get("url") or d.get("uri") or d.get("download_url")
            d["_stem"] = base
            if url:
                jobs[self.pool.submit(download, url, doc_dir, base, to_dt(d.get("created_at")),
                                      self.auth_header)] = (d, "_file")
            else:
                failed.append(f"document {d.get('id')} ({d.get('name')}): no download URL")

        for fut in as_completed(jobs):
            obj, key = jobs[fut]
            path, err = fut.result()
            if path:
                obj[key] = path.relative_to(pdir).as_posix()
            elif err:
                failed.append(f"{key.strip('_')} for {obj.get('id')}: {err}")

        # -- checklists
        cl_dir = pdir / "Checklists"
        for cl in checklists:
            detail = self.cc.get(f"projects/{pid}/checklists/{cl.get('id')}") or cl
            stem = safe_name(detail.get("name") or f"Checklist {cl.get('id')}", 70) + f" [{cl.get('id')}]"
            write_json(cl_dir / "_data" / f"{stem}.json", detail)
            write_text(cl_dir / f"{stem}.md", render_checklist(detail))

        # -- notes & indexes
        self.write_photo_index(pdir, records)
        self.write_project_notes(pdir, p, status, labels, assigned, collaborators, comments,
                                 documents, checklists, records, failed)
        if documents:
            write_text(doc_dir / "_README.md", self.documents_notes(p, documents))

        n_ann = sum(1 for r in records if r.get("_annotated_file"))
        self.totals["projects"] += 1
        self.totals["photos"] += sum(1 for r in records if r.get("_file"))
        self.totals["annotated"] += n_ann
        self.totals["documents"] += sum(1 for d in documents if d.get("_file"))
        self.totals["checklists"] += len(checklists)
        self.failures += [f"[{pid}] {p.get('name')}: {f}" for f in failed]

        row = self.summary_row(p, status, pdir, records, documents, checklists, failed)
        self.summary_rows.append(row)
        if not failed and not DRY_RUN and not STOP.is_set():
            self.done[pid] = {"updated_at": updated, "row": row,
                              "location": "server" if EXPORT_DIR == SERVER_DIR else "usb"}
        else:
            self.done.pop(pid, None)  # make the next run retry this project
        self.save_state()

    # ---- notes writers
    def write_photo_index(self, pdir: Path, records: list[dict]) -> None:
        rows = []
        for r in sorted(records, key=lambda x: (to_dt(x.get("captured_at")) or datetime.min.replace(tzinfo=TZ))):
            coords = r.get("coordinates") or {}
            rows.append({
                "photo_id": r.get("id"),
                "file": r.get("_file", ""),
                "annotated_file": r.get("_annotated_file", ""),
                "taken": fmt_dt(r.get("captured_at")),
                "uploaded": fmt_dt(r.get("created_at")),
                "taken_by": r.get("creator_name") or person_name(self.users.get(str(r.get("creator_id")))),
                "description": plain_text(r.get("description")),
                "tags": "; ".join(tag_names(r.get("_tags"))),
                "comments": " | ".join(comment_lines(r.get("_comments"))),
                "latitude": coords.get("lat", ""),
                "longitude": coords.get("lon", coords.get("lng", "")),
                "internal_only": r.get("internal", ""),
                "companycam_link": r.get("photo_url") or "",
            })
        write_csv(pdir / "Photos" / "_PHOTO_INDEX.csv", list(rows[0].keys()) if rows else
                  ["photo_id", "file"], rows)

        # human-readable photo notes, grouped by day
        lines = ["# Photo notes", "",
                 "Every photo in this project, oldest first. Files are in the dated folders here, "
                 "named `date_time_photoID`. `_annotated` copies include markup drawn in CompanyCam.", ""]
        current = None
        for row in rows:
            day = row["taken"][:10] or "Undated"
            if day != current:
                lines += ["", f"## {day}", ""]
                current = day
            bits = [f"**{row['taken'][11:] or '—'}** `{Path(row['file']).name or 'not downloaded'}`"]
            if row["taken_by"]:
                bits.append(f"by {row['taken_by']}")
            lines.append("- " + " ".join(bits))
            if row["description"]:
                lines.append(f"  - Caption: {row['description']}")
            if row["tags"]:
                lines.append(f"  - Tags: {row['tags']}")
            for c in (row["comments"].split(" | ") if row["comments"] else []):
                lines.append(f"  - Comment: {c}")
        write_text(pdir / "Photos" / "_PHOTO_NOTES.md", "\n".join(lines) + "\n")

    def documents_notes(self, p: dict, documents: list[dict]) -> str:
        lines = [f"# Documents — {p.get('name')}", "", "| File | Uploaded | By | Size |", "|---|---|---|---|"]
        for d in documents:
            size = d.get("byte_size") or 0
            lines.append(f"| {md_escape(Path(d.get('_file') or d.get('name') or '').name)} | "
                         f"{fmt_dt(d.get('created_at'))} | {md_escape(d.get('creator_name'))} | "
                         f"{(size / 1048576):.1f} MB |" if size else
                         f"| {md_escape(Path(d.get('_file') or d.get('name') or '').name)} | "
                         f"{fmt_dt(d.get('created_at'))} | {md_escape(d.get('creator_name'))} | |")
        return "\n".join(lines) + "\n"

    def write_project_notes(self, pdir, p, status, labels, assigned, collaborators, comments,
                            documents, checklists, records, failed) -> None:
        addr = p.get("address") or {}
        coords = p.get("coordinates") or {}
        contact = p.get("primary_contact") or {}
        lat, lon = coords.get("lat"), coords.get("lon", coords.get("lng"))
        days = {}
        for r in records:
            d = r.get("_folder", "Undated")
            days[d] = days.get(d, 0) + 1
        n_ann = sum(1 for r in records if r.get("_annotated_file"))

        L = [f"# {p.get('name') or 'Untitled project'}", ""]
        L += [f"- **Status:** {status.title()}",
              f"- **Address:** {address_line(addr) or '—'}"]
        if lat and lon:
            L.append(f"- **Map:** https://www.google.com/maps?q={lat},{lon}")
        if contact:
            c = " / ".join(x for x in (contact.get("name"), contact.get("phone_number") or contact.get("phone"),
                                       contact.get("email")) if x)
            if c:
                L.append(f"- **Primary contact:** {c}")
        L += [f"- **Created:** {fmt_dt(p.get('created_at'))}" + (f" by {p['creator_name']}" if p.get("creator_name") else ""),
              f"- **Last activity:** {fmt_dt(p.get('updated_at'))}",
              f"- **Labels:** {', '.join(tag_names(labels)) or '—'}",
              f"- **Assigned users:** {', '.join(filter(None, map(person_name, assigned))) or '—'}"]
        if collaborators:
            L.append(f"- **Collaborators:** {', '.join(filter(None, map(person_name, collaborators)))}")
        L += [f"- **CompanyCam project ID:** {p.get('id')}"]
        if p.get("project_url") or p.get("public_url"):
            L.append(f"- **CompanyCam link:** {p.get('project_url') or p.get('public_url')}")

        L += ["", "## What's in this folder", "",
              f"- `Photos/` — {len(records)} photos" + (f" ({n_ann} with annotated copies)" if n_ann else "")
              + ", sorted into folders by the date taken. Captions, tags and comments are in "
                "`Photos/_PHOTO_NOTES.md` and `Photos/_PHOTO_INDEX.csv`.",
              f"- `Documents/` — {len(documents)} files" + (" (list in `Documents/_README.md`)" if documents else ""),
              f"- `Checklists/` — {len(checklists)} checklists, one readable `.md` file each",
              "- `_data/` — the raw CompanyCam data (JSON) for re-importing or auditing", ""]

        notepad = plain_text(p.get("notepad")) or plain_text(p.get("notes"))
        L += ["## Project notepad", "", notepad or "_(empty)_", ""]

        L += ["## Project comments", ""]
        cl = comment_lines(comments)
        L += [f"- {c}" for c in cl] if cl else ["_(none)_"]
        L.append("")

        if checklists:
            L += ["## Checklists", ""]
            for c in checklists:
                st = "completed " + fmt_dt(c.get("completed_at")) if c.get("completed_at") else "not completed"
                L.append(f"- {c.get('name') or c.get('id')} — {st}")
            L.append("")

        if days:
            L += ["## Photo timeline", "", "| Date | Photos |", "|---|---|"]
            L += [f"| {d} | {n} |" for d, n in sorted(days.items())]
            L.append("")

        L += ["## Export record", "",
              f"Exported {datetime.now(TZ):%Y-%m-%d %I:%M %p} by companycam-export v{VERSION}."]
        if DRY_RUN:
            L.append("DRY RUN — files were not downloaded.")
        if failed:
            L += ["", "**Items that did not download (re-run the exporter to retry):**", ""]
            L += [f"- {f}" for f in failed]
        write_text(pdir / "_PROJECT_NOTES.md", "\n".join(L) + "\n")

    def summary_row(self, p, status, pdir, records, documents, checklists, failed) -> dict:
        addr = p.get("address") or {}
        contact = p.get("primary_contact") or {}
        return {
            "project_id": p.get("id"), "name": p.get("name"), "status": status,
            "street_1": addr.get("street_address_1"), "street_2": addr.get("street_address_2"),
            "city": addr.get("city"), "state": addr.get("state"), "zip": addr.get("postal_code"),
            "country": addr.get("country"),
            "contact_name": contact.get("name"), "contact_phone": contact.get("phone_number") or contact.get("phone"),
            "contact_email": contact.get("email"),
            "photos": len(records), "documents": len(documents), "checklists": len(checklists),
            "created": fmt_dt(p.get("created_at")), "last_activity": fmt_dt(p.get("updated_at")),
            "folder": pdir.relative_to(EXPORT_DIR).as_posix(), "problems": len(failed),
        }

    # ---- top-level outputs
    def write_index(self, started: datetime) -> None:
        rows = sorted(self.summary_rows, key=lambda r: (r["status"], str(r["name"] or "").lower()))
        header = ["project_id", "name", "status", "street_1", "street_2", "city", "state", "zip", "country",
                  "contact_name", "contact_phone", "contact_email", "photos", "documents", "checklists",
                  "created", "last_activity", "folder", "problems"]
        write_csv(EXPORT_DIR / "_ALL_PROJECTS.csv", header, rows)
        self.write_jobber_csv(rows)

        for status, folder in STATUS_FOLDERS.items():
            sub = [r for r in rows if r["status"] == status]
            if not sub:
                continue
            lines = [f"# {folder}", "", f"{len(sub)} projects. Open a folder's `_PROJECT_NOTES.md` for details.", "",
                     "| Project | Address | Photos | Docs | Last activity |", "|---|---|---|---|---|"]
            for r in sub:
                a = ", ".join(x for x in (r["street_1"], r["city"]) if x)
                lines.append(f"| {md_escape(r['name'])} | {md_escape(a)} | {r['photos']} | {r['documents']} | "
                             f"{r['last_activity'][:10]} |")
            write_text(EXPORT_DIR / folder / "_README.md", "\n".join(lines) + "\n")

        finished = datetime.now(TZ)
        complete = not STOP.is_set() and not DISK_FULL.is_set()
        L = ["# CompanyCam export", "",
             f"- **Started:** {started:%Y-%m-%d %I:%M %p}",
             f"- **Finished:** {finished:%Y-%m-%d %I:%M %p}" + ("" if complete else (" (stopped early: out of disk space — free up space, then re-run)" if DISK_FULL.is_set()
                                     else " (stopped early — re-run to finish)")),
             f"- **Projects in this export:** {len(rows)}"
             + (f" of {STATUS['project_count']} — **TEST RUN, not the full export.** Set the project limit "
                f"to 0 on the status page to export everything." if test_run() else ""),
             f"- **Processed this run:** {self.totals['projects']} "
             f"(unchanged since last run, skipped: {self.totals['skipped_unchanged']})",
             f"- **Photos downloaded this run:** {self.totals['photos']} (+{self.totals['annotated']} annotated copies)",
             f"- **Documents downloaded this run:** {self.totals['documents']}",
             f"- **Checklists this run:** {self.totals['checklists']}",
             f"- **API calls this run:** {self.cc.calls}", "",
             "## How this export is organized", "",
             "- `Active Projects/`, `Archived Projects/`, `Deleted Projects/` — one folder per CompanyCam project, "
             "named `Street address [CompanyCam ID]` (project name if there's no address). "
             "`_ALL_PROJECTS.csv` maps each folder to its project name.",
             "- Inside each project: `_PROJECT_NOTES.md` (address, contact, labels, notepad, comments, checklist "
             "status, photo timeline), `Photos/` by date, `Documents/`, `Checklists/`, and `_data/` (raw JSON).",
             "- `_ALL_PROJECTS.csv` — every project in one spreadsheet, with its folder path.",
             "- `_Jobber/jobber_clients_import.csv` — a draft client list for Jobber's Import Clients tool. "
             "Review it before importing.",
             "- `_Company/` — users, tags and groups.",
             "- `_state/` — progress files and `export.log`. Leave it in place so re-runs can resume.", ""]
        if self.failures:
            L += [f"## Problems ({len(self.failures)})", "",
                  "Re-run the exporter; it retries only what is missing.", ""]
            L += [f"- {f}" for f in self.failures[:500]]
            if len(self.failures) > 500:
                L.append(f"- …and {len(self.failures) - 500} more (see `_state/export.log`)")
        else:
            L.append("No download problems this run.")
        write_text(EXPORT_DIR / "_EXPORT_SUMMARY.md", "\n".join(L) + "\n")

    def write_jobber_csv(self, rows: list[dict]) -> None:
        out, seen = [], set()
        for r in rows:
            if r["status"] == "deleted":
                continue
            key = (str(r["street_1"] or "").lower().strip(), str(r["contact_name"] or r["name"] or "").lower().strip())
            if key in seen:
                continue
            seen.add(key)
            first = last = company = ""
            if r["contact_name"]:
                parts = str(r["contact_name"]).split()
                first, last = parts[0], " ".join(parts[1:])
            else:
                company = r["name"] or ""
            out.append({
                "First Name": first, "Last Name": last, "Company Name": company,
                "Phone": r["contact_phone"] or "", "Email": r["contact_email"] or "",
                "Street 1": r["street_1"] or "", "Street 2": r["street_2"] or "", "City": r["city"] or "",
                "State": r["state"] or "", "Zip Code": r["zip"] or "", "Country": r["country"] or "",
                "Tags": "CompanyCam import", "Notes": f"CompanyCam project: {r['name']} (ID {r['project_id']})",
            })
        write_csv(EXPORT_DIR / "_Jobber" / "jobber_clients_import.csv",
                  ["First Name", "Last Name", "Company Name", "Phone", "Email", "Street 1", "Street 2", "City",
                   "State", "Zip Code", "Country", "Tags", "Notes"], out)
        write_text(EXPORT_DIR / "_Jobber" / "_README.md",
                   "# Jobber client import (draft)\n\n"
                   "One row per CompanyCam project address (deleted projects left out, duplicates removed). "
                   "Projects with no primary contact use the project name as the Company Name — fix those "
                   "rows by hand.\n\n"
                   "Import in Jobber: Clients → More Actions → Import Clients, then check the column mapping. "
                   "If your clients are already in Jobber or QuickBooks, compare first so you don't create "
                   "duplicates.\n")

    # ---- main loop
    def run(self) -> int:
        started = datetime.now(TZ)
        log.info("companycam-export v%s → %s%s", VERSION, EXPORT_DIR, " (DRY RUN)" if DRY_RUN else "")
        self.export_company()

        if PROJECT_IDS:
            projects = [x for x in (self.cc.get(f"projects/{i}") for i in PROJECT_IDS) if x]
        else:
            params = {"query": PROJECT_QUERY} if PROJECT_QUERY else {}
            projects = list(self.cc.paginate("projects", params))
            if INCLUDE_DELETED and not PROJECT_QUERY:
                # some accounts only return deleted projects when asked explicitly
                have = {str(p["id"]) for p in projects}
                projects += [p for p in self.cc.paginate("projects", {"status": "deleted"})
                             if str(p["id"]) not in have]
        if not INCLUDE_DELETED:
            projects = [p for p in projects if project_status(p) != "deleted"]
        log.info("Found %d projects.", len(projects))
        write_json(STATE_DIR / "projects_list.json", projects)

        STATUS["project_count"] = len(projects)
        if test_run():
            log.warning("Test run: only the first %d of %d projects (change the limit on the status page).",
                        SETTINGS["limit_projects"], len(projects))
        set_phase("exporting", f"{len(projects)} projects found")
        for i, p in enumerate(projects, 1):
            # Read every time, so a new limit from the status page applies mid-run.
            total = min(SETTINGS["limit_projects"] or len(projects), len(projects))
            STATUS["project_total"] = total
            if i > total or STOP.is_set() or DISK_FULL.is_set():
                break
            if not space_ok(EXPORT_DIR):
                flag_disk_full(EXPORT_DIR)
                break
            STATUS.update(project_index=i, project_name=p.get("name") or "", photos=self.totals["photos"],
                          annotated=self.totals["annotated"], documents=self.totals["documents"],
                          problems=len(self.failures), api_calls=self.cc.calls,
                          target="USB drive" if EXPORT_DIR != SERVER_DIR else "server")
            # Drive plugged in mid-run? Send the rest straight to it.
            if (EXPORT_DIR == SERVER_DIR and USB_PATH_SET and not KEEP_SERVER_COPY
                    and usb_check()[0]):
                log.info("USB drive detected — sending the rest of the export straight to it.")
                set_output(usb_dest())
            # Drive unplugged mid-run? Switch to the server holding area and carry on.
            if EXPORT_DIR != SERVER_DIR and not usb_check()[0]:
                log.warning("USB drive is no longer available — saving the rest on the server; "
                            "it will be pushed to the drive when it's back.")
                set_output(SERVER_DIR)
            try:
                self.export_project(p)
            except FatalAuthError:
                raise
            except Exception as e:  # keep going; one bad project shouldn't stop the export
                log.exception("Project %s failed: %s", p.get("id"), e)
                self.failures.append(f"[{p.get('id')}] {p.get('name')}: {e}")
                self.done.pop(str(p.get("id")), None)
            if i % 10 == 0 or i == total:
                log.info("Progress: %d/%d projects, %d API calls so far", i, total, self.cc.calls)

        self.pool.shutdown(wait=True)
        self.save_state()
        self.write_index(started)
        STATUS.update(photos=self.totals["photos"], annotated=self.totals["annotated"],
                      documents=self.totals["documents"], problems=len(self.failures),
                      api_calls=self.cc.calls)
        if DISK_FULL.is_set():
            log.warning("Stopped early: out of disk space. Progress is saved; Start again after freeing space.")
        else:
            log.info("Done. %d problems. Summary: %s", len(self.failures), EXPORT_DIR / "_EXPORT_SUMMARY.md")
            # A re-check counts only if it got all the way through. Projects with failed
            # downloads are retried by normal runs anyway.
            if RECHECK_ALL and projects and not STOP.is_set():
                SETTINGS["recheck"] = False
                save_settings()
                log.info("Re-check finished. Later checks go back to new and changed projects only.")
        return 0 if not self.failures else 2


# ------------------------------------------------------------- USB drive --


def set_output(path: Path) -> None:
    """Point the exporter at the USB drive or the server holding area."""
    global EXPORT_DIR
    EXPORT_DIR = path
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)


def usb_dest() -> Path:
    return USB_ROOT / USB_SUBDIR


def usb_check() -> tuple[bool, str]:
    """Is a real USB drive mounted at USB_ROOT? (ok, reason)"""
    if not USB_PATH_SET:
        return False, "USB_PATH is not set in Dockhand"
    if not USB_ROOT.is_dir():
        return False, f"{USB_ROOT} is not mounted in the container"
    try:
        server_dev = os.stat(SERVER_DIR).st_dev
        st = os.stat(USB_ROOT)
        fs = os.statvfs(USB_ROOT)
    except OSError as e:
        return False, f"cannot read the drive ({e})"
    # If the drive is unplugged, Docker quietly creates an empty folder on the server's own
    # disk in its place. Same disk as the server folder, or a tiny filesystem, means
    # "not really the USB drive".
    if st.st_dev == server_dev:
        return False, "the drive path is on the server's own disk (drive unplugged or USB_PATH wrong)"
    total_gb = fs.f_blocks * fs.f_frsize / 1e9
    if total_gb < USB_MIN_DISK_GB:
        return False, (f"the drive path is only {total_gb:.1f} GB, so it isn't the USB drive "
                       f"(lower USB_MIN_DISK_GB if your drive really is that small)")
    try:  # can we actually write there?
        usb_dest().mkdir(parents=True, exist_ok=True)
        probe = usb_dest() / ".write-test"
        probe.write_text("ok")
        probe.unlink()
    except OSError as e:
        return False, f"cannot write to the drive ({e})"
    return True, f"{total_gb:.0f} GB drive, {fs.f_bavail * fs.f_frsize / 1e9:.1f} GB free"


def held_files() -> list[Path]:
    """Export files waiting on the server (everything except _state)."""
    if not SERVER_DIR.exists():
        return []
    out = []
    for f in SERVER_DIR.rglob("*"):
        if f.is_file() and "_state" not in f.relative_to(SERVER_DIR).parts \
                and not f.name.endswith((".part", ".tmp")):
            out.append(f)
    return out


def push_to_usb() -> int:
    """Move held files from the server to the USB drive (copy, check, then delete the
    server copy unless KEEP_SERVER_COPY). Never deletes anything on the drive.
    Returns the number of files that failed."""
    import shutil

    files = held_files()
    if not files:
        return 0
    dest = usb_dest()
    need = sum(f.stat().st_size for f in files)
    free = os.statvfs(USB_ROOT).f_bavail * os.statvfs(USB_ROOT).f_frsize
    log.info("Pushing %d files (%.2f GB) from the server to the USB drive (%.2f GB free)…",
             len(files), need / 1e9, free / 1e9)
    if not space_ok(USB_ROOT, need):
        msg = (f"The USB drive doesn't have room for the {need / 1e9:.2f} GB waiting on the server "
               f"({free / 1e9:.2f} GB free; {SETTINGS['usb_reserve_pct']}% = {usb_reserve_bytes() / 1e9:.0f} GB "
               f"is kept free). Files stay safe on the "
               f"server. Free up space on the drive or connect a bigger one.")
        log.error(msg)
        STATUS["push_blocked"] = msg
        return len(files)
    STATUS["push_blocked"] = ""

    errors = 0
    prev_phase = STATUS["phase"]
    set_phase("pushing", f"{len(files)} files, {need / 1e9:.2f} GB")
    STATUS.update(push_done=0, push_total=len(files))
    for i, src in enumerate(files, 1):
        STATUS["push_done"] = i - 1
        if STOP.is_set():
            log.warning("Push stopped early; the rest stays on the server until next time.")
            break
        rel = src.relative_to(SERVER_DIR)
        dst = dest / rel
        try:
            st = src.stat()
            same = False
            try:
                dt = dst.stat()
                # 2-second tolerance: FAT/exFAT drives store times coarsely
                same = dt.st_size == st.st_size and abs(dt.st_mtime - st.st_mtime) <= 2
            except FileNotFoundError:
                pass
            if not same:
                dst.parent.mkdir(parents=True, exist_ok=True)
                tmp = dst.with_name(dst.name + ".part")
                shutil.copyfile(src, tmp)
                tmp.replace(dst)
                try:
                    os.utime(dst, (st.st_atime, st.st_mtime))
                except OSError:
                    pass  # some drive formats refuse timestamps; the copy is still good
            if dst.stat().st_size != st.st_size:
                raise OSError("size check failed after copy")
            if not KEEP_SERVER_COPY:
                src.unlink()
        except OSError as e:
            errors += 1
            log.warning("Could not push %s: %s", rel, e)
        if i % 500 == 0:
            log.info("Pushed %d/%d files", i, len(files))

    if not KEEP_SERVER_COPY:  # tidy empty folders left on the server
        for d in sorted((p for p in SERVER_DIR.rglob("*") if p.is_dir()), key=lambda p: len(p.parts),
                        reverse=True):
            if "_state" in d.relative_to(SERVER_DIR).parts:
                continue
            try:
                d.rmdir()
            except OSError:
                pass
    try:
        write_text(dest / "_LAST_USB_PUSH.txt",
                   f"Last push from the SoFlo server: {datetime.now(TZ):%Y-%m-%d %I:%M %p}\n"
                   f"Files pushed: {len(files) - errors}\nErrors: {errors}\n"
                   "Files are only added or updated on this drive, never deleted.\n")
    except OSError:
        pass
    log.info("Push done: %d files on the drive, %d errors.", len(files) - errors, errors)
    STATUS["push_done"] = len(files)
    set_phase(prev_phase)
    return errors


def wait_and_push() -> int:
    """Files are waiting on the server: look for the drive every WAIT_FOR_USB_MINUTES
    and push as soon as it's there. Returns 0 when everything is on the drive."""
    if not held_files():
        return 0
    if not USB_PATH_SET:
        return 0  # server-only setup: nothing to push to
    if WAIT_FOR_USB_MINUTES <= 0:
        log.warning("%d files are waiting on the server for the USB drive. Plug the drive in — they're "
                    "moved to it on the next check (or press 'Check again now').", len(held_files()))
        return 3
    announced = False
    set_phase("waiting-for-drive", f"checking every {WAIT_FOR_USB_MINUTES} min")
    while not STOP.is_set():
        ok, why = usb_check()
        if ok:
            log.info("USB drive detected (%s).", why)
            errors = push_to_usb()
            if not held_files():
                log.info("Everything is on the USB drive. Nothing left on the server.")
                return 0
            if errors:
                log.warning("%d files could not be pushed; retrying in %d minutes.",
                            errors, WAIT_FOR_USB_MINUTES)
        elif not announced:
            log.warning("Waiting for the USB drive: %s. %d files are on the server. "
                        "Checking every %d minutes — plug the drive in and they'll be pushed.",
                        why, len(held_files()), WAIT_FOR_USB_MINUTES)
            announced = True
        WAKE.wait(WAIT_FOR_USB_MINUTES * 60)
        WAKE.clear()
        PUSH_REQ.clear()
    log.warning("Stopped while waiting for the USB drive; %d files stay on the server.",
                len(held_files()))
    return 3


# ------------------------------------------------------------- status page --

PUSH_REQ = threading.Event()   # "Push to drive now" pressed while finished/idle
_cache: dict = {}


def _cached(key: str, ttl: float, fn):
    now = time.time()
    hit = _cache.get(key)
    if hit and now - hit[0] < ttl:
        return hit[1]
    val = fn()
    _cache[key] = (now, val)
    return val


def _held_summary() -> dict:
    n = size = 0
    if SERVER_DIR.exists():
        for root, dirs, files in os.walk(SERVER_DIR):
            if "_state" in Path(root).relative_to(SERVER_DIR).parts:
                dirs[:] = []
                continue
            dirs[:] = [d for d in dirs if d != "_state"]
            for f in files:
                if f.endswith((".part", ".tmp")):
                    continue
                try:
                    size += os.path.getsize(os.path.join(root, f))
                    n += 1
                except OSError:
                    pass
    return {"files": n, "bytes": size}


def status_json() -> dict:
    usb_ok, usb_why = _cached("usb", 15, usb_check) if USB_PATH_SET else (False, "no USB_PATH set (server only)")
    held = _cached("held", 20, _held_summary)
    now = time.time()
    st = dict(STATUS)
    eta = None
    if st["phase"] == "exporting" and st["project_index"] > 1 and st["project_total"]:
        per = (now - st["phase_started"]) / (st["project_index"] - 1)
        eta = int(per * (st["project_total"] - st["project_index"] + 1))
    srv_free = free_bytes(SERVER_DIR)
    usb_free = free_bytes(USB_ROOT) if usb_ok else None
    st.update(server_free=srv_free, server_reserve=SERVER_MIN_FREE_GB * 10**9,
              usb_free=usb_free, usb_reserve=usb_reserve_bytes() if usb_ok else None,
              usb_total=disk_total(USB_ROOT) if usb_ok else None,
              usb_reserve_pct=SETTINGS["usb_reserve_pct"],
              push_blocked=STATUS.get("push_blocked", ""))
    st.update(version=VERSION, elapsed=int(now - st["started"]), eta=eta,
              usb_ok=usb_ok, usb_detail=usb_why, usb_set=USB_PATH_SET, held=held,
              wait_minutes=WAIT_FOR_USB_MINUTES, log=list(LOG_LINES)[-120:],
              stopping=STOP.is_set())
    st["paused"] = bool(SETTINGS.get("paused"))
    st.update(limit_projects=SETTINGS["limit_projects"], test_run=test_run(),
              project_count=STATUS.get("project_count", 0), recheck=SETTINGS["recheck"],
              rechecking=RECHECK_ALL and SETTINGS["recheck"])
    st["next_check_in"] = (max(0, int(STATUS["next_check"] - now))
                           if STATUS.get("next_check") and st["phase"] in ("finished", "out-of-space") else None)
    return st


_PAGE = """<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>CompanyCam Export · SoFlo Gutters</title>
<style>
:root{--bg:#f4f6f8;--card:#fff;--ink:#1c2430;--mute:#66707c;--line:#e2e6ea;--blue:#0b6bcb;--green:#1f8a4c;--amber:#b7791f;--red:#c53030}
@media (prefers-color-scheme:dark){:root{--bg:#12161b;--card:#1b2128;--ink:#e6e9ed;--mute:#9aa4ae;--line:#2a323b}}
*{box-sizing:border-box}body{margin:0;font:15px/1.45 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--ink)}
header{padding:18px 24px;border-bottom:1px solid var(--line);background:var(--card);display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap}
h1{font-size:18px;margin:0}h1 small{color:var(--mute);font-weight:400;margin-left:8px}
main{max-width:1100px;margin:0 auto;padding:20px;display:grid;gap:16px;grid-template-columns:repeat(auto-fit,minmax(320px,1fr))}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px 18px}
.card h2{font-size:12px;text-transform:uppercase;letter-spacing:.06em;color:var(--mute);margin:0 0 10px}
.wide{grid-column:1/-1}.badge{display:inline-block;padding:3px 10px;border-radius:99px;font-weight:600;font-size:13px;color:#fff}
.big{font-size:22px;font-weight:600;margin:6px 0 2px}.mute{color:var(--mute);font-size:13px}
.bar{height:10px;background:var(--line);border-radius:99px;overflow:hidden;margin:10px 0 6px}.bar i{display:block;height:100%;background:var(--blue);width:0;transition:width .6s}
.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:10px}.stats div b{display:block;font-size:20px}
.row{display:flex;align-items:center;gap:8px;margin:4px 0}.dot{width:10px;height:10px;border-radius:50%;flex:none}
.btns{display:flex;flex-wrap:wrap;gap:8px}button{font:inherit;font-weight:600;border:1px solid var(--line);background:var(--card);color:var(--ink);padding:9px 14px;border-radius:8px;cursor:pointer}
button.primary{background:var(--blue);border-color:var(--blue);color:#fff}button.danger{color:var(--red);border-color:var(--red)}
button:disabled{opacity:.4;cursor:not-allowed}
pre{margin:0;max-height:340px;overflow:auto;font:12px/1.5 ui-monospace,Consolas,monospace;white-space:pre-wrap;word-break:break-word}
#msg{min-height:20px;font-size:13px;color:var(--mute);margin-top:8px}
</style></head><body>
<header><h1>CompanyCam Export <small>SoFlo Gutters</small></h1><span class="mute" id="ver"></span></header>
<main>
 <section class="card"><h2>Status</h2><span class="badge" id="phase">…</span>
  <div class="big" id="headline"></div><div class="mute" id="detail"></div>
  <div class="bar"><i id="pbar"></i></div><div class="mute" id="ptext"></div></section>
 <section class="card"><h2>This run</h2><div class="stats">
  <div><b id="photos">0</b><span class="mute">photos</span></div>
  <div><b id="annotated">0</b><span class="mute">annotated</span></div>
  <div><b id="documents">0</b><span class="mute">documents</span></div>
  <div><b id="problems">0</b><span class="mute">problems</span></div>
  <div><b id="api">0</b><span class="mute">API calls</span></div>
  <div><b id="elapsed">0</b><span class="mute">elapsed</span></div></div></section>
 <section class="card"><h2>Storage</h2>
  <div class="row"><span class="dot" id="usbdot"></span><b id="usbhead"></b></div>
  <div class="mute" id="usbdetail"></div>
  <div class="row" style="margin-top:10px"><span class="dot" id="helddot"></span><b id="heldhead"></b></div>
  <div class="mute" id="target"></div>
  <div class="row" style="margin-top:10px"><span class="dot" id="sfdot"></span><span id="sfree"></span></div>
  <div class="row"><span class="dot" id="ufdot"></span><span id="ufree"></span></div>
  <div id="spacewarn" style="color:var(--red);font-size:13px;margin-top:6px"></div>
  <form id="rform" onsubmit="saveRes(event)" style="margin-top:12px;display:flex;align-items:center;gap:8px;flex-wrap:wrap">
   <label for="rpct" class="mute">Keep free on USB drive</label>
   <input id="rpct" type="number" min="1" max="50" step="1" style="width:70px;font:inherit;padding:6px 8px;border:1px solid var(--line);border-radius:6px;background:var(--card);color:var(--ink)">
   <span class="mute">%</span><span class="mute" id="rgb"></span>
   <button type="submit">Save</button></form></section>
 <section class="card"><h2>Controls</h2><div class="btns">
  <button class="primary" id="b-push" onclick="act('push')">Push to drive now</button>
  <button id="b-check" onclick="act('check')">Check drive now</button>
  <button class="danger" id="b-pause" onclick="togglePause()">Pause</button>
  <button id="b-restart" onclick="act('restart')">Check again now</button></div>
  <div id="msg"></div></section>
 <section class="card"><h2>What to export</h2>
  <form onsubmit="saveLimit(event)" style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
   <label for="lim">Project limit</label>
   <input id="lim" type="number" min="0" step="1" required style="width:90px;font:inherit;padding:6px 8px;border:1px solid var(--line);border-radius:6px;background:var(--card);color:var(--ink)">
   <button type="submit">Save</button><span class="mute">0 = all projects</span></form>
  <div id="limnote" style="font-size:13px;margin-top:6px"></div>
  <div class="btns" style="margin-top:14px"><button id="b-recheck" onclick="toggleRecheck()">Re-check all projects</button></div>
  <div class="mute" id="recnote" style="margin-top:6px"></div></section>
 <section class="card wide"><h2>Log</h2><pre id="log"></pre></section>
</main>
<script>
const $=id=>document.getElementById(id);
const COL={starting:'#66707c',exporting:'#0b6bcb',pushing:'#6b46c1','waiting-for-drive':'#b7791f',finished:'#1f8a4c',stopped:'#c53030','out-of-space':'#c53030',paused:'#8a6d1f'};
const LABEL={starting:'Starting',exporting:'Exporting',pushing:'Pushing to drive','waiting-for-drive':'Waiting for USB drive',finished:'Up to date',stopped:'Stopped','out-of-space':'Out of disk space',paused:'Paused'};
function size(b){return b>=1e9?(b/1e9).toFixed(2)+' GB':b>=1e6?(b/1e6).toFixed(1)+' MB':Math.max(1,b/1e3|0)+' KB'}
function dur(s){if(s==null)return'';s=Math.max(0,s|0);const h=s/3600|0,m=(s%3600)/60|0;return h?h+'h '+m+'m':m?m+'m '+(s%60)+'s':s+'s'}
let stick=true;$('log').addEventListener('scroll',e=>{const t=e.target;stick=t.scrollTop+t.clientHeight>=t.scrollHeight-20});
async function poll(){try{const r=await fetch('api/status',{cache:'no-store'});if(!r.ok)throw 0;render(await r.json())}catch(e){$('phase').textContent='Not running';$('phase').style.background='#66707c';$('headline').textContent='Restarting…';$('detail').textContent='This page reconnects on its own. If it stays like this, check the stack in Dockhand.';['b-push','b-check','b-pause','b-restart','b-recheck'].forEach(b=>$(b).disabled=true)}}
let lastS=null;document.addEventListener('input',e=>{if(e.target.id==='rpct'&&lastS&&lastS.usb_total){const v=parseInt(e.target.value,10);$('rgb').textContent=v>=1&&v<=50?'= '+size(lastS.usb_total*v/100)+' of '+size(lastS.usb_total):''}});
function render(s){lastS=s;
 $('ver').textContent='v'+s.version;
 $('phase').textContent=(s.stopping&&s.phase!=='stopped')?'Stopping…':(LABEL[s.phase]||s.phase);$('phase').style.background=COL[s.phase]||'#66707c';
 let head='',pct=0,pt='';
 if(s.phase==='exporting'){head=s.project_name||'Getting ready…';pct=s.project_total?100*(s.project_index-1)/s.project_total:0;pt=!s.project_total?'':'Project '+s.project_index+' of '+s.project_total+(s.eta!=null?' · about '+dur(s.eta)+' left':'')}
 else if(s.phase==='pushing'){head='Moving files to the USB drive';pct=s.push_total?100*s.push_done/s.push_total:0;pt=s.push_done+' of '+s.push_total+' files'}
 else if(s.phase==='waiting-for-drive'){head='Plug in the USB drive';pt='Files are safe on the server and will move to the drive automatically.'}
 else if(s.phase==='finished'){head=s.exit_code===0?(s.test_run?'Test run done':'All done'):(s.exit_code===1?'Needs attention':'Finished with notes');pct=100;pt=s.next_check_in!=null?'Next check in '+dur(s.next_check_in)+' (new CompanyCam work is picked up automatically).':''}
 else if(s.phase==='paused'){head='Paused';pt='Nothing runs until you press Resume. Pausing survives restarts.'}
 else if(s.phase==='stopped'){head='Stopped';pt='Start again in Dockhand; it picks up where it left off.'}
 else if(s.phase==='out-of-space'){head='Stopped: disk space';pt='Nothing was lost. Free up space'+(s.next_check_in!=null?'; it tries again in '+dur(s.next_check_in)+', or press Check again now.':'.')}
 $('headline').textContent=head;$('detail').textContent=s.detail||'';$('pbar').style.width=pct+'%';$('ptext').textContent=pt;
 $('photos').textContent=s.photos;$('annotated').textContent=s.annotated;$('documents').textContent=s.documents;
 $('problems').textContent=s.problems;$('api').textContent=s.api_calls;$('elapsed').textContent=dur(s.elapsed);
 $('usbdot').style.background=s.usb_ok?'#1f8a4c':(s.usb_set?'#b7791f':'#66707c');
 $('usbhead').textContent=s.usb_ok?'USB drive connected':(s.usb_set?'USB drive not detected':'USB drive not set up');
 $('usbdetail').textContent=s.usb_detail;
 const h=s.held.files;$('helddot').style.background=h?'#b7791f':'#1f8a4c';
 $('heldhead').textContent=h?h+' files ('+size(s.held.bytes)+') waiting on the server':'Nothing waiting on the server';
 $('target').textContent=s.target?'Writing to: '+s.target:'';
 const lvl=(f,r)=>f==null?'#66707c':f<=r?'#c53030':f<r*2?'#b7791f':'#1f8a4c';
 $('sfdot').style.background=lvl(s.server_free,s.server_reserve);
 $('sfree').textContent=s.server_free==null?'Server free space: unknown':'Server: '+size(s.server_free)+' free (keeps '+size(s.server_reserve)+' free)';
 $('ufdot').style.background=s.usb_ok?lvl(s.usb_free,s.usb_reserve):'#66707c';
 $('ufree').textContent=s.usb_ok?'USB drive: '+size(s.usb_free)+' free (keeps '+size(s.usb_reserve)+' free)':'USB drive: not connected';
 $('spacewarn').textContent=s.disk_full||s.push_blocked||'';
 if(document.activeElement!==$('rpct'))$('rpct').value=s.usb_reserve_pct;
 $('rgb').textContent=s.usb_total?'= '+size(s.usb_total*($('rpct').value||s.usb_reserve_pct)/100)+' of '+size(s.usb_total):'';
 const idle=['waiting-for-drive','finished','stopped','out-of-space','paused'].includes(s.phase);
 $('b-push').disabled=!(h&&s.usb_ok&&idle);$('b-push').title=h?(s.usb_ok?(idle?'':'Pushes automatically when the export finishes'):'Plug in the drive first'):'Nothing waiting';
 $('b-pause').textContent=s.paused?'Resume':'Pause';$('b-pause').className=s.paused?'primary':'danger';
 $('b-pause').disabled=s.stopping&&!s.paused;
 $('b-restart').disabled=!['finished','out-of-space'].includes(s.phase);
 if(document.activeElement!==$('lim'))$('lim').value=s.limit_projects;
 $('limnote').style.color=s.limit_projects?'var(--amber)':'var(--mute)';
 $('limnote').textContent=s.limit_projects?'Test run: only the first '+s.limit_projects+(s.project_count?' of '+s.project_count:'')+' projects. Set to 0 to export everything.':'Exporting all projects'+(s.project_count?' ('+s.project_count+')':'')+'.';
 $('b-check').disabled=false;$('b-recheck').disabled=false;$('b-recheck').textContent=s.recheck?'Cancel re-check':'Re-check all projects';
 $('recnote').textContent=s.rechecking?'Re-checking now. It turns itself off when it finishes.':s.recheck?'Re-check is queued for the next run.':'Looks through finished projects again for anything missed. Use it once before cancelling CompanyCam.';
 const L=$('log');L.textContent=s.log.join('\\n');if(stick)L.scrollTop=L.scrollHeight}
async function togglePause(){if(lastS&&lastS.paused){act('resume')}else if(confirm('Pause the export? It finishes the current project, then waits until you press Resume (even across restarts).')){act('pause')}}
function toggleRecheck(){if(lastS&&lastS.recheck){act('recheck-cancel')}else if(confirm('Re-check every project once? Files already saved are not downloaded again.'+(lastS&&lastS.limit_projects?' The project limit is on, so only the first '+lastS.limit_projects+' are checked.':''))){act('recheck')}}
async function saveLimit(e){e.preventDefault();const t=$('lim').value.trim();
 if(!/^[0-9]+$/.test(t)){$('msg').textContent='Enter a whole number, or 0 for all projects.';return}
 try{const r=await fetch('api/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({limit_projects:Number(t)})});
 $('msg').textContent=(await r.json()).message;$('lim').blur()}catch(e){$('msg').textContent='Could not reach the exporter.'}poll()}
async function saveRes(e){e.preventDefault();const v=parseInt($('rpct').value,10);
 if(!(v>=1&&v<=50)){$('msg').textContent='Enter a whole number between 1 and 50.';return}
 try{const r=await fetch('api/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({usb_reserve_pct:v})});
 $('msg').textContent=(await r.json()).message;$('rpct').blur()}catch(e){$('msg').textContent='Could not reach the exporter.'}poll()}
async function act(a){$('msg').textContent='…';try{const r=await fetch('api/'+a,{method:'POST'});$('msg').textContent=(await r.json()).message}catch(e){$('msg').textContent='Could not reach the exporter.'}poll()}
poll();setInterval(poll,3000);
</script></body></html>"""


def start_ui() -> None:
    import base64
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _auth(self) -> bool:
            if not UI_PASSWORD:
                return True
            want = "Basic " + base64.b64encode(f"soflo:{UI_PASSWORD}".encode()).decode()
            if self.headers.get("Authorization") == want:
                return True
            self.send_response(401)
            self.send_header("WWW-Authenticate", 'Basic realm="CompanyCam Export"')
            self.end_headers()
            return False

        def _send(self, code: int, body, ctype: str = "application/json") -> None:
            data = body if isinstance(body, bytes) else (
                json.dumps(body).encode() if ctype == "application/json" else body.encode())
            self.send_response(code)
            self.send_header("Content-Type", ctype + "; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if not self._auth():
                return
            if self.path.rstrip("/") in ("", "/index.html"):
                return self._send(200, _PAGE, "text/html")
            if self.path.startswith("/api/status"):
                return self._send(200, status_json())
            self._send(404, {"message": "not found"})

        def _start_soon(self) -> str:
            """Begin a new cycle for a changed setting; returns how to describe when."""
            phase = STATUS["phase"]
            if phase == "paused":
                return "It's used when you press Resume."
            if phase in ("finished", "out-of-space"):
                threading.Timer(1.0, RESTART.set).start()  # reply first, then end the cycle
                return "Starting now — the page reloads in a few seconds."
            RERUN.set()
            return "It starts as soon as the current run is done."

        def do_POST(self):
            global RECHECK_ALL
            if not self._auth():
                return
            action = self.path.rsplit("/", 1)[-1]
            if action == "pause":
                SETTINGS["paused"] = True
                save_settings()
                log.warning("Pause pressed on the status page — finishing the current step, then pausing.")
                STOP.set(); WAKE.set()
                msg = "Pausing after the current project. It stays paused (even after restarts) until you press Resume."
            elif action == "resume":
                SETTINGS["paused"] = False
                save_settings()
                log.info("Resume pressed on the status page — starting a fresh run.")
                self._send(200, {"message": "Resuming — the page reloads in a few seconds."})
                if STATUS["phase"] in ("paused", "finished", "out-of-space"):
                    threading.Timer(1.0, RESTART.set).start()  # reply first, then end the cycle
                return
            elif action == "check":
                _cache.pop("usb", None); _cache.pop("held", None)
                ok, why = usb_check() if USB_PATH_SET else (False, "no USB_PATH set")
                WAKE.set()  # if waiting for the drive, look now
                msg = ("Drive found: " if ok else "Drive not found: ") + why
            elif action == "push":
                ok, why = usb_check() if USB_PATH_SET else (False, "no USB_PATH set")
                if not ok:
                    msg = "Drive not found: " + why
                else:
                    PUSH_REQ.set(); WAKE.set()
                    msg = "Pushing to the drive now…"
            elif action == "settings":
                try:
                    n = int(self.headers.get("Content-Length") or 0)
                    body = json.loads(self.rfile.read(min(n, 4096)) or b"{}")
                    if isinstance(body, dict) and "limit_projects" in body:
                        return self._save_limit(body["limit_projects"])
                    pct = int(body.get("usb_reserve_pct"))
                except (ValueError, TypeError, AttributeError):
                    return self._send(400, {"message": "Enter a whole number between 1 and 50."})
                if not 1 <= pct <= 50:
                    return self._send(400, {"message": "Enter a whole number between 1 and 50."})
                SETTINGS["usb_reserve_pct"] = pct
                save_settings()
                gb = usb_reserve_bytes() / 1e9 if usb_check()[0] else None
                log.info("USB drive reserve set to %d%% on the status page%s.", pct,
                         f" ({gb:.1f} GB on this drive)" if gb is not None else "")
                msg = f"Saved: keep {pct}% of the USB drive free" + (f" ({gb:.1f} GB)." if gb is not None else ".")
            elif action == "recheck":
                SETTINGS["recheck"] = True
                save_settings()
                log.info("Re-check of all projects requested on the status page.")
                msg = "Re-check is on. " + self._start_soon()
            elif action == "recheck-cancel":
                SETTINGS["recheck"] = False
                RECHECK_ALL = False
                save_settings()
                log.info("Re-check cancelled on the status page.")
                msg = "Re-check cancelled."
            elif action == "restart":
                if STATUS["phase"] not in ("finished", "out-of-space"):
                    return self._send(409, {"message": "A run is already in progress."})
                self._send(200, {"message": "Checking again — the page reloads in a few seconds."})
                threading.Timer(1.0, RESTART.set).start()  # reply first, then end the cycle
                return
            else:
                return self._send(404, {"message": "unknown action"})
            self._send(200, {"message": msg})

        def _save_limit(self, limit) -> None:
            if not valid_limit(limit):
                return self._send(400, {"message": "Enter a whole number, or 0 for all projects."})
            what = f"the first {limit} projects" if limit else "all projects"
            if limit == SETTINGS["limit_projects"]:
                return self._send(200, {"message": f"No change: already set to {what}."})
            SETTINGS["limit_projects"] = limit
            save_settings()
            log.info("Project limit set on the status page: %s.", what)
            when = ("It applies to the run in progress." if STATUS["phase"] in ("starting", "exporting")
                    else self._start_soon())
            self._send(200, {"message": f"Saved: export {what}. {when}"})

    try:
        srv = ThreadingHTTPServer(("0.0.0.0", UI_PORT), Handler)
    except OSError as e:
        log.warning("Status page could not start on port %s: %s", UI_PORT, e)
        return
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log.info("Status page running on port %s%s.", UI_PORT, " (password protected)" if UI_PASSWORD else "")


def idle(code: int) -> None:
    """Between runs: keep the status page up, then end the cycle so Docker restarts us.
    A fatal problem (bad token) waits indefinitely instead of restarting over and over."""
    next_at = None if code == 1 else time.time() + CHECK_EVERY_MINUTES * 60
    STATUS["next_check"] = next_at
    if next_at:
        log.info("Next check in %d minutes (or press 'Check again now').", CHECK_EVERY_MINUTES)
    else:
        log.error("Waiting for the problem above to be fixed in Dockhand (then redeploy).")
    while not RESTART.is_set():
        if SETTINGS.get("paused"):
            if STATUS["phase"] != "paused":
                set_phase("paused", "Paused from the status page. Press Resume to continue.")
            STATUS["next_check"] = None
        elif next_at and time.time() >= next_at:
            break
        elif RERUN.is_set() and code not in (1, 4):  # those need fixing first; don't loop on them
            break
        if PUSH_REQ.is_set():
            PUSH_REQ.clear()
            if usb_check()[0]:
                push_to_usb()
                _cache.pop("held", None)
        RESTART.wait(2)


def run_job() -> int:
    global RECHECK_ALL
    # Fixed for the whole run: a re-check requested halfway through gets a full run of its own.
    RECHECK_ALL = SETTINGS["recheck"]
    if RECHECK_ALL:
        log.info("Re-checking all projects (turned on from the status page).")

    usb_ok = False
    if USB_PATH_SET:
        usb_ok, why = usb_check()
        if usb_ok:
            log.info("USB drive ready (%s) → %s", why, usb_dest())
            if held_files():  # first, move anything left over from an earlier run
                push_to_usb()
        else:
            log.warning("USB drive not available: %s. Saving to the server for now; "
                        "it will be pushed to the drive when detected.", why)
    else:
        log.info("No USB_PATH set → saving on the server only.")

    if PUSH_ONLY:
        return wait_and_push()

    if not TOKEN:
        log.error("COMPANYCAM_TOKEN is not set. Create an access token in CompanyCam "
                  "(Integrations → Access Tokens) and add it in Dockhand.")
        return 1

    # Where the export goes: the drive when it's there (unless a server copy is wanted).
    set_output(usb_dest() if usb_ok and not KEEP_SERVER_COPY else SERVER_DIR)
    try:
        code = Exporter(CompanyCam(TOKEN)).run()
    except FatalAuthError as e:
        log.error(str(e))
        return 1

    if DISK_FULL.is_set():
        # If it was the server that filled up, moving the held files to the drive frees it.
        if USB_PATH_SET and EXPORT_DIR == SERVER_DIR and not KEEP_SERVER_COPY and held_files():
            log.info("Moving the files held on the server to the USB drive to free up space…")
            wait_and_push()
        return 4
    if USB_PATH_SET and not DRY_RUN and not STOP.is_set():
        if KEEP_SERVER_COPY and usb_check()[0]:
            push_to_usb()             # copy (not move) the server export to the drive
        else:
            code = code or wait_and_push()
    return code


def main() -> int:
    SERVER_DIR.mkdir(parents=True, exist_ok=True)
    setup_logging()
    load_settings()
    log.info("USB drive reserve: keep %d%% free (change it on the status page).", SETTINGS["usb_reserve_pct"])
    if UI_ENABLED:
        start_ui()

    if SETTINGS.get("paused"):
        set_phase("paused", "Paused from the status page. Press Resume to continue.")
        log.info("Paused (from the status page). Press Resume on the status page to continue.")
        idle(0)
        return 0

    code = run_job()
    STATUS["exit_code"] = code
    if TERMINATING.is_set():
        return 0
    if code == 4:
        set_phase("out-of-space", STATUS.get("disk_full", ""))
    elif SETTINGS.get("paused"):
        set_phase("paused", "Paused from the status page. Press Resume to continue.")
    else:
        set_phase("finished",
                  {0: ("The test projects are exported. Check them, then set the project limit to 0."
                       if test_run() else "Everything exported and up to date."),
                   1: "Token problem — check COMPANYCAM_TOKEN in Dockhand, then redeploy.",
                   2: "Some items didn't download — they're retried on the next check.",
                   3: "Some files are on the server waiting for the USB drive — plug it in; "
                      "it's picked up on the next check."}.get(code, ""))
    idle(code)
    return 0


if __name__ == "__main__":
    sys.exit(main())
