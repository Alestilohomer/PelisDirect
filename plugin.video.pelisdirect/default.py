import ast
from datetime import datetime
import json
import os
import re
import sys
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
import xbmc
import xbmcgui
import xbmcplugin
import xbmcvfs

try:
    import fcntl
except ImportError:
    fcntl = None

ADDON_ID = "plugin.video.pelisdirect"
ADDON_NAME = "PelisDirect"
ADDON_URL = sys.argv[0] if len(sys.argv) > 0 and sys.argv[0] else f"plugin://{ADDON_ID}/"
HANDLE = int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].lstrip("-").isdigit() else -1
TIMEOUT = 10
MANIFEST_CACHE_TTL = 3600
ARTWORK_CACHE_TTL = 86400 * 7
SERIES_META_CACHE_TTL = 86400
STREAM_FOUND_TTL = 86400 * 15
STREAM_EMPTY_TTL = 3600
EPISODE_CHECK_TIMEOUT = 2.5
EPISODE_FILTER_WORKERS = 5
PAGE_SIZE = 25
WIDGET_MAX_ITEMS = PAGE_SIZE
TRAKT_API_URL = "https://api.trakt.tv"
TRAKT_WATCH_THRESHOLD = 0.90
TRAKT_PROGRESS_MIN_THRESHOLD = 0.01
TRAKT_AUTO_CHECK_SECONDS = 1800
TRAKT_FULL_SYNC_SECONDS = 86400
TRAKT_PAGE_LIMIT = 250
TRAKT_MAX_PAGES = 200
DEFAULT_TRAKT_CLIENT_ID = "GpkelFtGwC1LNyBZuQY6egILzJQg4h3uTdOKuubNOn4"

TMDB_PUBLIC_API_KEY = "8265bd1679663a7ea12ac168da84d2e8"
TMDB_CONNECT_TIMEOUT = 1.5
TMDB_READ_TIMEOUT = 2.5

DATA_DIR = xbmcvfs.translatePath(f"special://profile/addon_data/{ADDON_ID}/")
CONFIG_PATH = os.path.join(DATA_DIR, "config.json")
MANIFEST_CACHE_PATH = os.path.join(DATA_DIR, "manifest_cache.json")
ARTWORK_CACHE_PATH = os.path.join(DATA_DIR, "artwork_cache.json")
SERIES_META_CACHE_PATH = os.path.join(DATA_DIR, "series_meta_cache.json")
STREAMS_CACHE_PATH = os.path.join(DATA_DIR, "streams_cache.json")
TRAKT_AUTH_PATH = os.path.join(DATA_DIR, "trakt_auth.json")
TRAKT_DB_PATH = os.path.join(DATA_DIR, "trakt_db.json")
TRAKT_SYNC_LOCK_PATH = os.path.join(DATA_DIR, "trakt_sync.lock")
ROOT_REFRESH_GUARD_PATH = os.path.join(DATA_DIR, "root_refresh.guard")
KODI_LOG_PATH = os.path.join(xbmcvfs.translatePath("special://logpath/"), "kodi.log")

DEFAULT_CONFIG = {
    "manifest_url": "",
    "reborn_manifest_url": "",
    "ad_apikey": "",
    "resolve_unrestricted": False,
    "show_filter_in_catalogs": False,
    "filter_empty_episodes": True,
}

REBORN_SEARCH_IDS = {"reborn-movies", "reborn-series"}
REBORN_ROOT_IDS = {
    "reborn-tendencia",
    "reborn-estrenos",
    "reborn-parati",
    "reborn-nuevos",
    "reborn-populares",
    "reborn-valoradas",
    "reborn-todo",
}

_ARTWORK_CACHE_MEM = None
_ARTWORK_CACHE_LOCK = threading.Lock()
_SERIES_META_CACHE_MEM = None
_SERIES_META_CACHE_LOCK = threading.Lock()
_STREAMS_CACHE_MEM = None
_STREAMS_CACHE_LOCK = threading.Lock()
_TRAKT_DB_MEM = None
_TRAKT_SHOW_PROG_LOCK = threading.Lock()


def log(msg, level=xbmc.LOGINFO):
    xbmc.log(f"[{ADDON_ID}] {msg}", level)


def diag(msg):
    xbmc.log(f"[{ADDON_ID}] [DIAG] {msg}", xbmc.LOGINFO)


def notify(title, message, icon=xbmcgui.NOTIFICATION_INFO):
    safe_icon = icon if icon in (
        xbmcgui.NOTIFICATION_INFO,
        xbmcgui.NOTIFICATION_WARNING,
        xbmcgui.NOTIFICATION_ERROR,
    ) else xbmcgui.NOTIFICATION_INFO
    try:
        xbmcgui.Dialog().notification(title, message, safe_icon)
    except Exception:
        pass


def close_handle(succeeded=False, cache_to_disc=False):
    if HANDLE >= 0:
        try:
            xbmcplugin.endOfDirectory(HANDLE, succeeded=succeeded, cacheToDisc=cache_to_disc)
        except Exception:
            pass


def _atomic_write_json(target_path, data):
    os.makedirs(DATA_DIR, exist_ok=True)
    lock_path = f"{target_path}.lock"
    tmp_path = f"{target_path}.{os.getpid()}.{threading.get_ident()}.tmp"

    lock_fd = None
    try:
        lock_fd = open(lock_path, "a+", encoding="utf-8")
        if fcntl is not None:
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX)

        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
            f.flush()
            try:
                os.fsync(f.fileno())
            except Exception:
                pass

        os.replace(tmp_path, target_path)
        return True
    except Exception as exc:
        log(f"Error escribiendo JSON atómico '{target_path}': {exc}", xbmc.LOGWARNING)
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except Exception:
            pass
        return False
    finally:
        if lock_fd is not None:
            try:
                if fcntl is not None:
                    fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
            except Exception:
                pass
            try:
                lock_fd.close()
            except Exception:
                pass


def is_provider_in_cooldown(source_key, ignore_cooldown=False):
    return False, 0


def record_provider_success(source_key):
    return


def record_provider_failure(source_key, reason=""):
    diag(f"Fallo en proveedor '{source_key}' ({reason}) sin cooldown.")
    return 0, 0


def _http_get_with_provider_health(url, source_key, timeout=TIMEOUT, ignore_cooldown=False):
    t0 = time.time()
    req_timeout = timeout if isinstance(timeout, tuple) else (min(2.5, float(timeout)), float(timeout))
    try:
        resp = requests.get(url, timeout=req_timeout)
        status = int(resp.status_code or 0)
        dt_ms = int((time.time() - t0) * 1000)
        diag(f"HTTP GET [{source_key}] -> {status} en {dt_ms} ms: {url}")
        if status == 404:
            return resp, False
        resp.raise_for_status()
        return resp, False
    except Exception as exc:
        dt_ms = int((time.time() - t0) * 1000)
        diag(f"HTTP GET ERROR [{source_key}] tras {dt_ms} ms ({exc}): {url}")
        record_provider_failure(source_key, reason=str(exc))
        raise


def _should_allow_root_refresh(cooldown_sec=60.0):
    now = time.time()
    try:
        if os.path.exists(ROOT_REFRESH_GUARD_PATH):
            with open(ROOT_REFRESH_GUARD_PATH, "r", encoding="utf-8") as f:
                last_ts = float((f.read() or "0").strip() or 0.0)
            if (now - last_ts) < cooldown_sec:
                return False
    except Exception:
        pass
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(ROOT_REFRESH_GUARD_PATH, "w", encoding="utf-8") as f:
            f.write(str(now))
    except Exception:
        pass
    return True


def invalidate_trakt_memory_cache():
    global _TRAKT_DB_MEM
    with _TRAKT_SHOW_PROG_LOCK:
        _TRAKT_DB_MEM = None


def format_seconds_hhmmss(seconds_val):
    sec = max(0, int(round(float(seconds_val or 0.0))))
    hrs = sec // 3600
    mins = (sec % 3600) // 60
    rem_s = sec % 60
    return f"{hrs:02d}:{mins:02d}:{rem_s:02d}"


def build_art_dict(poster="", background="", clearlogo="", thumb="", clearart=""):
    art = {}
    p = str(poster or "").strip()
    bg = str(background or "").strip()
    lg = str(clearlogo or "").strip()
    ca = str(clearart or lg).strip()
    th = str(thumb or p or bg).strip()
    if p:
        art["poster"] = p
        art["thumb"] = p
    if th:
        art["thumb"] = th
    if bg:
        art["fanart"] = bg
        art["landscape"] = bg
    if lg:
        art["clearlogo"] = lg
        art["logo"] = lg
    if ca:
        art["clearart"] = ca
    return art


def abort_resolved_play_silently(poster="", background="", clearlogo=""):
    if HANDLE >= 0:
        try:
            li = xbmcgui.ListItem(path="")
            li.setProperty("IsPlayable", "false")
            art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo)
            if art:
                li.setArt(art)
            xbmcplugin.setResolvedUrl(HANDLE, False, li)
        except Exception:
            pass
    try:
        for _ in range(3):
            xbmc.sleep(60)
            if xbmc.getCondVisibility("Window.IsVisible(okdialog)"):
                xbmc.executebuiltin("Dialog.Close(okdialog,true)")
                break
            if xbmc.getCondVisibility("Window.IsVisible(yesnodialog)"):
                xbmc.executebuiltin("Dialog.Close(yesnodialog,true)")
                break
    except Exception:
        pass


def build_plugin_url(query_params):
    clean_params = {k: str(v) for k, v in query_params.items() if v is not None and str(v) != ""}
    if not clean_params:
        return ADDON_URL
    return f"{ADDON_URL}?{urllib.parse.urlencode(clean_params)}"


def clean_val(val):
    s = urllib.parse.unquote(str(val or "")).strip()
    if not s or "{" in s or "}" in s or s.lower() in ("none", "null"):
        return ""
    return s


def normalize_section_type(raw_type):
    t = str(raw_type or "movie").strip().lower()
    if t in ("series", "tv", "show", "episode", "anime.series"):
        return "series"
    return "movie"


def normalize_title_key(raw_title):
    s = re.sub(r"\s*\(\d{4}\)\s*$", "", str(raw_title or "")).strip().lower()
    s = re.sub(r"[^a-z0-9áéíóúüñ]+", "", s)
    return s


def parse_int_safe(val, default=-1):
    if val is None or isinstance(val, bool):
        return default
    if isinstance(val, (int, float)):
        return int(val)
    s = str(val).strip()
    m = re.match(r"^(-?\d+)(?:\.\d+)?$", s)
    if m:
        return int(m.group(1))
    return default


def parse_float_safe(val, default=0.0):
    if val is None or isinstance(val, bool):
        return default
    try:
        num = float(str(val).replace(",", ".").strip())
        return round(num, 1) if num > 0.0 else default
    except Exception:
        return default


def parse_iso_date(date_str):
    ds = str(date_str or "").strip()
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", ds[:10])
    if not m:
        return None
    try:
        return datetime(int(m.group(1)), int(m.group(2)), int(m.group(3))).date()
    except Exception:
        return None


def is_aired_date(date_str, require_valid_date=False):
    dt = parse_iso_date(date_str)
    if dt is None:
        return not require_valid_date
    return dt <= datetime.now().date()


def load_config():
    cfg = dict(DEFAULT_CONFIG)
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                raw_pelis = data.get("manifest_url") or data.get("pelis_manifest_url") or data.get("pelis_url") or ""
                raw_reborn = data.get("reborn_manifest_url") or data.get("reborn_url") or ""
                raw_key = data.get("ad_apikey") or data.get("alldebrid_apikey") or data.get("apikey") or ""
                cfg["manifest_url"] = str(raw_pelis).strip()
                cfg["reborn_manifest_url"] = str(raw_reborn).strip()
                cfg["ad_apikey"] = str(raw_key).strip()
                cfg["resolve_unrestricted"] = bool(data.get("resolve_unrestricted", False))
                cfg["show_filter_in_catalogs"] = bool(data.get("show_filter_in_catalogs", False))
                cfg["filter_empty_episodes"] = bool(data.get("filter_empty_episodes", True))
                if str(data.get("trakt_client_id") or "").strip():
                    cfg["trakt_client_id"] = str(data.get("trakt_client_id") or "").strip()
                if str(data.get("trakt_client_secret") or "").strip():
                    cfg["trakt_client_secret"] = str(data.get("trakt_client_secret") or "").strip()
        except Exception as exc:
            log(f"Error leyendo config.json: {exc}", xbmc.LOGWARNING)
    return cfg


def save_config(cfg):
    clean_cfg = {
        "manifest_url": str(cfg.get("manifest_url") or "").strip(),
        "reborn_manifest_url": str(cfg.get("reborn_manifest_url") or "").strip(),
        "ad_apikey": str(cfg.get("ad_apikey") or "").strip(),
        "resolve_unrestricted": bool(cfg.get("resolve_unrestricted", False)),
        "show_filter_in_catalogs": bool(cfg.get("show_filter_in_catalogs", False)),
        "filter_empty_episodes": bool(cfg.get("filter_empty_episodes", True)),
    }
    if str(cfg.get("trakt_client_id") or "").strip():
        clean_cfg["trakt_client_id"] = str(cfg.get("trakt_client_id") or "").strip()
    if str(cfg.get("trakt_client_secret") or "").strip():
        clean_cfg["trakt_client_secret"] = str(cfg.get("trakt_client_secret") or "").strip()
    return _atomic_write_json(CONFIG_PATH, clean_cfg)


def get_effective_trakt_client_id(cfg):
    custom_id = str((cfg or {}).get("trakt_client_id") or "").strip()
    return custom_id or DEFAULT_TRAKT_CLIENT_ID


def load_trakt_auth():
    if os.path.exists(TRAKT_AUTH_PATH):
        try:
            with open(TRAKT_AUTH_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
        except Exception as exc:
            log(f"Error leyendo trakt_auth.json: {exc}", xbmc.LOGWARNING)
    return {}


def save_trakt_auth(auth_data):
    return _atomic_write_json(TRAKT_AUTH_PATH, auth_data if isinstance(auth_data, dict) else {})


def refresh_trakt_token_if_needed(cfg, auth):
    token = str(auth.get("access_token") or "").strip()
    refresh_token = str(auth.get("refresh_token") or "").strip()
    created_at = float(auth.get("created_at") or 0)
    expires_in = float(auth.get("expires_in") or 0)
    client_id = get_effective_trakt_client_id(cfg)
    client_secret = str((cfg or {}).get("trakt_client_secret") or "").strip()

    if not token:
        return ""
    if expires_in <= 0 or (time.time() - created_at) < (expires_in - 86400):
        return token
    if not refresh_token or not client_id:
        return token

    body = {
        "refresh_token": refresh_token,
        "client_id": client_id,
        "redirect_uri": "urn:ietf:wg:oauth:2.0:oob",
        "grant_type": "refresh_token",
    }
    if client_secret:
        body["client_secret"] = client_secret

    try:
        resp = requests.post(
            f"{TRAKT_API_URL}/oauth/token",
            json=body,
            headers={"Content-Type": "application/json", "trakt-api-version": "2", "trakt-api-key": client_id},
            timeout=(2.5, 8.0),
        )
        if resp.ok:
            new_data = resp.json()
            if isinstance(new_data, dict) and new_data.get("access_token"):
                new_data["created_at"] = time.time()
                save_trakt_auth(new_data)
                return str(new_data["access_token"]).strip()
    except Exception as exc:
        log(f"Error refrescando token de Trakt: {exc}", xbmc.LOGWARNING)
    return token


def get_trakt_access_token(cfg, notify_missing=False):
    auth = load_trakt_auth()
    token = refresh_trakt_token_if_needed(cfg, auth)
    if not token and notify_missing:
        notify(ADDON_NAME, "Vincula tu cuenta de Trakt primero", xbmcgui.NOTIFICATION_WARNING)
    return token


def trakt_request_with_headers(method, path, cfg, params=None, payload=None, auth_required=True, notify_missing=True, timeout_sec=5.0):
    client_id = get_effective_trakt_client_id(cfg)
    if not client_id:
        return None, {}
    headers = {
        "Content-Type": "application/json",
        "trakt-api-version": "2",
        "trakt-api-key": client_id,
    }
    if auth_required:
        token = get_trakt_access_token(cfg, notify_missing=notify_missing)
        if not token:
            return None, {}
        headers["Authorization"] = f"Bearer {token}"

    url = f"{TRAKT_API_URL}{path}"
    t0 = time.time()
    try:
        resp = requests.request(
            method=method.upper(), url=url, headers=headers, params=params, json=payload, timeout=(2.0, float(timeout_sec)),
        )
        dt_ms = int((time.time() - t0) * 1000)
        resp.raise_for_status()
        parsed = resp.json() if resp.text else {}
        resp_headers = {str(k).lower(): str(v) for k, v in (resp.headers or {}).items()}
        if isinstance(parsed, list):
            diag(f"Trakt {method} {path} -> {resp.status_code} lista de {len(parsed)} items en {dt_ms} ms")
        elif isinstance(parsed, dict):
            diag(f"Trakt {method} {path} -> {resp.status_code} dict({len(parsed)} claves) en {dt_ms} ms")
        return parsed, resp_headers
    except Exception as exc:
        dt_ms = int((time.time() - t0) * 1000)
        log(f"Error en petición Trakt {method} {path} ({dt_ms} ms): {exc}", xbmc.LOGERROR)
        return None, {}


def trakt_request(method, path, cfg, params=None, payload=None, auth_required=True, notify_missing=True, timeout_sec=5.0):
    parsed, _ = trakt_request_with_headers(
        method=method, path=path, cfg=cfg, params=params, payload=payload,
        auth_required=auth_required, notify_missing=notify_missing, timeout_sec=timeout_sec,
    )
    return parsed


def trakt_fetch_paginated(path, cfg, base_params=None, limit=TRAKT_PAGE_LIMIT, max_pages=TRAKT_MAX_PAGES, timeout_sec=6.0):
    all_items, page, page_limit = [], 1, max(1, int(limit or TRAKT_PAGE_LIMIT))
    while page <= max_pages:
        q_params = dict(base_params or {})
        q_params["page"], q_params["limit"] = str(page), str(page_limit)
        data, r_headers = trakt_request_with_headers("GET", path, cfg, params=q_params, auth_required=True, notify_missing=False, timeout_sec=timeout_sec)
        if data is None:
            return None if page == 1 else all_items
        if not isinstance(data, list) or not data:
            break
        all_items.extend(data)
        total_pages_hdr = parse_int_safe(r_headers.get("x-pagination-page-count"), 0)
        if (total_pages_hdr > 0 and page >= total_pages_hdr) or len(data) < page_limit:
            break
        page += 1
    diag(f"Paginación Trakt {path}: {len(all_items)} items totales en {page} página(s)")
    return all_items


def _empty_trakt_db():
    return {
        "last_check_ts": 0.0, "last_full_sync_ts": 0.0, "activities": {},
        "movies_count": 0, "shows_count": 0, "movie_imdb": [], "movie_tmdb": [],
        "show_watched": {}, "season_watched": {}, "episodes": [],
        "shows_progress": {}, "playback": {},
    }


def _resolve_cached_imdb_tmdb_aliases(imdb_id="", tmdb_id="", title=""):
    aliases = set()
    clean_imdb = str(imdb_id or "").strip()
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    t_key = normalize_title_key(title)

    art_cache = load_artwork_cache()
    if isinstance(art_cache, dict):
        with _ARTWORK_CACHE_LOCK:
            if clean_imdb:
                mc = art_cache.get(f"imdb2tmdb:{clean_imdb}")
                if isinstance(mc, dict):
                    tid = re.sub(r"\D", "", str(mc.get("tmdb_id") or ""))
                    if tid:
                        aliases.add(f"tmdb:{tid}")
                        clean_tmdb = clean_tmdb or tid
            if clean_tmdb:
                entry = art_cache.get(f"tv:{clean_tmdb}")
                if isinstance(entry, dict):
                    iid = str(entry.get("imdb_id") or "").strip()
                    if iid.startswith("tt"):
                        aliases.add(iid)
                    etitle = normalize_title_key(entry.get("title_es") or "")
                    if etitle:
                        aliases.add(f"title:{etitle}")

    meta_cache = load_series_meta_cache()
    if isinstance(meta_cache, dict):
        for entry in list(meta_cache.values()):
            if not isinstance(entry, dict) or not isinstance(entry.get("meta"), dict):
                continue
            m = entry["meta"]
            m_imdb = extract_imdb_id(m)
            m_tmdb = extract_tmdb_id(m) or re.sub(r"\D", "", str(entry.get("tmdb_id") or ""))
            m_title = normalize_title_key(m.get("name") or m.get("title") or "")
            if (clean_imdb and m_imdb == clean_imdb) or (clean_tmdb and m_tmdb == clean_tmdb) or (t_key and m_title == t_key):
                if m_imdb:
                    aliases.add(m_imdb)
                if m_tmdb:
                    aliases.add(f"tmdb:{m_tmdb}")
                if m_title:
                    aliases.add(f"title:{m_title}")

    return aliases


def _build_show_lookup_keys(media_id="", imdb_id="", tmdb_id="", title="", include_aliases=True):
    keys = []
    clean_mid, clean_imdb = clean_val(media_id), clean_val(imdb_id)
    clean_tmdb, clean_trakt = re.sub(r"\D", "", str(tmdb_id or "")), ""
    if clean_mid.startswith("tt"):
        clean_imdb = clean_imdb or clean_mid.split(":", 1)[0]
    elif clean_mid.startswith("tmdb:"):
        clean_tmdb = clean_tmdb or re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])
    elif clean_mid.startswith("trakt:"):
        clean_trakt = re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])
    elif clean_mid.isdigit():
        clean_trakt = clean_trakt or clean_mid

    for k in (
        clean_imdb,
        f"tmdb:{clean_tmdb}" if clean_tmdb else "",
        f"trakt:{clean_trakt}" if clean_trakt else "",
        clean_trakt,
        f"title:{normalize_title_key(title)}" if normalize_title_key(title) else "",
    ):
        if k and k not in keys:
            keys.append(k)

    if include_aliases:
        for ak in _resolve_cached_imdb_tmdb_aliases(clean_imdb, clean_tmdb, title):
            if ak and ak not in keys:
                keys.append(ak)
    return keys


def _load_trakt_db_disk(force_reload=False):
    global _TRAKT_DB_MEM
    with _TRAKT_SHOW_PROG_LOCK:
        if not force_reload and isinstance(_TRAKT_DB_MEM, dict):
            return _TRAKT_DB_MEM
        if os.path.exists(TRAKT_DB_PATH):
            try:
                with open(TRAKT_DB_PATH, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    base = _empty_trakt_db()
                    base.update(data)
                    _TRAKT_DB_MEM = base
                    return _TRAKT_DB_MEM
            except Exception as exc:
                log(f"Error leyendo trakt_db.json: {exc}", xbmc.LOGWARNING)
        _TRAKT_DB_MEM = _empty_trakt_db()
        return _TRAKT_DB_MEM


def _save_trakt_db_disk(db_obj):
    global _TRAKT_DB_MEM
    with _TRAKT_SHOW_PROG_LOCK:
        clean = _empty_trakt_db()
        if isinstance(db_obj, dict):
            clean.update(db_obj)
        _TRAKT_DB_MEM = clean
        _atomic_write_json(TRAKT_DB_PATH, dict(clean))


def _fetch_single_show_progress_remote(cfg, lookup_id):
    prog = trakt_request("GET", f"/shows/{lookup_id}/progress/watched", cfg, auth_required=True, notify_missing=False, timeout_sec=4.0)
    if not isinstance(prog, dict):
        return None
    seasons_watched, ep_list, total_comp = {}, [], 0
    for s in (prog.get("seasons") if isinstance(prog.get("seasons"), list) else []):
        if not isinstance(s, dict):
            continue
        sn = parse_int_safe(s.get("number"), 0)
        if sn <= 0:
            continue
        s_comp = 0
        for e in (s.get("episodes") if isinstance(s.get("episodes"), list) else []):
            if isinstance(e, dict) and e.get("completed"):
                en = parse_int_safe(e.get("number"), 0)
                if en > 0:
                    s_comp += 1
                    total_comp += 1
                    ep_list.append(f"{sn}:{en}")
        if s_comp > 0:
            seasons_watched[str(sn)] = s_comp
    return {"completed": max(parse_int_safe(prog.get("completed"), 0), total_comp), "aired": parse_int_safe(prog.get("aired"), 0), "seasons_watched": seasons_watched, "episodes": ep_list}


def _apply_single_show_progress_to_db(db, keys, p_res):
    if not isinstance(p_res, dict) or not keys:
        return
    sp, sw, sew, eps_set = dict(db.get("shows_progress") or {}), dict(db.get("show_watched") or {}), dict(db.get("season_watched") or {}), set(db.get("episodes") or [])
    for bk in keys:
        sp[bk] = p_res
    comp_val = int(p_res.get("completed") or 0)
    if comp_val > 0:
        for bk in keys:
            sw[bk] = max(int(sw.get(bk) or 0), comp_val)
    for sn_s, cnt_v in (p_res.get("seasons_watched") or {}).items():
        for bk in keys:
            sew[f"{bk}:{sn_s}"] = max(int(sew.get(f"{bk}:{sn_s}") or 0), int(cnt_v or 0))
    for ep_k in (p_res.get("episodes") or []):
        for bk in keys:
            eps_set.add(f"{bk}:{ep_k}")
    db["shows_progress"], db["show_watched"], db["season_watched"], db["episodes"] = sp, sw, sew, sorted(eps_set)


def _merge_history_fallback_into_playback(cfg, pb_map, movie_imdb, movie_tmdb, episodes_set, prev_playback=None):
    merged_pb = dict(pb_map or {})
    prev_pb = prev_playback if isinstance(prev_playback, dict) else {}
    hist_movies = trakt_request("GET", "/users/me/history/movies", cfg, params={"page": "1", "limit": "25"}, auth_required=True, notify_missing=False, timeout_sec=4.0)
    if isinstance(hist_movies, list):
        for entry in hist_movies:
            if not isinstance(entry, dict):
                continue
            ids = ((entry.get("movie") or {}).get("ids") or {})
            imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
            if (imdb and imdb in movie_imdb) or (tmdb and tmdb in movie_tmdb):
                continue
            for k in ([imdb] if imdb else []) + ([f"tmdb:{tmdb}"] if tmdb else []):
                if k and k not in merged_pb and isinstance(prev_pb.get(k), dict) and 0.5 <= float(prev_pb[k].get("progress") or 0.0) < 90.0:
                    merged_pb[k] = dict(prev_pb[k])
    hist_shows = trakt_request("GET", "/users/me/history/shows", cfg, params={"page": "1", "limit": "25"}, auth_required=True, notify_missing=False, timeout_sec=4.0)
    if isinstance(hist_shows, list):
        for entry in hist_shows:
            if not isinstance(entry, dict):
                continue
            ids = ((entry.get("show") or {}).get("ids") or {})
            ep = entry.get("episode") or {}
            imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
            sn, en = parse_int_safe(ep.get("season"), 0), parse_int_safe(ep.get("number"), 0)
            if sn <= 0 or en <= 0:
                continue
            cand_keys = ([f"{imdb}:{sn}:{en}"] if imdb else []) + ([f"tmdb:{tmdb}:{sn}:{en}"] if tmdb else [])
            if any(ck in episodes_set for ck in cand_keys):
                continue
            for k in cand_keys:
                if k and k not in merged_pb and isinstance(prev_pb.get(k), dict) and 0.5 <= float(prev_pb[k].get("progress") or 0.0) < 90.0:
                    merged_pb[k] = dict(prev_pb[k])
    return merged_pb


def _run_trakt_sync_core(cfg, show_progress=False, notify_result=False):
    t_start = time.time()
    prev_db = _load_trakt_db_disk(force_reload=True)
    prev_playback = prev_db.get("playback") if isinstance(prev_db.get("playback"), dict) else {}
    progress = None
    if show_progress:
        try:
            progress = xbmcgui.DialogProgress()
            progress.create("Trakt", "Sincronizando películas y series...")
            progress.update(10, "Consultando actividad y películas vistas...")
        except Exception:
            progress = None
    acts = trakt_request("GET", "/sync/last_activities", cfg, auth_required=True, notify_missing=False, timeout_sec=6.0)
    movies_data = trakt_fetch_paginated("/sync/watched/movies", cfg, limit=TRAKT_PAGE_LIMIT, timeout_sec=8.0)
    if progress is not None:
        progress.update(35, "Consultando series y episodios vistos...")
    shows_data = trakt_fetch_paginated("/sync/watched/shows", cfg, limit=TRAKT_PAGE_LIMIT, timeout_sec=8.0)
    if progress is not None:
        progress.update(55, "Consultando progresos de reproducción...")
    pb_data = trakt_fetch_paginated("/sync/playback", cfg, limit=TRAKT_PAGE_LIMIT, timeout_sec=6.0)

    movie_imdb, movie_tmdb = set(), set()
    for entry in (movies_data or []):
        if isinstance(entry, dict):
            ids = ((entry.get("movie") or {}).get("ids") or {})
            if str(ids.get("imdb") or "").strip():
                movie_imdb.add(str(ids.get("imdb") or "").strip())
            if re.sub(r"\D", "", str(ids.get("tmdb") or "")):
                movie_tmdb.add(re.sub(r"\D", "", str(ids.get("tmdb") or "")))

    show_watched, season_watched, episodes_set, show_lookup_targets = {}, {}, set(), []
    for entry in (shows_data or []):
        if not isinstance(entry, dict):
            continue
        sh = entry.get("show") or {}
        ids = sh.get("ids") or {}
        imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
        trakt_id, sh_title = str(ids.get("trakt") or "").strip(), str(sh.get("title") or "").strip()
        base_keys = _build_show_lookup_keys(
            f"trakt:{trakt_id}" if trakt_id else "",
            imdb,
            tmdb,
            sh_title,
            include_aliases=True,
        )
        total_watched_regular = 0
        for s in (entry.get("seasons") if isinstance(entry.get("seasons"), list) else []):
            if not isinstance(s, dict):
                continue
            s_num = parse_int_safe(s.get("number"), 0)
            ep_cnt = 0
            for e in (s.get("episodes") if isinstance(s.get("episodes"), list) else []):
                en = parse_int_safe(e.get("number") if isinstance(e, dict) else e, 0)
                if s_num > 0 and en > 0:
                    ep_cnt += 1
                    total_watched_regular += 1
                    for bk in base_keys:
                        episodes_set.add(f"{bk}:{s_num}:{en}")
            if s_num > 0 and ep_cnt > 0:
                for bk in base_keys:
                    season_watched[f"{bk}:{s_num}"] = max(season_watched.get(f"{bk}:{s_num}", 0), ep_cnt)
        for bk in base_keys:
            show_watched[bk] = max(show_watched.get(bk, 0), total_watched_regular)
        lookup_id = imdb or (f"tmdb:{tmdb}" if tmdb else "") or trakt_id
        if lookup_id and base_keys:
            show_lookup_targets.append((lookup_id, base_keys))

    shows_progress = {}
    if show_lookup_targets:
        total_t, done_t = len(show_lookup_targets), 0
        with ThreadPoolExecutor(max_workers=min(6, total_t)) as pool:
            fut_map = {pool.submit(_fetch_single_show_progress_remote, cfg, lid): bks for lid, bks in show_lookup_targets}
            for fut in as_completed(fut_map):
                done_t += 1
                if progress is not None:
                    progress.update(min(96, 55 + int((done_t / max(total_t, 1)) * 40)), f"Sincronizando episodios ({done_t}/{total_t})...")
                try:
                    p_res = fut.result(timeout=6.0)
                    if isinstance(p_res, dict):
                        bks = fut_map[fut]
                        for bk in bks:
                            shows_progress[bk] = p_res
                            if int(p_res.get("completed") or 0) > 0:
                                show_watched[bk] = max(show_watched.get(bk, 0), int(p_res["completed"]))
                        for sn_s, cnt_v in (p_res.get("seasons_watched") or {}).items():
                            for bk in bks:
                                season_watched[f"{bk}:{sn_s}"] = max(season_watched.get(f"{bk}:{sn_s}", 0), int(cnt_v or 0))
                        for ep_k in (p_res.get("episodes") or []):
                            for bk in bks:
                                episodes_set.add(f"{bk}:{ep_k}")
                except Exception:
                    pass

    pb_map, skipped_watched_pb = {}, 0
    for entry in (pb_data or []):
        if not isinstance(entry, dict):
            continue
        pct, pb_id = float(entry.get("progress") or 0.0), entry.get("id")
        if pct <= 0.0 or pct >= 90.0:
            continue
        if str(entry.get("type") or "movie").strip().lower() == "episode":
            ids = ((entry.get("show") or {}).get("ids") or {})
            ep = entry.get("episode") or {}
            s_num, e_num = int(ep.get("season") or 0), int(ep.get("number") or 0)
            if s_num > 0 and e_num > 0:
                imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
                if any(ck in episodes_set for ck in (([f"{imdb}:{s_num}:{e_num}"] if imdb else []) + ([f"tmdb:{tmdb}:{s_num}:{e_num}"] if tmdb else []))):
                    skipped_watched_pb += 1
                    continue
                rec = {"progress": pct, "playback_id": pb_id}
                if imdb:
                    pb_map[f"{imdb}:{s_num}:{e_num}"] = rec
                if tmdb:
                    pb_map[f"tmdb:{tmdb}:{s_num}:{e_num}"] = rec
        else:
            ids = ((entry.get("movie") or {}).get("ids") or {})
            imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
            if (imdb and imdb in movie_imdb) or (tmdb and tmdb in movie_tmdb):
                skipped_watched_pb += 1
                continue
            rec = {"progress": pct, "playback_id": pb_id}
            if imdb:
                pb_map[imdb] = rec
            if tmdb:
                pb_map[f"tmdb:{tmdb}"] = rec

    pb_map = _merge_history_fallback_into_playback(cfg, pb_map, movie_imdb, movie_tmdb, episodes_set, prev_playback)
    movies_cnt, shows_cnt, now_ts = len(movies_data or []), len(shows_data or []), time.time()
    diag(f"sync_trakt_database completado en {int((now_ts - t_start) * 1000)} ms | movies_list={movies_cnt} | shows_list={shows_cnt} | episodes_keys={len(episodes_set)} | playback={len(pb_map)} | omitidos_vistos={skipped_watched_pb}")
    _save_trakt_db_disk({"last_check_ts": now_ts, "last_full_sync_ts": now_ts, "activities": acts if isinstance(acts, dict) else {}, "movies_count": movies_cnt, "shows_count": shows_cnt, "movie_imdb": sorted(movie_imdb), "movie_tmdb": sorted(movie_tmdb), "show_watched": show_watched, "season_watched": season_watched, "episodes": sorted(episodes_set), "shows_progress": shows_progress, "playback": pb_map})
    if progress is not None:
        try:
            progress.update(100, "Sincronización completada.")
            progress.close()
        except Exception:
            pass
    if notify_result:
        notify("Trakt sincronizado", f"{movies_cnt} películas y {shows_cnt} series sincronizadas", xbmcgui.NOTIFICATION_INFO)
    return True, movies_cnt, shows_cnt


def sync_trakt_database(cfg, show_progress=False, notify_result=False):
    if not get_trakt_access_token(cfg, notify_missing=notify_result):
        return False, 0, 0
    os.makedirs(DATA_DIR, exist_ok=True)
    lock_fd, acquired = None, False
    try:
        lock_fd = open(TRAKT_SYNC_LOCK_PATH, "a+", encoding="utf-8")
        if fcntl is not None:
            try:
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except BlockingIOError:
                acquired = False
        else:
            acquired = True
        if not acquired:
            diag("Sincronización Trakt ya en curso por otro proceso; esperando fin para reutilizar caché...")
            if fcntl is not None:
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX)
            db_done = _load_trakt_db_disk(force_reload=True)
            return True, int(db_done.get("movies_count") or 0), int(db_done.get("shows_count") or 0)
        return _run_trakt_sync_core(cfg, show_progress=show_progress, notify_result=notify_result)
    finally:
        if lock_fd is not None:
            try:
                if fcntl is not None:
                    fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
                lock_fd.close()
            except Exception:
                pass


def ensure_trakt_db_fresh(cfg, show_progress=False, notify_result=False, force_full=False):
    if not get_trakt_access_token(cfg, notify_missing=notify_result):
        return False
    db, now = _load_trakt_db_disk(force_reload=False), time.time()
    has_data = bool(db.get("movie_imdb") or db.get("movie_tmdb") or db.get("show_watched") or db.get("last_check_ts", 0) > 0)
    if force_full or not has_data or (now - float(db.get("last_full_sync_ts") or db.get("last_check_ts") or 0.0)) >= TRAKT_FULL_SYNC_SECONDS:
        return sync_trakt_database(cfg, show_progress=show_progress, notify_result=notify_result)[0]
    return True


def _get_trakt_show_progress_detail(cfg, media_id="", imdb_id="", tmdb_id="", title=""):
    db = _load_trakt_db_disk()
    sp = db.get("shows_progress") or {}
    for k in _build_show_lookup_keys(media_id, imdb_id, tmdb_id, title, include_aliases=True):
        if isinstance(sp.get(k), dict):
            rec = sp[k]
            return {
                "completed": int(rec.get("completed") or 0),
                "aired": int(rec.get("aired") or 0),
                "seasons_watched": {parse_int_safe(sk, 0): int(sv or 0) for sk, sv in (rec.get("seasons_watched") or {}).items() if parse_int_safe(sk, 0) > 0},
                "episodes": set(rec.get("episodes") or []),
            }
    return {"completed": 0, "aired": 0, "seasons_watched": {}, "episodes": set()}


def get_trakt_watched_sets(cfg):
    db = _load_trakt_db_disk()
    return {
        "movie_imdb": set(db.get("movie_imdb") or []),
        "movie_tmdb": set(db.get("movie_tmdb") or []),
        "show_watched": db.get("show_watched") or {},
        "season_watched": db.get("season_watched") or {},
        "episodes": set(db.get("episodes") or []),
    }


def _count_episodes_from_sets_for_show(episodes_set, keys, season=0):
    s_target, matched_eps = int(season or 0), set()
    for k in keys:
        prefix = f"{k}:"
        for ek in episodes_set:
            if str(ek).startswith(prefix):
                parts = str(ek)[len(prefix):].split(":")
                if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit() and int(parts[0]) > 0 and int(parts[1]) > 0 and (s_target <= 0 or int(parts[0]) == s_target):
                    matched_eps.add((int(parts[0]), int(parts[1])))
    return len(matched_eps)


def get_show_watched_count(cfg, media_id="", imdb_id="", tmdb_id="", title=""):
    watched = get_trakt_watched_sets(cfg)
    keys = _build_show_lookup_keys(media_id, imdb_id, tmdb_id, title, include_aliases=True)
    best_w = max([int(watched["show_watched"].get(k) or 0) for k in keys] + [_count_episodes_from_sets_for_show(watched["episodes"], keys, 0)])
    if best_w > 0:
        return best_w
    detail = _get_trakt_show_progress_detail(cfg, media_id, imdb_id, tmdb_id, title)
    return max(int(detail.get("completed") or 0), len(detail.get("episodes") or set()))


def get_season_watched_count(cfg, media_id="", imdb_id="", tmdb_id="", title="", season=0):
    s_num = int(season or 0)
    if s_num <= 0:
        return 0
    watched = get_trakt_watched_sets(cfg)
    keys = _build_show_lookup_keys(media_id, imdb_id, tmdb_id, title, include_aliases=True)
    best_cnt = max([int(watched["season_watched"].get(f"{k}:{s_num}") or 0) for k in keys] + [_count_episodes_from_sets_for_show(watched["episodes"], keys, s_num)])
    if best_cnt > 0:
        return best_cnt
    detail = _get_trakt_show_progress_detail(cfg, media_id, imdb_id, tmdb_id, title)
    return max(int((detail.get("seasons_watched") or {}).get(s_num) or 0), sum(1 for ep_k in (detail.get("episodes") or set()) if str(ep_k).startswith(f"{s_num}:")))


def is_item_watched_in_trakt(cfg, media_id="", imdb_id="", tmdb_id="", title="", is_series=False, season=0, episode=0, total_episodes=0):
    watched = get_trakt_watched_sets(cfg)
    clean_mid, clean_imdb = clean_val(media_id), clean_val(imdb_id)
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    if clean_mid.startswith("tt"):
        clean_imdb = clean_imdb or clean_mid.split(":", 1)[0]
    elif clean_mid.startswith("tmdb:"):
        clean_tmdb = clean_tmdb or re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])
    if not is_series:
        return bool((clean_imdb and clean_imdb in watched["movie_imdb"]) or (clean_tmdb and clean_tmdb in watched["movie_tmdb"]))
    s_num, e_num = int(season or 0), int(episode or 0)
    keys = _build_show_lookup_keys(media_id, imdb_id, tmdb_id, title, include_aliases=True)
    if s_num > 0 and e_num > 0:
        return any(f"{k}:{s_num}:{e_num}" in watched["episodes"] for k in keys) or (f"{s_num}:{e_num}" in (_get_trakt_show_progress_detail(cfg, media_id, imdb_id, tmdb_id, title).get("episodes") or set()))
    tot = int(total_episodes or 0)
    return (get_season_watched_count(cfg, media_id, imdb_id, tmdb_id, title, s_num) >= tot > 0) if s_num > 0 else (get_show_watched_count(cfg, media_id, imdb_id, tmdb_id, title) >= tot > 0)


def get_trakt_playback_map(cfg):
    return (_load_trakt_db_disk().get("playback") or {})


def _has_any_show_playback_progress(pb_map, imdb_id="", tmdb_id="", media_id=""):
    clean_mid, clean_imdb = clean_val(media_id), clean_val(imdb_id)
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    if clean_mid.startswith("tt"):
        clean_imdb = clean_imdb or clean_mid.split(":", 1)[0]
    elif clean_mid.startswith("tmdb:"):
        clean_tmdb = clean_tmdb or re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])
    prefixes = ([f"{clean_imdb}:"] if clean_imdb else []) + ([f"tmdb:{clean_tmdb}:"] if clean_tmdb else [])
    for ak in _resolve_cached_imdb_tmdb_aliases(clean_imdb, clean_tmdb, ""):
        if ak.startswith(("tt", "tmdb:")):
            p = f"{ak}:"
            if p not in prefixes:
                prefixes.append(p)
    return bool(prefixes) and any(isinstance(rec, dict) and 0.5 <= float(rec.get("progress") or 0.0) < 90.0 and any(str(k).startswith(p) for p in prefixes) for k, rec in (pb_map or {}).items())


def get_trakt_resume_info(cfg, media_id="", imdb_id="", tmdb_id="", is_series=False, season=0, episode=0, duration_sec=0):
    pb_map = get_trakt_playback_map(cfg)
    clean_mid, clean_imdb = clean_val(media_id), clean_val(imdb_id)
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    if clean_mid.startswith("tt"):
        clean_imdb = clean_imdb or clean_mid.split(":", 1)[0]
    elif clean_mid.startswith("tmdb:"):
        clean_tmdb = clean_tmdb or re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])
    id_bases = ([clean_imdb] if clean_imdb else []) + ([f"tmdb:{clean_tmdb}"] if clean_tmdb else [])
    for ak in _resolve_cached_imdb_tmdb_aliases(clean_imdb, clean_tmdb, ""):
        if ak.startswith(("tt", "tmdb:")) and ak not in id_bases:
            id_bases.append(ak)
    if is_series and int(season or 0) > 0 and int(episode or 0) > 0:
        keys = [f"{b}:{int(season)}:{int(episode)}" for b in id_bases]
    else:
        keys = list(id_bases)
    stale_keys, matched = [], None
    for k in keys:
        rec = pb_map.get(k)
        if isinstance(rec, dict):
            pct = float(rec.get("progress") or 0.0)
            if pct >= 90.0:
                stale_keys.append(k)
            elif 0.5 <= pct < 90.0 and matched is None:
                eff_total = float(duration_sec or 5400)
                matched = {"progress": pct, "resume_sec": (pct / 100.0) * eff_total, "total_sec": eff_total, "playback_id": rec.get("playback_id")}
    if stale_keys:
        db = _load_trakt_db_disk(force_reload=True)
        pb_disk = dict(db.get("playback") or {})
        for sk in stale_keys:
            pb_disk.pop(sk, None)
        db["playback"] = pb_disk
        _save_trakt_db_disk(db)
    return matched


def _resolve_ids_for_trakt(info, media_id="", title=""):
    ids, clean_title = dict(info.get("ids") or {}), str(info.get("title") or title or "").strip()
    if not ids:
        return ids, clean_title
    if "tmdb" not in ids and ids.get("imdb"):
        rt = resolve_tmdb_id_from_imdb(ids["imdb"], bool(info.get("is_series")))
        if rt and re.sub(r"\D", "", str(rt)):
            ids["tmdb"] = int(re.sub(r"\D", "", str(rt)))
    elif "imdb" not in ids and ids.get("tmdb"):
        ri, rt_title, _ = resolve_metadata_from_tmdb_id(ids["tmdb"], bool(info.get("is_series")))
        if ri and str(ri).startswith("tt"):
            ids["imdb"] = str(ri).strip()
        clean_title = clean_title or rt_title
    return ids, clean_title


def _build_scrobble_payload(info, ids, clean_title, pct):
    clean_ids = {k: v for k, v in (ids or {}).items() if k in ("imdb", "tmdb", "trakt") and v}
    if not clean_ids:
        return None
    if info["is_series"]:
        if info["season"] <= 0 or info["episode"] <= 0:
            return None
        return {"show": {"ids": clean_ids}, "episode": {"season": info["season"], "number": info["episode"]}, "progress": pct}
    return {"movie": {"ids": clean_ids}, "progress": pct}


def send_trakt_scrobble_action(action_name, cfg, progress_pct=1.0, media_id="", media_type="movie", title="", season="", episode="", background=True):
    act = str(action_name or "").strip().lower()
    if act not in ("start", "stop"):
        return False

    def _run():
        info = parse_media_identifiers(media_id, media_type, title, season, episode)
        ids, clean_title = _resolve_ids_for_trakt(info, media_id, title)
        body = _build_scrobble_payload(info, ids, clean_title, max(0.0, min(100.0, round(float(progress_pct or 0.0), 2)))) if ids else None
        if not body:
            return False
        res, _ = trakt_request_with_headers("POST", f"/scrobble/{act}", cfg, payload=body, auth_required=True, notify_missing=False, timeout_sec=4.0)
        return res is not None

    if background:
        threading.Thread(target=_run, daemon=True).start()
        return True
    return _run()


def send_trakt_playback_progress(cfg, progress_pct, media_id="", media_type="movie", title="", season="", episode=""):
    info = parse_media_identifiers(media_id, media_type, title, season, episode)
    ids, _ = _resolve_ids_for_trakt(info, media_id, title)
    if not ids:
        return False
    db = _load_trakt_db_disk(force_reload=True)
    pb = dict(db.get("playback") or {})
    rec = {"progress": max(1.0, min(89.9, round(float(progress_pct), 2))), "playback_id": None}
    if info["is_series"]:
        for k in (([f"{ids['imdb']}:{info['season']}:{info['episode']}"] if ids.get("imdb") else []) + ([f"tmdb:{ids['tmdb']}:{info['season']}:{info['episode']}"] if ids.get("tmdb") else [])):
            pb[k] = rec
    else:
        for k in (([ids["imdb"]] if ids.get("imdb") else []) + ([f"tmdb:{ids['tmdb']}"] if ids.get("tmdb") else [])):
            pb[k] = rec
    db["playback"], db["last_check_ts"] = pb, time.time()
    _save_trakt_db_disk(db)
    return True


def clear_trakt_playback_if_present(cfg, media_id="", imdb_id="", tmdb_id="", is_series=False, season=0, episode=0, delete_remote=False, title=""):
    db = _load_trakt_db_disk(force_reload=True)
    pb = dict(db.get("playback") or {})
    clean_mid = clean_val(media_id)
    clean_imdb = clean_val(imdb_id)
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    if clean_mid.startswith("tt"):
        clean_imdb = clean_imdb or clean_mid.split(":", 1)[0]
    elif clean_mid.startswith("tmdb:"):
        clean_tmdb = clean_tmdb or re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])
    s_num, e_num = parse_int_safe(season, 0), parse_int_safe(episode, 0)
    id_bases = ([clean_imdb] if clean_imdb else []) + ([f"tmdb:{clean_tmdb}"] if clean_tmdb else [])
    for ak in _resolve_cached_imdb_tmdb_aliases(clean_imdb, clean_tmdb, title):
        if ak.startswith(("tt", "tmdb:")) and ak not in id_bases:
            id_bases.append(ak)
    if is_series and s_num > 0 and e_num > 0:
        candidate_keys = [f"{b}:{s_num}:{e_num}" for b in id_bases]
    else:
        candidate_keys = list(id_bases) + ([clean_mid] if clean_mid else [])

    pb_ids_to_delete = set()
    for ck in list(pb.keys()):
        ck_s = str(ck)
        if ck_s in candidate_keys or (not is_series and any(ck_s.startswith(f"{b}:") for b in id_bases)):
            rec = pb.pop(ck, None)
            if isinstance(rec, dict) and rec.get("playback_id") not in (None, ""):
                pb_ids_to_delete.add(str(rec["playback_id"]).strip())

    db["playback"] = pb
    db["last_check_ts"] = time.time()
    _save_trakt_db_disk(db)

    if delete_remote:
        target_title_key = normalize_title_key(title)
        remote_pb = trakt_request("GET", "/sync/playback", cfg, auth_required=True, notify_missing=False, timeout_sec=5.0)
        if isinstance(remote_pb, list):
            for entry in remote_pb:
                if not isinstance(entry, dict) or entry.get("id") in (None, ""):
                    continue
                etype = str(entry.get("type") or "movie").strip().lower()
                if is_series and etype == "episode":
                    ep, ids = entry.get("episode") or {}, (entry.get("show") or {}).get("ids") or {}
                    if (
                        parse_int_safe(ep.get("season"), 0) == s_num
                        and parse_int_safe(ep.get("number"), 0) == e_num
                        and ((clean_imdb and ids.get("imdb") == clean_imdb) or (clean_tmdb and re.sub(r"\D", "", str(ids.get("tmdb") or "")) == clean_tmdb))
                    ):
                        pb_ids_to_delete.add(str(entry["id"]).strip())
                elif (not is_series) and etype != "episode":
                    mv = entry.get("movie") or {}
                    ids = mv.get("ids") or {}
                    if (
                        (clean_imdb and ids.get("imdb") == clean_imdb)
                        or (clean_tmdb and re.sub(r"\D", "", str(ids.get("tmdb") or "")) == clean_tmdb)
                        or (target_title_key and normalize_title_key(mv.get("title") or "") == target_title_key)
                    ):
                        pb_ids_to_delete.add(str(entry["id"]).strip())
        for pb_id_str in sorted(pb_ids_to_delete):
            trakt_request_with_headers("DELETE", f"/sync/playback/{pb_id_str}", cfg, auth_required=True, notify_missing=False, timeout_sec=5.0)


def reset_trakt_progress_state(cfg, media_id="", media_type="movie", title="", season="", episode="", silent=False):
    info = parse_media_identifiers(media_id, media_type, title, season, episode)
    ids, clean_title = _resolve_ids_for_trakt(info, media_id, title)
    if not ids:
        if not silent:
            notify(ADDON_NAME, "Sin ID válido para restablecer progreso", xbmcgui.NOTIFICATION_WARNING)
        return False
    clear_trakt_playback_if_present(
        cfg, media_id, str(ids.get("imdb") or ""), str(ids.get("tmdb") or ""),
        bool(info.get("is_series")), info.get("season") or season, info.get("episode") or episode,
        True, clean_title or title,
    )
    invalidate_trakt_memory_cache()
    if not silent:
        notify(ADDON_NAME, f"Progreso restablecido: {clean_title or title or media_id}", xbmcgui.NOTIFICATION_INFO)
    return True


def authorize_trakt_dialog(cfg):
    client_id, client_secret = get_effective_trakt_client_id(cfg), str((cfg or {}).get("trakt_client_secret") or "").strip()
    try:
        resp = requests.post(f"{TRAKT_API_URL}/oauth/device/code", json={"client_id": client_id}, headers={"Content-Type": "application/json", "trakt-api-version": "2", "trakt-api-key": client_id}, timeout=(3.0, 12.0))
        resp.raise_for_status()
        code_data = resp.json()
    except Exception as exc:
        log(f"Error solicitando código de Trakt: {exc}", xbmc.LOGERROR)
        notify(ADDON_NAME, "No se pudo solicitar el código de Trakt", xbmcgui.NOTIFICATION_ERROR)
        return
    device_code, user_code = str(code_data.get("device_code") or "").strip(), str(code_data.get("user_code") or "").strip()
    verification_url = str(code_data.get("verification_url") or "https://trakt.tv/activate").strip()
    interval, expires_in = max(2, int(code_data.get("interval") or 5)), int(code_data.get("expires_in") or 300)
    if not device_code or not user_code:
        return
    progress = xbmcgui.DialogProgress()
    progress.create("Autorizando Trakt", f"Web: {verification_url}\nPIN: {user_code}")
    deadline, authorized = time.time() + min(expires_in, 300), False
    while time.time() < deadline:
        if progress.iscanceled():
            break
        progress.update(max(0, min(100, int(((min(expires_in, 300) - max(0, int(deadline - time.time()))) / max(1, min(expires_in, 300))) * 100))), f"Entra en: {verification_url}\nPIN: [B]{user_code}[/B]")
        xbmc.sleep(interval * 1000)
        body = {"code": device_code, "client_id": client_id, **({"client_secret": client_secret} if client_secret else {})}
        try:
            tok_resp = requests.post(f"{TRAKT_API_URL}/oauth/device/token", json=body, headers={"Content-Type": "application/json", "trakt-api-version": "2", "trakt-api-key": client_id}, timeout=(3.0, 12.0))
            if tok_resp.status_code == 200:
                token_json = tok_resp.json()
                if isinstance(token_json, dict) and token_json.get("access_token"):
                    token_json["created_at"] = time.time()
                    save_trakt_auth(token_json)
                    authorized = True
                    break
            elif tok_resp.status_code in (409, 410, 418):
                break
        except Exception:
            pass
    try:
        progress.close()
    except Exception:
        pass
    if authorized:
        if sync_trakt_database(cfg, True, True)[0]:
            invalidate_trakt_memory_cache()
    else:
        notify(ADDON_NAME, "Autorización de Trakt cancelada o caducada", xbmcgui.NOTIFICATION_WARNING)


def parse_media_identifiers(media_id="", media_type="movie", title="", season="", episode=""):
    clean_id, mtype = clean_val(media_id), str(media_type or "movie").strip().lower()
    s_num = int(season) if str(season or "").isdigit() and int(season) > 0 else 0
    e_num = int(episode) if str(episode or "").isdigit() and int(episode) > 0 else 0
    parts = clean_id.split(":")
    if parts and parts[0] in ("tmdb", "trakt") and len(parts) >= 2:
        prefix_id = f"{parts[0]}:{parts[1]}"
        if len(parts) >= 4 and parts[2].isdigit() and parts[3].isdigit():
            mtype, s_num, e_num = "series", s_num or int(parts[2]), e_num or int(parts[3])
        elif len(parts) == 3 and parts[2].isdigit():
            mtype, s_num = "series", s_num or int(parts[2])
    else:
        prefix_id = parts[0] if parts else ""
        if len(parts) >= 3 and parts[1].isdigit() and parts[2].isdigit():
            mtype, s_num, e_num = "series", s_num or int(parts[1]), e_num or int(parts[2])
        elif len(parts) == 2 and parts[1].isdigit():
            mtype, s_num = "series", s_num or int(parts[1])
    ids = {}
    if prefix_id.startswith("tt"):
        ids["imdb"] = prefix_id
    elif prefix_id.startswith(("tmdb:", "trakt:")) and re.sub(r"\D", "", prefix_id.split(":", 1)[1]):
        ids[prefix_id.split(":", 1)[0]] = int(re.sub(r"\D", "", prefix_id.split(":", 1)[1]))
    elif clean_id.startswith("tt"):
        ids["imdb"] = clean_id
    elif clean_id.isdigit():
        ids["tmdb"] = int(clean_id)
    return {"is_series": (mtype in ("series", "tv", "show", "season", "episode", "anime.series")) or (s_num > 0), "ids": ids, "title": re.sub(r"\s*\(\d+x\d+.*\)$", "", str(title or "")).strip(), "season": s_num, "episode": e_num}


def _get_cached_aired_episodes_for_show(ids, title="", season_filter=0):
    imdb, tmdb, t_key = str((ids or {}).get("imdb") or "").strip(), re.sub(r"\D", "", str((ids or {}).get("tmdb") or "")), normalize_title_key(title)
    matched_meta = next((e["meta"] for e in list((load_series_meta_cache() or {}).values()) if isinstance(e, dict) and isinstance(e.get("meta"), dict) and ((imdb and extract_imdb_id(e["meta"]) == imdb) or (tmdb and extract_tmdb_id(e["meta"]) == tmdb) or (t_key and normalize_title_key(e["meta"].get("name") or e["meta"].get("title") or "") == t_key))), None)
    if not isinstance(matched_meta, dict):
        return {}
    by_season = {}
    for v in (matched_meta.get("videos") or []):
        if isinstance(v, dict):
            sn, en = parse_int_safe(v.get("season"), 0), parse_int_safe(v.get("episode"), 0)
            if sn > 0 and en > 0 and (season_filter <= 0 or sn == season_filter) and is_aired_date(str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip(), False):
                by_season.setdefault(sn, set()).add(en)
    return by_season


def build_trakt_sync_payload(media_id="", media_type="movie", title="", season="", episode="", aired_by_season=None):
    info = parse_media_identifiers(media_id, media_type, title, season, episode)
    ids = info["ids"]
    if not ids:
        return None
    if info["is_series"]:
        show_obj = {"ids": ids, **({"title": info["title"]} if info["title"] else {})}
        if info["season"] > 0 and info["episode"] > 0:
            show_obj["seasons"] = [{"number": info["season"], "episodes": [{"number": info["episode"]}]}]
        elif info["season"] > 0:
            ep_nums = sorted((aired_by_season or {}).get(info["season"]) or set())
            show_obj["seasons"] = [{"number": info["season"], "episodes": [{"number": en} for en in ep_nums]}] if ep_nums else [{"number": info["season"]}]
        elif isinstance(aired_by_season, dict) and aired_by_season:
            seasons_payload = [{"number": sn, "episodes": [{"number": en} for en in sorted(aired_by_season[sn])]} for sn in sorted(aired_by_season.keys()) if aired_by_season[sn]]
            if seasons_payload:
                show_obj["seasons"] = seasons_payload
        return {"shows": [show_obj]}
    return {"movies": [{"ids": ids, **({"title": info["title"]} if info["title"] else {})}]}


def _update_local_db_after_watched(mark_watched, media_id="", media_type="movie", title="", season="", episode="", aired_by_season=None):
    info = parse_media_identifiers(media_id, media_type, title, season, episode)
    ids = info["ids"]
    if not ids:
        return
    db = _load_trakt_db_disk()
    imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
    if not info["is_series"]:
        m_imdb, m_tmdb = set(db.get("movie_imdb") or []), set(db.get("movie_tmdb") or [])
        for s_set, val in ((m_imdb, imdb), (m_tmdb, tmdb)):
            if val:
                s_set.add(val) if mark_watched else s_set.discard(val)
        db["movie_imdb"], db["movie_tmdb"], db["movies_count"] = sorted(m_imdb), sorted(m_tmdb), max(len(m_imdb), len(m_tmdb))
    else:
        keys = _build_show_lookup_keys(media_id, imdb, tmdb, title, include_aliases=True)
        s_num, e_num = int(info["season"] or 0), int(info["episode"] or 0)
        eps_set, sw, sew, sp = set(db.get("episodes") or []), dict(db.get("show_watched") or {}), dict(db.get("season_watched") or {}), dict(db.get("shows_progress") or {})
        if s_num > 0 and e_num > 0:
            for k in keys:
                ek = f"{k}:{s_num}:{e_num}"
                eps_set.add(ek) if mark_watched else eps_set.discard(ek)
                rec = dict(sp.get(k) or {"completed": 0, "aired": 0, "seasons_watched": {}, "episodes": []})
                p_eps = set(rec.get("episodes") or [])
                p_eps.add(f"{s_num}:{e_num}") if mark_watched else p_eps.discard(f"{s_num}:{e_num}")
                rec["episodes"], rec["completed"] = sorted(p_eps), len(p_eps)
                sp[k] = rec
                s_cnt = _count_episodes_from_sets_for_show(eps_set, [k], s_num)
                if s_cnt > 0:
                    sew[f"{k}:{s_num}"] = s_cnt
                else:
                    sew.pop(f"{k}:{s_num}", None)
                tot_show_eps = _count_episodes_from_sets_for_show(eps_set, [k], 0)
                if tot_show_eps > 0:
                    sw[k] = max(int(sw.get(k) or 0), tot_show_eps)
        elif s_num > 0:
            ep_nums = sorted((aired_by_season or {}).get(s_num) or set())
            for k in keys:
                rec = dict(sp.get(k) or {"completed": 0, "aired": 0, "seasons_watched": {}, "episodes": []})
                p_eps = set(rec.get("episodes") or [])
                for en in ep_nums:
                    ek = f"{k}:{s_num}:{en}"
                    if mark_watched:
                        eps_set.add(ek)
                        p_eps.add(f"{s_num}:{en}")
                    else:
                        eps_set.discard(ek)
                        p_eps.discard(f"{s_num}:{en}")
                s_sw = dict(rec.get("seasons_watched") or {})
                if mark_watched:
                    cnt = len(ep_nums) if ep_nums else max(int(sew.get(f"{k}:{s_num}") or 0), 1)
                    sew[f"{k}:{s_num}"], s_sw[str(s_num)] = cnt, cnt
                else:
                    sew.pop(f"{k}:{s_num}", None)
                    s_sw.pop(str(s_num), None)
                rec["seasons_watched"], rec["episodes"], rec["completed"] = s_sw, sorted(p_eps), len(p_eps)
                sp[k] = rec
                tot_show_eps = _count_episodes_from_sets_for_show(eps_set, [k], 0)
                if tot_show_eps > 0:
                    sw[k] = tot_show_eps
                elif not mark_watched:
                    sw.pop(k, None)
        else:
            if isinstance(aired_by_season, dict) and aired_by_season:
                for k in keys:
                    rec = dict(sp.get(k) or {"completed": 0, "aired": 0, "seasons_watched": {}, "episodes": []})
                    p_eps = set(rec.get("episodes") or [])
                    s_sw = dict(rec.get("seasons_watched") or {}) if mark_watched else {}
                    for sn, ep_nums in aired_by_season.items():
                        for en in ep_nums:
                            ek = f"{k}:{sn}:{en}"
                            if mark_watched:
                                eps_set.add(ek)
                                p_eps.add(f"{sn}:{en}")
                            else:
                                eps_set.discard(ek)
                                p_eps.discard(f"{sn}:{en}")
                        if mark_watched and ep_nums:
                            sew[f"{k}:{sn}"], s_sw[str(sn)] = len(ep_nums), len(ep_nums)
                        else:
                            sew.pop(f"{k}:{sn}", None)
                    rec["seasons_watched"] = s_sw
                    rec["episodes"] = sorted(p_eps) if mark_watched else []
                    rec["completed"] = len(rec["episodes"]) if mark_watched else 0
                    sp[k] = rec
                    if mark_watched:
                        sw[k] = max(int(sw.get(k) or 0), len(rec["episodes"]))
                    else:
                        sw.pop(k, None)
            else:
                for k in keys:
                    if mark_watched:
                        sw[k] = max(int(sw.get(k) or 0), 1)
                    else:
                        sw.pop(k, None)
                        sp.pop(k, None)
        db["episodes"], db["show_watched"], db["season_watched"], db["shows_progress"] = sorted(eps_set), sw, sew, sp
    db["last_check_ts"] = time.time()
    _save_trakt_db_disk(db)


def send_trakt_watched_state(cfg, mark_watched=True, media_id="", media_type="movie", title="", season="", episode="", silent=False):
    info = parse_media_identifiers(media_id, media_type, title, season, episode)
    ids, clean_title = _resolve_ids_for_trakt(info, media_id, title)
    aired_by_season = _get_cached_aired_episodes_for_show(ids, clean_title or title, info["season"]) if (info["is_series"] and info["episode"] <= 0) else None
    payload = build_trakt_sync_payload(media_id, media_type, title, season, episode, aired_by_season)
    if not payload:
        if not silent:
            notify(ADDON_NAME, "Sin ID válido para Trakt", xbmcgui.NOTIFICATION_WARNING)
        return False
    res = trakt_request("POST", "/sync/history" if mark_watched else "/sync/history/remove", cfg, payload=payload, auth_required=True, notify_missing=not silent)
    _update_local_db_after_watched(mark_watched, media_id, media_type, title, season, episode, aired_by_season)
    clear_trakt_playback_if_present(cfg, media_id, str(ids.get("imdb") or ""), str(ids.get("tmdb") or ""), bool(info.get("is_series")), season, episode, True, clean_title or title)
    if res is not None and info["is_series"] and info["episode"] <= 0:
        lookup_id = str(ids.get("imdb") or "").strip() or (f"tmdb:{ids['tmdb']}" if ids.get("tmdb") else "") or str(ids.get("trakt") or "")
        if lookup_id:
            p_res = _fetch_single_show_progress_remote(cfg, lookup_id)
            if isinstance(p_res, dict):
                db_ref = _load_trakt_db_disk(force_reload=True)
                _apply_single_show_progress_to_db(db_ref, _build_show_lookup_keys(media_id, str(ids.get("imdb") or ""), str(ids.get("tmdb") or ""), clean_title or title, include_aliases=True), p_res)
                _save_trakt_db_disk(db_ref)
    if res is not None or not mark_watched:
        if not silent:
            s_num, e_num = parse_int_safe(season, 0), parse_int_safe(episode, 0)
            base_lbl = title or media_id
            label = f"{base_lbl} ({s_num}x{e_num:02d})" if (s_num > 0 and e_num > 0) else (f"{base_lbl} · Temporada {s_num}" if s_num > 0 else base_lbl)
            notify(ADDON_NAME, f"Marcado como visto en Trakt: {label}" if (mark_watched and res is not None) else (f"Quitado de vistos en Trakt: {label}" if res is not None else "Progreso y estado local restablecidos"), xbmcgui.NOTIFICATION_INFO)
        return True
    if not silent:
        notify(ADDON_NAME, "No se pudo sincronizar con Trakt", xbmcgui.NOTIFICATION_ERROR)
    return False


def _find_next_episode_info(cfg, media_id="", series_title="", season=0, episode=0, source="pelis", meta_type="series"):
    s_num, e_num = parse_int_safe(season, 0), parse_int_safe(episode, 0)
    if s_num <= 0 or e_num <= 0:
        return None
    parts = clean_val(media_id).split(":")
    base_series_id = f"{parts[0]}:{parts[1]}" if len(parts) >= 2 and parts[0] in ("tmdb", "trakt") else (parts[0] if parts else "")
    if not base_series_id:
        return None
    meta = fetch_series_meta(cfg, base_series_id, source, meta_type or "series", series_title)
    seen_pairs, unique_aired = set(), []
    for sn, en, v in sorted(((parse_int_safe(x.get("season"), 0), parse_int_safe(x.get("episode"), 0), x) for x in (meta.get("videos") or []) if isinstance(x, dict)), key=lambda item: (item[0], item[1])):
        if sn > 0 and en > 0 and (sn, en) not in seen_pairs and is_aired_date(str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip(), False):
            seen_pairs.add((sn, en))
            unique_aired.append((sn, en, v))
    next_tuple = next(((sn, en, v) for sn, en, v in unique_aired if (sn, en) > (s_num, e_num)), None)
    if not next_tuple:
        return None
    next_s, next_e, next_v = next_tuple
    resolved_base = extract_pelis_compatible_id(meta, base_series_id)
    next_ep_id = f"{resolved_base}:{next_s}:{next_e}" if resolved_base.startswith(("tt", "tmdb:")) else str(next_v.get("id") or f"{base_series_id}:{next_s}:{next_e}").strip()
    clean_s_title = re.sub(r"\s*\(\d+x\d+.*\)$", "", str(series_title or meta.get("name") or "Serie")).strip()
    disp_ep = f"{next_s}x{next_e:02d} - {str(next_v.get('title') or next_v.get('name') or f'Episodio {next_e}').strip()}"
    return {"media_id": next_ep_id, "season": next_s, "episode": next_e, "display_label": disp_ep, "full_title": f"{clean_s_title} ({disp_ep})" if clean_s_title else disp_ep, "series_title": clean_s_title, "duration_sec": extract_duration_seconds(next_v) or extract_duration_seconds(meta)}


def _collect_raw_streams_for_target(cfg, media_type, media_id, direct_media_id="", season="", episode="", ignore_cooldown=True):
    endpoints = []
    if cfg.get("manifest_url"):
        endpoints.append((build_stream_url(cfg["manifest_url"], media_type, media_id), "PeLiS", "P", "pelis", True))
    if cfg.get("reborn_manifest_url"):
        reborn_id = direct_media_id if str(direct_media_id).startswith("reborn:") else media_id
        if media_type == "series" and season and episode and reborn_id.count(":") < 2:
            reborn_id = f"{reborn_id}:{int(season)}:{int(episode)}"
        endpoints.append((build_stream_url(cfg["reborn_manifest_url"], media_type, reborn_id), "Reborn", "R", "reborn", True))
    raw_streams = []
    if len(endpoints) == 1:
        raw_streams = fetch_streams_from_endpoint(*endpoints[0])
    elif len(endpoints) > 1:
        with ThreadPoolExecutor(max_workers=len(endpoints)) as pool:
            for fut in as_completed([pool.submit(fetch_streams_from_endpoint, *ep) for ep in endpoints]):
                try:
                    raw_streams.extend(fut.result(timeout=TIMEOUT) or [])
                except Exception:
                    pass
    return raw_streams


def _prompt_next_episode_countdown(cfg, next_info, source="pelis", meta_type="series", poster="", background="", clearlogo=""):
    if not isinstance(next_info, dict):
        return
    xbmc.sleep(500)
    next_media_id, next_s, next_e = str(next_info.get("media_id") or "").strip(), str(next_info.get("season") or ""), str(next_info.get("episode") or "")
    ep_lbl = str(next_info.get("display_label") or f"{next_s}x{int(next_e or 0):02d}").strip()
    full_next_title = str(next_info.get("full_title") or ep_lbl).strip()
    clean_s_title, dur_sec = str(next_info.get("series_title") or "").strip(), int(next_info.get("duration_sec") or 0)
    cancel_event, prefetch_done, prefetch_holder = threading.Event(), threading.Event(), {"raw_streams": []}

    def _prefetch_worker():
        if not cancel_event.is_set() and next_media_id:
            bridged_next = bridge_foreign_id_to_pelis(cfg, next_media_id, meta_type or "series", clean_s_title or full_next_title)
            if not cancel_event.is_set():
                prefetch_holder["raw_streams"] = _collect_raw_streams_for_target(cfg, "series", bridged_next, next_media_id, next_s, next_e)
                prefetch_holder["bridged_id"] = bridged_next
        prefetch_done.set()

    threading.Thread(target=_prefetch_worker, daemon=True).start()
    progress = xbmcgui.DialogProgress()
    progress.create("Siguiente capítulo", f"Reproduciendo automáticamente siguiente capítulo en 5s...\n{ep_lbl}")
    cancelled = False
    for sec_left in range(5, 0, -1):
        if progress.iscanceled():
            cancelled = True
            break
        progress.update(int(((5 - sec_left) / 5.0) * 100), f"Reproduciendo automáticamente siguiente capítulo en {sec_left}s...\n[B]{ep_lbl}[/B]")
        for _ in range(10):
            if progress.iscanceled():
                cancelled = True
                break
            xbmc.sleep(100)
        if cancelled:
            break
    try:
        progress.close()
    except Exception:
        pass
    if cancelled:
        cancel_event.set()
        return
    deadline = time.time() + 4.0
    while not prefetch_done.is_set() and time.time() < deadline:
        xbmc.sleep(50)
    raw_streams, bridged_id = prefetch_holder.get("raw_streams") or [], prefetch_holder.get("bridged_id") or next_media_id
    if not raw_streams and prefetch_done.is_set():
        xbmc.executebuiltin(f"RunPlugin({build_plugin_url({'action': 'play', 'source': source or 'pelis', 'meta_type': meta_type or 'series', 'media_type': 'series', 'media_id': next_media_id, 'title': full_next_title, 'series_title': clean_s_title, 'season': next_s, 'episode': next_e, 'duration_sec': str(dur_sec) if dur_sec > 0 else '', 'poster': poster, 'background': background, 'clearlogo': clearlogo, 'clearart': clearlogo})})")
        return
    if not raw_streams:
        notify(ADDON_NAME, "No se encontraron enlaces", xbmcgui.NOTIFICATION_INFO)
        return
    streams = sorted(raw_streams, key=extract_stream_size_bytes, reverse=True)
    idx = xbmcgui.Dialog().select(f"Selecciona enlace: {full_next_title}", [format_stream_label(s) for s in streams])
    if idx < 0:
        return
    final_url = resolve_stream_target(streams[idx], cfg.get("ad_apikey") or "", bool(cfg.get("resolve_unrestricted")))
    if not final_url:
        return
    item = xbmcgui.ListItem(label=full_next_title, path=final_url)
    item.setPath(final_url)
    item.setProperty("IsPlayable", "true")
    art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo, clearart=clearlogo)
    if art:
        item.setArt(art)
    if get_trakt_access_token(cfg, False):
        monitor_playback_for_trakt(cfg, bridged_id, "series", full_next_title, next_s, next_e, 0.0, source, meta_type or "series", clean_s_title, poster, background, clearlogo, clearlogo)
    xbmc.Player().play(final_url, item)


def monitor_playback_for_trakt(cfg, media_id="", media_type="movie", title="", season="", episode="", resume_start_sec=0.0, source="pelis", meta_type="series", series_title="", poster="", background="", clearlogo="", clearart=""):
    def _worker():
        xbmc.sleep(1500)
        player = xbmc.Player()
        saw_playback, active_seconds, start_sent = False, 0, False
        seeked_done = float(resume_start_sec or 0.0) <= 5.0
        last_progress, max_progress = None, 0.0
        clean_show_title = re.sub(r"\s*\(\d+x\d+.*\)$", "", str(series_title or title or "")).strip() or title
        for _ in range(14400):
            if not player.isPlayingVideo():
                if saw_playback:
                    break
                xbmc.sleep(400)
                continue
            saw_playback = True
            active_seconds += 1
            try:
                total_time = float(player.getTotalTime() or 0.0)
                if not seeked_done and total_time > 30.0 and float(resume_start_sec or 0.0) > 5.0:
                    target_seek = min(float(resume_start_sec), max(0.0, total_time - 15.0))
                    if target_seek > 5.0:
                        xbmc.sleep(600)
                        player.seekTime(target_seek)
                    seeked_done = True
                curr_time = float(player.getTime() or 0.0)
                if total_time > 0 and curr_time >= 0:
                    ratio = curr_time / total_time
                    last_progress, max_progress = ratio, max(max_progress, ratio)
                    pct_now = max(1.0, min(99.0, ratio * 100.0))
                    if not start_sent and active_seconds >= 3:
                        start_sent = True
                        send_trakt_scrobble_action("start", cfg, pct_now, media_id, media_type, clean_show_title, season, episode, True)
            except Exception:
                pass
            xbmc.sleep(1000)
        final_ratio = float(last_progress or 0.0)
        if max_progress >= TRAKT_WATCH_THRESHOLD:
            if start_sent:
                send_trakt_scrobble_action("stop", cfg, min(100.0, max_progress * 100.0), media_id, media_type, clean_show_title, season, episode, False)
            ok = send_trakt_watched_state(cfg, True, media_id, media_type, clean_show_title, season, episode, silent=True)
            next_info = _find_next_episode_info(cfg, media_id, clean_show_title, season, episode, source, meta_type) if (media_type == "series" and parse_int_safe(season, 0) > 0 and parse_int_safe(episode, 0) > 0) else None
            if next_info:
                _prompt_next_episode_countdown(cfg, next_info, source, meta_type, poster, background, clearlogo)
            elif ok:
                invalidate_trakt_memory_cache()
        elif final_ratio >= TRAKT_PROGRESS_MIN_THRESHOLD:
            if start_sent:
                send_trakt_scrobble_action("stop", cfg, min(89.9, final_ratio * 100.0), media_id, media_type, clean_show_title, season, episode, False)
            if send_trakt_playback_progress(cfg, final_ratio * 100.0, media_id, media_type, clean_show_title, season, episode):
                invalidate_trakt_memory_cache()

    threading.Thread(target=_worker, daemon=True).start()


def clear_manifest_cache():
    try:
        if os.path.exists(MANIFEST_CACHE_PATH):
            os.remove(MANIFEST_CACHE_PATH)
    except Exception:
        pass


def load_series_meta_cache():
    global _SERIES_META_CACHE_MEM
    with _SERIES_META_CACHE_LOCK:
        if isinstance(_SERIES_META_CACHE_MEM, dict):
            return _SERIES_META_CACHE_MEM
        if os.path.exists(SERIES_META_CACHE_PATH):
            try:
                with open(SERIES_META_CACHE_PATH, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    _SERIES_META_CACHE_MEM = data
                    return _SERIES_META_CACHE_MEM
            except Exception:
                pass
        _SERIES_META_CACHE_MEM = {}
        return _SERIES_META_CACHE_MEM


def save_series_meta_cache(cache_dict):
    global _SERIES_META_CACHE_MEM
    with _SERIES_META_CACHE_LOCK:
        clean = dict(cache_dict) if isinstance(cache_dict, dict) else {}
        _SERIES_META_CACHE_MEM = clean
        _atomic_write_json(SERIES_META_CACHE_PATH, dict(clean))


def load_streams_cache():
    global _STREAMS_CACHE_MEM
    with _STREAMS_CACHE_LOCK:
        if isinstance(_STREAMS_CACHE_MEM, dict):
            return _STREAMS_CACHE_MEM
        if os.path.exists(STREAMS_CACHE_PATH):
            try:
                with open(STREAMS_CACHE_PATH, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    _STREAMS_CACHE_MEM = data
                    return _STREAMS_CACHE_MEM
            except Exception:
                pass
        _STREAMS_CACHE_MEM = {}
        return _STREAMS_CACHE_MEM


def save_streams_cache(cache_dict):
    global _STREAMS_CACHE_MEM
    with _STREAMS_CACHE_LOCK:
        clean = dict(cache_dict) if isinstance(cache_dict, dict) else {}
        _STREAMS_CACHE_MEM = clean
        _atomic_write_json(STREAMS_CACHE_PATH, dict(clean))


def load_artwork_cache():
    global _ARTWORK_CACHE_MEM
    with _ARTWORK_CACHE_LOCK:
        if isinstance(_ARTWORK_CACHE_MEM, dict):
            return _ARTWORK_CACHE_MEM
        if os.path.exists(ARTWORK_CACHE_PATH):
            try:
                with open(ARTWORK_CACHE_PATH, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    _ARTWORK_CACHE_MEM = data
                    return _ARTWORK_CACHE_MEM
            except Exception:
                pass
        _ARTWORK_CACHE_MEM = {}
        return _ARTWORK_CACHE_MEM


def save_artwork_cache(cache_dict):
    global _ARTWORK_CACHE_MEM
    with _ARTWORK_CACHE_LOCK:
        clean = dict(cache_dict) if isinstance(cache_dict, dict) else {}
        _ARTWORK_CACHE_MEM = clean
        _atomic_write_json(ARTWORK_CACHE_PATH, dict(clean))


def extract_tmdb_id(meta_obj):
    if not isinstance(meta_obj, dict):
        return ""
    for k in ("moviedb_id", "tmdb_id"):
        m = re.search(r"\b(\d+)\b", str(meta_obj.get(k) or "").strip())
        if m:
            return m.group(1)
    raw_id = str(meta_obj.get("id") or "").strip()
    if raw_id.startswith("tmdb:") and raw_id.split(":", 1)[1].split(":", 1)[0].isdigit():
        return raw_id.split(":", 1)[1].split(":", 1)[0]
    m_post = re.search(r"[?&]tmdb_id=(\d+)", str(meta_obj.get("poster") or ""))
    return m_post.group(1) if m_post else ""


def extract_imdb_id(meta_obj):
    if not isinstance(meta_obj, dict):
        return ""
    for k in ("imdb_id", "imdb"):
        raw = str(meta_obj.get(k) or "").strip()
        if raw.startswith("tt"):
            return raw.split(":", 1)[0]
    raw_id = str(meta_obj.get("id") or "").strip()
    if raw_id.startswith("tt"):
        return raw_id.split(":", 1)[0]
    m_imp = re.search(r"[?&]imdb_id=(tt\d+)", str(meta_obj.get("poster") or ""))
    return m_imp.group(1) if m_imp else ""


def resolve_tmdb_id_from_imdb(imdb_id, is_series=False):
    clean_imdb = str(imdb_id or "").strip()
    if not clean_imdb.startswith("tt"):
        return ""
    cache, now = load_artwork_cache(), time.time()
    with _ARTWORK_CACHE_LOCK:
        cached = cache.get(f"imdb2tmdb:{clean_imdb}")
        if isinstance(cached, dict) and (now - float(cached.get("ts") or 0)) < ARTWORK_CACHE_TTL:
            return str(cached.get("tmdb_id") or "").strip()
    found_id = ""
    try:
        resp = requests.get(f"https://api.themoviedb.org/3/find/{clean_imdb}", params={"api_key": TMDB_PUBLIC_API_KEY, "external_source": "imdb_id"}, timeout=(TMDB_CONNECT_TIMEOUT, 2.0))
        if resp.ok:
            data = resp.json()
            bucket = (data.get("tv_results" if is_series else "movie_results") or []) or ((data.get("movie_results") or []) + (data.get("tv_results") or []))
            if bucket and isinstance(bucket[0], dict) and bucket[0].get("id"):
                found_id = str(bucket[0]["id"]).strip()
    except Exception:
        pass
    with _ARTWORK_CACHE_LOCK:
        cache[f"imdb2tmdb:{clean_imdb}"] = {"ts": now, "tmdb_id": found_id}
    return found_id


def _pick_best_clearlogo_path(logos):
    if not isinstance(logos, list) or not logos:
        return ""
    valid = []
    for lg in logos:
        if not isinstance(lg, dict):
            continue
        fp = str(lg.get("file_path") or "").strip()
        if not fp:
            continue
        lang = str(lg.get("iso_639_1") or "").strip().lower()
        vote = float(lg.get("vote_average") or 0.0) if str(lg.get("vote_average") or "").strip() else 0.0
        aspect = float(lg.get("aspect_ratio") or 0.0) if str(lg.get("aspect_ratio") or "").strip() else 0.0
        valid.append((fp, lang, vote, aspect))
    if not valid:
        return ""
    for pref in (("es", "es-es"), ("en",)):
        sub = [x for x in valid if x[1] in pref]
        if sub:
            sub.sort(key=lambda x: (x[2], 1 if 1.5 <= x[3] <= 5.0 else 0), reverse=True)
            return sub[0][0]
    valid.sort(key=lambda x: (x[2], 1 if 1.5 <= x[3] <= 5.0 else 0), reverse=True)
    return valid[0][0]


def fetch_tmdb_full_meta(tmdb_id, is_series=False, imdb_id="", allow_imdb_lookup=True):
    clean_id, resolved_from_imdb = re.sub(r"\D", "", str(tmdb_id or "")), False
    if not clean_id and imdb_id and allow_imdb_lookup:
        clean_id = resolve_tmdb_id_from_imdb(imdb_id, is_series)
        resolved_from_imdb = bool(clean_id)
    if not clean_id:
        return {}, resolved_from_imdb
    cache, ep_type, now = load_artwork_cache(), "tv" if is_series else "movie", time.time()
    cache_key = f"{ep_type}:{clean_id}"
    with _ARTWORK_CACHE_LOCK:
        entry = dict(cache.get(cache_key)) if isinstance(cache.get(cache_key), dict) else {}
    has_full = all(k in entry for k in ("title_es", "overview", "clearlogo", "poster", "background", "rating", "year", "runtime_sec", "genres"))
    if entry and (now - float(entry.get("ts") or 0)) < ARTWORK_CACHE_TTL and has_full:
        logo_c = str(entry.get("clearlogo") or "").strip()
        return {"title_es": str(entry.get("title_es") or "").strip(), "overview": str(entry.get("overview") or "").strip(), "clearlogo": logo_c, "clearart": str(entry.get("clearart") or logo_c).strip(), "poster": str(entry.get("poster") or "").strip(), "background": str(entry.get("background") or "").strip(), "rating": parse_float_safe(entry.get("rating"), 0.0), "year": int(entry.get("year") or 0), "runtime_sec": int(entry.get("runtime_sec") or 0), "genres": entry.get("genres") if isinstance(entry.get("genres"), list) else [], "seasons_meta": entry.get("seasons_meta") if isinstance(entry.get("seasons_meta"), dict) else {}}, resolved_from_imdb

    title_es, overview_es = str(entry.get("title_es") or "").strip(), str(entry.get("overview") or "").strip()
    logo_url, poster_url, bg_url = str(entry.get("clearlogo") or "").strip(), str(entry.get("poster") or "").strip(), str(entry.get("background") or "").strip()
    clearart_url = str(entry.get("clearart") or logo_url).strip()
    rating_val, year_val, runtime_sec = parse_float_safe(entry.get("rating"), 0.0), int(entry.get("year") or 0), int(entry.get("runtime_sec") or 0)
    genres_list = entry.get("genres") if isinstance(entry.get("genres"), list) else []
    seasons_meta = entry.get("seasons_meta") if isinstance(entry.get("seasons_meta"), dict) else {}
    dirty = resolved_from_imdb
    try:
        resp_d = requests.get(
            f"https://api.themoviedb.org/3/{ep_type}/{clean_id}",
            params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES", "append_to_response": "images", "include_image_language": "es-ES,es,en,null"},
            timeout=(TMDB_CONNECT_TIMEOUT, TMDB_READ_TIMEOUT),
        )
        if resp_d.ok:
            d_json = resp_d.json()
            title_es = str(d_json.get("name") if is_series else d_json.get("title") or d_json.get("name") or title_es).strip()
            raw_ov = sanitize_plot_text(d_json.get("overview") or "")
            if raw_ov:
                overview_es = raw_ov
            if d_json.get("poster_path"):
                poster_url = f"https://image.tmdb.org/t/p/w500{d_json['poster_path']}"
            if d_json.get("backdrop_path"):
                bg_url = f"https://image.tmdb.org/t/p/w1280{d_json['backdrop_path']}"
            rating_val = parse_float_safe(d_json.get("vote_average"), 0.0)
            m_yr = re.search(r"\b(19\d{2}|20\d{2})\b", str(d_json.get("release_date") or d_json.get("first_air_date") or ""))
            if m_yr:
                year_val = int(m_yr.group(1))
            parsed_genres = [str(g.get("name") or "").strip() for g in (d_json.get("genres") or []) if isinstance(g, dict) and str(g.get("name") or "").strip()]
            if parsed_genres:
                genres_list = parsed_genres
            if is_series and isinstance(d_json.get("seasons"), list):
                parsed_seasons = {}
                for s_obj in d_json["seasons"]:
                    if isinstance(s_obj, dict):
                        sn, air_d, ep_cnt = parse_int_safe(s_obj.get("season_number"), -1), str(s_obj.get("air_date") or "").strip(), parse_int_safe(s_obj.get("episode_count"), 0)
                        if sn >= 0 and air_d and is_aired_date(air_d, True) and ep_cnt > 0:
                            parsed_seasons[str(sn)] = {"air_date": air_d, "episode_count": ep_cnt, "rating": parse_float_safe(s_obj.get("vote_average"), 0.0), "poster": f"https://image.tmdb.org/t/p/w500{s_obj['poster_path']}" if s_obj.get("poster_path") else poster_url}
                if parsed_seasons:
                    seasons_meta = parsed_seasons
            mins = (d_json.get("episode_run_time") or [0])[0] if is_series and isinstance(d_json.get("episode_run_time"), list) else (d_json.get("runtime") or 0)
            if int(mins or 0) > 0:
                runtime_sec = int(mins) * 60
            picked_path = _pick_best_clearlogo_path(((d_json.get("images") or {}).get("logos")) or [])
            logo_url = f"https://image.tmdb.org/t/p/w500{picked_path}" if picked_path else ""
            clearart_url = clearart_url or logo_url
            dirty = True
    except Exception as exc:
        log(f"Error obteniendo datos TMDb ({cache_key}): {exc}", xbmc.LOGWARNING)

    result = {"title_es": title_es, "overview": overview_es, "clearlogo": logo_url, "clearart": clearart_url or logo_url, "poster": poster_url, "background": bg_url, "rating": rating_val, "year": year_val, "runtime_sec": runtime_sec, "genres": genres_list, "seasons_meta": seasons_meta}
    if dirty:
        updated = dict(entry)
        updated["ts"] = now
        if imdb_id:
            updated["imdb_id"] = imdb_id
        updated.update(result)
        with _ARTWORK_CACHE_LOCK:
            cache[cache_key] = updated
    return result, dirty


def enrich_metas_with_tmdb(metas, default_type="movie", max_workers=4):
    if not isinstance(metas, list) or not metas:
        return {}
    t0 = time.time()
    enriched_by_idx, to_fetch, cache, now, cache_hits = {}, [], load_artwork_cache(), time.time(), 0
    for idx, meta in enumerate(metas):
        if not isinstance(meta, dict):
            continue
        is_series = str(meta.get("type") or default_type).strip().lower() in ("series", "tv", "show", "anime", "anime.series")
        tmdb_id, imdb_id = extract_tmdb_id(meta), extract_imdb_id(meta)
        with _ARTWORK_CACHE_LOCK:
            if not tmdb_id and imdb_id:
                mc = cache.get(f"imdb2tmdb:{imdb_id}")
                if isinstance(mc, dict) and (now - float(mc.get("ts") or 0)) < ARTWORK_CACHE_TTL:
                    tmdb_id = str(mc.get("tmdb_id") or "").strip()
            if not tmdb_id and not imdb_id:
                continue
            if tmdb_id:
                entry = cache.get(f"{'tv' if is_series else 'movie'}:{tmdb_id}")
                if isinstance(entry, dict) and (now - float(entry.get("ts") or 0)) < ARTWORK_CACHE_TTL and all(k in entry for k in ("title_es", "overview", "rating", "runtime_sec", "poster", "genres")):
                    logo_c = str(entry.get("clearlogo") or "").strip()
                    enriched_by_idx[idx] = {"title_es": str(entry.get("title_es") or "").strip(), "overview": str(entry.get("overview") or "").strip(), "clearlogo": logo_c, "clearart": str(entry.get("clearart") or logo_c).strip(), "poster": str(entry.get("poster") or "").strip(), "background": str(entry.get("background") or "").strip(), "rating": parse_float_safe(entry.get("rating"), 0.0), "year": int(entry.get("year") or 0), "runtime_sec": int(entry.get("runtime_sec") or 0), "genres": entry.get("genres") if isinstance(entry.get("genres"), list) else [], "seasons_meta": entry.get("seasons_meta") if isinstance(entry.get("seasons_meta"), dict) else {}}
                    cache_hits += 1
                    continue
        to_fetch.append((idx, tmdb_id, is_series, imdb_id))
    cache_dirty = False
    if to_fetch:
        pool = ThreadPoolExecutor(max_workers=min(max_workers, len(to_fetch)))
        futs = {pool.submit(fetch_tmdb_full_meta, tid, ser, iid, False): idx for idx, tid, ser, iid in to_fetch}
        deadline = time.time() + 4.5
        pending = set(futs.keys())
        while pending and time.time() < deadline:
            rem = max(0.05, deadline - time.time())
            try:
                for fut in as_completed(list(pending), timeout=min(1.0, rem)):
                    pending.discard(fut)
                    try:
                        info, dirty = fut.result(timeout=0.5)
                        cache_dirty = cache_dirty or dirty
                        if info:
                            enriched_by_idx[futs[fut]] = info
                    except Exception:
                        pass
            except Exception:
                break
        pool.shutdown(wait=False)
        if cache_dirty:
            with _ARTWORK_CACHE_LOCK:
                snapshot = dict(cache)
            save_artwork_cache(snapshot)
    diag(f"enrich_metas_with_tmdb: total={len(metas)} cache_hits={cache_hits} consultados={len(to_fetch)} en {int((time.time()-t0)*1000)} ms")
    return enriched_by_idx


def configure_dialog(prompt_if_missing=False):
    cfg, dialog = load_config(), xbmcgui.Dialog()
    if prompt_if_missing and cfg["manifest_url"]:
        return cfg
    new_pelis_url = dialog.input("URL del manifest.json de PeLiS", defaultt=cfg["manifest_url"], type=xbmcgui.INPUT_ALPHANUM)
    if new_pelis_url is False or (new_pelis_url == "" and not cfg["manifest_url"]):
        return None
    new_reborn_url = dialog.input("URL del manifest.json de Reborn (opcional)", defaultt=cfg["reborn_manifest_url"], type=xbmcgui.INPUT_ALPHANUM)
    cfg["manifest_url"] = str(new_pelis_url or cfg["manifest_url"]).strip()
    if new_reborn_url is not False:
        cfg["reborn_manifest_url"] = str(new_reborn_url).strip()
    if save_config(cfg):
        clear_manifest_cache()
        notify(ADDON_NAME, "Configuración guardada en config.json", xbmcgui.NOTIFICATION_INFO)
        return cfg
    return None


def get_base_addon_url(manifest_url):
    clean = str(manifest_url or "").strip()
    return clean[:-len("/manifest.json")] if clean.endswith("/manifest.json") else clean.rstrip("/")


def load_cache_store():
    if os.path.exists(MANIFEST_CACHE_PATH):
        try:
            with open(MANIFEST_CACHE_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {}


def save_cache_store(store):
    _atomic_write_json(MANIFEST_CACHE_PATH, dict(store) if isinstance(store, dict) else {})


def fetch_manifest(manifest_url, cache_key="pelis", force_refresh=False):
    clean_url = str(manifest_url or "").strip()
    if not clean_url:
        return {}, False
    store = load_cache_store()
    entry = store.get(cache_key) if isinstance(store.get(cache_key), dict) else {}
    if not force_refresh and entry.get("url") == clean_url and (time.time() - float(entry.get("ts") or 0)) < MANIFEST_CACHE_TTL and isinstance(entry.get("manifest"), dict):
        return entry["manifest"], True
    try:
        resp, _ = _http_get_with_provider_health(clean_url, cache_key, TIMEOUT, force_refresh)
        if resp is None:
            return entry.get("manifest") if isinstance(entry.get("manifest"), dict) else {}, False
        manifest_data = resp.json()
        if isinstance(manifest_data, dict):
            store[cache_key] = {"url": clean_url, "ts": time.time(), "manifest": manifest_data}
            save_cache_store(store)
            return manifest_data, True
    except Exception as exc:
        log(f"Error descargando manifest ({cache_key}) '{clean_url}': {exc}", xbmc.LOGERROR)
    return entry.get("manifest") if isinstance(entry.get("manifest"), dict) else {}, False


def get_catalog_definition(manifest, media_type, catalog_id):
    catalogs = manifest.get("catalogs") if isinstance(manifest.get("catalogs"), list) else []
    for cat in catalogs:
        if isinstance(cat, dict) and str(cat.get("id") or "") == catalog_id and str(cat.get("type") or "") == media_type:
            return cat
    for cat in catalogs:
        if isinstance(cat, dict) and str(cat.get("id") or "") == catalog_id:
            return cat
    return {}


def get_catalog_extra_info(cat_def):
    genre_options, default_genre, supports_skip = [], "", False
    for ex in (cat_def.get("extra") if isinstance(cat_def.get("extra"), list) else []):
        if not isinstance(ex, dict):
            continue
        name = str(ex.get("name") or "").strip()
        if name == "skip":
            supports_skip = True
        elif name == "genre":
            genre_options = [str(o).strip() for o in (ex.get("options") or []) if str(o).strip()]
            default_genre = str(ex.get("default") or "").strip() or (genre_options[0] if (ex.get("isRequired") and genre_options) else "")
    return genre_options, default_genre, supports_skip


def find_search_catalog_id(manifest, section):
    for cat in (manifest.get("catalogs") if isinstance(manifest.get("catalogs"), list) else []):
        if isinstance(cat, dict) and normalize_section_type(cat.get("type")) == section:
            if any(isinstance(ex, dict) and str(ex.get("name") or "").strip() == "search" for ex in (cat.get("extra") or [])):
                cid = str(cat.get("id") or "").strip()
                if cid:
                    return cid
    return ""


def build_catalog_url(manifest_url, media_type, catalog_id, extra_args=None):
    base = get_base_addon_url(manifest_url)
    enc_type, enc_id = urllib.parse.quote(str(media_type), safe=""), urllib.parse.quote(str(catalog_id), safe="")
    parts = [f"{urllib.parse.quote(str(k), safe='')}={urllib.parse.quote(str(v), safe='')}" for k, v in (extra_args or {}).items() if v is not None and str(v) != ""]
    return f"{base}/catalog/{enc_type}/{enc_id}/{'&'.join(parts)}.json" if parts else f"{base}/catalog/{enc_type}/{enc_id}.json"


def build_meta_url(manifest_url, media_type, media_id):
    return f"{get_base_addon_url(manifest_url)}/meta/{urllib.parse.quote(str(media_type), safe='')}/{urllib.parse.quote(str(media_id), safe=':')}.json"


def build_stream_url(manifest_url, media_type, media_id):
    return f"{get_base_addon_url(manifest_url)}/stream/{urllib.parse.quote(str(media_type), safe='')}/{urllib.parse.quote(str(media_id), safe=':')}.json"


def format_reborn_catalog_label(cat):
    return str(cat.get("name") or cat.get("id") or "").strip()


def extract_duration_seconds(meta_obj):
    if not isinstance(meta_obj, dict):
        return 0
    for key in ("runtime", "duration"):
        raw = meta_obj.get(key)
        if raw in (None, ""):
            continue
        if isinstance(raw, (int, float)) and int(raw) > 0:
            return int(raw) * 60 if int(raw) < 600 else int(raw)
        s = str(raw).strip()
        m_sec = re.search(r"\b(\d+)\s*s(?:eg)?\b", s, re.IGNORECASE)
        if m_sec and "min" not in s.lower():
            return int(m_sec.group(1))
        m_min = re.search(r"\b(\d+)\b", s)
        if m_min and int(m_min.group(1)) > 0:
            return int(m_min.group(1)) * 60
    return 0


def sanitize_plot_text(raw_plot):
    txt = str(raw_plot or "").strip()
    if not txt:
        return ""
    txt = re.sub(r"^\s*\d+\s*h\s*\d*\s*m(?:in)?\s*[·|•-]*\s*", "", txt, flags=re.IGNORECASE)
    return re.sub(r"^\s*\d+\s*min(?:utos)?\s*[·|•-]*\s*", "", txt, flags=re.IGNORECASE).strip()


def extract_rating_value(meta_obj):
    if not isinstance(meta_obj, dict):
        return 0.0
    for key in ("imdbRating", "rating", "vote_average"):
        val = parse_float_safe(meta_obj.get(key), 0.0)
        if val > 0.0:
            return val
    return 0.0


def extract_year_value(meta_obj):
    if not isinstance(meta_obj, dict):
        return 0
    m = re.search(r"\b(19\d{2}|20\d{2})\b", str(meta_obj.get("releaseInfo") or meta_obj.get("year") or "").strip())
    return int(m.group(1)) if m else 0


def _dedupe_metas(metas):
    if not isinstance(metas, list):
        return []
    seen_keys, deduped = set(), []
    for item in metas:
        if not isinstance(item, dict):
            continue
        keys = [f"{p}{v}" for p, v in (("imdb:", extract_imdb_id(item)), ("tmdb:", extract_tmdb_id(item)), ("id:", clean_val(item.get("id")))) if v]
        t_key = normalize_title_key(item.get("name") or item.get("title") or "")
        if t_key:
            keys.append(f"title:{t_key}:{extract_year_value(item)}")
        if keys and any(k in seen_keys for k in keys):
            continue
        seen_keys.update(keys)
        deduped.append(item)
    return deduped


def apply_episode_counts_to_listitem(list_item, watched_count=0, total_count=0):
    w, t = int(watched_count or 0), int(total_count or 0)
    if t <= 0 and w <= 0:
        return
    eff_total = max(t, w)
    props = {"TotalEpisodes": str(eff_total), "WatchedEpisodes": str(w), "UnWatchedEpisodes": str(max(0, eff_total - w))}
    if w > 0 and eff_total > 0 and w >= eff_total:
        props.update({"PlayCount": "1", "Overlay": "5"})
    elif w > 0:
        pct = max(1, min(99, int(round((w / float(eff_total)) * 100.0))))
        props.update({"PercentPlayed": str(pct), "percentplayed": str(pct), "IsResumable": "true"})
        try:
            list_item.getVideoInfoTag().setProgressPercentage(float(pct))
        except Exception:
            pass
    try:
        list_item.setProperties(props)
    except Exception:
        pass


def apply_meta_artwork_and_info(list_item, meta_obj, default_mediatype="movie", clearlogo_url="", is_watched=False, resume_info=None, tmdb_info=None):
    if not isinstance(meta_obj, dict):
        return
    t_info = tmdb_info if isinstance(tmdb_info, dict) else {}
    title = str(t_info.get("title_es") or meta_obj.get("name") or meta_obj.get("title") or "").strip()
    plot = sanitize_plot_text(t_info.get("overview") or meta_obj.get("description") or meta_obj.get("overview") or "")
    year_val = int(t_info.get("year") or 0) or extract_year_value(meta_obj)
    rating_val = parse_float_safe(t_info.get("rating"), 0.0) or extract_rating_value(meta_obj)
    duration_sec = int(t_info.get("runtime_sec") or 0) or extract_duration_seconds(meta_obj)
    genres = t_info.get("genres") or meta_obj.get("genres") or meta_obj.get("genre") or []
    clean_genres = [str(g).strip() for g in genres if str(g).strip()] if isinstance(genres, list) else []
    if clean_genres:
        list_item.setLabel2(" / ".join(clean_genres[:3]))
    info_tag = list_item.getVideoInfoTag()
    if title:
        info_tag.setTitle(title)
    if plot:
        info_tag.setPlot(plot)
    if year_val > 0:
        info_tag.setYear(year_val)
    if rating_val > 0.0:
        info_tag.setRating(rating_val)
    if clean_genres:
        info_tag.setGenres(clean_genres)
    if duration_sec > 0:
        info_tag.setDuration(duration_sec)
    if isinstance(resume_info, dict) and float(resume_info.get("progress") or 0.0) > 0.0:
        pct, tot_sec = float(resume_info["progress"]), float(duration_sec or resume_info.get("total_sec") or 5400.0)
        try:
            info_tag.setResumePoint((pct / 100.0) * tot_sec if tot_sec > 0 else float(resume_info.get("resume_sec") or 0.0), tot_sec)
            info_tag.setProgressPercentage(pct)
            list_item.setProperties({"PercentPlayed": str(int(round(pct))), "percentplayed": str(int(round(pct))), "IsResumable": "true"})
        except Exception:
            pass
    elif is_watched:
        info_tag.setPlaycount(1)
        try:
            list_item.setProperties({"PlayCount": "1", "Overlay": "5", "IsResumable": "false"})
        except Exception:
            pass
    info_tag.setMediaType(default_mediatype)
    tmdb_id, imdb_id = extract_tmdb_id(meta_obj), extract_imdb_id(meta_obj)
    uids = {k: v for k, v in (("tmdb", tmdb_id), ("imdb", imdb_id)) if v}
    if uids:
        info_tag.setUniqueIDs(uids, "tmdb" if tmdb_id else "imdb")
    poster = str(t_info.get("poster") or meta_obj.get("poster") or "").strip()
    background = str(t_info.get("background") or meta_obj.get("background") or meta_obj.get("fanart") or "").strip()
    resolved_logo = str(clearlogo_url or t_info.get("clearlogo") or meta_obj.get("logo") or meta_obj.get("clearlogo") or "").strip()
    resolved_clearart = str(t_info.get("clearart") or meta_obj.get("clearart") or resolved_logo).strip()
    art = build_art_dict(poster=poster, background=background, clearlogo=resolved_logo, thumb=str(meta_obj.get("thumbnail") or poster or background).strip(), clearart=resolved_clearart)
    if art:
        list_item.setArt(art)


def add_trakt_context_menu(list_item, media_id="", media_type="movie", title="", season="", episode=""):
    s_num, e_num = parse_int_safe(season, 0), parse_int_safe(episode, 0)
    is_series = str(media_type or "").strip().lower() in ("series", "tv", "show", "season", "episode")
    lbl_watch = "Marcar serie como vista en Trakt" if (is_series and s_num <= 0 and e_num <= 0) else ("Marcar temporada como vista en Trakt" if (is_series and s_num > 0 and e_num <= 0) else "Marcar como visto en Trakt")
    lbl_unwatch = "Quitar serie de vistos en Trakt" if (is_series and s_num <= 0 and e_num <= 0) else ("Quitar temporada de vistos en Trakt" if (is_series and s_num > 0 and e_num <= 0) else "Quitar visto en Trakt")
    common = {"media_id": media_id, "media_type": media_type, "title": title, "season": str(season or ""), "episode": str(episode or "")}
    list_item.addContextMenuItems([
        (lbl_watch, f"RunPlugin({build_plugin_url({'action': 'trakt_set_watched', **common, 'watched': '1'})})"),
        (lbl_unwatch, f"RunPlugin({build_plugin_url({'action': 'trakt_set_watched', **common, 'watched': '0'})})"),
        ("Restablecer progreso en Trakt", f"RunPlugin({build_plugin_url({'action': 'trakt_reset_progress', **common})})"),
    ])


def add_catalog_directory_item(cat, source, logo=""):
    cat_id, cat_type = str(cat.get("id") or "").strip(), str(cat.get("type") or "movie").strip()
    if not cat_id:
        return
    label = format_reborn_catalog_label(cat) if source == "reborn" else str(cat.get("name") or f"{cat_type} - {cat_id}").strip()
    li = xbmcgui.ListItem(label=label)
    if logo:
        li.setArt({"icon": logo, "thumb": logo, "fanart": logo})
    xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "catalog", "source": source, "type": cat_type, "id": cat_id}), li, isFolder=True)


def list_root_catalogs(cfg, force_refresh=False):
    if HANDLE < 0 and not force_refresh:
        return
    sources = [("pelis", "PeLiS", cfg.get("manifest_url") or "")] + ([("reborn", "Reborn", cfg.get("reborn_manifest_url") or "")] if cfg.get("reborn_manifest_url") else [])
    pelis_manifest, pelis_ok, reborn_manifest, reborn_ok = {}, False, {}, False
    for s_key, _, s_url in sources:
        m_data, m_ok = fetch_manifest(s_url, s_key, force_refresh)
        if s_key == "pelis":
            pelis_manifest, pelis_ok = m_data, m_ok
        else:
            reborn_manifest, reborn_ok = m_data, m_ok
    if force_refresh:
        if not cfg.get("manifest_url") and not cfg.get("reborn_manifest_url"):
            notify(ADDON_NAME, "Falta URL de PeLiS o Reborn en Ajustes", xbmcgui.NOTIFICATION_WARNING)
        elif not pelis_ok and not reborn_ok:
            notify(ADDON_NAME, "Error descargando catálogos (0 añadidos)", xbmcgui.NOTIFICATION_ERROR)
        else:
            notify(ADDON_NAME, "Catálogos actualizados", xbmcgui.NOTIFICATION_INFO)
    if HANDLE < 0:
        if force_refresh:
            invalidate_trakt_memory_cache()
        return
    main_logo = str(pelis_manifest.get("logo") or reborn_manifest.get("logo") or "").strip()
    for label, params in (("Películas", {"action": "section_menu", "section": "movie"}), ("Series", {"action": "section_menu", "section": "series"}), ("Ajustes", {"action": "settings_menu"})):
        li = xbmcgui.ListItem(label=label)
        if main_logo:
            li.setArt({"icon": main_logo, "thumb": main_logo, "fanart": main_logo})
        xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url(params), li, isFolder=True)
    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=not force_refresh)


def list_settings_menu(cfg):
    if HANDLE < 0:
        return
    main_logo = str(fetch_manifest(cfg.get("manifest_url"), "pelis")[0].get("logo") or fetch_manifest(cfg.get("reborn_manifest_url"), "reborn")[0].get("logo") or "").strip()
    for label, act in (("URLs de manifiestos (PeLiS, Reborn)", "configure"), ("Vincular / Autorizar cuenta de Trakt", "trakt_auth"), ("Sincronizar Trakt ahora", "trakt_sync")):
        li = xbmcgui.ListItem(label=label)
        if main_logo:
            li.setArt({"icon": main_logo, "thumb": main_logo})
        xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": act}), li, isFolder=False)
    li_r = xbmcgui.ListItem(label="Actualizar catálogos (PeLiS y Reborn)")
    if main_logo:
        li_r.setArt({"icon": main_logo, "thumb": main_logo})
    xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "root", "refresh": "1"}), li_r, isFolder=False)
    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=False)


def list_section_menu(cfg, params):
    if HANDLE < 0:
        return
    section = normalize_section_type(params.get("section"))
    is_series = section == "series"
    pelis_logo = str(fetch_manifest(cfg.get("manifest_url"), "pelis")[0].get("logo") or "").strip()
    reborn_logo = str(fetch_manifest(cfg.get("reborn_manifest_url"), "reborn")[0].get("logo") or pelis_logo).strip()
    entries = []
    if cfg.get("manifest_url"):
        entries.append(("Catálogos PeLiS", {"action": "provider_catalogs", "source": "pelis", "section": section}, pelis_logo, True))
    if cfg.get("reborn_manifest_url"):
        entries.append(("Catálogos Reborn", {"action": "provider_catalogs", "source": "reborn", "section": section}, reborn_logo, True))
    if is_series:
        entries.append(("Trakt · Series en progreso", {"action": "trakt_progress"}, pelis_logo, False))
    entries.extend([
        ("Trakt · Watchlist", {"action": "trakt_watchlist", "media_type": "shows" if is_series else "movies"}, pelis_logo, False),
        ("Trakt · Mis listas", {"action": "trakt_lists", "section": section}, pelis_logo, False),
        ("Buscar por título", {"action": "search", "section": section}, reborn_logo or pelis_logo, False),
        ("Buscar por géneros", {"action": "genre_folder", "section": section}, reborn_logo or pelis_logo, False),
    ])
    for label, qp, logo, use_fanart in entries:
        li = xbmcgui.ListItem(label=label)
        if logo:
            li.setArt({"icon": logo, "thumb": logo, **({"fanart": logo} if use_fanart else {})})
        xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url(qp), li, isFolder=True)
    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=True)


def list_provider_catalogs(cfg, params):
    if HANDLE < 0:
        return
    source, section = str(params.get("source") or "pelis").strip().lower(), normalize_section_type(params.get("section"))
    manifest = get_source_manifest(cfg, source)
    logo = str(manifest.get("logo") or "").strip()
    filtered = [c for c in (manifest.get("catalogs") or []) if isinstance(c, dict) and str(c.get("id") or "").strip() and not (source == "reborn" and str(c.get("id") or "").strip() in REBORN_SEARCH_IDS) and normalize_section_type(c.get("type")) == section]
    if source == "reborn":
        for cat in [c for c in filtered if str(c.get("id") or "").strip() in REBORN_ROOT_IDS]:
            add_catalog_directory_item(cat, "reborn", logo)
        genre_cats = [c for c in filtered if str(c.get("id") or "").strip() not in REBORN_ROOT_IDS]
        if genre_cats:
            li_rg = xbmcgui.ListItem(label=f"Por Género ({len(genre_cats)})")
            if logo:
                li_rg.setArt({"icon": logo, "thumb": logo, "fanart": logo})
            xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "reborn_genres", "section": section}), li_rg, isFolder=True)
    else:
        for cat in filtered:
            add_catalog_directory_item(cat, source, logo)
    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=True)


def list_reborn_genres(cfg, params=None):
    if HANDLE < 0:
        return
    section = normalize_section_type((params or {}).get("section"))
    reborn_manifest, _ = fetch_manifest(cfg.get("reborn_manifest_url"), "reborn")
    logo = str(reborn_manifest.get("logo") or "").strip()
    for cat in (reborn_manifest.get("catalogs") or []):
        if isinstance(cat, dict) and str(cat.get("id") or "").strip() not in REBORN_SEARCH_IDS | REBORN_ROOT_IDS and normalize_section_type(cat.get("type")) == section:
            add_catalog_directory_item(cat, "reborn", logo)
    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=True)


def collect_section_genres(cfg, section):
    sources_order = ([("pelis", fetch_manifest(cfg["manifest_url"], "pelis")[0])] if cfg.get("manifest_url") else []) + ([("reborn", fetch_manifest(cfg["reborn_manifest_url"], "reborn")[0])] if cfg.get("reborn_manifest_url") else [])
    genres_map = {}
    for s_key, man in sources_order:
        for cat in (man.get("catalogs") or []):
            if isinstance(cat, dict) and str(cat.get("id") or "").strip() not in REBORN_SEARCH_IDS and normalize_section_type(cat.get("type")) == section:
                g_opts, _, _ = get_catalog_extra_info(cat)
                for g in g_opts:
                    genres_map.setdefault(g, (s_key, str(cat.get("type") or section), str(cat.get("id") or "").strip()))
    return genres_map


def list_genre_folder(cfg, params):
    if HANDLE < 0:
        return
    section = normalize_section_type(params.get("section"))
    genres_map = collect_section_genres(cfg, section)
    if not genres_map:
        notify(ADDON_NAME, "No hay géneros disponibles en los catálogos", xbmcgui.NOTIFICATION_INFO)
        close_handle(succeeded=False)
        return
    logo = str(fetch_manifest(cfg.get("reborn_manifest_url"), "reborn")[0].get("logo") or fetch_manifest(cfg.get("manifest_url"), "pelis")[0].get("logo") or "").strip()
    for g_name in sorted(genres_map.keys(), key=lambda x: x.lower()):
        s_key, c_type, c_id = genres_map[g_name]
        li = xbmcgui.ListItem(label=g_name)
        if logo:
            li.setArt({"icon": logo, "thumb": logo, "fanart": logo})
        xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "catalog", "source": s_key, "type": c_type, "id": c_id, "genre": g_name, "sort_recent": "1"}), li, isFolder=True)
    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=True)


def extract_best_trakt_id(ids_obj):
    if not isinstance(ids_obj, dict):
        return ""
    if str(ids_obj.get("imdb") or "").strip().startswith("tt"):
        return str(ids_obj.get("imdb") or "").strip()
    for k, prefix in (("tmdb", "tmdb:"), ("trakt", "trakt:")):
        clean = re.sub(r"\D", "", str(ids_obj.get(k) or ""))
        if clean:
            return f"{prefix}{clean}"
    return ""


def fetch_tmdb_summaries_parallel(items_spec, max_workers=4):
    t0 = time.time()
    unique_specs, seen = [], set()
    for tid, ser, iid in items_spec:
        clean_t, clean_i = re.sub(r"\D", "", str(tid or "")), (str(iid or "").strip() if str(iid or "").strip().startswith("tt") else "")
        if clean_t or clean_i:
            key = (clean_t or clean_i, bool(ser), clean_t, clean_i)
            if key not in seen:
                seen.add(key)
                unique_specs.append(key)
    out, any_dirty = {}, False
    if not unique_specs:
        return out
    diag(f"fetch_tmdb_summaries_parallel inicio ({len(unique_specs)} items)")

    def _one(k):
        lookup_k, is_s, t_id, i_id = k
        info, dirty = fetch_tmdb_full_meta(t_id, is_s, i_id, allow_imdb_lookup=False)
        if not info:
            return (lookup_k, is_s), {}, dirty
        return (lookup_k, is_s), {"title_es": info.get("title_es") or "", "overview": info.get("overview") or "", "poster": info.get("poster") or "", "background": info.get("background") or "", "description": info.get("overview") or "", "year": str(info.get("year") or "") if info.get("year") else "", "runtime": str(int(info.get("runtime_sec") or 0) // 60) if info.get("runtime_sec") else "", "rating": str(info.get("rating") or "") if info.get("rating") else "", "seasons_meta": info.get("seasons_meta") if isinstance(info.get("seasons_meta"), dict) else {}}, dirty

    pool = ThreadPoolExecutor(max_workers=min(max_workers, len(unique_specs)))
    fut_to_k = {pool.submit(_one, k): k for k in unique_specs}
    deadline = time.time() + 4.5
    for fut in list(fut_to_k.keys()):
        rem = max(0.0, deadline - time.time())
        if rem <= 0.0:
            break
        try:
            out_k, summ, d_flag = fut.result(timeout=min(2.0, rem))
            any_dirty = any_dirty or d_flag
            if summ:
                out[out_k] = summ
        except Exception:
            pass
    pool.shutdown(wait=False)
    if any_dirty:
        with _ARTWORK_CACHE_LOCK:
            snapshot = dict(load_artwork_cache())
        save_artwork_cache(snapshot)
    diag(f"fetch_tmdb_summaries_parallel: {len(out)}/{len(unique_specs)} en {int((time.time()-t0)*1000)} ms")
    return out


def _check_single_stream_endpoint(url, timeout_sec=EPISODE_CHECK_TIMEOUT):
    try:
        r = requests.get(url, timeout=(1.5, float(timeout_sec)))
        if r.ok and len((r.json() or {}).get("streams") or []) > 0:
            return True
    except Exception:
        pass
    return False


def _episode_has_streams_with_cache(cfg, base_id, season_num, ep_num, cache_store, now_ts, timeout_sec=EPISODE_CHECK_TIMEOUT):
    clean_base = clean_val(base_id)
    if not clean_base or season_num <= 0 or ep_num <= 0:
        return False, False
    cache_k = f"{clean_base}:{season_num}:{ep_num}"
    with _STREAMS_CACHE_LOCK:
        entry = cache_store.get(cache_k)
    if isinstance(entry, dict):
        ts_val = float(entry.get("ts") or 0.0)
        if entry.get("has") and (now_ts - ts_val) < STREAM_FOUND_TTL:
            return True, False
        if (not entry.get("has")) and (now_ts - ts_val) < STREAM_EMPTY_TTL:
            return False, False

    ep_id = f"{clean_base}:{season_num}:{ep_num}"
    endpoints = []
    if cfg.get("manifest_url") and clean_base.startswith(("tt", "tmdb:")):
        endpoints.append(build_stream_url(cfg["manifest_url"], "series", ep_id))
    if cfg.get("reborn_manifest_url"):
        endpoints.append(build_stream_url(cfg["reborn_manifest_url"], "series", ep_id))

    has_any = False
    if len(endpoints) == 1:
        has_any = _check_single_stream_endpoint(endpoints[0], timeout_sec)
    elif len(endpoints) > 1:
        pool = ThreadPoolExecutor(max_workers=len(endpoints))
        try:
            futs = [pool.submit(_check_single_stream_endpoint, u, timeout_sec) for u in endpoints]
            for fut in as_completed(futs, timeout=timeout_sec + 1.0):
                try:
                    if fut.result(timeout=0.5):
                        has_any = True
                        break
                except Exception:
                    pass
        except Exception:
            pass
        finally:
            pool.shutdown(wait=False)

    with _STREAMS_CACHE_LOCK:
        cache_store[cache_k] = {"has": has_any, "ts": now_ts}
    return has_any, True


def filter_episodes_with_streams_parallel(cfg, base_id, episodes, season_num, watched_ep_nums=None, max_workers=EPISODE_FILTER_WORKERS):
    if not episodes or not cfg.get("filter_empty_episodes") or (not cfg.get("manifest_url") and not cfg.get("reborn_manifest_url")):
        return episodes
    watched_nums = watched_ep_nums if isinstance(watched_ep_nums, set) else set()
    cache_store, now_ts, dirty = load_streams_cache(), time.time(), False
    pending_nums, results_by_num = [], {}
    for ep in episodes:
        en = parse_int_safe(ep.get("episode"), 0)
        if en <= 0 or en in watched_nums:
            results_by_num[en] = True
            continue
        with _STREAMS_CACHE_LOCK:
            entry = cache_store.get(f"{clean_val(base_id)}:{season_num}:{en}")
        if isinstance(entry, dict):
            ts_val = float(entry.get("ts") or 0.0)
            if entry.get("has") and (now_ts - ts_val) < STREAM_FOUND_TTL:
                results_by_num[en] = True
                continue
            if (not entry.get("has")) and (now_ts - ts_val) < STREAM_EMPTY_TTL:
                results_by_num[en] = False
                continue
        if en not in pending_nums:
            pending_nums.append(en)
    t0 = time.time()
    if pending_nums:
        pool = ThreadPoolExecutor(max_workers=min(max_workers, len(pending_nums)))
        try:
            futs = {pool.submit(_episode_has_streams_with_cache, cfg, base_id, season_num, en, cache_store, now_ts, EPISODE_CHECK_TIMEOUT): en for en in pending_nums}
            for fut in as_completed(futs, timeout=14.0):
                try:
                    ok, chg = fut.result(timeout=3.5)
                    dirty = dirty or chg
                    results_by_num[futs[fut]] = ok
                except Exception:
                    results_by_num[futs[fut]] = False
        except Exception:
            pass
        finally:
            pool.shutdown(wait=False)
    if dirty:
        with _STREAMS_CACHE_LOCK:
            snapshot = dict(cache_store)
        save_streams_cache(snapshot)
    kept = [ep for ep in episodes if results_by_num.get(parse_int_safe(ep.get("episode"), 0), False)]
    diag(f"filter_episodes s={season_num}: total={len(episodes)} consultados={len(pending_nums)} mostrados={len(kept)} en {int((time.time()-t0)*1000)} ms")
    return kept


def _add_next_page_item(next_url, next_offset):
    li_next = xbmcgui.ListItem(label=f"Página siguiente » ({next_offset + 1}+)")
    xbmcplugin.addDirectoryItem(HANDLE, next_url, li_next, isFolder=True)


def _find_target_episode_for_progress_show(cfg, series_id, title="", source="pelis", meta_type="series"):
    clean_sid = clean_val(series_id)
    if not clean_sid:
        return None
    meta = fetch_series_meta(cfg, clean_sid, source, meta_type or "series", title)
    imdb_id = extract_imdb_id(meta) or (clean_sid.split(":", 1)[0] if clean_sid.startswith("tt") else "")
    tmdb_id = extract_tmdb_id(meta) or (clean_sid.split(":", 1)[1] if clean_sid.startswith("tmdb:") else "")
    resolved_base = extract_pelis_compatible_id(meta, clean_sid)
    pb_map = get_trakt_playback_map(cfg)
    prefixes = ([f"{imdb_id}:"] if imdb_id else []) + ([f"tmdb:{tmdb_id}:"] if tmdb_id else [])
    for ak in _resolve_cached_imdb_tmdb_aliases(imdb_id, tmdb_id, title):
        if ak.startswith(("tt", "tmdb:")) and f"{ak}:" not in prefixes:
            prefixes.append(f"{ak}:")

    paused_ep = None
    best_pct = -1.0
    for k, rec in (pb_map or {}).items():
        if not isinstance(rec, dict):
            continue
        pct = float(rec.get("progress") or 0.0)
        if pct < 0.5 or pct >= 90.0:
            continue
        ks = str(k)
        if any(ks.startswith(p) for p in prefixes):
            parts = ks.split(":")
            if len(parts) >= 3 and parts[-2].isdigit() and parts[-1].isdigit():
                sn, en = int(parts[-2]), int(parts[-1])
                if sn > 0 and en > 0 and pct > best_pct:
                    best_pct = pct
                    paused_ep = (sn, en)

    seen_pairs, aired_eps = set(), []
    for v in (meta.get("videos") or []):
        if not isinstance(v, dict):
            continue
        sn, en = parse_int_safe(v.get("season"), 0), parse_int_safe(v.get("episode"), 0)
        if sn <= 0 or en <= 0 or (sn, en) in seen_pairs:
            continue
        if not is_aired_date(str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip(), False):
            continue
        seen_pairs.add((sn, en))
        aired_eps.append((sn, en, v))
    aired_eps.sort(key=lambda item: (item[0], item[1]))

    target_tuple = None
    if paused_ep:
        target_tuple = next((item for item in aired_eps if (item[0], item[1]) == paused_ep), None)
        if not target_tuple:
            target_tuple = (paused_ep[0], paused_ep[1], {})
    if not target_tuple:
        for sn, en, v in aired_eps:
            if not is_item_watched_in_trakt(cfg, resolved_base or clean_sid, imdb_id, tmdb_id, title, True, sn, en):
                target_tuple = (sn, en, v)
                break
    if not target_tuple and aired_eps:
        target_tuple = aired_eps[-1]
    if not target_tuple:
        return None

    sn, en, v_obj = target_tuple
    ep_title = str((v_obj or {}).get("title") or (v_obj or {}).get("name") or f"Episodio {en}").strip()
    clean_s_title = re.sub(r"\s*\(\d+x\d+.*\)$", "", str(title or meta.get("name") or "Serie")).strip()
    disp_ep = f"{sn}x{en:02d} - {ep_title}"
    ep_id = f"{resolved_base}:{sn}:{en}" if resolved_base.startswith(("tt", "tmdb:")) else f"{clean_sid}:{sn}:{en}"
    dur_sec = extract_duration_seconds(v_obj) or extract_duration_seconds(meta)
    return {
        "media_id": ep_id,
        "season": sn,
        "episode": en,
        "title": f"{clean_s_title} ({disp_ep})" if clean_s_title else disp_ep,
        "series_title": clean_s_title,
        "duration_sec": dur_sec,
        "poster": str(meta.get("poster") or "").strip(),
        "background": str(meta.get("background") or "").strip(),
        "clearlogo": str(meta.get("logo") or meta.get("clearlogo") or "").strip(),
    }


def open_progress_show_play(cfg, params):
    source = str(params.get("source") or "pelis").strip().lower()
    meta_type = str(params.get("meta_type") or "series").strip().lower()
    series_id = clean_val(params.get("series_id"))
    title = clean_val(params.get("title")) or "Serie"
    poster = clean_val(params.get("poster"))
    background = clean_val(params.get("background"))
    clearlogo = clean_val(params.get("clearlogo"))

    seasons_url = build_plugin_url({
        "action": "seasons",
        "source": source,
        "meta_type": meta_type,
        "series_id": series_id,
        "title": title,
        "poster": poster,
        "background": background,
        "clearlogo": clearlogo,
    })

    ep_info = _find_target_episode_for_progress_show(cfg, series_id, title, source, meta_type)
    if not ep_info:
        if HANDLE >= 0:
            close_handle(succeeded=False)
        return

    eff_poster = poster or ep_info.get("poster") or ""
    eff_bg = background or ep_info.get("background") or ""
    eff_logo = clearlogo or ep_info.get("clearlogo") or ""

    raw_streams = _collect_raw_streams_for_target(
        cfg, "series", ep_info["media_id"], ep_info["media_id"],
        str(ep_info["season"]), str(ep_info["episode"]), ignore_cooldown=True,
    )
    if not raw_streams:
        notify(ADDON_NAME, "No se encontraron enlaces para el episodio", xbmcgui.NOTIFICATION_INFO)
        if HANDLE >= 0:
            close_handle(succeeded=False)
        return

    streams = sorted(raw_streams, key=extract_stream_size_bytes, reverse=True)
    idx = xbmcgui.Dialog().select(f"Selecciona enlace: {ep_info['title']}", [format_stream_label(s) for s in streams])
    if idx < 0:
        if HANDLE >= 0:
            close_handle(succeeded=False)
        xbmc.executebuiltin(f"Container.Update({seasons_url})")
        return

    final_url = resolve_stream_target(streams[idx], cfg.get("ad_apikey") or "", bool(cfg.get("resolve_unrestricted")))
    if not final_url:
        if HANDLE >= 0:
            close_handle(succeeded=False)
        return

    item = xbmcgui.ListItem(label=ep_info["title"], path=final_url)
    item.setPath(final_url)
    item.setProperty("IsPlayable", "true")
    info_tag = item.getVideoInfoTag()
    info_tag.setTitle(ep_info["title"])
    info_tag.setTvShowTitle(ep_info["series_title"])
    info_tag.setSeason(int(ep_info["season"]))
    info_tag.setEpisode(int(ep_info["episode"]))
    info_tag.setMediaType("episode")
    art = build_art_dict(poster=eff_poster, background=eff_bg, clearlogo=eff_logo, thumb=eff_poster or eff_bg, clearart=eff_logo)
    if art:
        item.setArt(art)
    if get_trakt_access_token(cfg, False):
        monitor_playback_for_trakt(cfg, ep_info["media_id"], "series", ep_info["title"], str(ep_info["season"]), str(ep_info["episode"]), 0.0, source, meta_type, ep_info["series_title"], eff_poster, eff_bg, eff_logo, eff_logo)
    if HANDLE >= 0:
        close_handle(succeeded=False)
    xbmc.Player().play(final_url, item)


def list_trakt_progress(cfg, params=None):
    if HANDLE < 0:
        return
    t0 = time.time()
    offset = max(0, parse_int_safe((params or {}).get("offset") or "0", 0))
    diag(f"trakt_progress inicio offset={offset}")
    try:
        ensure_trakt_db_fresh(cfg, False, False, False)
        data = trakt_fetch_paginated("/sync/watched/shows", cfg, {"extended": "noseasons"}, TRAKT_PAGE_LIMIT)
        if not isinstance(data, list):
            diag(f"trakt_progress sin datos tras {int((time.time()-t0)*1000)} ms")
            close_handle(succeeded=False)
            return
        db = _load_trakt_db_disk()
        sp, pb_map = db.get("shows_progress") or {}, db.get("playback") or {}
        active_rows = []
        for entry in data:
            if not isinstance(entry, dict):
                continue
            show = entry.get("show") or {}
            ids = show.get("ids") or {}
            sid = extract_best_trakt_id(ids)
            if not sid:
                continue
            title, year = str(show.get("title") or "Serie").strip(), str(show.get("year") or "").strip()
            tmdb_num, imdb_val = re.sub(r"\D", "", str(ids.get("tmdb") or "")), str(ids.get("imdb") or "").strip()
            prog_rec = next((sp[k] for k in _build_show_lookup_keys(sid, imdb_val, tmdb_num, title, include_aliases=True) if isinstance(sp.get(k), dict)), {})
            completed, aired = parse_int_safe(prog_rec.get("completed"), 0), parse_int_safe(prog_rec.get("aired"), 0)
            if aired > 0 and completed >= aired and not _has_any_show_playback_progress(pb_map, imdb_val, tmdb_num, sid):
                continue
            active_rows.append((str(entry.get("last_watched_at") or "").strip(), sid, title, year, tmdb_num, imdb_val))
        active_rows.sort(key=lambda r: r[0], reverse=True)
        total_rows = len(active_rows)
        page_rows = active_rows[offset:offset + PAGE_SIZE]
        summaries = fetch_tmdb_summaries_parallel([(r[4], True, r[5]) for r in page_rows if r[4] or r[5]])
        metas = []
        for _, sid, title, year, tmdb_num, imdb_val in page_rows:
            t_sum = summaries.get((tmdb_num or imdb_val, True), {}) if (tmdb_num or imdb_val) else {}
            ov = str(t_sum.get("overview") or t_sum.get("description") or "").strip()
            metas.append({"id": sid, "type": "series", "name": str(t_sum.get("title_es") or "").strip() or title, "orig_title": title, "tmdb_id": tmdb_num, "imdb_id": imdb_val, "poster": t_sum.get("poster") or "", "background": t_sum.get("background") or "", "description": ov, "overview": ov, "releaseInfo": year or t_sum.get("year") or "", "runtime": t_sum.get("runtime") or "", "imdbRating": t_sum.get("rating") or ""})
        render_metas_directory(cfg, metas, "series", "pelis", limit=PAGE_SIZE, progress_direct_play=True)
        if (offset + PAGE_SIZE) < total_rows:
            _add_next_page_item(build_plugin_url({"action": "trakt_progress", "offset": str(offset + PAGE_SIZE)}), offset + PAGE_SIZE)
        xbmcplugin.setContent(HANDLE, "tvshows")
        close_handle(succeeded=True, cache_to_disc=False)
        diag(f"trakt_progress fin ({len(metas)}/{total_rows}) en {int((time.time()-t0)*1000)} ms")
    except Exception as exc:
        log(f"Error en trakt_progress: {exc}", xbmc.LOGERROR)
        close_handle(succeeded=False)


def list_trakt_watchlist(cfg, params):
    if HANDLE < 0:
        return
    try:
        mtype = str(params.get("media_type") or "movies").strip().lower()
        is_series = (mtype if mtype in ("movies", "shows") else "movies") == "shows"
        offset = max(0, parse_int_safe(params.get("offset") or "0", 0))
        data = trakt_request("GET", f"/sync/watchlist/{'shows' if is_series else 'movies'}", cfg, auth_required=True)
        if not isinstance(data, list):
            data = trakt_request("GET", "/sync/watchlist", cfg, {"extended": "full"}, auth_required=True)
        if not isinstance(data, list):
            close_handle(succeeded=False)
            return
        raw_rows = []
        for entry in data:
            if not isinstance(entry, dict):
                continue
            obj = entry.get("show" if is_series else "movie") or entry.get("movie" if is_series else "show")
            if not isinstance(obj, dict):
                continue
            ids = obj.get("ids") or {}
            mid = extract_best_trakt_id(ids)
            if not mid:
                continue
            tmdb_num, imdb_val = re.sub(r"\D", "", str(ids.get("tmdb") or "")), str(ids.get("imdb") or "").strip()
            raw_rows.append((mid, str(obj.get("title") or "Sin título").strip(), str(obj.get("year") or "").strip(), tmdb_num, imdb_val))
        total_rows = len(raw_rows)
        page_rows = raw_rows[offset:offset + PAGE_SIZE]
        specs = [(r[3], is_series, r[4]) for r in page_rows if r[3] or r[4]]
        summaries = fetch_tmdb_summaries_parallel(specs)
        metas = []
        for mid, title, year, tmdb_num, imdb_val in page_rows:
            t_sum = summaries.get((tmdb_num or imdb_val, is_series), {}) if (tmdb_num or imdb_val) else {}
            ov = str(t_sum.get("overview") or t_sum.get("description") or "").strip()
            metas.append({"id": mid, "type": "series" if is_series else "movie", "name": str(t_sum.get("title_es") or "").strip() or title, "orig_title": title, "tmdb_id": tmdb_num, "imdb_id": imdb_val, "poster": t_sum.get("poster") or "", "background": t_sum.get("background") or "", "description": ov, "overview": ov, "releaseInfo": year or t_sum.get("year") or "", "runtime": t_sum.get("runtime") or "", "imdbRating": t_sum.get("rating") or ""})
        render_metas_directory(cfg, metas, "series" if is_series else "movie", "pelis", limit=PAGE_SIZE)
        if (offset + PAGE_SIZE) < total_rows:
            _add_next_page_item(build_plugin_url({"action": "trakt_watchlist", "media_type": "shows" if is_series else "movies", "offset": str(offset + PAGE_SIZE)}), offset + PAGE_SIZE)
        xbmcplugin.setContent(HANDLE, "tvshows" if is_series else "movies")
        close_handle(succeeded=True, cache_to_disc=False)
    except Exception as exc:
        log(f"Error en trakt_watchlist: {exc}", xbmc.LOGERROR)
        close_handle(succeeded=False)


def list_trakt_user_lists(cfg, params):
    if HANDLE < 0:
        return
    t0 = time.time()
    section = normalize_section_type(params.get("section"))
    user_slug, list_slug = str(params.get("user_slug") or "").strip(), str(params.get("list_slug") or "").strip()
    offset = max(0, parse_int_safe(params.get("offset") or "0", 0))
    diag(f"trakt_lists inicio user={user_slug} list={list_slug} section={section} offset={offset}")
    try:
        if not user_slug or not list_slug:
            if str(params.get("popular") or "").strip() == "1":
                pop_data = trakt_request("GET", "/lists/popular", cfg, {"limit": "40"}, auth_required=False, notify_missing=False)
                if not isinstance(pop_data, list):
                    close_handle(succeeded=False)
                    return
                for entry in pop_data:
                    lst = (entry or {}).get("list") if isinstance((entry or {}).get("list"), dict) else entry
                    if not isinstance(lst, dict):
                        continue
                    l_slug = str((lst.get("ids") or {}).get("slug") or (lst.get("ids") or {}).get("trakt") or "").strip()
                    u_slug = str(((lst.get("user") or {}).get("ids") or {}).get("slug") or (lst.get("user") or {}).get("username") or "").strip()
                    if l_slug and u_slug:
                        xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "trakt_lists", "user_slug": u_slug, "list_slug": l_slug, "section": section}), xbmcgui.ListItem(label=f"{str(lst.get('name') or 'Lista popular').strip()} ({u_slug})"), isFolder=True)
                xbmcplugin.setContent(HANDLE, "files")
                close_handle(succeeded=True, cache_to_disc=False)
                return
            xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "trakt_lists", "popular": "1", "section": section}), xbmcgui.ListItem(label="Listas públicas populares"), isFolder=True)
            for lst in (trakt_request("GET", "/users/me/lists", cfg, auth_required=True) or []):
                if not isinstance(lst, dict):
                    continue
                l_slug = str((lst.get("ids") or {}).get("slug") or (lst.get("ids") or {}).get("trakt") or "").strip()
                u_slug = str(((lst.get("user") or {}).get("ids") or {}).get("slug") or (lst.get("user") or {}).get("username") or "me").strip()
                if l_slug:
                    xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "trakt_lists", "user_slug": u_slug, "list_slug": l_slug, "section": section}), xbmcgui.ListItem(label=str(lst.get("name") or "Lista").strip()), isFolder=True)
            xbmcplugin.setContent(HANDLE, "files")
            close_handle(succeeded=True, cache_to_disc=False)
            return
        items_data = trakt_request("GET", f"/users/{user_slug}/lists/{list_slug}/items", cfg, auth_required=True)
        if not isinstance(items_data, list):
            items_data = trakt_request("GET", f"/users/{user_slug}/lists/{list_slug}/items", cfg, auth_required=False, notify_missing=False)
        if not isinstance(items_data, list) and user_slug != "me":
            items_data = trakt_request("GET", f"/users/me/lists/{list_slug}/items", cfg, auth_required=True)
        if not isinstance(items_data, list):
            diag(f"trakt_lists sin datos {user_slug}/{list_slug} tras {int((time.time()-t0)*1000)} ms")
            close_handle(succeeded=False)
            return
        raw_rows = []
        for entry in items_data:
            if not isinstance(entry, dict):
                continue
            obj = entry.get("show") if isinstance(entry.get("show"), dict) else (entry.get("movie") if isinstance(entry.get("movie"), dict) else None)
            if not isinstance(obj, dict):
                continue
            is_series = str(entry.get("type") or "").strip().lower() in ("show", "series", "tv", "episode") or ("show" in entry and not isinstance(entry.get("movie"), dict))
            if (section == "series" and not is_series) or (section == "movie" and is_series):
                continue
            ids = obj.get("ids") or {}
            mid = extract_best_trakt_id(ids)
            if not mid:
                continue
            tmdb_num, imdb_val = re.sub(r"\D", "", str(ids.get("tmdb") or "")), str(ids.get("imdb") or "").strip()
            raw_rows.append((mid, is_series, str(obj.get("title") or "Sin título").strip(), str(obj.get("year") or "").strip(), tmdb_num, imdb_val))
        total_rows = len(raw_rows)
        page_rows = raw_rows[offset:offset + PAGE_SIZE]
        specs = [(r[4], r[1], r[5]) for r in page_rows if r[4] or r[5]]
        summaries = fetch_tmdb_summaries_parallel(specs)
        metas = []
        for mid, is_ser, title, year, tmdb_num, imdb_val in page_rows:
            t_sum = summaries.get((tmdb_num or imdb_val, is_ser), {}) if (tmdb_num or imdb_val) else {}
            ov = str(t_sum.get("overview") or t_sum.get("description") or "").strip()
            metas.append({"id": mid, "type": "series" if is_ser else "movie", "name": str(t_sum.get("title_es") or "").strip() or title, "orig_title": title, "tmdb_id": tmdb_num, "imdb_id": imdb_val, "poster": t_sum.get("poster") or "", "background": t_sum.get("background") or "", "description": ov, "overview": ov, "releaseInfo": year or t_sum.get("year") or "", "runtime": t_sum.get("runtime") or "", "imdbRating": t_sum.get("rating") or ""})
        render_metas_directory(cfg, metas, section, "pelis", limit=PAGE_SIZE)
        if (offset + PAGE_SIZE) < total_rows:
            _add_next_page_item(build_plugin_url({"action": "trakt_lists", "user_slug": user_slug, "list_slug": list_slug, "section": section, "offset": str(offset + PAGE_SIZE)}), offset + PAGE_SIZE)
        xbmcplugin.setContent(HANDLE, "tvshows" if section == "series" else "movies")
        close_handle(succeeded=True, cache_to_disc=False)
        diag(f"trakt_lists fin {user_slug}/{list_slug} ({len(metas)}/{total_rows}) en {int((time.time()-t0)*1000)} ms")
    except Exception as exc:
        log(f"Error en trakt_lists: {exc}", xbmc.LOGERROR)
        close_handle(succeeded=False)


def get_source_manifest_url(cfg, source):
    if source == "reborn":
        return str(cfg.get("reborn_manifest_url") or "").strip()
    return str(cfg.get("manifest_url") or "").strip()


def get_source_manifest(cfg, source):
    if source == "reborn":
        url = str(cfg.get("reborn_manifest_url") or "").strip()
        return fetch_manifest(url, "reborn")[0] if url else {}
    url = str(cfg.get("manifest_url") or "").strip()
    return fetch_manifest(url, "pelis")[0] if url else {}


def render_metas_directory(cfg, metas, default_type="movie", source="pelis", limit=None, progress_direct_play=False):
    deduped = _dedupe_metas(metas)
    limited_metas = deduped[:limit] if (isinstance(limit, int) and limit > 0) else deduped
    tmdb_by_idx = enrich_metas_with_tmdb(limited_metas, default_type)
    count = 0
    for idx, meta in enumerate(limited_metas):
        if not isinstance(meta, dict) or not str(meta.get("id") or "").strip():
            continue
        item_id, item_type = str(meta.get("id") or "").strip(), str(meta.get("type") or default_type).strip().lower()
        t_info = tmdb_by_idx.get(idx) if isinstance(tmdb_by_idx.get(idx), dict) else {}
        base_title = str(t_info.get("title_es") or meta.get("name") or meta.get("title") or "Sin título").strip()
        orig_title = str(meta.get("orig_title") or meta.get("name") or meta.get("title") or base_title).strip()
        poster_url = str(t_info.get("poster") or meta.get("poster") or "").strip()
        bg_url = str(t_info.get("background") or meta.get("background") or meta.get("fanart") or "").strip()
        clearlogo_url = str(t_info.get("clearlogo") or "").strip()
        clearart_url = str(t_info.get("clearart") or clearlogo_url).strip()
        year_val = int(t_info.get("year") or 0) or extract_year_value(meta)
        is_series = item_type in ("series", "tv", "show", "anime", "anime.series")
        tmdb_id, imdb_id = extract_tmdb_id(meta), extract_imdb_id(meta)
        duration_sec = int(t_info.get("runtime_sec") or 0) or extract_duration_seconds(meta)
        watched_flag, resume_info, show_watched_eps, show_total_eps = False, None, 0, 0
        if is_series:
            seasons_m = t_info.get("seasons_meta") if isinstance(t_info.get("seasons_meta"), dict) else {}
            pos_seasons = [(parse_int_safe(k_s, -1), v) for k_s, v in seasons_m.items() if parse_int_safe(k_s, -1) > 0 and isinstance(v, dict)]
            show_total_eps = sum(parse_int_safe(v.get("episode_count"), 0) for _, v in pos_seasons) if pos_seasons else (parse_int_safe((seasons_m.get("0") or {}).get("episode_count"), 0) if isinstance(seasons_m.get("0"), dict) else 0)
            show_watched_eps = max(
                get_show_watched_count(cfg, item_id, imdb_id, tmdb_id, orig_title),
                get_show_watched_count(cfg, item_id, imdb_id, tmdb_id, base_title),
            )
            watched_flag = (show_watched_eps > 0 and show_total_eps > 0 and show_watched_eps >= show_total_eps)
        else:
            resume_info = get_trakt_resume_info(cfg, item_id, imdb_id, tmdb_id, False, duration_sec=duration_sec)
            if not resume_info:
                watched_flag = is_item_watched_in_trakt(cfg, item_id, imdb_id, tmdb_id, orig_title, False) or is_item_watched_in_trakt(cfg, item_id, imdb_id, tmdb_id, base_title, False)
        li = xbmcgui.ListItem(label=base_title)
        apply_meta_artwork_and_info(li, meta, "tvshow" if is_series else "movie", clearlogo_url, watched_flag, resume_info, t_info)
        if is_series:
            apply_episode_counts_to_listitem(li, show_watched_eps, show_total_eps)
            add_trakt_context_menu(li, extract_pelis_compatible_id(meta, item_id), "series", base_title)
            if progress_direct_play:
                xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "progress_play", "source": source, "meta_type": item_type, "series_id": item_id, "title": base_title, "poster": poster_url, "background": bg_url, "clearlogo": clearlogo_url}), li, isFolder=False)
            else:
                xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "seasons", "source": source, "meta_type": item_type, "series_id": item_id, "title": base_title, "poster": poster_url, "background": bg_url, "clearlogo": clearlogo_url}), li, isFolder=True)
        else:
            add_trakt_context_menu(li, extract_pelis_compatible_id(meta, item_id), "movie", base_title)
            li.setProperty("IsPlayable", "true")
            xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "play", "source": source, "meta_type": item_type, "media_type": "movie", "media_id": item_id, "title": base_title, "year": str(year_val) if year_val > 0 else "", "duration_sec": str(duration_sec) if duration_sec > 0 else "", "poster": poster_url, "background": bg_url, "clearlogo": clearlogo_url, "clearart": clearart_url}), li, isFolder=False)
        count += 1
    return count


def list_catalog_items(cfg, params):
    if HANDLE < 0:
        return
    t0 = time.time()
    source, media_type, catalog_id = str(params.get("source") or "pelis").strip().lower(), str(params.get("type") or "movie").strip(), str(params.get("id") or "").strip()
    genre_val, skip_str, sort_recent = str(params.get("genre") or "").strip(), str(params.get("skip") or "").strip(), str(params.get("sort_recent") or "").strip() == "1"
    if not catalog_id:
        close_handle(succeeded=False)
        return
    source_url = get_source_manifest_url(cfg, source)
    if not source_url:
        diag(f"catalog omitido [{source}] {catalog_id}: sin manifest_url configurada")
        close_handle(succeeded=False)
        return
    cat_def = get_catalog_definition(get_source_manifest(cfg, source), media_type, catalog_id)
    genre_options, default_genre, supports_skip = get_catalog_extra_info(cat_def)
    if str(params.get("pick_genre") or "") == "1" and genre_options:
        idx = xbmcgui.Dialog().select("Filtrar por género / categoría", genre_options)
        if idx >= 0:
            genre_val, skip_str = genre_options[idx], ""
    active_genre = genre_val or default_genre
    current_skip = int(skip_str) if skip_str.isdigit() else 0
    extra_args = {k: v for k, v in (("genre", active_genre), ("skip", current_skip if (supports_skip and current_skip > 0) else None)) if v is not None}
    cat_url = build_catalog_url(source_url, media_type, catalog_id, extra_args)
    diag(f"catalog inicio [{source}] {media_type}/{catalog_id} skip={current_skip}")
    try:
        resp, _ = _http_get_with_provider_health(cat_url, source, TIMEOUT)
        if resp is None:
            close_handle(succeeded=False)
            return
        payload = resp.json()
    except Exception as exc:
        log(f"Error consultando catálogo '{cat_url}': {exc}", xbmc.LOGERROR)
        notify(ADDON_NAME, "Error al cargar el catálogo", xbmcgui.NOTIFICATION_ERROR)
        close_handle(succeeded=False)
        return
    if cfg.get("show_filter_in_catalogs") and len(genre_options) > 1:
        xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "catalog", "source": source, "type": media_type, "id": catalog_id, "pick_genre": "1"}), xbmcgui.ListItem(label=f"Filtrar por género / categoría ({active_genre or 'Todos'})..."), isFolder=True)
    raw_metas = payload.get("metas") or []
    metas = _dedupe_metas(raw_metas)
    diag(f"catalog [{source}] {catalog_id}: raw_metas={len(raw_metas)} dedup={len(metas)}")
    if sort_recent and metas:
        tmdb_tmp = enrich_metas_with_tmdb(metas, media_type)
        metas = [item for _, item in sorted(enumerate(metas), key=lambda p: (int((tmdb_tmp.get(p[0]) or {}).get("year") or 0) or extract_year_value(p[1]), -p[0]), reverse=True)]
    if supports_skip:
        rendered_count = render_metas_directory(cfg, metas, media_type, source, limit=PAGE_SIZE)
        if rendered_count >= PAGE_SIZE:
            next_skip = current_skip + rendered_count
            _add_next_page_item(build_plugin_url({"action": "catalog", "source": source, "type": media_type, "id": catalog_id, "genre": active_genre, "skip": str(next_skip), "sort_recent": "1" if sort_recent else ""}), next_skip)
    else:
        page_metas = metas[current_skip:current_skip + PAGE_SIZE]
        rendered_count = render_metas_directory(cfg, page_metas, media_type, source, limit=PAGE_SIZE)
        if (current_skip + PAGE_SIZE) < len(metas):
            next_skip = current_skip + PAGE_SIZE
            _add_next_page_item(build_plugin_url({"action": "catalog", "source": source, "type": media_type, "id": catalog_id, "genre": active_genre, "skip": str(next_skip), "sort_recent": "1" if sort_recent else ""}), next_skip)
    xbmcplugin.setContent(HANDLE, "tvshows" if media_type in ("series", "tv", "anime") else "movies")
    close_handle(succeeded=True, cache_to_disc=False)
    diag(f"catalog fin [{source}] {catalog_id} rendered={rendered_count} en {int((time.time()-t0)*1000)} ms")


def _search_single_provider(source_key, manifest_url, section, query):
    if not manifest_url:
        return []
    manifest, _ = fetch_manifest(manifest_url, source_key)
    cat_id = find_search_catalog_id(manifest, section)
    if not cat_id:
        if source_key == "reborn":
            cat_id = "reborn-series" if section == "series" else "reborn-movies"
        else:
            diag(f"Búsqueda omitida en '{source_key}': el manifest no declara catálogo con extra search para '{section}'.")
            return []
    search_endpoint = build_catalog_url(manifest_url, section, cat_id, {"search": query})
    log(f"Buscando en {source_key} ({section}): {search_endpoint}")
    try:
        resp, _ = _http_get_with_provider_health(search_endpoint, source_key, TIMEOUT)
        if resp is None or int(resp.status_code or 0) == 404:
            return []
        return [m for m in ((resp.json() or {}).get("metas") or []) if isinstance(m, dict)]
    except Exception as exc:
        log(f"Error buscando en {source_key} ({section}): {exc}", xbmc.LOGWARNING)
        return []


def search_catalogs(cfg, params):
    if HANDLE < 0:
        return
    section = normalize_section_type(params.get("section"))
    is_series = section == "series"
    offset = max(0, parse_int_safe(params.get("offset") or "0", 0))
    query = clean_val(params.get("q"))
    if not query:
        entered = xbmcgui.Dialog().input("Buscar serie" if is_series else "Buscar película", type=xbmcgui.INPUT_ALPHANUM)
        if not entered:
            close_handle(succeeded=False)
            return
        query = entered.strip()
    targets = ([("reborn", cfg["reborn_manifest_url"])] if cfg.get("reborn_manifest_url") else []) + ([("pelis", cfg["manifest_url"])] if cfg.get("manifest_url") else [])
    if not targets:
        notify(ADDON_NAME, "No hay proveedores configurados", xbmcgui.NOTIFICATION_WARNING)
        close_handle(succeeded=False)
        return
    combined_metas = []
    if len(targets) == 1:
        combined_metas = _search_single_provider(targets[0][0], targets[0][1], section, query)
    else:
        with ThreadPoolExecutor(max_workers=len(targets)) as pool:
            for fut in as_completed([pool.submit(_search_single_provider, k, u, section, query) for k, u in targets]):
                try:
                    combined_metas.extend(fut.result(timeout=TIMEOUT) or [])
                except Exception:
                    pass
    deduped = _dedupe_metas(combined_metas)
    if not deduped:
        notify(ADDON_NAME, f"Sin resultados para '{query}'", xbmcgui.NOTIFICATION_INFO)
        close_handle(succeeded=False)
        return
    page_metas = deduped[offset:offset + PAGE_SIZE]
    render_metas_directory(cfg, page_metas, section, "reborn" if cfg.get("reborn_manifest_url") else "pelis", limit=PAGE_SIZE)
    if (offset + PAGE_SIZE) < len(deduped):
        _add_next_page_item(build_plugin_url({"action": "search", "section": section, "q": query, "offset": str(offset + PAGE_SIZE)}), offset + PAGE_SIZE)
    xbmcplugin.setContent(HANDLE, "tvshows" if is_series else "movies")
    close_handle(succeeded=True, cache_to_disc=False)


def extract_pelis_compatible_id(meta_obj, fallback_id=""):
    if isinstance(meta_obj, dict):
        if clean_val(meta_obj.get("imdb_id")).startswith("tt"):
            return clean_val(meta_obj.get("imdb_id"))
        clean_num = re.sub(r"\D", "", clean_val(meta_obj.get("moviedb_id") or meta_obj.get("tmdb_id")))
        if clean_num:
            return f"tmdb:{clean_num}"
        if clean_val(meta_obj.get("id")).startswith(("tt", "tmdb:")):
            return clean_val(meta_obj.get("id"))
    return clean_val(fallback_id)


def _fetch_tmdb_tv_videos(tmdb_num):
    clean_t = re.sub(r"\D", "", str(tmdb_num or ""))
    if not clean_t:
        return []
    videos = []
    try:
        r_show = requests.get(f"https://api.themoviedb.org/3/tv/{clean_t}", params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES"}, timeout=(TMDB_CONNECT_TIMEOUT, TMDB_READ_TIMEOUT))
        if not r_show.ok:
            return []
        s_nums = [parse_int_safe(s.get("season_number"), -1) for s in (r_show.json().get("seasons") or []) if isinstance(s, dict) and parse_int_safe(s.get("season_number"), -1) >= 0 and is_aired_date(str(s.get("air_date") or "").strip(), True)]

        def _fetch_season(sn):
            out = []
            try:
                r_ep = requests.get(f"https://api.themoviedb.org/3/tv/{clean_t}/season/{sn}", params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES"}, timeout=(TMDB_CONNECT_TIMEOUT, TMDB_READ_TIMEOUT))
                if r_ep.ok:
                    for e in (r_ep.json().get("episodes") or []):
                        if isinstance(e, dict) and parse_int_safe(e.get("episode_number"), 0) > 0 and is_aired_date(str(e.get("air_date") or "").strip(), True):
                            out.append({"season": sn, "episode": parse_int_safe(e.get("episode_number"), 0), "title": e.get("name") or f"Episodio {e.get('episode_number')}", "overview": e.get("overview") or "", "thumbnail": f"https://image.tmdb.org/t/p/w500{e['still_path']}" if e.get("still_path") else "", "runtime": e.get("runtime") or "", "released": str(e.get("air_date") or "").strip(), "rating": parse_float_safe(e.get("vote_average"), 0.0)})
            except Exception:
                pass
            return out

        if s_nums:
            pool = ThreadPoolExecutor(max_workers=min(4, len(s_nums)))
            try:
                for res_list in pool.map(_fetch_season, s_nums, timeout=6.0):
                    videos.extend(res_list)
            except Exception:
                pass
            finally:
                pool.shutdown(wait=False)
    except Exception:
        pass
    return videos


def _merge_provider_and_tmdb_videos(provider_videos, tmdb_videos):
    merged_by_key = {}
    for tv in (tmdb_videos or []):
        if isinstance(tv, dict) and parse_int_safe(tv.get("season"), -1) >= 0 and parse_int_safe(tv.get("episode"), 0) > 0:
            merged_by_key[(parse_int_safe(tv.get("season"), -1), parse_int_safe(tv.get("episode"), 0))] = dict(tv)
    for pv in (provider_videos or []):
        if isinstance(pv, dict) and parse_int_safe(pv.get("season"), -1) >= 0:
            key = (parse_int_safe(pv.get("season"), -1), parse_int_safe(pv.get("episode"), 0))
            base = dict(merged_by_key.get(key) or {})
            tmdb_rating = parse_float_safe(base.get("rating"), 0.0)
            for k, v in pv.items():
                if k == "rating":
                    if tmdb_rating <= 0.0 and parse_float_safe(v, 0.0) > 0.0:
                        base[k] = v
                elif v not in (None, ""):
                    base[k] = v
            merged_by_key[key] = base
    return list(merged_by_key.values())


def fetch_series_meta(cfg, series_id, source="pelis", meta_type="series", series_title=""):
    clean_sid = clean_val(series_id)
    if not clean_sid:
        return {}
    t0, cache_key, now_ts = time.time(), f"{source}:{meta_type}:{clean_sid}", time.time()
    meta_cache = load_series_meta_cache()
    with _SERIES_META_CACHE_LOCK:
        cached_entry = meta_cache.get(cache_key)
        if isinstance(cached_entry, dict) and isinstance(cached_entry.get("meta"), dict) and (now_ts - float(cached_entry.get("ts") or 0.0)) < SERIES_META_CACHE_TTL:
            diag(f"fetch_series_meta CACHE ({cache_key})")
            return cached_entry["meta"]
    diag(f"fetch_series_meta inicio RED ({cache_key})")
    bridged_id = bridge_foreign_id_to_pelis(cfg, clean_sid, "series", series_title)
    candidate_ids = [clean_sid] + ([bridged_id] if bridged_id and bridged_id != clean_sid else [])
    types_to_try = (["series"] if meta_type == "series" else [meta_type, "series"])
    urls_to_try = []
    for src_key, url_cfg, only_pelis_ids in (
        ([("reborn", cfg["reborn_manifest_url"], False)] if (source == "reborn" and cfg.get("reborn_manifest_url")) else [])
        + ([("pelis", cfg["manifest_url"], True)] if cfg.get("manifest_url") else [])
        + ([("reborn", cfg["reborn_manifest_url"], False)] if (source != "reborn" and cfg.get("reborn_manifest_url")) else [])
    ):
        for cid in candidate_ids:
            if only_pelis_ids and not cid.startswith(("tt", "tmdb:")):
                continue
            for t in types_to_try:
                u = build_meta_url(url_cfg, t, cid)
                if (u, src_key) not in urls_to_try:
                    urls_to_try.append((u, src_key))
    fallback_meta, best_provider_meta, best_count = {}, {}, 0
    for meta_url, s_key in urls_to_try:
        log(f"Consultando meta de serie: {meta_url}")
        try:
            resp, _ = _http_get_with_provider_health(meta_url, s_key, 3.5)
            if resp is not None and resp.ok:
                meta_obj = (resp.json() or {}).get("meta")
                if isinstance(meta_obj, dict):
                    fallback_meta = fallback_meta or meta_obj
                    vids = meta_obj.get("videos") if isinstance(meta_obj.get("videos"), list) else []
                    if len(vids) > best_count:
                        best_count, best_provider_meta = len(vids), meta_obj
                    if best_count > 0 and s_key == source:
                        break
        except Exception as exc:
            log(f"Error consultando meta de serie '{meta_url}': {exc}", xbmc.LOGWARNING)
    base_meta = best_provider_meta or fallback_meta
    tmdb_num = extract_tmdb_id(base_meta) or (bridged_id.split(":", 1)[1] if bridged_id.startswith("tmdb:") else "") or (clean_sid.split(":", 1)[1] if clean_sid.startswith("tmdb:") else "")
    imdb_id = extract_imdb_id(base_meta) or (bridged_id.split(":", 1)[0] if bridged_id.startswith("tt") else "") or (clean_sid.split(":", 1)[0] if clean_sid.startswith("tt") else "")
    final_meta = base_meta
    if tmdb_num:
        tmdb_vids = _fetch_tmdb_tv_videos(tmdb_num)
        if tmdb_vids:
            final_meta = dict(base_meta)
            final_meta["videos"] = _merge_provider_and_tmdb_videos(base_meta.get("videos") or [], tmdb_vids)
    if final_meta:
        with _SERIES_META_CACHE_LOCK:
            meta_cache[cache_key] = {"ts": now_ts, "meta": final_meta}
            snapshot = dict(meta_cache)
        save_series_meta_cache(snapshot)
    diag(f"fetch_series_meta RED ({cache_key}) en {int((time.time()-t0)*1000)} ms")
    return final_meta


def list_series_seasons(cfg, params):
    if HANDLE < 0:
        return
    t_start = time.time()
    source, meta_type, series_id = str(params.get("source") or "pelis").strip().lower(), str(params.get("meta_type") or "series").strip().lower(), str(params.get("series_id") or "").strip()
    series_title, poster, background, clearlogo = str(params.get("title") or "Serie").strip(), str(params.get("poster") or "").strip(), str(params.get("background") or "").strip(), str(params.get("clearlogo") or "").strip()
    if not series_id:
        close_handle(succeeded=False)
        return
    diag(f"list_series_seasons inicio ({source}:{series_id})")
    try:
        meta = fetch_series_meta(cfg, series_id, source, meta_type, series_title)
        videos = meta.get("videos") if isinstance(meta.get("videos"), list) else []
        tmdb_id = extract_tmdb_id(meta) or (series_id.split(":", 1)[1] if series_id.startswith("tmdb:") else "")
        imdb_id = extract_imdb_id(meta) or (series_id.split(":", 1)[0] if series_id.startswith("tt") else "")
        tmdb_full = {}
        if tmdb_id:
            diag(f"list_series_seasons tmdb_full inicio tv:{tmdb_id}")
            tmdb_full, dirty = fetch_tmdb_full_meta(tmdb_id, True, imdb_id, allow_imdb_lookup=False)
            diag(f"list_series_seasons tmdb_full fin tv:{tmdb_id}")
            if dirty:
                with _ARTWORK_CACHE_LOCK:
                    snapshot = dict(load_artwork_cache())
                save_artwork_cache(snapshot)
        series_title_es, orig_show_title = str(tmdb_full.get("title_es") or "").strip() or series_title, str(meta.get("name") or series_title).strip()
        show_plot = sanitize_plot_text(tmdb_full.get("overview") or meta.get("description") or meta.get("overview") or "")
        poster = str(tmdb_full.get("poster") or poster or meta.get("poster") or "").strip()
        background = str(tmdb_full.get("background") or background or meta.get("background") or "").strip()
        clearlogo = str(clearlogo or tmdb_full.get("clearlogo") or meta.get("logo") or meta.get("clearlogo") or "").strip()
        seasons_meta = tmdb_full.get("seasons_meta") if isinstance(tmdb_full.get("seasons_meta"), dict) else {}
        pelis_base_id = extract_pelis_compatible_id(meta, series_id)
        aired_season_eps, season_dates = {}, {}
        for v in videos:
            if isinstance(v, dict) and parse_int_safe(v.get("season"), -1) >= 0:
                sn, rel_d = parse_int_safe(v.get("season"), -1), str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip()
                if is_aired_date(rel_d, False):
                    aired_season_eps[sn] = aired_season_eps.get(sn, 0) + 1
                    season_dates.setdefault(sn, rel_d)
        valid_seasons = {sn for sn, cnt in aired_season_eps.items() if cnt > 0}
        for k_str, s_info in seasons_meta.items():
            sn = parse_int_safe(k_str, -1)
            if sn >= 0 and isinstance(s_info, dict) and is_aired_date(str(s_info.get("air_date") or "").strip(), True) and parse_int_safe(s_info.get("episode_count"), 0) > 0:
                valid_seasons.add(sn)
                aired_season_eps.setdefault(sn, parse_int_safe(s_info.get("episode_count"), 0))
                season_dates[sn] = str(s_info.get("air_date") or "").strip()
        seasons_found = sorted(sn for sn in valid_seasons if sn > 0) or ([0] if 0 in valid_seasons else [])
        diag(f"list_series_seasons temporadas={seasons_found} ({series_id})")
        if not seasons_found:
            notify(ADDON_NAME, "No se encontraron temporadas estrenadas", xbmcgui.NOTIFICATION_INFO)
            close_handle(succeeded=False)
            return
        for s_num in seasons_found:
            s_info = seasons_meta.get(str(s_num)) if isinstance(seasons_meta.get(str(s_num)), dict) else {}
            air_date = str(s_info.get("air_date") or season_dates.get(s_num) or "").strip()[:10]
            ep_total = aired_season_eps.get(s_num) or parse_int_safe(s_info.get("episode_count"), 0)
            s_poster = str(s_info.get("poster") or poster).strip()
            s_rating = parse_float_safe(s_info.get("rating"), 0.0)
            s_watched_cnt = max(
                get_season_watched_count(cfg, pelis_base_id or series_id, imdb_id, tmdb_id, orig_show_title, s_num),
                get_season_watched_count(cfg, pelis_base_id or series_id, imdb_id, tmdb_id, series_title_es, s_num),
            )
            li = xbmcgui.ListItem(label=f"Temporada {s_num}" if s_num > 0 else "Especiales / Temporada 0", label2=air_date)
            if air_date:
                li.setLabel2(air_date)
            info_tag = li.getVideoInfoTag()
            info_tag.setTitle(f"Temporada {s_num}" if s_num > 0 else "Especiales / Temporada 0")
            info_tag.setTvShowTitle(series_title_es)
            info_tag.setSeason(s_num)
            if show_plot:
                info_tag.setPlot(show_plot)
            if s_rating > 0.0:
                info_tag.setRating(s_rating)
            if air_date:
                try:
                    info_tag.setPremiered(air_date)
                except Exception:
                    pass
                yr = parse_int_safe(air_date[:4], 0)
                if yr > 1900:
                    info_tag.setYear(yr)
            if s_watched_cnt > 0 and ep_total > 0 and s_watched_cnt >= ep_total:
                info_tag.setPlaycount(1)
            info_tag.setMediaType("season")
            apply_episode_counts_to_listitem(li, s_watched_cnt, ep_total)
            add_trakt_context_menu(li, pelis_base_id or series_id, "series", series_title_es, s_num)
            art = build_art_dict(poster=s_poster, background=background, clearlogo=clearlogo, clearart=clearlogo)
            if art:
                li.setArt(art)
            xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "episodes", "source": source, "meta_type": meta_type, "series_id": series_id, "pelis_base_id": pelis_base_id, "season": str(s_num), "title": series_title_es, "poster": s_poster, "background": background, "clearlogo": clearlogo}), li, isFolder=True)
        xbmcplugin.setContent(HANDLE, "seasons")
        close_handle(succeeded=True, cache_to_disc=False)
        diag(f"list_series_seasons ({series_id}) total {int((time.time()-t_start)*1000)} ms ({len(seasons_found)} temps)")
    except Exception as exc:
        log(f"Error en list_series_seasons ({series_id}): {exc}", xbmc.LOGERROR)
        close_handle(succeeded=False)


def _dedupe_season_episodes(episodes):
    deduped, order = {}, []
    for ep in (episodes or []):
        if not isinstance(ep, dict):
            continue
        key = parse_int_safe(ep.get("episode"), 0) or id(ep)
        if key not in deduped:
            deduped[key] = dict(ep)
            order.append(key)
    return [deduped[k] for k in order]


def list_season_episodes(cfg, params):
    if HANDLE < 0:
        return
    source, meta_type, series_id = str(params.get("source") or "pelis").strip().lower(), str(params.get("meta_type") or "series").strip().lower(), str(params.get("series_id") or "").strip()
    pelis_base_id, target_season = str(params.get("pelis_base_id") or "").strip(), parse_int_safe(params.get("season") or "1", 1)
    series_title, poster, background, clearlogo = str(params.get("title") or "Serie").strip(), str(params.get("poster") or "").strip(), str(params.get("background") or "").strip(), str(params.get("clearlogo") or "").strip()
    if not series_id:
        close_handle(succeeded=False)
        return
    try:
        meta = fetch_series_meta(cfg, series_id, source, meta_type, series_title)
        tmdb_id = extract_tmdb_id(meta) or (series_id.split(":", 1)[1] if series_id.startswith("tmdb:") else "")
        imdb_id = extract_imdb_id(meta) or (series_id.split(":", 1)[0] if series_id.startswith("tt") else "")
        tmdb_full = {}
        if tmdb_id:
            tmdb_full, dirty = fetch_tmdb_full_meta(tmdb_id, True, imdb_id, allow_imdb_lookup=False)
            if dirty:
                with _ARTWORK_CACHE_LOCK:
                    snapshot = dict(load_artwork_cache())
                save_artwork_cache(snapshot)
        series_title_es, orig_show_title = str(tmdb_full.get("title_es") or "").strip() or series_title, str(meta.get("name") or series_title).strip()
        poster = str(tmdb_full.get("poster") or poster or meta.get("poster") or "").strip()
        background = str(tmdb_full.get("background") or background or meta.get("background") or "").strip()
        clearlogo = str(clearlogo or tmdb_full.get("clearlogo") or meta.get("logo") or meta.get("clearlogo") or "").strip()
        resolved_base_id = pelis_base_id or extract_pelis_compatible_id(meta, series_id)
        default_ep_duration = int(tmdb_full.get("runtime_sec") or 0) or extract_duration_seconds(meta)
        episodes = sorted(_dedupe_season_episodes([v for v in (meta.get("videos") or []) if isinstance(v, dict) and parse_int_safe(v.get("season"), -1) == target_season and is_aired_date(str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip(), False)]), key=lambda v: parse_int_safe(v.get("episode"), 0))
        watched_ep_nums, watched_by_ep_num = set(), {}
        for ep in episodes:
            en = parse_int_safe(ep.get("episode"), 0)
            if en > 0:
                wf = bool(
                    is_item_watched_in_trakt(cfg, resolved_base_id or series_id, imdb_id, tmdb_id, orig_show_title, True, target_season, en)
                    or is_item_watched_in_trakt(cfg, resolved_base_id or series_id, imdb_id, tmdb_id, series_title_es, True, target_season, en)
                )
                watched_by_ep_num[en] = wf
                if wf:
                    watched_ep_nums.add(en)
        episodes = sorted(_dedupe_season_episodes(filter_episodes_with_streams_parallel(cfg, resolved_base_id or series_id, episodes, target_season, watched_ep_nums, EPISODE_FILTER_WORKERS)), key=lambda v: parse_int_safe(v.get("episode"), 0))
        if not episodes:
            notify(ADDON_NAME, "No hay episodios con enlaces en esta temporada", xbmcgui.NOTIFICATION_INFO)
            xbmcplugin.setContent(HANDLE, "episodes")
            close_handle(succeeded=True, cache_to_disc=False)
            return
        for ep in episodes:
            en = parse_int_safe(ep.get("episode"), 0)
            raw_title = str(ep.get("title") or ep.get("name") or f"Episodio {en}").strip()
            ep_id = f"{resolved_base_id}:{target_season}:{en}" if (resolved_base_id.startswith(("tt", "tmdb:")) and en > 0) else str(ep.get("id") or f"{series_id}:{target_season}:{en}").strip()
            duration_sec = extract_duration_seconds(ep) or default_ep_duration
            ep_rating = parse_float_safe(ep.get("rating"), 0.0)
            ep_plot = sanitize_plot_text(ep.get("overview") or tmdb_full.get("overview") or meta.get("description") or "")
            air_date = str(ep.get("released") or ep.get("firstAired") or ep.get("air_date") or "").strip()[:10]
            ep_resume = get_trakt_resume_info(cfg, resolved_base_id or series_id, imdb_id, tmdb_id, True, target_season, en, duration_sec)
            ep_watched = bool(watched_by_ep_num.get(en, False)) and not ep_resume
            display_label = f"{target_season}x{en:02d} - {raw_title}" if en > 0 else raw_title
            li = xbmcgui.ListItem(label=display_label, label2=air_date)
            if air_date:
                li.setLabel2(air_date)
            li.setProperty("IsPlayable", "true")
            info_tag = li.getVideoInfoTag()
            info_tag.setTitle(display_label)
            info_tag.setTvShowTitle(series_title_es)
            info_tag.setSeason(target_season)
            if en > 0:
                info_tag.setEpisode(en)
            if ep_plot:
                info_tag.setPlot(ep_plot)
            if ep_rating > 0.0:
                info_tag.setRating(ep_rating)
            if duration_sec > 0:
                info_tag.setDuration(duration_sec)
            if air_date:
                try:
                    info_tag.setFirstAired(air_date)
                except Exception:
                    pass
                yr = parse_int_safe(air_date[:4], 0)
                if yr > 1900:
                    info_tag.setYear(yr)
            if ep_resume:
                pct, tot_sec = float(ep_resume["progress"]), float(duration_sec or ep_resume.get("total_sec") or 2700.0)
                try:
                    info_tag.setResumePoint((pct / 100.0) * tot_sec, tot_sec)
                    info_tag.setProgressPercentage(pct)
                    li.setProperties({"PercentPlayed": str(int(round(pct))), "percentplayed": str(int(round(pct))), "IsResumable": "true"})
                except Exception:
                    pass
            elif ep_watched:
                info_tag.setPlaycount(1)
                try:
                    li.setProperties({"PlayCount": "1", "Overlay": "5", "IsResumable": "false"})
                except Exception:
                    pass
            info_tag.setMediaType("episode")
            add_trakt_context_menu(li, ep_id, "series", series_title_es, target_season, en)
            art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo, thumb=str(ep.get("thumbnail") or poster or background).strip(), clearart=clearlogo)
            if art:
                li.setArt(art)
            xbmcplugin.addDirectoryItem(HANDLE, build_plugin_url({"action": "play", "source": source, "meta_type": meta_type, "media_type": "series", "media_id": ep_id, "title": f"{series_title_es} ({display_label})", "series_title": series_title_es, "season": str(target_season), "episode": str(en), "duration_sec": str(duration_sec) if duration_sec > 0 else "", "poster": poster, "background": background, "clearlogo": clearlogo, "clearart": clearlogo}), li, isFolder=False)
        xbmcplugin.addSortMethod(HANDLE, xbmcplugin.SORT_METHOD_NONE)
        xbmcplugin.setContent(HANDLE, "episodes")
        close_handle(succeeded=True, cache_to_disc=False)
    except Exception as exc:
        log(f"Error en list_season_episodes ({series_id}): {exc}", xbmc.LOGERROR)
        close_handle(succeeded=False)


def bridge_foreign_id_to_pelis(cfg, media_id, meta_type="movie", title=""):
    clean_id = clean_val(media_id)
    if clean_id.startswith(("tt", "tmdb:")):
        return clean_id
    parts = clean_id.split(":")
    base_prefix_id, suffix = ":".join(parts[:2]) if len(parts) >= 2 else clean_id, (":" + ":".join(parts[2:]) if len(parts) > 2 else "")
    if clean_id.startswith("reborn:") and cfg.get("reborn_manifest_url"):
        try:
            resp, _ = _http_get_with_provider_health(build_meta_url(cfg["reborn_manifest_url"], meta_type or "movie", base_prefix_id), "reborn", 3.5)
            if resp is not None and resp.ok:
                bridged = extract_pelis_compatible_id((resp.json() or {}).get("meta") or {}, "")
                if bridged.startswith(("tt", "tmdb:")):
                    return f"{bridged}{suffix}"
        except Exception:
            pass
    if title:
        try:
            resp = requests.get(f"https://api.themoviedb.org/3/search/{'tv' if (suffix or meta_type in ('series', 'tv', 'anime.series')) else 'movie'}", params={"api_key": TMDB_PUBLIC_API_KEY, "query": re.sub(r"\s*\(\d+x\d+.*\)$", "", title).strip(), "language": "es-ES"}, timeout=(TMDB_CONNECT_TIMEOUT, 2.5))
            if resp.ok and (resp.json().get("results") or []):
                return f"tmdb:{resp.json()['results'][0]['id']}{suffix}"
        except Exception:
            pass
    return clean_id


def read_last_tmdbhelper_play_from_log():
    if not os.path.exists(KODI_LOG_PATH):
        return {}
    try:
        file_size = os.path.getsize(KODI_LOG_PATH)
        with open(KODI_LOG_PATH, "rb") as f:
            if file_size > 65536:
                f.seek(file_size - 65536)
            matches = re.findall(r"Attempting to play item\s*(\{[^\r\n]+\})", f.read().decode("utf-8", errors="ignore"))
        if not matches:
            return {}
        parsed = ast.literal_eval(matches[-1].strip())
        if not isinstance(parsed, dict):
            return {}
        season, episode = clean_val(parsed.get("season")), clean_val(parsed.get("episode"))
        return {"imdb_id": clean_val(parsed.get("imdb_id") or parsed.get("imdb")), "tmdb_id": clean_val(parsed.get("tmdb_id") or parsed.get("id")), "title": clean_val(parsed.get("title") or parsed.get("showname")), "season": season, "episode": episode, "is_series": str(parsed.get("tmdb_type") or parsed.get("type")).lower() in ("tv", "episode", "series", "season") or bool(season and episode)}
    except Exception:
        return {}


def resolve_metadata_from_tmdb_id(tmdb_id, is_series=False):
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    if not clean_tmdb:
        return "", "", ""
    try:
        resp = requests.get(f"https://api.themoviedb.org/3/{'tv' if is_series else 'movie'}/{clean_tmdb}", params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES", "append_to_response": "external_ids"}, timeout=(TMDB_CONNECT_TIMEOUT, 3.0))
        if resp.ok:
            data = resp.json()
            ext = data.get("external_ids") or {}
            return str(ext.get("imdb_id") or data.get("imdb_id") or "").strip(), str(data.get("title") or data.get("name") or "").strip(), ""
    except Exception:
        pass
    return "", "", ""


def format_bytes_short(size_bytes):
    try:
        val = float(size_bytes)
    except Exception:
        return ""
    if val <= 0:
        return ""
    units, idx = ["B", "KB", "MB", "GB", "TB"], 0
    while val >= 1024.0 and idx < len(units) - 1:
        val /= 1024.0
        idx += 1
    return f"{val:.1f} {units[idx]}" if units[idx] in ("GB", "TB") else f"{int(round(val))} {units[idx]}"


def clean_line(text):
    return re.sub(r"\s+", " ", "".join(ch for ch in re.sub(r"[\U00010000-\U0010ffff]", "", str(text or "")) if ord(ch) < 0x2600 or (0x2600 <= ord(ch) <= 0x27BF and ord(ch) != 0x26A1)).replace("⚡", "")).strip()


def extract_stream_size_bytes(stream_obj):
    if not isinstance(stream_obj, dict):
        return 0.0
    hints = stream_obj.get("behaviorHints") or {}
    for raw_val in (hints.get("videoSize"), stream_obj.get("size")):
        try:
            if float(raw_val) > 0:
                return float(raw_val)
        except Exception:
            pass
    m = re.search(r"\b(\d+(?:[.,]\d+)?)\s*(TB|GB|MB|KB)\b", f"{stream_obj.get('name') or ''}\n{stream_obj.get('description') or ''}", re.IGNORECASE)
    return float(m.group(1).replace(",", ".")) * {"TB": 1024**4, "GB": 1024**3, "MB": 1024**2, "KB": 1024}.get(m.group(2).upper(), 1) if m else 0.0


def format_stream_label(stream_obj):
    if not isinstance(stream_obj, dict):
        return "Enlace"
    prefix = f"[{str(stream_obj.get('_provider') or '').strip().upper()}] " if str(stream_obj.get("_provider") or "").strip().upper() in ("P", "R") else ""
    combined = f"{clean_line(stream_obj.get('name') or '')} {clean_line(stream_obj.get('description') or '')} {clean_line((stream_obj.get('behaviorHints') or {}).get('filename') or '')}"
    size_bytes = extract_stream_size_bytes(stream_obj)
    m_sz = re.search(r"\b(\d+(?:[.,]\d+)?\s*(?:TB|GB|MB|KB))\b", combined, re.IGNORECASE)
    size_str = format_bytes_short(size_bytes) if size_bytes > 0 else (m_sz.group(1).replace(",", ".").upper() if m_sz else "? GB")
    parts = [size_str]
    for pat, lbl in ((r"\b(4k|2160p|uhd)\b", "4K"), (r"\b1080p\b", "1080p"), (r"\b720p\b", "720p")):
        if re.search(pat, combined, re.IGNORECASE):
            parts.append(lbl)
            break
    hdr = [lbl for pat, lbl in ((r"\b(dolby\s*vision|dv)\b", "DV"), (r"\bhdr10\+\b", "HDR10+"), (r"\bhdr10\b", "HDR10"), (r"\bhdr\b", "HDR")) if re.search(pat, combined, re.IGNORECASE)]
    if hdr:
        parts.append(" ".join(hdr[:2]))
    return f"{prefix}{' | '.join(parts)}"


def follow_pelis_play_url(play_url):
    try:
        resp = requests.get(play_url, allow_redirects=True, stream=True, timeout=(3.0, TIMEOUT))
        final_url = resp.url
        resp.close()
        return final_url or play_url
    except Exception:
        return play_url


def ad_unrestrict(apikey, link):
    if not apikey or not link:
        return link
    try:
        data = requests.get("https://api.alldebrid.com/v4/link/unlock", params={"agent": "KodiPelisDirect", "apikey": apikey, "link": link}, timeout=(3.0, TIMEOUT)).json()
        if data.get("status") == "success" and (data.get("data") or {}).get("link"):
            return data["data"]["link"]
    except Exception:
        pass
    return link


def resolve_stream_target(stream_obj, apikey, resolve_enabled):
    direct_url = str((stream_obj or {}).get("url") or (stream_obj or {}).get("stream") or (stream_obj or {}).get("link") or "").strip()
    if not direct_url:
        return None
    if "pelis-addon.com" in direct_url and "/play/" in direct_url:
        return follow_pelis_play_url(direct_url)
    if resolve_enabled and apikey and "alldebrid" not in direct_url.lower() and "debrid.it" not in direct_url.lower():
        return ad_unrestrict(apikey, direct_url)
    return direct_url


def fetch_streams_from_endpoint(endpoint_url, provider_label, provider_code="", source_key="", ignore_cooldown=True):
    s_key = (source_key or provider_label or "pelis").strip().lower()
    log(f"Consultando stream endpoint de {provider_label}: {endpoint_url}")
    try:
        resp, _ = _http_get_with_provider_health(endpoint_url, s_key, TIMEOUT, ignore_cooldown=True)
        if resp is None or int(resp.status_code or 0) == 404:
            return []
        streams = (resp.json() or {}).get("streams") or []
        return [dict(s, **({"_provider": provider_code} if provider_code else {})) for s in streams if isinstance(s, dict)]
    except Exception as exc:
        log(f"Error consultando {provider_label} '{endpoint_url}': {exc}", xbmc.LOGWARNING)
        return []


def _hydrate_playback_artwork_and_meta(cfg, media_id, is_series, title, year_str, dur_str, poster, background, clearlogo, clearart=""):
    dur_sec = int(dur_str) if str(dur_str or "").isdigit() else 0
    year_val = parse_int_safe(year_str, 0)
    parts = clean_val(media_id).split(":")
    base = ":".join(parts[:2]) if parts and parts[0] in ("tmdb", "trakt") and len(parts) >= 2 else (parts[0] if parts else "")
    imdb_id = base if base.startswith("tt") else ""
    tmdb_id = base.split(":", 1)[1] if base.startswith("tmdb:") else ""

    cache = load_artwork_cache()
    now = time.time()
    cache_key = f"{'tv' if is_series else 'movie'}:{tmdb_id}" if tmdb_id else ""
    with _ARTWORK_CACHE_LOCK:
        entry = dict(cache.get(cache_key)) if (cache_key and isinstance(cache.get(cache_key), dict)) else {}
    has_cached = bool(entry) and (now - float(entry.get("ts") or 0)) < ARTWORK_CACHE_TTL

    if has_cached:
        poster = poster or str(entry.get("poster") or "").strip()
        background = background or str(entry.get("background") or "").strip()
        clearlogo = clearlogo or str(entry.get("clearlogo") or "").strip()
        clearart = clearart or str(entry.get("clearart") or clearlogo).strip()
        if dur_sec <= 0:
            dur_sec = int(entry.get("runtime_sec") or 0)
        if year_val <= 0:
            year_val = int(entry.get("year") or 0)
        title = title or str(entry.get("title_es") or "").strip()
    elif tmdb_id or imdb_id:
        t_meta, dirty = fetch_tmdb_full_meta(tmdb_id, is_series=is_series, imdb_id=imdb_id, allow_imdb_lookup=False)
        if dirty:
            with _ARTWORK_CACHE_LOCK:
                snapshot = dict(load_artwork_cache())
            save_artwork_cache(snapshot)
        if isinstance(t_meta, dict) and t_meta:
            poster = poster or str(t_meta.get("poster") or "").strip()
            background = background or str(t_meta.get("background") or "").strip()
            clearlogo = clearlogo or str(t_meta.get("clearlogo") or "").strip()
            clearart = clearart or str(t_meta.get("clearart") or clearlogo).strip()
            if dur_sec <= 0:
                dur_sec = int(t_meta.get("runtime_sec") or 0)
            if year_val <= 0:
                year_val = int(t_meta.get("year") or 0)
            title = title or str(t_meta.get("title_es") or "").strip()

    clearart = clearart or clearlogo
    return title, year_val, dur_sec, poster, background, clearlogo, clearart, imdb_id, tmdb_id


def play_media(cfg, params):
    poster = clean_val(params.get("poster"))
    background = clean_val(params.get("background"))
    clearlogo = clean_val(params.get("clearlogo"))
    clearart = clean_val(params.get("clearart")) or clearlogo
    year_param = clean_val(params.get("year"))
    source = clean_val(params.get("source")).lower() or "pelis"
    if not cfg["manifest_url"] and not cfg["reborn_manifest_url"]:
        cfg = configure_dialog(True)
    if not cfg or (not cfg["manifest_url"] and not cfg["reborn_manifest_url"]):
        notify(ADDON_NAME, "Falta URL de PeLiS o Reborn en Ajustes", xbmcgui.NOTIFICATION_ERROR)
        abort_resolved_play_silently(poster, background, clearlogo)
        return
    direct_media_id, direct_media_type = clean_val(params.get("media_id")), clean_val(params.get("media_type")).lower()
    meta_type = clean_val(params.get("meta_type")).lower() or direct_media_type
    title, series_title = clean_val(params.get("title")), clean_val(params.get("series_title"))
    season, episode = clean_val(params.get("season")), clean_val(params.get("episode"))
    dur_param = clean_val(params.get("duration_sec"))
    if direct_media_id:
        media_id = bridge_foreign_id_to_pelis(cfg, direct_media_id, meta_type, series_title or title)
        media_type = direct_media_type if direct_media_type in ("movie", "series") else ("series" if media_id.count(":") >= 3 else "movie")
    else:
        log_ctx = read_last_tmdbhelper_play_from_log()
        imdb_id = clean_val(params.get("imdb_id") or params.get("imdb")) or clean_val(log_ctx.get("imdb_id"))
        tmdb_id = clean_val(params.get("tmdb_id") or params.get("tmdb") or params.get("id")) or clean_val(log_ctx.get("tmdb_id"))
        title = title or clean_val(log_ctx.get("title"))
        season, episode = season or clean_val(log_ctx.get("season")), episode or clean_val(log_ctx.get("episode"))
        is_series = bool(season and episode) or bool(log_ctx.get("is_series"))
        if tmdb_id and (not imdb_id or not title):
            conv_imdb, conv_title, _ = resolve_metadata_from_tmdb_id(tmdb_id, is_series)
            imdb_id, title = imdb_id or conv_imdb, title or conv_title
        base_id = imdb_id or (f"tmdb:{tmdb_id}" if tmdb_id else "")
        media_type, media_id = ("series", f"{base_id}:{int(season)}:{int(episode)}") if (season and episode and base_id) else ("movie", base_id)
    if not media_id:
        notify(ADDON_NAME, "No se pudo obtener ID de contenido", xbmcgui.NOTIFICATION_WARNING)
        abort_resolved_play_silently(poster, background, clearlogo)
        return
    if media_type == "series" and season and episode and media_id.count(":") < 2 and media_id.startswith(("tt", "tmdb:")):
        media_id = f"{media_id}:{int(season)}:{int(episode)}"

    title, year_val, known_duration_sec, poster, background, clearlogo, clearart, imdb_id, tmdb_id = _hydrate_playback_artwork_and_meta(
        cfg, media_id, is_series=(media_type == "series"), title=title, year_str=year_param,
        dur_str=dur_param, poster=poster, background=background, clearlogo=clearlogo, clearart=clearart,
    )

    resume_start_sec = 0.0
    if get_trakt_access_token(cfg, False):
        res_info = get_trakt_resume_info(cfg, media_id, imdb_id=imdb_id, tmdb_id=tmdb_id, is_series=(media_type == "series"), season=season, episode=episode, duration_sec=known_duration_sec)
        if isinstance(res_info, dict) and 0.5 <= float(res_info.get("progress") or 0.0) < 90.0:
            res_sec_val = (float(res_info["progress"]) / 100.0) * float(known_duration_sec or (5400 if media_type == "movie" else 2700))
            choice = xbmcgui.Dialog().select(title or "Reanudar reproducción", [f"Reanudar desde {format_seconds_hhmmss(res_sec_val)}", "Empezar desde el principio"])
            if choice < 0:
                abort_resolved_play_silently(poster, background, clearlogo)
                return
            if choice == 0:
                resume_start_sec = float(res_sec_val)
    raw_streams = _collect_raw_streams_for_target(cfg, media_type, media_id, direct_media_id, season, episode)
    if not raw_streams:
        notify(ADDON_NAME, "No se encontraron enlaces", xbmcgui.NOTIFICATION_INFO)
        abort_resolved_play_silently(poster, background, clearlogo)
        return
    streams = sorted(raw_streams, key=extract_stream_size_bytes, reverse=True)
    idx = xbmcgui.Dialog().select(f"Selecciona enlace: {title or 'PelisDirect'}", [format_stream_label(s) for s in streams])
    if idx < 0:
        abort_resolved_play_silently(poster, background, clearlogo)
        return
    final_url = resolve_stream_target(streams[idx], cfg["ad_apikey"], cfg["resolve_unrestricted"])
    if not final_url:
        abort_resolved_play_silently(poster, background, clearlogo)
        return
    item = xbmcgui.ListItem(label=title or "PelisDirect", path=final_url)
    item.setPath(final_url)
    item.setProperty("IsPlayable", "true")
    info_tag = item.getVideoInfoTag()
    if title:
        info_tag.setTitle(title)
    if year_val > 0:
        info_tag.setYear(year_val)
    info_tag.setMediaType("episode" if media_type == "series" else "movie")
    uids = {k: v for k, v in (("tmdb", tmdb_id), ("imdb", imdb_id)) if v}
    if uids:
        info_tag.setUniqueIDs(uids, "tmdb" if tmdb_id else "imdb")
    art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo, thumb=poster or background, clearart=clearart)
    if art:
        item.setArt(art)
    if get_trakt_access_token(cfg, False):
        monitor_playback_for_trakt(cfg, media_id, media_type, title, season, episode, resume_start_sec, source, meta_type or "series", series_title, poster, background, clearlogo, clearart)
    if HANDLE >= 0:
        xbmcplugin.setResolvedUrl(HANDLE, True, item)
    else:
        xbmc.Player().play(final_url, item)


def main():
    raw_query = sys.argv[2][1:] if len(sys.argv) > 2 and sys.argv[2].startswith("?") else ""
    params = dict(urllib.parse.parse_qsl(raw_query))
    action = str(params.get("action") or "").strip().lower()
    log(f"Arranque con argv={sys.argv[1:]} action={action} params={params}")
    cfg = load_config()
    if not cfg["manifest_url"] and not cfg["reborn_manifest_url"] and action not in ("configure", "trakt_auth", "settings_menu"):
        cfg = configure_dialog(True) or cfg
    if action == "settings_menu":
        list_settings_menu(cfg)
    elif action == "configure":
        configure_dialog(False)
        close_handle(succeeded=False)
    elif action == "trakt_auth":
        authorize_trakt_dialog(cfg)
        close_handle(succeeded=False)
    elif action == "trakt_sync":
        if sync_trakt_database(cfg, True, True)[0]:
            invalidate_trakt_memory_cache()
        close_handle(succeeded=False)
    elif action == "section_menu":
        list_section_menu(cfg, params)
    elif action == "provider_catalogs":
        list_provider_catalogs(cfg, params)
    elif action == "genre_folder":
        list_genre_folder(cfg, params)
    elif action == "trakt_progress":
        list_trakt_progress(cfg, params)
    elif action == "progress_play":
        open_progress_show_play(cfg, params)
    elif action == "trakt_watchlist":
        list_trakt_watchlist(cfg, params)
    elif action == "trakt_lists":
        list_trakt_user_lists(cfg, params)
    elif action == "trakt_set_watched":
        if send_trakt_watched_state(cfg, str(params.get("watched") or "1") == "1", clean_val(params.get("media_id")), clean_val(params.get("media_type")), clean_val(params.get("title")), clean_val(params.get("season")), clean_val(params.get("episode")), False):
            invalidate_trakt_memory_cache()
        close_handle(succeeded=False)
    elif action == "trakt_reset_progress":
        reset_trakt_progress_state(cfg, clean_val(params.get("media_id")), clean_val(params.get("media_type")), clean_val(params.get("title")), clean_val(params.get("season")), clean_val(params.get("episode")), False)
        close_handle(succeeded=False)
    elif action == "reborn_genres":
        list_reborn_genres(cfg, params)
    elif action == "catalog":
        list_catalog_items(cfg, params)
    elif action == "search":
        search_catalogs(cfg, params)
    elif action == "seasons":
        list_series_seasons(cfg, params)
    elif action == "episodes":
        list_season_episodes(cfg, params)
    elif action == "play":
        play_media(cfg, params)
    else:
        want_refresh = (str(params.get("refresh") or "") == "1") and _should_allow_root_refresh(60.0)
        list_root_catalogs(cfg, force_refresh=want_refresh)


if __name__ == "__main__":
    main()