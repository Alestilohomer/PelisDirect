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
STREAM_EMPTY_TTL = 1800
WIDGET_MAX_ITEMS = 25
PROVIDER_COOLDOWN_SHORT_SEC = 1200       # 20 min (intentos 1-3)
PROVIDER_COOLDOWN_LONG_SEC = 3600        # 1 hora (a partir del 3.er intento fallido)
PROVIDER_COOLDOWN_ESCALATE_ATTEMPTS = 3
TRAKT_API_URL = "https://api.trakt.tv"
TRAKT_WATCH_THRESHOLD = 0.90
TRAKT_PROGRESS_MIN_THRESHOLD = 0.01
TRAKT_SEEK_JUMP_THRESHOLD = 0.015
TRAKT_AUTO_CHECK_SECONDS = 1800
TRAKT_FULL_SYNC_SECONDS = 86400
TRAKT_PAGE_LIMIT = 250
TRAKT_MAX_PAGES = 200
DEFAULT_TRAKT_CLIENT_ID = "GpkelFtGwC1LNyBZuQY6egILzJQg4h3uTdOKuubNOn4"

TMDB_PUBLIC_API_KEY = "8265bd1679663a7ea12ac168da84d2e8"

DATA_DIR = xbmcvfs.translatePath(f"special://profile/addon_data/{ADDON_ID}/")
CONFIG_PATH = os.path.join(DATA_DIR, "config.json")
MANIFEST_CACHE_PATH = os.path.join(DATA_DIR, "manifest_cache.json")
PROVIDER_HEALTH_PATH = os.path.join(DATA_DIR, "provider_health.json")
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
_SERIES_META_CACHE_MEM = None
_SERIES_META_CACHE_LOCK = threading.Lock()
_STREAMS_CACHE_MEM = None
_STREAMS_CACHE_LOCK = threading.Lock()
_TRAKT_DB_MEM = None
_TRAKT_SHOW_PROG_LOCK = threading.Lock()
_PROVIDER_HEALTH_MEM = None
_PROVIDER_HEALTH_LOCK = threading.Lock()


def log(msg, level=xbmc.LOGINFO):
    xbmc.log(f"[{ADDON_ID}] {msg}", level)


def diag(msg):
    xbmc.log(f"[{ADDON_ID}] [DIAG] {msg}", xbmc.LOGINFO)


def notify(title, message, icon=xbmcgui.NOTIFICATION_INFO):
    try:
        xbmcgui.Dialog().notification(title, message, icon)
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


def load_provider_health(force_reload=False):
    global _PROVIDER_HEALTH_MEM
    with _PROVIDER_HEALTH_LOCK:
        if not force_reload and isinstance(_PROVIDER_HEALTH_MEM, dict):
            return _PROVIDER_HEALTH_MEM
        if os.path.exists(PROVIDER_HEALTH_PATH):
            try:
                with open(PROVIDER_HEALTH_PATH, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    _PROVIDER_HEALTH_MEM = data
                    return _PROVIDER_HEALTH_MEM
            except Exception as exc:
                log(f"Error leyendo provider_health.json: {exc}", xbmc.LOGWARNING)
        _PROVIDER_HEALTH_MEM = {}
        return _PROVIDER_HEALTH_MEM


def save_provider_health(health_dict):
    global _PROVIDER_HEALTH_MEM
    with _PROVIDER_HEALTH_LOCK:
        clean = health_dict if isinstance(health_dict, dict) else {}
        _PROVIDER_HEALTH_MEM = clean
        _atomic_write_json(PROVIDER_HEALTH_PATH, clean)


def is_provider_in_cooldown(source_key, ignore_cooldown=False):
    if ignore_cooldown:
        return False, 0
    key = str(source_key or "pelis").strip().lower()
    health = load_provider_health(force_reload=True)
    entry = health.get(key) if isinstance(health.get(key), dict) else {}
    until_ts = float(entry.get("cooldown_until") or 0.0)
    now = time.time()
    if until_ts > now:
        rem = int(until_ts - now)
        return True, rem
    return False, 0


def record_provider_success(source_key):
    key = str(source_key or "pelis").strip().lower()
    health = dict(load_provider_health(force_reload=True))
    if key in health:
        prev = health.get(key) if isinstance(health.get(key), dict) else {}
        if int(prev.get("failed_attempts") or 0) > 0 or float(prev.get("cooldown_until") or 0.0) > 0.0:
            diag(f"Proveedor '{key}' recuperado; se limpia cooldown previo.")
        health.pop(key, None)
        save_provider_health(health)


def record_provider_failure(source_key, reason=""):
    key = str(source_key or "pelis").strip().lower()
    health = dict(load_provider_health(force_reload=True))
    entry = dict(health.get(key) if isinstance(health.get(key), dict) else {})
    attempts = int(entry.get("failed_attempts") or 0) + 1
    now = time.time()

    if attempts >= PROVIDER_COOLDOWN_ESCALATE_ATTEMPTS:
        cooldown_sec = PROVIDER_COOLDOWN_LONG_SEC
    else:
        cooldown_sec = PROVIDER_COOLDOWN_SHORT_SEC

    entry["failed_attempts"] = attempts
    entry["last_error"] = str(reason or "")[:200]
    entry["last_fail_ts"] = now
    entry["cooldown_sec"] = cooldown_sec
    entry["cooldown_until"] = now + cooldown_sec
    health[key] = entry
    save_provider_health(health)

    mins = int(round(cooldown_sec / 60.0))
    diag(
        f"Proveedor '{key}' fallo #{attempts} ({reason}) -> cooldown de {mins} min "
        f"({'modo 1h' if cooldown_sec >= PROVIDER_COOLDOWN_LONG_SEC else 'modo 20m'})"
    )
    return attempts, cooldown_sec


def _http_get_with_provider_health(url, source_key, timeout=TIMEOUT, ignore_cooldown=False):
    in_cd, rem_sec = is_provider_in_cooldown(source_key, ignore_cooldown=ignore_cooldown)
    if in_cd:
        diag(f"Saltando petición a '{source_key}' por cooldown activo ({rem_sec}s restantes): {url}")
        return None, True

    try:
        resp = requests.get(url, timeout=timeout)
        status = int(resp.status_code or 0)
        if status in (403, 429) or status >= 500:
            reason = f"HTTP {status}"
            record_provider_failure(source_key, reason=reason)
            resp.raise_for_status()
        resp.raise_for_status()
        record_provider_success(source_key)
        return resp, False
    except requests.HTTPError as exc:
        status = exc.response.status_code if exc.response is not None else 0
        if status not in (403, 429) and status < 500:
            record_provider_failure(source_key, reason=f"HTTP {status}")
        raise
    except Exception as exc:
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


def trigger_kodi_widgets_refresh(delay_ms=0, reload_skin=False):
    def _do_refresh():
        if delay_ms > 0:
            xbmc.sleep(int(delay_ms))
        try:
            win = xbmcgui.Window(10000)
            ts = str(int(time.time() * 1000))
            win.setProperty("Widgets.Reload", ts)
            win.setProperty("TMDbHelper.Widgets.Reload", ts)
            win.setProperty("PelisDirect.Widgets.Reload", ts)
        except Exception:
            pass
        if not xbmc.getCondVisibility("Window.IsVisible(videoosd) | Window.IsVisible(fullscreenvideo)"):
            try:
                xbmc.executebuiltin("Container.Refresh")
            except Exception:
                pass

    if delay_ms > 0:
        threading.Thread(target=_do_refresh, daemon=True).start()
    else:
        _do_refresh()


def invalidate_state_caches_and_refresh(delay_ms=0):
    global _TRAKT_DB_MEM
    with _TRAKT_SHOW_PROG_LOCK:
        _TRAKT_DB_MEM = None
    trigger_kodi_widgets_refresh(delay_ms=delay_ms, reload_skin=False)


def format_seconds_hhmmss(seconds_val):
    sec = max(0, int(round(float(seconds_val or 0.0))))
    hrs = sec // 3600
    mins = (sec % 3600) // 60
    rem_s = sec % 60
    return f"{hrs:02d}:{mins:02d}:{rem_s:02d}"


def build_art_dict(poster="", background="", clearlogo="", thumb=""):
    art = {}
    p = str(poster or "").strip()
    bg = str(background or "").strip()
    lg = str(clearlogo or "").strip()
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
            timeout=15,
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


def trakt_request_with_headers(method, path, cfg, params=None, payload=None, auth_required=True, notify_missing=True, timeout_sec=6.0):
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
            method=method.upper(),
            url=url,
            headers=headers,
            params=params,
            json=payload,
            timeout=timeout_sec,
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


def trakt_request(method, path, cfg, params=None, payload=None, auth_required=True, notify_missing=True, timeout_sec=6.0):
    parsed, _ = trakt_request_with_headers(
        method=method,
        path=path,
        cfg=cfg,
        params=params,
        payload=payload,
        auth_required=auth_required,
        notify_missing=notify_missing,
        timeout_sec=timeout_sec,
    )
    return parsed


def trakt_fetch_paginated(path, cfg, base_params=None, limit=TRAKT_PAGE_LIMIT, max_pages=TRAKT_MAX_PAGES, timeout_sec=8.0):
    all_items = []
    page = 1
    page_limit = max(1, int(limit or TRAKT_PAGE_LIMIT))

    while page <= max_pages:
        q_params = dict(base_params or {})
        q_params["page"] = str(page)
        q_params["limit"] = str(page_limit)

        data, r_headers = trakt_request_with_headers(
            "GET",
            path,
            cfg,
            params=q_params,
            auth_required=True,
            notify_missing=False,
            timeout_sec=timeout_sec,
        )

        if data is None:
            if page == 1:
                return None
            break

        if not isinstance(data, list) or len(data) == 0:
            break

        all_items.extend(data)

        total_pages_hdr = parse_int_safe(r_headers.get("x-pagination-page-count"), default=0)
        if total_pages_hdr > 0 and page >= total_pages_hdr:
            break
        if len(data) < page_limit:
            break

        page += 1

    diag(f"Paginación Trakt {path}: {len(all_items)} items totales en {page} página(s)")
    return all_items


def _empty_trakt_db():
    return {
        "last_check_ts": 0.0,
        "last_full_sync_ts": 0.0,
        "activities": {},
        "movies_count": 0,
        "shows_count": 0,
        "movie_imdb": [],
        "movie_tmdb": [],
        "show_watched": {},
        "season_watched": {},
        "episodes": [],
        "shows_progress": {},
        "playback": {},
    }


def _build_show_lookup_keys(media_id="", imdb_id="", tmdb_id="", title=""):
    keys = []
    clean_mid = clean_val(media_id)
    clean_imdb = clean_val(imdb_id)
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    clean_trakt = ""

    if clean_mid.startswith("tt"):
        clean_imdb = clean_imdb or clean_mid.split(":", 1)[0]
    elif clean_mid.startswith("tmdb:"):
        clean_tmdb = clean_tmdb or re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])
    elif clean_mid.startswith("trakt:"):
        clean_trakt = re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])

    if clean_imdb:
        keys.append(clean_imdb)
    if clean_tmdb:
        keys.append(f"tmdb:{clean_tmdb}")
    if clean_trakt:
        keys.append(f"trakt:{clean_trakt}")
    t_key = normalize_title_key(title)
    if t_key:
        keys.append(f"title:{t_key}")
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
        _atomic_write_json(TRAKT_DB_PATH, clean)


def _fetch_single_show_progress_remote(cfg, lookup_id):
    prog = trakt_request(
        "GET",
        f"/shows/{lookup_id}/progress/watched",
        cfg,
        auth_required=True,
        notify_missing=False,
        timeout_sec=4.0,
    )
    if not isinstance(prog, dict):
        return None
    seasons_watched = {}
    ep_list = []
    total_comp = 0
    for s in (prog.get("seasons") if isinstance(prog.get("seasons"), list) else []):
        if not isinstance(s, dict):
            continue
        sn = parse_int_safe(s.get("number"), default=0)
        if sn <= 0:
            continue
        s_comp = 0
        for e in (s.get("episodes") if isinstance(s.get("episodes"), list) else []):
            if isinstance(e, dict) and e.get("completed"):
                en = parse_int_safe(e.get("number"), default=0)
                if en > 0:
                    s_comp += 1
                    total_comp += 1
                    ep_list.append(f"{sn}:{en}")
        if s_comp > 0:
            seasons_watched[str(sn)] = s_comp
    return {
        "completed": max(parse_int_safe(prog.get("completed"), default=0), total_comp),
        "aired": parse_int_safe(prog.get("aired"), default=0),
        "seasons_watched": seasons_watched,
        "episodes": ep_list,
    }


def _apply_single_show_progress_to_db(db, keys, p_res):
    if not isinstance(p_res, dict) or not keys:
        return
    sp = dict(db.get("shows_progress") or {})
    sw = dict(db.get("show_watched") or {})
    sew = dict(db.get("season_watched") or {})
    eps_set = set(db.get("episodes") or [])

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

    db["shows_progress"] = sp
    db["show_watched"] = sw
    db["season_watched"] = sew
    db["episodes"] = sorted(eps_set)


def _merge_history_fallback_into_playback(cfg, pb_map, movie_imdb, movie_tmdb, episodes_set, prev_playback=None):
    merged_pb = dict(pb_map or {})
    prev_pb = prev_playback if isinstance(prev_playback, dict) else {}

    hist_movies = trakt_request(
        "GET",
        "/users/me/history/movies",
        cfg,
        params={"page": "1", "limit": "25"},
        auth_required=True,
        notify_missing=False,
        timeout_sec=4.0,
    )
    if isinstance(hist_movies, list):
        for entry in hist_movies:
            if not isinstance(entry, dict):
                continue
            m = entry.get("movie") if isinstance(entry.get("movie"), dict) else {}
            ids = m.get("ids") if isinstance(m.get("ids"), dict) else {}
            imdb = str(ids.get("imdb") or "").strip()
            tmdb = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
            if (imdb and imdb in movie_imdb) or (tmdb and tmdb in movie_tmdb):
                continue
            for k in ([imdb] if imdb else []) + ([f"tmdb:{tmdb}"] if tmdb else []):
                if k and k not in merged_pb and isinstance(prev_pb.get(k), dict):
                    pct_p = float(prev_pb[k].get("progress") or 0.0)
                    if 0.5 <= pct_p < 90.0:
                        merged_pb[k] = dict(prev_pb[k])

    hist_shows = trakt_request(
        "GET",
        "/users/me/history/shows",
        cfg,
        params={"page": "1", "limit": "25"},
        auth_required=True,
        notify_missing=False,
        timeout_sec=4.0,
    )
    if isinstance(hist_shows, list):
        for entry in hist_shows:
            if not isinstance(entry, dict):
                continue
            sh = entry.get("show") if isinstance(entry.get("show"), dict) else {}
            ep = entry.get("episode") if isinstance(entry.get("episode"), dict) else {}
            ids = sh.get("ids") if isinstance(sh.get("ids"), dict) else {}
            imdb = str(ids.get("imdb") or "").strip()
            tmdb = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
            sn = parse_int_safe(ep.get("season"), default=0)
            en = parse_int_safe(ep.get("number"), default=0)
            if sn <= 0 or en <= 0:
                continue
            cand_keys = ([f"{imdb}:{sn}:{en}"] if imdb else []) + ([f"tmdb:{tmdb}:{sn}:{en}"] if tmdb else [])
            if any(ck in episodes_set for ck in cand_keys):
                continue
            for k in cand_keys:
                if k and k not in merged_pb and isinstance(prev_pb.get(k), dict):
                    pct_p = float(prev_pb[k].get("progress") or 0.0)
                    if 0.5 <= pct_p < 90.0:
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

    movie_imdb = set()
    movie_tmdb = set()
    if isinstance(movies_data, list):
        for entry in movies_data:
            if not isinstance(entry, dict):
                continue
            m = entry.get("movie") if isinstance(entry.get("movie"), dict) else {}
            ids = m.get("ids") if isinstance(m.get("ids"), dict) else {}
            imdb = str(ids.get("imdb") or "").strip()
            tmdb = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
            if imdb:
                movie_imdb.add(imdb)
            if tmdb:
                movie_tmdb.add(tmdb)

    show_watched = {}
    season_watched = {}
    episodes_set = set()
    show_lookup_targets = []

    if isinstance(shows_data, list):
        for entry in shows_data:
            if not isinstance(entry, dict):
                continue
            sh = entry.get("show") if isinstance(entry.get("show"), dict) else {}
            ids = sh.get("ids") if isinstance(sh.get("ids"), dict) else {}
            imdb = str(ids.get("imdb") or "").strip()
            tmdb = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
            trakt_id = str(ids.get("trakt") or "").strip()
            sh_title = str(sh.get("title") or "").strip()

            base_keys = _build_show_lookup_keys(
                imdb_id=imdb,
                tmdb_id=tmdb,
                media_id=f"trakt:{trakt_id}" if trakt_id else "",
                title=sh_title,
            )
            seasons = entry.get("seasons") if isinstance(entry.get("seasons"), list) else []
            total_watched_regular = 0
            for s in seasons:
                if not isinstance(s, dict):
                    continue
                s_num = parse_int_safe(s.get("number"), default=0)
                eps = s.get("episodes") if isinstance(s.get("episodes"), list) else []
                ep_count_in_season = 0
                for e in eps:
                    e_num = parse_int_safe(e.get("number") if isinstance(e, dict) else e, default=0)
                    if s_num > 0 and e_num > 0:
                        ep_count_in_season += 1
                        total_watched_regular += 1
                        for bk in base_keys:
                            episodes_set.add(f"{bk}:{s_num}:{e_num}")
                if s_num > 0 and ep_count_in_season > 0:
                    for bk in base_keys:
                        season_watched[f"{bk}:{s_num}"] = max(
                            season_watched.get(f"{bk}:{s_num}", 0),
                            ep_count_in_season,
                        )
            for bk in base_keys:
                show_watched[bk] = max(show_watched.get(bk, 0), total_watched_regular)

            lookup_id = imdb or (f"tmdb:{tmdb}" if tmdb else "") or trakt_id
            if lookup_id and base_keys:
                show_lookup_targets.append((lookup_id, base_keys))

    shows_progress = {}
    if show_lookup_targets:
        total_t = len(show_lookup_targets)
        done_t = 0
        with ThreadPoolExecutor(max_workers=min(6, total_t)) as pool:
            fut_map = {
                pool.submit(_fetch_single_show_progress_remote, cfg, lid): bks
                for lid, bks in show_lookup_targets
            }
            for fut in as_completed(fut_map):
                done_t += 1
                if progress is not None:
                    pct = 55 + int((done_t / max(total_t, 1)) * 40)
                    progress.update(min(96, pct), f"Sincronizando episodios ({done_t}/{total_t})...")
                bks = fut_map[fut]
                try:
                    p_res = fut.result()
                    if isinstance(p_res, dict):
                        for bk in bks:
                            shows_progress[bk] = p_res
                        comp_val = int(p_res.get("completed") or 0)
                        if comp_val > 0:
                            for bk in bks:
                                show_watched[bk] = max(show_watched.get(bk, 0), comp_val)
                        for sn_s, cnt_v in (p_res.get("seasons_watched") or {}).items():
                            for bk in bks:
                                season_watched[f"{bk}:{sn_s}"] = max(
                                    season_watched.get(f"{bk}:{sn_s}", 0),
                                    int(cnt_v or 0),
                                )
                        for ep_k in (p_res.get("episodes") or []):
                            for bk in bks:
                                episodes_set.add(f"{bk}:{ep_k}")
                except Exception:
                    pass

    pb_map = {}
    skipped_watched_pb = 0
    if isinstance(pb_data, list):
        for entry in pb_data:
            if not isinstance(entry, dict):
                continue
            pct = float(entry.get("progress") or 0.0)
            pb_id = entry.get("id")
            if pct <= 0.0 or pct >= 90.0:
                continue
            itype = str(entry.get("type") or "movie").strip().lower()
            if itype == "episode":
                show = entry.get("show") if isinstance(entry.get("show"), dict) else {}
                ep = entry.get("episode") if isinstance(entry.get("episode"), dict) else {}
                ids = show.get("ids") if isinstance(show.get("ids"), dict) else {}
                s_num = int(ep.get("season") or 0)
                e_num = int(ep.get("number") or 0)
                if s_num > 0 and e_num > 0:
                    imdb = str(ids.get("imdb") or "").strip()
                    tmdb = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
                    cand_ep = ([f"{imdb}:{s_num}:{e_num}"] if imdb else []) + ([f"tmdb:{tmdb}:{s_num}:{e_num}"] if tmdb else [])
                    if any(ck in episodes_set for ck in cand_ep):
                        skipped_watched_pb += 1
                        continue
                    rec = {"progress": pct, "playback_id": pb_id}
                    if imdb:
                        pb_map[f"{imdb}:{s_num}:{e_num}"] = rec
                    if tmdb:
                        pb_map[f"tmdb:{tmdb}:{s_num}:{e_num}"] = rec
            else:
                movie = entry.get("movie") if isinstance(entry.get("movie"), dict) else {}
                ids = movie.get("ids") if isinstance(movie.get("ids"), dict) else {}
                imdb = str(ids.get("imdb") or "").strip()
                tmdb = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
                if (imdb and imdb in movie_imdb) or (tmdb and tmdb in movie_tmdb):
                    skipped_watched_pb += 1
                    continue
                rec = {"progress": pct, "playback_id": pb_id}
                if imdb:
                    pb_map[imdb] = rec
                if tmdb:
                    pb_map[f"tmdb:{tmdb}"] = rec

    pb_map = _merge_history_fallback_into_playback(
        cfg,
        pb_map=pb_map,
        movie_imdb=movie_imdb,
        movie_tmdb=movie_tmdb,
        episodes_set=episodes_set,
        prev_playback=prev_playback,
    )

    movies_cnt = len(movies_data) if isinstance(movies_data, list) else 0
    shows_cnt = len(shows_data) if isinstance(shows_data, list) else 0
    now_ts = time.time()
    total_ms = int((now_ts - t_start) * 1000)
    diag(
        f"sync_trakt_database completado en {total_ms} ms | movies_list={movies_cnt} (imdb={len(movie_imdb)}, tmdb={len(movie_tmdb)}) | "
        f"shows_list={shows_cnt} | episodes_keys={len(episodes_set)} | playback={len(pb_map)} | omitidos_vistos={skipped_watched_pb}"
    )

    db_obj = {
        "last_check_ts": now_ts,
        "last_full_sync_ts": now_ts,
        "activities": acts if isinstance(acts, dict) else {},
        "movies_count": movies_cnt,
        "shows_count": shows_cnt,
        "movie_imdb": sorted(movie_imdb),
        "movie_tmdb": sorted(movie_tmdb),
        "show_watched": show_watched,
        "season_watched": season_watched,
        "episodes": sorted(episodes_set),
        "shows_progress": shows_progress,
        "playback": pb_map,
    }
    _save_trakt_db_disk(db_obj)

    if progress is not None:
        try:
            progress.update(100, "Sincronización completada.")
            progress.close()
        except Exception:
            pass

    if notify_result:
        notify(
            "Trakt sincronizado",
            f"{movies_cnt} películas y {shows_cnt} series sincronizadas",
            xbmcgui.NOTIFICATION_INFO,
        )
    return True, movies_cnt, shows_cnt


def sync_trakt_database(cfg, show_progress=False, notify_result=False):
    if not get_trakt_access_token(cfg, notify_missing=notify_result):
        return False, 0, 0

    os.makedirs(DATA_DIR, exist_ok=True)
    lock_fd = None
    acquired = False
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
            m_c = int(db_done.get("movies_count") or 0)
            s_c = int(db_done.get("shows_count") or 0)
            if notify_result:
                notify(
                    "Trakt sincronizado",
                    f"{m_c} películas y {s_c} series sincronizadas",
                    xbmcgui.NOTIFICATION_INFO,
                )
            return True, m_c, s_c

        return _run_trakt_sync_core(cfg, show_progress=show_progress, notify_result=notify_result)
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


def ensure_trakt_db_fresh(cfg, show_progress=False, notify_result=False, force_full=False):
    if not get_trakt_access_token(cfg, notify_missing=notify_result):
        return False

    db = _load_trakt_db_disk(force_reload=True)
    now = time.time()
    has_data = bool(db.get("movie_imdb") or db.get("movie_tmdb") or db.get("show_watched") or db.get("last_check_ts", 0) > 0)
    last_full = float(db.get("last_full_sync_ts") or db.get("last_check_ts") or 0.0)
    full_expired = (now - last_full) >= TRAKT_FULL_SYNC_SECONDS

    if force_full or not has_data or full_expired:
        ok, _, _ = sync_trakt_database(cfg, show_progress=show_progress, notify_result=notify_result)
        return ok

    if (now - float(db.get("last_check_ts") or 0.0)) < TRAKT_AUTO_CHECK_SECONDS:
        if notify_result:
            notify(
                "Trakt sincronizado",
                f"{int(db.get('movies_count') or 0)} películas y {int(db.get('shows_count') or 0)} series",
                xbmcgui.NOTIFICATION_INFO,
            )
        return True

    acts = trakt_request("GET", "/sync/last_activities", cfg, auth_required=True, notify_missing=False, timeout_sec=5.0)
    db = _load_trakt_db_disk(force_reload=True)
    db["last_check_ts"] = now
    if isinstance(acts, dict) and acts != (db.get("activities") or {}):
        _save_trakt_db_disk(db)
        ok, _, _ = sync_trakt_database(cfg, show_progress=show_progress, notify_result=notify_result)
        return ok

    _save_trakt_db_disk(db)
    if notify_result:
        notify(
            "Trakt sincronizado",
            f"{int(db.get('movies_count') or 0)} películas y {int(db.get('shows_count') or 0)} series",
            xbmcgui.NOTIFICATION_INFO,
        )
    return True


def _get_trakt_show_progress_detail(cfg, media_id="", imdb_id="", tmdb_id="", title=""):
    ensure_trakt_db_fresh(cfg, show_progress=False, notify_result=False, force_full=False)
    db = _load_trakt_db_disk()
    keys = _build_show_lookup_keys(media_id=media_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=title)
    sp = db.get("shows_progress") if isinstance(db.get("shows_progress"), dict) else {}
    for k in keys:
        if isinstance(sp.get(k), dict):
            rec = sp[k]
            sw = {}
            for sk, sv in (rec.get("seasons_watched") or {}).items():
                sn_i = parse_int_safe(sk, default=0)
                if sn_i > 0:
                    sw[sn_i] = int(sv or 0)
            return {
                "completed": int(rec.get("completed") or 0),
                "aired": int(rec.get("aired") or 0),
                "seasons_watched": sw,
                "episodes": set(rec.get("episodes") or []),
            }
    return {"completed": 0, "aired": 0, "seasons_watched": {}, "episodes": set()}


def get_trakt_watched_sets(cfg):
    ensure_trakt_db_fresh(cfg, show_progress=False, notify_result=False, force_full=False)
    db = _load_trakt_db_disk()
    return {
        "movie_imdb": set(db.get("movie_imdb") or []),
        "movie_tmdb": set(db.get("movie_tmdb") or []),
        "show_watched": db.get("show_watched") if isinstance(db.get("show_watched"), dict) else {},
        "season_watched": db.get("season_watched") if isinstance(db.get("season_watched"), dict) else {},
        "episodes": set(db.get("episodes") or []),
    }


def _count_episodes_from_sets_for_show(episodes_set, keys, season=0):
    s_target = int(season or 0)
    matched_eps = set()
    for k in keys:
        prefix = f"{k}:"
        for ek in episodes_set:
            if str(ek).startswith(prefix):
                rest = str(ek)[len(prefix):]
                parts = rest.split(":")
                if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
                    sn = int(parts[0])
                    en = int(parts[1])
                    if sn > 0 and en > 0:
                        if s_target <= 0 or sn == s_target:
                            matched_eps.add((sn, en))
    return len(matched_eps)


def get_show_watched_count(cfg, media_id="", imdb_id="", tmdb_id="", title=""):
    watched = get_trakt_watched_sets(cfg)
    keys = _build_show_lookup_keys(media_id=media_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=title)
    best_w = 0
    for k in keys:
        w = int(watched["show_watched"].get(k) or 0)
        if w > best_w:
            best_w = w
    eps_cnt = _count_episodes_from_sets_for_show(watched["episodes"], keys, season=0)
    if eps_cnt > best_w:
        best_w = eps_cnt
    if best_w > 0:
        return best_w
    detail = _get_trakt_show_progress_detail(cfg, media_id=media_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=title)
    return max(int(detail.get("completed") or 0), len(detail.get("episodes") or set()))


def get_season_watched_count(cfg, media_id="", imdb_id="", tmdb_id="", title="", season=0):
    s_num = int(season or 0)
    if s_num <= 0:
        return 0
    watched = get_trakt_watched_sets(cfg)
    keys = _build_show_lookup_keys(media_id=media_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=title)
    best_cnt = 0
    for k in keys:
        cnt = int(watched["season_watched"].get(f"{k}:{s_num}") or 0)
        if cnt > best_cnt:
            best_cnt = cnt
    eps_in_season = _count_episodes_from_sets_for_show(watched["episodes"], keys, season=s_num)
    if eps_in_season > best_cnt:
        best_cnt = eps_in_season
    if best_cnt > 0:
        return best_cnt
    detail = _get_trakt_show_progress_detail(cfg, media_id=media_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=title)
    s_from_detail = sum(
        1 for ep_k in (detail.get("episodes") or set())
        if str(ep_k).startswith(f"{s_num}:")
    )
    return max(int((detail.get("seasons_watched") or {}).get(s_num) or 0), s_from_detail)


def is_item_watched_in_trakt(
    cfg,
    media_id="",
    imdb_id="",
    tmdb_id="",
    title="",
    is_series=False,
    season=0,
    episode=0,
    total_episodes=0,
):
    watched = get_trakt_watched_sets(cfg)
    clean_mid = clean_val(media_id)
    clean_imdb = clean_val(imdb_id)
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))

    if clean_mid.startswith("tt"):
        clean_imdb = clean_imdb or clean_mid.split(":", 1)[0]
    elif clean_mid.startswith("tmdb:"):
        clean_tmdb = clean_tmdb or re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])

    if not is_series:
        if clean_imdb and clean_imdb in watched["movie_imdb"]:
            return True
        if clean_tmdb and clean_tmdb in watched["movie_tmdb"]:
            return True
        return False

    s_num = int(season or 0)
    e_num = int(episode or 0)
    keys = _build_show_lookup_keys(media_id=media_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=title)

    if s_num > 0 and e_num > 0:
        for k in keys:
            if f"{k}:{s_num}:{e_num}" in watched["episodes"]:
                return True
        detail = _get_trakt_show_progress_detail(cfg, media_id=media_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=title)
        return f"{s_num}:{e_num}" in (detail.get("episodes") or set())

    if s_num > 0 and e_num <= 0:
        w_cnt = get_season_watched_count(
            cfg,
            media_id=media_id,
            imdb_id=imdb_id,
            tmdb_id=tmdb_id,
            title=title,
            season=s_num,
        )
        tot = int(total_episodes or 0)
        return (w_cnt > 0 and tot > 0 and w_cnt >= tot)

    w_show = get_show_watched_count(
        cfg,
        media_id=media_id,
        imdb_id=imdb_id,
        tmdb_id=tmdb_id,
        title=title,
    )
    tot = int(total_episodes or 0)
    return (w_show > 0 and tot > 0 and w_show >= tot)


def get_trakt_playback_map(cfg):
    ensure_trakt_db_fresh(cfg, show_progress=False, notify_result=False, force_full=False)
    db = _load_trakt_db_disk()
    return db.get("playback") if isinstance(db.get("playback"), dict) else {}


def _has_any_show_playback_progress(pb_map, imdb_id="", tmdb_id="", media_id=""):
    if not isinstance(pb_map, dict) or not pb_map:
        return False
    clean_mid = clean_val(media_id)
    clean_imdb = clean_val(imdb_id)
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    if clean_mid.startswith("tt"):
        clean_imdb = clean_imdb or clean_mid.split(":", 1)[0]
    elif clean_mid.startswith("tmdb:"):
        clean_tmdb = clean_tmdb or re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])

    prefixes = []
    if clean_imdb:
        prefixes.append(f"{clean_imdb}:")
    if clean_tmdb:
        prefixes.append(f"tmdb:{clean_tmdb}:")
    if not prefixes:
        return False

    for k, rec in pb_map.items():
        if isinstance(rec, dict) and 0.5 <= float(rec.get("progress") or 0.0) < 90.0:
            if any(str(k).startswith(p) for p in prefixes):
                return True
    return False


def get_trakt_resume_info(cfg, media_id="", imdb_id="", tmdb_id="", is_series=False, season=0, episode=0, duration_sec=0):
    pb_map = get_trakt_playback_map(cfg)
    clean_mid = clean_val(media_id)
    clean_imdb = clean_val(imdb_id)
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))

    if clean_mid.startswith("tt"):
        clean_imdb = clean_imdb or clean_mid.split(":", 1)[0]
    elif clean_mid.startswith("tmdb:"):
        clean_tmdb = clean_tmdb or re.sub(r"\D", "", clean_mid.split(":", 1)[1].split(":", 1)[0])

    keys = []
    if is_series and int(season or 0) > 0 and int(episode or 0) > 0:
        s_num = int(season)
        e_num = int(episode)
        if clean_imdb:
            keys.append(f"{clean_imdb}:{s_num}:{e_num}")
        if clean_tmdb:
            keys.append(f"tmdb:{clean_tmdb}:{s_num}:{e_num}")
    else:
        if clean_imdb:
            keys.append(clean_imdb)
        if clean_tmdb:
            keys.append(f"tmdb:{clean_tmdb}")

    stale_keys = []
    matched = None
    for k in keys:
        rec = pb_map.get(k)
        if isinstance(rec, dict):
            pct = float(rec.get("progress") or 0.0)
            if pct >= 90.0:
                stale_keys.append(k)
                continue
            if 0.5 <= pct < 90.0 and matched is None:
                eff_total = float(duration_sec or 5400)
                resume_sec = (pct / 100.0) * eff_total
                matched = {
                    "progress": pct,
                    "resume_sec": resume_sec,
                    "total_sec": eff_total,
                    "playback_id": rec.get("playback_id"),
                }

    if stale_keys:
        db = _load_trakt_db_disk(force_reload=True)
        pb_disk = dict(db.get("playback") or {})
        for sk in stale_keys:
            pb_disk.pop(sk, None)
        db["playback"] = pb_disk
        _save_trakt_db_disk(db)

    return matched


def _resolve_ids_for_trakt(info, media_id="", title=""):
    ids = dict(info.get("ids") or {})
    clean_title = str(info.get("title") or title or "").strip()
    if not ids:
        return ids, clean_title

    if "tmdb" not in ids and ids.get("imdb"):
        resolved_tmdb = resolve_tmdb_id_from_imdb(ids["imdb"], is_series=bool(info.get("is_series")))
        if resolved_tmdb and re.sub(r"\D", "", str(resolved_tmdb)):
            ids["tmdb"] = int(re.sub(r"\D", "", str(resolved_tmdb)))
    elif "imdb" not in ids and ids.get("tmdb"):
        resolved_imdb, resolved_title, _ = resolve_metadata_from_tmdb_id(ids["tmdb"], is_series=bool(info.get("is_series")))
        if resolved_imdb and str(resolved_imdb).startswith("tt"):
            ids["imdb"] = str(resolved_imdb).strip()
        if not clean_title and resolved_title:
            clean_title = str(resolved_title).strip()

    return ids, clean_title


def _build_scrobble_payload(info, ids, clean_title, pct):
    if info["is_series"]:
        if info["season"] <= 0 or info["episode"] <= 0:
            return None
        show_obj = {"ids": ids}
        if clean_title:
            show_obj["title"] = clean_title
        return {
            "show": show_obj,
            "episode": {"season": info["season"], "number": info["episode"]},
            "progress": pct,
        }
    movie_obj = {"ids": ids}
    if clean_title:
        movie_obj["title"] = clean_title
    return {
        "movie": movie_obj,
        "progress": pct,
    }


def send_trakt_scrobble_action(action_name, cfg, progress_pct=1.0, media_id="", media_type="movie", title="", season="", episode="", background=True):
    act = str(action_name or "").strip().lower()
    if act not in ("start", "pause", "stop"):
        return False

    def _run():
        info = parse_media_identifiers(media_id=media_id, media_type=media_type, title=title, season=season, episode=episode)
        ids, clean_title = _resolve_ids_for_trakt(info, media_id=media_id, title=title)
        if not ids:
            return False
        pct = max(0.0, min(100.0, round(float(progress_pct or 0.0), 2)))
        body = _build_scrobble_payload(info, ids, clean_title, pct)
        if not body:
            return False
        res, _ = trakt_request_with_headers(
            "POST",
            f"/scrobble/{act}",
            cfg,
            payload=body,
            auth_required=True,
            notify_missing=False,
            timeout_sec=4.0,
        )
        return res is not None

    if background:
        threading.Thread(target=_run, daemon=True).start()
        return True
    return _run()


def send_trakt_playback_progress(cfg, progress_pct, media_id="", media_type="movie", title="", season="", episode=""):
    info = parse_media_identifiers(media_id=media_id, media_type=media_type, title=title, season=season, episode=episode)
    ids, _ = _resolve_ids_for_trakt(info, media_id=media_id, title=title)
    if not ids:
        return False

    clamped = max(1.0, min(89.9, round(float(progress_pct), 2)))

    db = _load_trakt_db_disk(force_reload=True)
    pb = dict(db.get("playback") or {})
    rec = {"progress": clamped, "playback_id": None}
    if info["is_series"]:
        if ids.get("imdb"):
            pb[f"{ids['imdb']}:{info['season']}:{info['episode']}"] = rec
        if ids.get("tmdb"):
            pb[f"tmdb:{ids['tmdb']}:{info['season']}:{info['episode']}"] = rec
    else:
        if ids.get("imdb"):
            pb[ids["imdb"]] = rec
        if ids.get("tmdb"):
            pb[f"tmdb:{ids['tmdb']}"] = rec
    db["playback"] = pb
    db["last_check_ts"] = time.time()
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

    s_num = parse_int_safe(season, default=0)
    e_num = parse_int_safe(episode, default=0)
    candidate_keys = []
    if is_series and s_num > 0 and e_num > 0:
        if clean_imdb:
            candidate_keys.append(f"{clean_imdb}:{s_num}:{e_num}")
        if clean_tmdb:
            candidate_keys.append(f"tmdb:{clean_tmdb}:{s_num}:{e_num}")
    else:
        if clean_imdb:
            candidate_keys.append(clean_imdb)
        if clean_tmdb:
            candidate_keys.append(f"tmdb:{clean_tmdb}")

    pb_ids_to_delete = set()
    for ck in candidate_keys:
        rec = pb.pop(ck, None)
        if isinstance(rec, dict) and rec.get("playback_id") not in (None, ""):
            pb_ids_to_delete.add(str(rec.get("playback_id")).strip())

    db["playback"] = pb
    db["last_check_ts"] = time.time()
    _save_trakt_db_disk(db)

    if delete_remote:
        target_title_key = normalize_title_key(title)
        remote_pb = trakt_request("GET", "/sync/playback", cfg, auth_required=True, notify_missing=False, timeout_sec=5.0)
        if isinstance(remote_pb, list):
            for entry in remote_pb:
                if not isinstance(entry, dict):
                    continue
                pb_id_val = entry.get("id")
                if pb_id_val in (None, ""):
                    continue
                etype = str(entry.get("type") or "movie").strip().lower()
                if is_series and etype == "episode":
                    sh = entry.get("show") if isinstance(entry.get("show"), dict) else {}
                    ep = entry.get("episode") if isinstance(entry.get("episode"), dict) else {}
                    ids = sh.get("ids") if isinstance(sh.get("ids"), dict) else {}
                    r_imdb = str(ids.get("imdb") or "").strip()
                    r_tmdb = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
                    if parse_int_safe(ep.get("season"), 0) == s_num and parse_int_safe(ep.get("number"), 0) == e_num:
                        if (clean_imdb and r_imdb == clean_imdb) or (clean_tmdb and r_tmdb == clean_tmdb):
                            pb_ids_to_delete.add(str(pb_id_val).strip())
                elif (not is_series) and etype != "episode":
                    mv = entry.get("movie") if isinstance(entry.get("movie"), dict) else {}
                    ids = mv.get("ids") if isinstance(mv.get("ids"), dict) else {}
                    r_imdb = str(ids.get("imdb") or "").strip()
                    r_tmdb = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
                    r_title_key = normalize_title_key(mv.get("title") or "")
                    if (
                        (clean_imdb and r_imdb == clean_imdb)
                        or (clean_tmdb and r_tmdb == clean_tmdb)
                        or (target_title_key and r_title_key and r_title_key == target_title_key)
                    ):
                        pb_ids_to_delete.add(str(pb_id_val).strip())

        diag(f"clear_trakt_playback delete_remote ids={sorted(pb_ids_to_delete)} imdb={clean_imdb} tmdb={clean_tmdb}")
        for pb_id_str in sorted(pb_ids_to_delete):
            trakt_request_with_headers(
                "DELETE",
                f"/sync/playback/{pb_id_str}",
                cfg,
                auth_required=True,
                notify_missing=False,
                timeout_sec=5.0,
            )


def reset_trakt_progress_state(cfg, media_id="", media_type="movie", title="", season="", episode="", silent=False):
    info = parse_media_identifiers(media_id=media_id, media_type=media_type, title=title, season=season, episode=episode)
    ids, clean_title = _resolve_ids_for_trakt(info, media_id=media_id, title=title)
    if not ids:
        if not silent:
            notify(ADDON_NAME, "Sin ID válido para restablecer progreso", xbmcgui.NOTIFICATION_WARNING)
        return False

    clear_trakt_playback_if_present(
        cfg,
        media_id=media_id,
        imdb_id=str(ids.get("imdb") or ""),
        tmdb_id=str(ids.get("tmdb") or ""),
        is_series=bool(info.get("is_series")),
        season=info.get("season") or season,
        episode=info.get("episode") or episode,
        delete_remote=True,
        title=clean_title or title,
    )
    if not silent:
        lbl = clean_title or title or media_id
        notify(ADDON_NAME, f"Progreso restablecido: {lbl}", xbmcgui.NOTIFICATION_INFO)
    return True


def authorize_trakt_dialog(cfg):
    client_id = get_effective_trakt_client_id(cfg)
    client_secret = str((cfg or {}).get("trakt_client_secret") or "").strip()

    try:
        resp = requests.post(
            f"{TRAKT_API_URL}/oauth/device/code",
            json={"client_id": client_id},
            headers={"Content-Type": "application/json", "trakt-api-version": "2", "trakt-api-key": client_id},
            timeout=15,
        )
        resp.raise_for_status()
        code_data = resp.json()
    except Exception as exc:
        log(f"Error solicitando código de Trakt: {exc}", xbmc.LOGERROR)
        notify(ADDON_NAME, "No se pudo solicitar el código de Trakt", xbmcgui.NOTIFICATION_ERROR)
        return

    device_code = str(code_data.get("device_code") or "").strip()
    user_code = str(code_data.get("user_code") or "").strip()
    verification_url = str(code_data.get("verification_url") or "https://trakt.tv/activate").strip()
    interval = max(2, int(code_data.get("interval") or 5))
    expires_in = int(code_data.get("expires_in") or 300)

    if not device_code or not user_code:
        notify(ADDON_NAME, "Respuesta inválida de Trakt", xbmcgui.NOTIFICATION_ERROR)
        return

    progress = xbmcgui.DialogProgress()
    progress.create("Autorizando Trakt", f"Web: {verification_url}\nPIN: {user_code}")

    deadline = time.time() + min(expires_in, 300)
    authorized = False

    while time.time() < deadline:
        if progress.iscanceled():
            break
        remaining = max(0, int(deadline - time.time()))
        total_w = max(1, min(expires_in, 300))
        pct = max(0, min(100, int(((total_w - remaining) / total_w) * 100)))
        progress.update(pct, f"Entra en: {verification_url}\nIntroduce este PIN: [B]{user_code}[/B]")

        xbmc.sleep(interval * 1000)

        token_body = {
            "code": device_code,
            "client_id": client_id,
        }
        if client_secret:
            token_body["client_secret"] = client_secret

        try:
            tok_resp = requests.post(
                f"{TRAKT_API_URL}/oauth/device/token",
                json=token_body,
                headers={"Content-Type": "application/json", "trakt-api-version": "2", "trakt-api-key": client_id},
                timeout=15,
            )
            if tok_resp.status_code == 200:
                token_json = tok_resp.json()
                if isinstance(token_json, dict) and token_json.get("access_token"):
                    token_json["created_at"] = time.time()
                    save_trakt_auth(token_json)
                    authorized = True
                    break
            elif tok_resp.status_code == 400:
                continue
            elif tok_resp.status_code in (409, 410, 418):
                break
        except Exception as exc:
            log(f"Error consultando token de Trakt: {exc}", xbmc.LOGWARNING)

    try:
        progress.close()
    except Exception:
        pass

    if authorized:
        ok_s, _, _ = sync_trakt_database(cfg, show_progress=True, notify_result=True)
        if ok_s:
            invalidate_state_caches_and_refresh(delay_ms=300)
    else:
        notify(ADDON_NAME, "Autorización de Trakt cancelada o caducada", xbmcgui.NOTIFICATION_WARNING)


def parse_media_identifiers(media_id="", media_type="movie", title="", season="", episode=""):
    clean_id = clean_val(media_id)
    mtype = str(media_type or "movie").strip().lower()
    s_num = int(season) if str(season or "").isdigit() and int(season) > 0 else 0
    e_num = int(episode) if str(episode or "").isdigit() and int(episode) > 0 else 0

    parts = clean_id.split(":")
    base_id = parts[0] if parts else ""
    if base_id in ("tmdb", "trakt") and len(parts) >= 2:
        prefix_id = f"{parts[0]}:{parts[1]}"
        if len(parts) >= 4 and parts[2].isdigit() and parts[3].isdigit():
            mtype = "series"
            if s_num <= 0:
                s_num = int(parts[2])
            if e_num <= 0:
                e_num = int(parts[3])
        elif len(parts) == 3 and parts[2].isdigit():
            mtype = "series"
            if s_num <= 0:
                s_num = int(parts[2])
    else:
        prefix_id = base_id
        if len(parts) >= 3 and parts[1].isdigit() and parts[2].isdigit():
            mtype = "series"
            if s_num <= 0:
                s_num = int(parts[1])
            if e_num <= 0:
                e_num = int(parts[2])
        elif len(parts) == 2 and parts[1].isdigit():
            mtype = "series"
            if s_num <= 0:
                s_num = int(parts[1])

    ids = {}
    if prefix_id.startswith("tt"):
        ids["imdb"] = prefix_id
    elif prefix_id.startswith("tmdb:"):
        num = re.sub(r"\D", "", prefix_id.split(":", 1)[1])
        if num:
            ids["tmdb"] = int(num)
    elif prefix_id.startswith("trakt:"):
        num = re.sub(r"\D", "", prefix_id.split(":", 1)[1])
        if num:
            ids["trakt"] = int(num)
    elif clean_id.startswith("tt"):
        ids["imdb"] = clean_id
    elif clean_id.isdigit():
        ids["tmdb"] = int(clean_id)

    is_series = (mtype in ("series", "tv", "show", "season", "episode", "anime.series")) or (s_num > 0)
    clean_title = re.sub(r"\s*\(\d+x\d+.*\)$", "", str(title or "")).strip()

    return {
        "is_series": is_series,
        "ids": ids,
        "title": clean_title,
        "season": s_num,
        "episode": e_num,
    }


def _get_cached_aired_episodes_for_show(ids, title="", season_filter=0):
    imdb = str((ids or {}).get("imdb") or "").strip()
    tmdb = re.sub(r"\D", "", str((ids or {}).get("tmdb") or ""))
    t_key = normalize_title_key(title)
    meta_cache = load_series_meta_cache()
    if not isinstance(meta_cache, dict):
        return {}

    matched_meta = None
    for _, entry in meta_cache.items():
        if not isinstance(entry, dict) or not isinstance(entry.get("meta"), dict):
            continue
        m = entry["meta"]
        m_imdb = extract_imdb_id(m)
        m_tmdb = extract_tmdb_id(m)
        m_tkey = normalize_title_key(m.get("name") or m.get("title") or "")
        if (imdb and m_imdb == imdb) or (tmdb and m_tmdb == tmdb) or (t_key and m_tkey and m_tkey == t_key):
            matched_meta = m
            break

    if not isinstance(matched_meta, dict):
        return {}

    by_season = {}
    for v in (matched_meta.get("videos") if isinstance(matched_meta.get("videos"), list) else []):
        if not isinstance(v, dict):
            continue
        sn = parse_int_safe(v.get("season"), default=0)
        en = parse_int_safe(v.get("episode"), default=0)
        if sn <= 0 or en <= 0:
            continue
        if season_filter > 0 and sn != season_filter:
            continue
        rel_d = str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip()
        if not is_aired_date(rel_d, require_valid_date=False):
            continue
        by_season.setdefault(sn, set()).add(en)
    return by_season


def build_trakt_sync_payload(media_id="", media_type="movie", title="", season="", episode="", aired_by_season=None):
    info = parse_media_identifiers(media_id=media_id, media_type=media_type, title=title, season=season, episode=episode)
    ids = info["ids"]
    if not ids:
        return None

    if info["is_series"]:
        show_obj = {"ids": ids}
        if info["title"]:
            show_obj["title"] = info["title"]
        if info["season"] > 0 and info["episode"] > 0:
            show_obj["seasons"] = [{
                "number": info["season"],
                "episodes": [{"number": info["episode"]}],
            }]
        elif info["season"] > 0:
            ep_nums = sorted((aired_by_season or {}).get(info["season"]) or set())
            if ep_nums:
                show_obj["seasons"] = [{
                    "number": info["season"],
                    "episodes": [{"number": en} for en in ep_nums],
                }]
            else:
                show_obj["seasons"] = [{"number": info["season"]}]
        elif isinstance(aired_by_season, dict) and aired_by_season:
            seasons_payload = []
            for sn in sorted(aired_by_season.keys()):
                ep_nums = sorted(aired_by_season[sn])
                if ep_nums:
                    seasons_payload.append({
                        "number": sn,
                        "episodes": [{"number": en} for en in ep_nums],
                    })
            if seasons_payload:
                show_obj["seasons"] = seasons_payload
        return {"shows": [show_obj]}

    movie_obj = {"ids": ids}
    if info["title"]:
        movie_obj["title"] = info["title"]
    return {"movies": [movie_obj]}


def _update_local_db_after_watched(mark_watched, media_id="", media_type="movie", title="", season="", episode="", aired_by_season=None):
    info = parse_media_identifiers(media_id=media_id, media_type=media_type, title=title, season=season, episode=episode)
    ids = info["ids"]
    if not ids:
        return
    db = _load_trakt_db_disk()
    imdb = str(ids.get("imdb") or "").strip()
    tmdb = re.sub(r"\D", "", str(ids.get("tmdb") or ""))

    if not info["is_series"]:
        m_imdb = set(db.get("movie_imdb") or [])
        m_tmdb = set(db.get("movie_tmdb") or [])
        if mark_watched:
            if imdb:
                m_imdb.add(imdb)
            if tmdb:
                m_tmdb.add(tmdb)
        else:
            if imdb:
                m_imdb.discard(imdb)
            if tmdb:
                m_tmdb.discard(tmdb)
        db["movie_imdb"] = sorted(m_imdb)
        db["movie_tmdb"] = sorted(m_tmdb)
        db["movies_count"] = max(len(m_imdb), len(m_tmdb))
    else:
        keys = _build_show_lookup_keys(media_id=media_id, imdb_id=imdb, tmdb_id=tmdb, title=title)
        s_num = int(info["season"] or 0)
        e_num = int(info["episode"] or 0)
        eps_set = set(db.get("episodes") or [])
        sw = dict(db.get("show_watched") or {})
        sew = dict(db.get("season_watched") or {})
        sp = dict(db.get("shows_progress") or {})

        if s_num > 0 and e_num > 0:
            for k in keys:
                ek = f"{k}:{s_num}:{e_num}"
                if mark_watched:
                    eps_set.add(ek)
                else:
                    eps_set.discard(ek)
                rec = dict(sp.get(k) or {"completed": 0, "aired": 0, "seasons_watched": {}, "episodes": []})
                p_eps = set(rec.get("episodes") or [])
                if mark_watched:
                    p_eps.add(f"{s_num}:{e_num}")
                else:
                    p_eps.discard(f"{s_num}:{e_num}")
                rec["episodes"] = sorted(p_eps)
                rec["completed"] = len(p_eps)
                sp[k] = rec
            for k in keys:
                s_cnt = _count_episodes_from_sets_for_show(eps_set, [k], season=s_num)
                if s_cnt > 0:
                    sew[f"{k}:{s_num}"] = s_cnt
                else:
                    sew.pop(f"{k}:{s_num}", None)
                tot_show_eps = _count_episodes_from_sets_for_show(eps_set, [k], season=0)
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
                    sew[f"{k}:{s_num}"] = cnt
                    s_sw[str(s_num)] = cnt
                else:
                    sew.pop(f"{k}:{s_num}", None)
                    s_sw.pop(str(s_num), None)
                rec["seasons_watched"] = s_sw
                rec["episodes"] = sorted(p_eps)
                rec["completed"] = len(p_eps)
                sp[k] = rec
                tot_show_eps = _count_episodes_from_sets_for_show(eps_set, [k], season=0)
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
                            sew[f"{k}:{sn}"] = len(ep_nums)
                            s_sw[str(sn)] = len(ep_nums)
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

        db["episodes"] = sorted(eps_set)
        db["show_watched"] = sw
        db["season_watched"] = sew
        db["shows_progress"] = sp

    db["last_check_ts"] = time.time()
    _save_trakt_db_disk(db)


def send_trakt_watched_state(cfg, mark_watched=True, media_id="", media_type="movie", title="", season="", episode="", silent=False):
    info = parse_media_identifiers(media_id=media_id, media_type=media_type, title=title, season=season, episode=episode)
    ids, clean_title = _resolve_ids_for_trakt(info, media_id=media_id, title=title)
    aired_by_season = None
    if info["is_series"] and info["episode"] <= 0:
        aired_by_season = _get_cached_aired_episodes_for_show(ids, title=clean_title or title, season_filter=info["season"])

    payload = build_trakt_sync_payload(
        media_id=media_id,
        media_type=media_type,
        title=title,
        season=season,
        episode=episode,
        aired_by_season=aired_by_season,
    )
    if not payload:
        if not silent:
            notify(ADDON_NAME, "Sin ID válido para Trakt", xbmcgui.NOTIFICATION_WARNING)
        return False

    endpoint = "/sync/history" if mark_watched else "/sync/history/remove"
    res = trakt_request("POST", endpoint, cfg, payload=payload, auth_required=True, notify_missing=not silent)
    _update_local_db_after_watched(
        mark_watched=mark_watched,
        media_id=media_id,
        media_type=media_type,
        title=title,
        season=season,
        episode=episode,
        aired_by_season=aired_by_season,
    )
    clear_trakt_playback_if_present(
        cfg,
        media_id=media_id,
        imdb_id=str(ids.get("imdb") or ""),
        tmdb_id=str(ids.get("tmdb") or ""),
        is_series=bool(info.get("is_series")),
        season=season,
        episode=episode,
        delete_remote=True,
        title=clean_title or title,
    )

    if res is not None and info["is_series"] and info["episode"] <= 0:
        lookup_id = str(ids.get("imdb") or "").strip() or (f"tmdb:{ids['tmdb']}" if ids.get("tmdb") else "") or str(ids.get("trakt") or "")
        if lookup_id:
            p_res = _fetch_single_show_progress_remote(cfg, lookup_id)
            if isinstance(p_res, dict):
                db_ref = _load_trakt_db_disk(force_reload=True)
                keys_ref = _build_show_lookup_keys(
                    media_id=media_id,
                    imdb_id=str(ids.get("imdb") or ""),
                    tmdb_id=str(ids.get("tmdb") or ""),
                    title=clean_title or title,
                )
                _apply_single_show_progress_to_db(db_ref, keys_ref, p_res)
                _save_trakt_db_disk(db_ref)
                diag(f"Refresco progreso serie {lookup_id}: completed={p_res.get('completed')} aired={p_res.get('aired')}")

    if res is not None:
        if not silent:
            s_num = parse_int_safe(season, default=0)
            e_num = parse_int_safe(episode, default=0)
            base_lbl = title or media_id
            if s_num > 0 and e_num > 0:
                label = f"{base_lbl} ({s_num}x{e_num:02d})"
            elif s_num > 0:
                label = f"{base_lbl} · Temporada {s_num}"
            else:
                label = base_lbl
            msg = f"Marcado como visto en Trakt: {label}" if mark_watched else f"Quitado de vistos en Trakt: {label}"
            notify(ADDON_NAME, msg, xbmcgui.NOTIFICATION_INFO)
        return True

    if not mark_watched:
        if not silent:
            notify(ADDON_NAME, "Progreso y estado local restablecidos", xbmcgui.NOTIFICATION_INFO)
        return True

    if not silent:
        notify(ADDON_NAME, "No se pudo sincronizar con Trakt", xbmcgui.NOTIFICATION_ERROR)
    return False


def _find_next_episode_info(cfg, media_id="", series_title="", season=0, episode=0, source="pelis", meta_type="series"):
    s_num = parse_int_safe(season, default=0)
    e_num = parse_int_safe(episode, default=0)
    if s_num <= 0 or e_num <= 0:
        return None

    parts = clean_val(media_id).split(":")
    if len(parts) >= 2 and parts[0] in ("tmdb", "trakt"):
        base_series_id = f"{parts[0]}:{parts[1]}"
    elif parts:
        base_series_id = parts[0]
    else:
        base_series_id = ""
    if not base_series_id:
        return None

    meta = fetch_series_meta(cfg, base_series_id, source=source, meta_type=meta_type or "series", series_title=series_title)
    videos = meta.get("videos") if isinstance(meta.get("videos"), list) else []
    aired_eps = []
    for v in videos:
        if not isinstance(v, dict):
            continue
        sn = parse_int_safe(v.get("season"), default=0)
        en = parse_int_safe(v.get("episode"), default=0)
        if sn <= 0 or en <= 0:
            continue
        rel_d = str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip()
        if not is_aired_date(rel_d, require_valid_date=False):
            continue
        aired_eps.append((sn, en, v))

    aired_eps.sort(key=lambda item: (item[0], item[1]))
    seen_pairs = set()
    unique_aired = []
    for sn, en, v in aired_eps:
        if (sn, en) not in seen_pairs:
            seen_pairs.add((sn, en))
            unique_aired.append((sn, en, v))

    next_tuple = None
    for sn, en, v in unique_aired:
        if (sn, en) > (s_num, e_num):
            next_tuple = (sn, en, v)
            break

    if next_tuple is None:
        return None

    next_s, next_e, next_v = next_tuple
    resolved_base = extract_pelis_compatible_id(meta, fallback_id=base_series_id)
    if resolved_base.startswith(("tt", "tmdb:")):
        next_ep_id = f"{resolved_base}:{next_s}:{next_e}"
    else:
        next_ep_id = str(next_v.get("id") or f"{base_series_id}:{next_s}:{next_e}").strip()

    raw_ep_title = str(next_v.get("title") or next_v.get("name") or f"Episodio {next_e}").strip()
    clean_s_title = re.sub(r"\s*\(\d+x\d+.*\)$", "", str(series_title or meta.get("name") or "Serie")).strip()
    disp_ep = f"{next_s}x{next_e:02d} - {raw_ep_title}"
    full_next_title = f"{clean_s_title} ({disp_ep})" if clean_s_title else disp_ep
    dur_sec = extract_duration_seconds(next_v) or extract_duration_seconds(meta)

    return {
        "media_id": next_ep_id,
        "season": next_s,
        "episode": next_e,
        "display_label": disp_ep,
        "full_title": full_next_title,
        "series_title": clean_s_title,
        "duration_sec": dur_sec,
    }


def _collect_raw_streams_for_target(cfg, media_type, media_id, direct_media_id="", season="", episode=""):
    manifest_url = cfg.get("manifest_url") or ""
    reborn_url = cfg.get("reborn_manifest_url") or ""
    endpoints = []
    if manifest_url:
        endpoints.append((build_stream_url(manifest_url, media_type, media_id), "PeLiS", "P", "pelis"))
    if reborn_url:
        reborn_id = direct_media_id if str(direct_media_id).startswith("reborn:") else media_id
        if media_type == "series" and season and episode and reborn_id.count(":") < 2:
            reborn_id = f"{reborn_id}:{int(season)}:{int(episode)}"
        endpoints.append((build_stream_url(reborn_url, media_type, reborn_id), "Reborn", "R", "reborn"))

    raw_streams = []
    if len(endpoints) == 1:
        raw_streams = fetch_streams_from_endpoint(
            endpoints[0][0], endpoints[0][1], provider_code=endpoints[0][2], source_key=endpoints[0][3]
        )
    elif len(endpoints) > 1:
        with ThreadPoolExecutor(max_workers=len(endpoints)) as pool:
            futures = [
                pool.submit(fetch_streams_from_endpoint, ep_url, ep_lbl, ep_code, ep_key)
                for ep_url, ep_lbl, ep_code, ep_key in endpoints
            ]
            for fut in as_completed(futures):
                try:
                    raw_streams.extend(fut.result() or [])
                except Exception:
                    pass
    return raw_streams


def _prompt_next_episode_countdown(cfg, next_info, source="pelis", meta_type="series", poster="", background="", clearlogo=""):
    if not isinstance(next_info, dict):
        return
    xbmc.sleep(500)

    next_media_id = str(next_info.get("media_id") or "").strip()
    next_s = str(next_info.get("season") or "")
    next_e = str(next_info.get("episode") or "")
    ep_lbl = str(next_info.get("display_label") or f"{next_s}x{int(next_e or 0):02d}").strip()
    full_next_title = str(next_info.get("full_title") or ep_lbl).strip()
    clean_s_title = str(next_info.get("series_title") or "").strip()
    dur_sec = int(next_info.get("duration_sec") or 0)

    cancel_event = threading.Event()
    prefetch_done = threading.Event()
    prefetch_holder = {"raw_streams": []}

    def _prefetch_worker():
        if cancel_event.is_set() or not next_media_id:
            prefetch_done.set()
            return
        bridged_next = bridge_foreign_id_to_pelis(
            cfg,
            next_media_id,
            meta_type=meta_type or "series",
            title=clean_s_title or full_next_title,
        )
        if cancel_event.is_set():
            prefetch_done.set()
            return
        st = _collect_raw_streams_for_target(
            cfg,
            media_type="series",
            media_id=bridged_next,
            direct_media_id=next_media_id,
            season=next_s,
            episode=next_e,
        )
        if not cancel_event.is_set():
            prefetch_holder["raw_streams"] = st
            prefetch_holder["bridged_id"] = bridged_next
        prefetch_done.set()

    threading.Thread(target=_prefetch_worker, daemon=True).start()

    progress = xbmcgui.DialogProgress()
    progress.create(
        "Siguiente capítulo",
        f"Reproduciendo automáticamente siguiente capítulo en 5s...\n{ep_lbl}",
    )

    cancelled = False
    for sec_left in range(5, 0, -1):
        if progress.iscanceled():
            cancelled = True
            break
        pct = int(((5 - sec_left) / 5.0) * 100)
        progress.update(
            pct,
            f"Reproduciendo automáticamente siguiente capítulo en {sec_left}s...\n[B]{ep_lbl}[/B]",
        )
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
        log(f"Reproducción automática del siguiente capítulo cancelada por el usuario ({ep_lbl}).")
        return

    wait_deadline = time.time() + 4.0
    while not prefetch_done.is_set() and time.time() < wait_deadline:
        xbmc.sleep(50)

    raw_streams = prefetch_holder.get("raw_streams") or []
    bridged_id = prefetch_holder.get("bridged_id") or next_media_id

    if not raw_streams and prefetch_done.is_set():
        next_url = build_plugin_url({
            "action": "play",
            "source": source or "pelis",
            "meta_type": meta_type or "series",
            "media_type": "series",
            "media_id": next_media_id,
            "title": full_next_title,
            "series_title": clean_s_title,
            "season": next_s,
            "episode": next_e,
            "duration_sec": str(dur_sec) if dur_sec > 0 else "",
            "poster": poster,
            "background": background,
            "clearlogo": clearlogo,
        })
        xbmc.executebuiltin(f"RunPlugin({next_url})")
        return

    if not raw_streams:
        notify(ADDON_NAME, "No se encontraron enlaces", xbmcgui.NOTIFICATION_INFO)
        return

    streams = sorted(raw_streams, key=extract_stream_size_bytes, reverse=True)
    labels = [format_stream_label(s) for s in streams]

    idx = xbmcgui.Dialog().select(f"Selecciona enlace: {full_next_title}", labels)
    if idx < 0:
        return

    chosen = streams[idx]
    final_url = resolve_stream_target(chosen, cfg.get("ad_apikey") or "", bool(cfg.get("resolve_unrestricted")))
    if not final_url:
        notify(ADDON_NAME, "No se pudo resolver el enlace", xbmcgui.NOTIFICATION_ERROR)
        return

    item = xbmcgui.ListItem(label=full_next_title, path=final_url)
    item.setPath(final_url)
    item.setProperty("IsPlayable", "true")
    art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo)
    if art:
        item.setArt(art)

    if get_trakt_access_token(cfg, notify_missing=False):
        monitor_playback_for_trakt(
            cfg,
            media_id=bridged_id,
            media_type="series",
            title=full_next_title,
            season=next_s,
            episode=next_e,
            resume_start_sec=0.0,
            source=source,
            meta_type=meta_type or "series",
            series_title=clean_s_title,
            poster=poster,
            background=background,
            clearlogo=clearlogo,
        )

    xbmc.Player().play(final_url, item)


def monitor_playback_for_trakt(
    cfg,
    media_id="",
    media_type="movie",
    title="",
    season="",
    episode="",
    resume_start_sec=0.0,
    source="pelis",
    meta_type="series",
    series_title="",
    poster="",
    background="",
    clearlogo="",
):
    def _worker():
        xbmc.sleep(1500)
        player = xbmc.Player()
        saw_playback = False
        active_seconds = 0
        start_sent = False
        paused_sent = False
        seek_cooldown = 0
        seeked_done = float(resume_start_sec or 0.0) <= 5.0
        last_progress = None
        max_progress = 0.0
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
                        seek_cooldown = 3
                    seeked_done = True
                    curr_after = float(player.getTime() or 0.0)
                    if total_time > 0 and curr_after >= 0:
                        last_progress = curr_after / total_time
                        max_progress = max(max_progress, last_progress)

                curr_time = float(player.getTime() or 0.0)
                if total_time > 0 and curr_time >= 0:
                    ratio = curr_time / total_time
                    if seek_cooldown > 0:
                        seek_cooldown -= 1
                        jumped = False
                    elif last_progress is not None:
                        expected_step = 1.0 / total_time
                        jumped = abs((ratio - last_progress) - expected_step) >= TRAKT_SEEK_JUMP_THRESHOLD
                    else:
                        jumped = False

                    last_progress = ratio
                    if ratio > max_progress:
                        max_progress = ratio

                    pct_now = max(1.0, min(99.0, ratio * 100.0))
                    if not start_sent and active_seconds >= 3:
                        start_sent = True
                        send_trakt_scrobble_action(
                            "start",
                            cfg,
                            progress_pct=pct_now,
                            media_id=media_id,
                            media_type=media_type,
                            title=clean_show_title,
                            season=season,
                            episode=episode,
                            background=True,
                        )

                    is_paused = bool(xbmc.getCondVisibility("Player.Paused"))
                    if is_paused and start_sent and not paused_sent and ratio >= TRAKT_PROGRESS_MIN_THRESHOLD:
                        paused_sent = True
                        send_trakt_scrobble_action(
                            "pause",
                            cfg,
                            progress_pct=pct_now,
                            media_id=media_id,
                            media_type=media_type,
                            title=clean_show_title,
                            season=season,
                            episode=episode,
                            background=True,
                        )
                    elif (not is_paused) and paused_sent:
                        paused_sent = False
                        send_trakt_scrobble_action(
                            "start",
                            cfg,
                            progress_pct=pct_now,
                            media_id=media_id,
                            media_type=media_type,
                            title=clean_show_title,
                            season=season,
                            episode=episode,
                            background=True,
                        )
                    elif jumped and start_sent and ratio >= TRAKT_PROGRESS_MIN_THRESHOLD:
                        seek_cooldown = 2
                        send_trakt_scrobble_action(
                            "pause" if is_paused else "start",
                            cfg,
                            progress_pct=pct_now,
                            media_id=media_id,
                            media_type=media_type,
                            title=clean_show_title,
                            season=season,
                            episode=episode,
                            background=True,
                        )
                        paused_sent = is_paused
            except Exception:
                pass
            xbmc.sleep(1000)

        final_ratio = float(last_progress or 0.0)
        if max_progress >= TRAKT_WATCH_THRESHOLD:
            log(f"Reproducción alcanzó {max_progress*100:.1f}% (>=90%). Marcando en Trakt silenciosamente: {title or media_id}")
            if start_sent:
                send_trakt_scrobble_action(
                    "stop",
                    cfg,
                    progress_pct=min(100.0, max_progress * 100.0),
                    media_id=media_id,
                    media_type=media_type,
                    title=clean_show_title,
                    season=season,
                    episode=episode,
                    background=False,
                )
            ok = send_trakt_watched_state(
                cfg,
                mark_watched=True,
                media_id=media_id,
                media_type=media_type,
                title=clean_show_title,
                season=season,
                episode=episode,
                silent=True,
            )

            next_info = None
            if media_type == "series" and parse_int_safe(season, default=0) > 0 and parse_int_safe(episode, default=0) > 0:
                next_info = _find_next_episode_info(
                    cfg,
                    media_id=media_id,
                    series_title=clean_show_title,
                    season=season,
                    episode=episode,
                    source=source,
                    meta_type=meta_type,
                )

            if next_info:
                _prompt_next_episode_countdown(
                    cfg,
                    next_info=next_info,
                    source=source,
                    meta_type=meta_type,
                    poster=poster,
                    background=background,
                    clearlogo=clearlogo,
                )
            elif ok:
                invalidate_state_caches_and_refresh(delay_ms=1100)
        elif final_ratio >= TRAKT_PROGRESS_MIN_THRESHOLD:
            pct = final_ratio * 100.0
            log(f"Guardando progreso ({pct:.1f}%) en Trakt para: {title or media_id}")
            if start_sent:
                send_trakt_scrobble_action(
                    "stop",
                    cfg,
                    progress_pct=min(89.9, pct),
                    media_id=media_id,
                    media_type=media_type,
                    title=clean_show_title,
                    season=season,
                    episode=episode,
                    background=False,
                )
            ok_pb = send_trakt_playback_progress(
                cfg,
                progress_pct=pct,
                media_id=media_id,
                media_type=media_type,
                title=clean_show_title,
                season=season,
                episode=episode,
            )
            if ok_pb:
                invalidate_state_caches_and_refresh(delay_ms=1100)

    threading.Thread(target=_worker, daemon=True).start()


def clear_manifest_cache():
    try:
        if os.path.exists(MANIFEST_CACHE_PATH):
            os.remove(MANIFEST_CACHE_PATH)
    except Exception:
        pass
    save_provider_health({})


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
            except Exception as exc:
                log(f"Error leyendo series_meta_cache.json: {exc}", xbmc.LOGWARNING)
        _SERIES_META_CACHE_MEM = {}
        return _SERIES_META_CACHE_MEM


def save_series_meta_cache(cache_dict):
    global _SERIES_META_CACHE_MEM
    with _SERIES_META_CACHE_LOCK:
        clean = cache_dict if isinstance(cache_dict, dict) else {}
        _SERIES_META_CACHE_MEM = clean
        _atomic_write_json(SERIES_META_CACHE_PATH, clean)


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
            except Exception as exc:
                log(f"Error leyendo streams_cache.json: {exc}", xbmc.LOGWARNING)
        _STREAMS_CACHE_MEM = {}
        return _STREAMS_CACHE_MEM


def save_streams_cache(cache_dict):
    global _STREAMS_CACHE_MEM
    with _STREAMS_CACHE_LOCK:
        clean = cache_dict if isinstance(cache_dict, dict) else {}
        _STREAMS_CACHE_MEM = clean
        _atomic_write_json(STREAMS_CACHE_PATH, clean)


def load_artwork_cache():
    global _ARTWORK_CACHE_MEM
    if isinstance(_ARTWORK_CACHE_MEM, dict):
        return _ARTWORK_CACHE_MEM
    if os.path.exists(ARTWORK_CACHE_PATH):
        try:
            with open(ARTWORK_CACHE_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                _ARTWORK_CACHE_MEM = data
                return _ARTWORK_CACHE_MEM
        except Exception as exc:
            log(f"Error leyendo artwork_cache.json: {exc}", xbmc.LOGWARNING)
    _ARTWORK_CACHE_MEM = {}
    return _ARTWORK_CACHE_MEM


def save_artwork_cache(cache_dict):
    global _ARTWORK_CACHE_MEM
    if isinstance(cache_dict, dict):
        _ARTWORK_CACHE_MEM = cache_dict
    _atomic_write_json(ARTWORK_CACHE_PATH, _ARTWORK_CACHE_MEM if isinstance(_ARTWORK_CACHE_MEM, dict) else {})


def extract_tmdb_id(meta_obj):
    if not isinstance(meta_obj, dict):
        return ""
    for k in ("moviedb_id", "tmdb_id"):
        raw = str(meta_obj.get(k) or "").strip()
        m = re.search(r"\b(\d+)\b", raw)
        if m:
            return m.group(1)
    raw_id = str(meta_obj.get("id") or "").strip()
    if raw_id.startswith("tmdb:"):
        clean = raw_id.split(":", 1)[1].split(":", 1)[0]
        if clean.isdigit():
            return clean
    poster_url = str(meta_obj.get("poster") or "")
    m_post = re.search(r"[?&]tmdb_id=(\d+)", poster_url)
    if m_post:
        return m_post.group(1)
    return ""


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
    poster_url = str(meta_obj.get("poster") or "")
    m_imp = re.search(r"[?&]imdb_id=(tt\d+)", poster_url)
    if m_imp:
        return m_imp.group(1)
    return ""


def resolve_tmdb_id_from_imdb(imdb_id, is_series=False):
    clean_imdb = str(imdb_id or "").strip()
    if not clean_imdb.startswith("tt"):
        return ""
    cache = load_artwork_cache()
    map_key = f"imdb2tmdb:{clean_imdb}"
    now = time.time()
    cached = cache.get(map_key)
    if isinstance(cached, dict) and (now - float(cached.get("ts") or 0)) < ARTWORK_CACHE_TTL:
        return str(cached.get("tmdb_id") or "").strip()

    found_id = ""
    try:
        resp = requests.get(
            f"https://api.themoviedb.org/3/find/{clean_imdb}",
            params={"api_key": TMDB_PUBLIC_API_KEY, "external_source": "imdb_id"},
            timeout=3.5,
        )
        if resp.ok:
            data = resp.json()
            bucket = data.get("tv_results" if is_series else "movie_results") or []
            if not bucket:
                bucket = (data.get("movie_results") or []) + (data.get("tv_results") or [])
            if bucket and isinstance(bucket[0], dict) and bucket[0].get("id"):
                found_id = str(bucket[0]["id"]).strip()
    except Exception as exc:
        log(f"Error resolviendo TMDb desde IMDb ({clean_imdb}): {exc}", xbmc.LOGWARNING)

    cache[map_key] = {"ts": now, "tmdb_id": found_id}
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
        vote = 0.0
        try:
            vote = float(lg.get("vote_average") or 0.0)
        except Exception:
            vote = 0.0
        aspect = 0.0
        try:
            aspect = float(lg.get("aspect_ratio") or 0.0)
        except Exception:
            aspect = 0.0
        valid.append((fp, lang, vote, aspect))

    if not valid:
        return ""

    es_logos = [item for item in valid if item[1] in ("es", "es-es")]
    if es_logos:
        es_logos.sort(key=lambda x: (x[2], 1 if 1.5 <= x[3] <= 5.0 else 0), reverse=True)
        return es_logos[0][0]

    en_logos = [item for item in valid if item[1] == "en"]
    if en_logos:
        en_logos.sort(key=lambda x: (x[2], 1 if 1.5 <= x[3] <= 5.0 else 0), reverse=True)
        return en_logos[0][0]

    valid.sort(key=lambda x: (x[2], 1 if 1.5 <= x[3] <= 5.0 else 0), reverse=True)
    return valid[0][0]


def fetch_tmdb_full_meta(tmdb_id, is_series=False, imdb_id=""):
    clean_id = re.sub(r"\D", "", str(tmdb_id or ""))
    resolved_from_imdb = False
    if not clean_id and imdb_id:
        clean_id = resolve_tmdb_id_from_imdb(imdb_id, is_series=is_series)
        resolved_from_imdb = bool(clean_id)
    if not clean_id:
        return {}, resolved_from_imdb

    cache = load_artwork_cache()
    ep_type = "tv" if is_series else "movie"
    cache_key = f"{ep_type}:{clean_id}"
    now = time.time()

    entry = cache.get(cache_key) if isinstance(cache.get(cache_key), dict) else {}
    is_fresh = bool(entry) and (now - float(entry.get("ts") or 0)) < ARTWORK_CACHE_TTL
    has_full = (
        "title_es" in entry
        and "overview" in entry
        and "clearlogo" in entry
        and "poster" in entry
        and "background" in entry
        and "rating" in entry
        and "year" in entry
        and "runtime_sec" in entry
        and "genres" in entry
    )

    if is_fresh and has_full:
        return {
            "title_es": str(entry.get("title_es") or "").strip(),
            "overview": str(entry.get("overview") or "").strip(),
            "clearlogo": str(entry.get("clearlogo") or "").strip(),
            "poster": str(entry.get("poster") or "").strip(),
            "background": str(entry.get("background") or "").strip(),
            "rating": float(entry.get("rating") or 0.0),
            "year": int(entry.get("year") or 0),
            "runtime_sec": int(entry.get("runtime_sec") or 0),
            "genres": entry.get("genres") if isinstance(entry.get("genres"), list) else [],
            "seasons_meta": entry.get("seasons_meta") if isinstance(entry.get("seasons_meta"), dict) else {},
        }, resolved_from_imdb

    title_es = str(entry.get("title_es") or "").strip()
    overview_es = str(entry.get("overview") or "").strip()
    logo_url = str(entry.get("clearlogo") or "").strip()
    poster_url = str(entry.get("poster") or "").strip()
    bg_url = str(entry.get("background") or "").strip()
    rating_val = float(entry.get("rating") or 0.0)
    year_val = int(entry.get("year") or 0)
    runtime_sec = int(entry.get("runtime_sec") or 0)
    genres_list = entry.get("genres") if isinstance(entry.get("genres"), list) else []
    seasons_meta = entry.get("seasons_meta") if isinstance(entry.get("seasons_meta"), dict) else {}
    dirty = resolved_from_imdb

    try:
        resp_d = requests.get(
            f"https://api.themoviedb.org/3/{ep_type}/{clean_id}",
            params={
                "api_key": TMDB_PUBLIC_API_KEY,
                "language": "es-ES",
                "append_to_response": "images",
                "include_image_language": "es-ES,es,en,null",
            },
            timeout=4.0,
        )
        if resp_d.ok:
            d_json = resp_d.json()
            raw_es_title = str(d_json.get("name") if is_series else d_json.get("title") or "").strip()
            if not raw_es_title:
                raw_es_title = str(d_json.get("title") or d_json.get("name") or "").strip()
            if raw_es_title:
                title_es = raw_es_title

            raw_overview = sanitize_plot_text(d_json.get("overview") or "")
            if raw_overview:
                overview_es = raw_overview

            p_path = str(d_json.get("poster_path") or "").strip()
            b_path = str(d_json.get("backdrop_path") or "").strip()
            if p_path:
                poster_url = f"https://image.tmdb.org/t/p/w500{p_path}"
            if b_path:
                bg_url = f"https://image.tmdb.org/t/p/w1280{b_path}"

            try:
                va = float(d_json.get("vote_average") or 0.0)
                if va > 0.0:
                    rating_val = round(va, 1)
            except Exception:
                pass

            date_str = str(d_json.get("release_date") or d_json.get("first_air_date") or "")
            m_yr = re.search(r"\b(19\d{2}|20\d{2})\b", date_str)
            if m_yr:
                year_val = int(m_yr.group(1))

            raw_genres = d_json.get("genres") if isinstance(d_json.get("genres"), list) else []
            parsed_genres = [
                str(g.get("name") or "").strip()
                for g in raw_genres
                if isinstance(g, dict) and str(g.get("name") or "").strip()
            ]
            if parsed_genres:
                genres_list = parsed_genres

            if is_series and isinstance(d_json.get("seasons"), list):
                parsed_seasons = {}
                for s_obj in d_json["seasons"]:
                    if not isinstance(s_obj, dict):
                        continue
                    sn = parse_int_safe(s_obj.get("season_number"), default=-1)
                    if sn < 0:
                        continue
                    air_d = str(s_obj.get("air_date") or "").strip()
                    if not air_d or not is_aired_date(air_d, require_valid_date=True):
                        continue
                    ep_cnt = parse_int_safe(s_obj.get("episode_count"), default=0)
                    if ep_cnt <= 0:
                        continue
                    s_rate = 0.0
                    try:
                        s_rate = round(float(s_obj.get("vote_average") or 0.0), 1)
                    except Exception:
                        s_rate = 0.0
                    parsed_seasons[str(sn)] = {
                        "air_date": air_d,
                        "episode_count": ep_cnt,
                        "rating": s_rate,
                        "poster": f"https://image.tmdb.org/t/p/w500{s_obj['poster_path']}" if s_obj.get("poster_path") else poster_url,
                    }
                if parsed_seasons:
                    seasons_meta = parsed_seasons

            mins = 0
            if is_series:
                ep_rt = d_json.get("episode_run_time")
                if isinstance(ep_rt, list) and ep_rt:
                    mins = int(ep_rt[0] or 0)
                elif isinstance(d_json.get("last_episode_to_air"), dict):
                    mins = int(d_json["last_episode_to_air"].get("runtime") or 0)
            else:
                mins = int(d_json.get("runtime") or 0)
            if mins > 0:
                runtime_sec = mins * 60

            imgs = d_json.get("images") if isinstance(d_json.get("images"), dict) else {}
            logos = imgs.get("logos") if isinstance(imgs.get("logos"), list) else []
            picked_path = _pick_best_clearlogo_path(logos)
            logo_url = f"https://image.tmdb.org/t/p/w500{picked_path}" if picked_path else ""
            dirty = True
    except Exception as exc:
        log(f"Error obteniendo datos TMDb ({cache_key}): {exc}", xbmc.LOGWARNING)

    result = {
        "title_es": title_es,
        "overview": overview_es,
        "clearlogo": logo_url,
        "poster": poster_url,
        "background": bg_url,
        "rating": rating_val,
        "year": year_val,
        "runtime_sec": runtime_sec,
        "genres": genres_list,
        "seasons_meta": seasons_meta,
    }

    if dirty:
        updated_entry = dict(entry)
        updated_entry["ts"] = now
        updated_entry.update(result)
        cache[cache_key] = updated_entry

    return result, dirty


def fetch_tmdb_clearlogo(tmdb_id, is_series=False):
    info, dirty = fetch_tmdb_full_meta(tmdb_id, is_series=is_series)
    return str(info.get("clearlogo") or "").strip(), dirty


def enrich_metas_with_tmdb(metas, default_type="movie", max_workers=12):
    if not isinstance(metas, list) or not metas:
        return {}

    enriched_by_idx = {}
    to_fetch = []
    cache = load_artwork_cache()
    now = time.time()
    cache_hits = 0

    for idx, meta in enumerate(metas):
        if not isinstance(meta, dict):
            continue

        item_type = str(meta.get("type") or default_type).strip().lower()
        is_series = item_type in ("series", "tv", "show", "anime", "anime.series")
        tmdb_id = extract_tmdb_id(meta)
        imdb_id = extract_imdb_id(meta)

        if not tmdb_id and imdb_id:
            map_cached = cache.get(f"imdb2tmdb:{imdb_id}")
            if isinstance(map_cached, dict) and (now - float(map_cached.get("ts") or 0)) < ARTWORK_CACHE_TTL:
                tmdb_id = str(map_cached.get("tmdb_id") or "").strip()

        if not tmdb_id and not imdb_id:
            continue

        if tmdb_id:
            ep_type = "tv" if is_series else "movie"
            cache_key = f"{ep_type}:{tmdb_id}"
            entry = cache.get(cache_key)
            if isinstance(entry, dict) and (now - float(entry.get("ts") or 0)) < ARTWORK_CACHE_TTL:
                if (
                    "title_es" in entry
                    and "overview" in entry
                    and "rating" in entry
                    and "runtime_sec" in entry
                    and "poster" in entry
                    and "genres" in entry
                ):
                    enriched_by_idx[idx] = {
                        "title_es": str(entry.get("title_es") or "").strip(),
                        "overview": str(entry.get("overview") or "").strip(),
                        "clearlogo": str(entry.get("clearlogo") or "").strip(),
                        "poster": str(entry.get("poster") or "").strip(),
                        "background": str(entry.get("background") or "").strip(),
                        "rating": float(entry.get("rating") or 0.0),
                        "year": int(entry.get("year") or 0),
                        "runtime_sec": int(entry.get("runtime_sec") or 0),
                        "genres": entry.get("genres") if isinstance(entry.get("genres"), list) else [],
                        "seasons_meta": entry.get("seasons_meta") if isinstance(entry.get("seasons_meta"), dict) else {},
                    }
                    cache_hits += 1
                    continue

        to_fetch.append((idx, tmdb_id, is_series, imdb_id))

    if to_fetch:
        cache_dirty = False
        with ThreadPoolExecutor(max_workers=min(max_workers, len(to_fetch))) as pool:
            future_map = {
                pool.submit(fetch_tmdb_full_meta, tid, ser, iid): idx
                for idx, tid, ser, iid in to_fetch
            }
            for fut in as_completed(future_map):
                idx = future_map[fut]
                try:
                    info, dirty = fut.result()
                    if dirty:
                        cache_dirty = True
                    if info:
                        enriched_by_idx[idx] = info
                except Exception:
                    pass
        if cache_dirty:
            save_artwork_cache(cache)

    diag(f"enrich_metas_with_tmdb: total={len(metas)} cache_hits={cache_hits} consultados={len(to_fetch)}")
    return enriched_by_idx


def configure_dialog(prompt_if_missing=False):
    cfg = load_config()
    dialog = xbmcgui.Dialog()

    if prompt_if_missing and cfg["manifest_url"]:
        return cfg

    new_pelis_url = dialog.input(
        "URL del manifest.json de PeLiS",
        defaultt=cfg["manifest_url"],
        type=xbmcgui.INPUT_ALPHANUM,
    )
    if new_pelis_url is False or new_pelis_url == "":
        if not cfg["manifest_url"]:
            return None
        new_pelis_url = cfg["manifest_url"]

    new_reborn_url = dialog.input(
        "URL del manifest.json de Reborn (opcional)",
        defaultt=cfg["reborn_manifest_url"],
        type=xbmcgui.INPUT_ALPHANUM,
    )
    if new_reborn_url is False:
        new_reborn_url = cfg["reborn_manifest_url"]

    cfg["manifest_url"] = str(new_pelis_url).strip()
    cfg["reborn_manifest_url"] = str(new_reborn_url).strip()
    cfg["ad_apikey"] = str(cfg.get("ad_apikey") or "").strip()
    cfg["resolve_unrestricted"] = False
    cfg["show_filter_in_catalogs"] = False
    cfg["filter_empty_episodes"] = True

    if save_config(cfg):
        clear_manifest_cache()
        notify(ADDON_NAME, "Configuración guardada en config.json", xbmcgui.NOTIFICATION_INFO)
        return cfg

    notify(ADDON_NAME, "No se pudo guardar config.json", xbmcgui.NOTIFICATION_ERROR)
    return None


def get_base_addon_url(manifest_url):
    clean = str(manifest_url or "").strip()
    if not clean:
        return ""
    if clean.endswith("/manifest.json"):
        return clean[:-len("/manifest.json")]
    return clean.rstrip("/")


def load_cache_store():
    if os.path.exists(MANIFEST_CACHE_PATH):
        try:
            with open(MANIFEST_CACHE_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
        except Exception as exc:
            log(f"Error leyendo caché de manifests: {exc}", xbmc.LOGWARNING)
    return {}


def save_cache_store(store):
    _atomic_write_json(MANIFEST_CACHE_PATH, store if isinstance(store, dict) else {})


def fetch_manifest(manifest_url, cache_key="pelis", force_refresh=False):
    clean_url = str(manifest_url or "").strip()
    if not clean_url:
        return {}, False

    store = load_cache_store()
    entry = store.get(cache_key) if isinstance(store.get(cache_key), dict) else {}

    if (
        not force_refresh
        and entry.get("url") == clean_url
        and (time.time() - float(entry.get("ts") or 0)) < MANIFEST_CACHE_TTL
        and isinstance(entry.get("manifest"), dict)
    ):
        return entry["manifest"], True

    try:
        resp, skipped_cd = _http_get_with_provider_health(
            clean_url,
            source_key=cache_key,
            timeout=TIMEOUT,
            ignore_cooldown=force_refresh,
        )
        if skipped_cd:
            if isinstance(entry.get("manifest"), dict):
                return entry["manifest"], False
            return {}, False
        manifest_data = resp.json()
        if isinstance(manifest_data, dict):
            store[cache_key] = {
                "url": clean_url,
                "ts": time.time(),
                "manifest": manifest_data,
            }
            save_cache_store(store)
            return manifest_data, True
    except Exception as exc:
        log(f"Error descargando manifest ({cache_key}) '{clean_url}': {exc}", xbmc.LOGERROR)

    if isinstance(entry.get("manifest"), dict):
        return entry["manifest"], False
    return {}, False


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
    extras = cat_def.get("extra") if isinstance(cat_def.get("extra"), list) else []
    genre_options = []
    default_genre = ""
    supports_skip = False

    for ex in extras:
        if not isinstance(ex, dict):
            continue
        name = str(ex.get("name") or "").strip()
        if name == "skip":
            supports_skip = True
        elif name == "genre":
            opts = ex.get("options") if isinstance(ex.get("options"), list) else []
            genre_options = [str(o).strip() for o in opts if str(o).strip()]
            is_req = bool(ex.get("isRequired"))
            default_val = str(ex.get("default") or "").strip()
            if default_val:
                default_genre = default_val
            elif is_req and genre_options:
                default_genre = genre_options[0]

    return genre_options, default_genre, supports_skip


def find_search_catalog_id(manifest, section):
    catalogs = manifest.get("catalogs") if isinstance(manifest.get("catalogs"), list) else []
    for cat in catalogs:
        if not isinstance(cat, dict):
            continue
        if normalize_section_type(cat.get("type")) != section:
            continue
        extras = cat.get("extra") if isinstance(cat.get("extra"), list) else []
        for ex in extras:
            if isinstance(ex, dict) and str(ex.get("name") or "").strip() == "search":
                cid = str(cat.get("id") or "").strip()
                if cid:
                    return cid
    return ""


def build_catalog_url(manifest_url, media_type, catalog_id, extra_args=None):
    base = get_base_addon_url(manifest_url)
    enc_type = urllib.parse.quote(str(media_type), safe="")
    enc_id = urllib.parse.quote(str(catalog_id), safe="")

    parts = []
    if isinstance(extra_args, dict):
        for k, v in extra_args.items():
            if v is not None and str(v) != "":
                parts.append(f"{urllib.parse.quote(str(k), safe='')}={urllib.parse.quote(str(v), safe='')}")

    if parts:
        return f"{base}/catalog/{enc_type}/{enc_id}/{'&'.join(parts)}.json"
    return f"{base}/catalog/{enc_type}/{enc_id}.json"


def build_meta_url(manifest_url, media_type, media_id):
    base = get_base_addon_url(manifest_url)
    encoded_id = urllib.parse.quote(str(media_id), safe=":")
    return f"{base}/meta/{urllib.parse.quote(str(media_type), safe='')}/{encoded_id}.json"


def build_stream_url(manifest_url, media_type, media_id):
    base = get_base_addon_url(manifest_url)
    encoded_id = urllib.parse.quote(str(media_id), safe=":")
    return f"{base}/stream/{urllib.parse.quote(str(media_type), safe='')}/{encoded_id}.json"


def format_reborn_catalog_label(cat):
    raw_name = str(cat.get("name") or cat.get("id") or "").strip()
    return raw_name or str(cat.get("id") or "")


def extract_duration_seconds(meta_obj):
    if not isinstance(meta_obj, dict):
        return 0
    for key in ("runtime", "duration"):
        raw = meta_obj.get(key)
        if raw in (None, ""):
            continue
        if isinstance(raw, (int, float)):
            val = int(raw)
            if val > 0:
                return val * 60 if val < 600 else val
        s = str(raw).strip()
        m_sec = re.search(r"\b(\d+)\s*s(?:eg)?\b", s, re.IGNORECASE)
        if m_sec and "min" not in s.lower():
            return int(m_sec.group(1))
        m_min = re.search(r"\b(\d+)\b", s)
        if m_min:
            mins = int(m_min.group(1))
            if mins > 0:
                return mins * 60
    return 0


def sanitize_plot_text(raw_plot):
    txt = str(raw_plot or "").strip()
    if not txt:
        return ""
    txt = re.sub(r"^\s*\d+\s*h\s*\d*\s*m(?:in)?\s*[·|•-]*\s*", "", txt, flags=re.IGNORECASE)
    txt = re.sub(r"^\s*\d+\s*min(?:utos)?\s*[·|•-]*\s*", "", txt, flags=re.IGNORECASE)
    return txt.strip()


def extract_rating_value(meta_obj):
    if not isinstance(meta_obj, dict):
        return 0.0
    for key in ("imdbRating", "rating", "vote_average"):
        raw = meta_obj.get(key)
        if raw in (None, ""):
            continue
        try:
            val = float(str(raw).replace(",", "."))
            if val > 0.0:
                return round(val, 1)
        except Exception:
            pass
    return 0.0


def extract_year_value(meta_obj):
    if not isinstance(meta_obj, dict):
        return 0
    release_info = str(meta_obj.get("releaseInfo") or meta_obj.get("year") or "").strip()
    m = re.search(r"\b(19\d{2}|20\d{2})\b", release_info)
    return int(m.group(1)) if m else 0


def _dedupe_metas(metas):
    if not isinstance(metas, list):
        return []
    seen_keys = set()
    deduped = []
    for item in metas:
        if not isinstance(item, dict):
            continue
        keys = []
        iid = extract_imdb_id(item)
        tid = extract_tmdb_id(item)
        raw_id = clean_val(item.get("id"))
        t_key = normalize_title_key(item.get("name") or item.get("title") or "")
        yr = extract_year_value(item)
        if iid:
            keys.append(f"imdb:{iid}")
        if tid:
            keys.append(f"tmdb:{tid}")
        if raw_id:
            keys.append(f"id:{raw_id}")
        if t_key:
            keys.append(f"title:{t_key}:{yr}")
        if keys and any(k in seen_keys for k in keys):
            continue
        for k in keys:
            seen_keys.add(k)
        deduped.append(item)
    return deduped


def apply_episode_counts_to_listitem(list_item, watched_count=0, total_count=0):
    w = int(watched_count or 0)
    t = int(total_count or 0)
    if t <= 0 and w <= 0:
        return
    eff_total = max(t, w)
    unwatched = max(0, eff_total - w)
    is_full = (w > 0 and eff_total > 0 and w >= eff_total)
    props = {
        "TotalEpisodes": str(eff_total),
        "WatchedEpisodes": str(w),
        "UnWatchedEpisodes": str(unwatched),
    }
    if is_full:
        props["PlayCount"] = "1"
        props["Overlay"] = "5"
    elif w > 0:
        pct = max(1, min(99, int(round((w / float(eff_total)) * 100.0))))
        props["PercentPlayed"] = str(pct)
        props["percentplayed"] = str(pct)
        props["IsResumable"] = "true"
        try:
            list_item.getVideoInfoTag().setProgressPercentage(float(pct))
        except Exception:
            pass
    try:
        list_item.setProperties(props)
    except Exception:
        pass


def apply_meta_artwork_and_info(
    list_item,
    meta_obj,
    default_mediatype="movie",
    clearlogo_url="",
    is_watched=False,
    resume_info=None,
    tmdb_info=None,
):
    if not isinstance(meta_obj, dict):
        return

    t_info = tmdb_info if isinstance(tmdb_info, dict) else {}

    title = str(t_info.get("title_es") or meta_obj.get("name") or meta_obj.get("title") or "").strip()
    plot = sanitize_plot_text(
        meta_obj.get("description")
        or meta_obj.get("overview")
        or t_info.get("overview")
        or ""
    )

    year_val = int(t_info.get("year") or 0) or extract_year_value(meta_obj)
    rating_val = float(t_info.get("rating") or 0.0) or extract_rating_value(meta_obj)
    duration_sec = int(t_info.get("runtime_sec") or 0) or extract_duration_seconds(meta_obj)

    genres = meta_obj.get("genres") if isinstance(meta_obj.get("genres"), list) else []
    if not genres and isinstance(meta_obj.get("genre"), list):
        genres = meta_obj.get("genre")
    if not genres and isinstance(t_info.get("genres"), list):
        genres = t_info.get("genres")
    clean_genres = [str(g).strip() for g in genres if str(g).strip()]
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

    has_resume = isinstance(resume_info, dict) and float(resume_info.get("progress") or 0.0) > 0.0
    if has_resume:
        pct = float(resume_info["progress"])
        tot_sec = float(duration_sec or resume_info.get("total_sec") or 5400.0)
        res_sec = (pct / 100.0) * tot_sec if tot_sec > 0 else float(resume_info.get("resume_sec") or 0.0)
        try:
            info_tag.setResumePoint(res_sec, tot_sec)
        except Exception:
            pass
        try:
            info_tag.setProgressPercentage(pct)
        except Exception:
            pass
        try:
            list_item.setProperties({
                "PercentPlayed": str(int(round(pct))),
                "percentplayed": str(int(round(pct))),
                "IsResumable": "true",
            })
        except Exception:
            pass
    elif is_watched:
        info_tag.setPlaycount(1)
        try:
            list_item.setProperties({"PlayCount": "1", "Overlay": "5"})
        except Exception:
            pass
    info_tag.setMediaType(default_mediatype)

    tmdb_id = extract_tmdb_id(meta_obj)
    imdb_id = extract_imdb_id(meta_obj)
    uids = {}
    if tmdb_id:
        uids["tmdb"] = tmdb_id
    if imdb_id:
        uids["imdb"] = imdb_id
    if uids:
        info_tag.setUniqueIDs(uids, "tmdb" if tmdb_id else "imdb")

    poster = str(t_info.get("poster") or meta_obj.get("poster") or "").strip()
    background = str(t_info.get("background") or meta_obj.get("background") or meta_obj.get("fanart") or "").strip()
    thumbnail = str(meta_obj.get("thumbnail") or poster or background).strip()
    resolved_logo = str(clearlogo_url or t_info.get("clearlogo") or meta_obj.get("logo") or meta_obj.get("clearlogo") or "").strip()

    art = build_art_dict(
        poster=poster,
        background=background,
        clearlogo=resolved_logo,
        thumb=thumbnail,
    )
    if art:
        list_item.setArt(art)


def add_trakt_context_menu(list_item, media_id="", media_type="movie", title="", season="", episode=""):
    s_num = parse_int_safe(season, default=0)
    e_num = parse_int_safe(episode, default=0)
    is_series = str(media_type or "").strip().lower() in ("series", "tv", "show", "season", "episode")

    if is_series and s_num <= 0 and e_num <= 0:
        lbl_watch = "Marcar serie como vista en Trakt"
        lbl_unwatch = "Quitar serie de vistos en Trakt"
    elif is_series and s_num > 0 and e_num <= 0:
        lbl_watch = "Marcar temporada como vista en Trakt"
        lbl_unwatch = "Quitar temporada de vistos en Trakt"
    else:
        lbl_watch = "Marcar como visto en Trakt"
        lbl_unwatch = "Quitar visto en Trakt"

    common = {
        "media_id": media_id,
        "media_type": media_type,
        "title": title,
        "season": str(season or ""),
        "episode": str(episode or ""),
    }
    url_watched = build_plugin_url({"action": "trakt_set_watched", **common, "watched": "1"})
    url_unwatched = build_plugin_url({"action": "trakt_set_watched", **common, "watched": "0"})
    url_reset_prog = build_plugin_url({"action": "trakt_reset_progress", **common})
    list_item.addContextMenuItems([
        (lbl_watch, f"RunPlugin({url_watched})"),
        (lbl_unwatch, f"RunPlugin({url_unwatched})"),
        ("Restablecer progreso en Trakt", f"RunPlugin({url_reset_prog})"),
    ])


def add_catalog_directory_item(cat, source, logo=""):
    cat_id = str(cat.get("id") or "").strip()
    cat_type = str(cat.get("type") or "movie").strip()
    if not cat_id:
        return

    if source == "reborn":
        label = format_reborn_catalog_label(cat)
    else:
        label = str(cat.get("name") or f"{cat_type} - {cat_id}").strip()

    url = build_plugin_url({
        "action": "catalog",
        "source": source,
        "type": cat_type,
        "id": cat_id,
    })
    li = xbmcgui.ListItem(label=label)
    if logo:
        li.setArt({"icon": logo, "thumb": logo, "fanart": logo})
    xbmcplugin.addDirectoryItem(HANDLE, url, li, isFolder=True)


def list_root_catalogs(cfg, force_refresh=False):
    if HANDLE < 0 and not force_refresh:
        return

    sources = [("pelis", "PeLiS", cfg.get("manifest_url") or "")]
    if cfg.get("reborn_manifest_url"):
        sources.append(("reborn", "Reborn", cfg.get("reborn_manifest_url") or ""))

    total_sources = len(sources)
    progress = None
    if force_refresh:
        try:
            progress = xbmcgui.DialogProgress()
            progress.create(ADDON_NAME, "Actualizando catálogos (0/{0})...".format(total_sources))
            progress.update(0, "Descargando manifest de PeLiS... (0/{0})".format(total_sources))
        except Exception:
            progress = None

    pelis_manifest = {}
    pelis_ok = False
    reborn_manifest = {}
    reborn_ok = False

    for idx, (s_key, s_label, s_url) in enumerate(sources):
        if progress is not None:
            pct = int((idx / max(total_sources, 1)) * 100)
            progress.update(pct, "Descargando {0}... ({1}/{2})".format(s_label, idx, total_sources))
        m_data, m_ok = fetch_manifest(s_url, cache_key=s_key, force_refresh=force_refresh)
        if s_key == "pelis":
            pelis_manifest, pelis_ok = m_data, m_ok
        elif s_key == "reborn":
            reborn_manifest, reborn_ok = m_data, m_ok
        if progress is not None:
            done_count = idx + 1
            pct_done = int((done_count / max(total_sources, 1)) * 100)
            progress.update(pct_done, "Completado {0} ({1}/{2})".format(s_label, done_count, total_sources))

    if progress is not None:
        try:
            progress.close()
        except Exception:
            pass

    pelis_catalogs = pelis_manifest.get("catalogs") if isinstance(pelis_manifest.get("catalogs"), list) else []
    pelis_logo = str(pelis_manifest.get("logo") or "").strip()

    reborn_catalogs = reborn_manifest.get("catalogs") if isinstance(reborn_manifest.get("catalogs"), list) else []
    reborn_logo = str(reborn_manifest.get("logo") or pelis_logo).strip()

    valid_pelis = [c for c in pelis_catalogs if isinstance(c, dict) and str(c.get("id") or "").strip()]
    valid_reborn = [
        c for c in reborn_catalogs
        if isinstance(c, dict)
        and str(c.get("id") or "").strip()
        and str(c.get("id") or "").strip() not in REBORN_SEARCH_IDS
    ]
    total_cats = len(valid_pelis) + len(valid_reborn)

    if force_refresh:
        if not cfg.get("manifest_url") and not cfg.get("reborn_manifest_url"):
            notify(ADDON_NAME, "Falta URL de PeLiS o Reborn en Ajustes", xbmcgui.NOTIFICATION_WARNING)
        elif not pelis_ok and not reborn_ok:
            notify(ADDON_NAME, "Error descargando catálogos (0 añadidos)", xbmcgui.NOTIFICATION_ERROR)
        else:
            notify(
                ADDON_NAME,
                "{0} catálogos cargados (PeLiS: {1} · Reborn: {2})".format(
                    total_cats, len(valid_pelis), len(valid_reborn)
                ),
                xbmcgui.NOTIFICATION_INFO,
            )

    if HANDLE < 0:
        if force_refresh:
            invalidate_state_caches_and_refresh()
        return

    main_logo = pelis_logo or reborn_logo

    movies_url = build_plugin_url({"action": "section_menu", "section": "movie"})
    li_movies = xbmcgui.ListItem(label="Películas")
    if main_logo:
        li_movies.setArt({"icon": main_logo, "thumb": main_logo, "fanart": main_logo})
    xbmcplugin.addDirectoryItem(HANDLE, movies_url, li_movies, isFolder=True)

    series_url = build_plugin_url({"action": "section_menu", "section": "series"})
    li_series = xbmcgui.ListItem(label="Series")
    if main_logo:
        li_series.setArt({"icon": main_logo, "thumb": main_logo, "fanart": main_logo})
    xbmcplugin.addDirectoryItem(HANDLE, series_url, li_series, isFolder=True)

    settings_url = build_plugin_url({"action": "settings_menu"})
    li_settings = xbmcgui.ListItem(label="Ajustes")
    if main_logo:
        li_settings.setArt({"icon": main_logo, "thumb": main_logo, "fanart": main_logo})
    xbmcplugin.addDirectoryItem(HANDLE, settings_url, li_settings, isFolder=True)

    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=not force_refresh)


def list_settings_menu(cfg):
    if HANDLE < 0:
        return

    pelis_manifest, _ = fetch_manifest(cfg.get("manifest_url"), cache_key="pelis")
    reborn_manifest, _ = fetch_manifest(cfg.get("reborn_manifest_url"), cache_key="reborn")
    main_logo = str(pelis_manifest.get("logo") or reborn_manifest.get("logo") or "").strip()

    cfg_url = build_plugin_url({"action": "configure"})
    li_cfg = xbmcgui.ListItem(label="URLs de manifiestos (PeLiS, Reborn)")
    if main_logo:
        li_cfg.setArt({"icon": main_logo, "thumb": main_logo})
    xbmcplugin.addDirectoryItem(HANDLE, cfg_url, li_cfg, isFolder=False)

    trakt_auth_url = build_plugin_url({"action": "trakt_auth"})
    li_ta = xbmcgui.ListItem(label="Vincular / Autorizar cuenta de Trakt")
    if main_logo:
        li_ta.setArt({"icon": main_logo, "thumb": main_logo})
    xbmcplugin.addDirectoryItem(HANDLE, trakt_auth_url, li_ta, isFolder=False)

    trakt_sync_url = build_plugin_url({"action": "trakt_sync"})
    li_ts = xbmcgui.ListItem(label="Sincronizar Trakt ahora")
    if main_logo:
        li_ts.setArt({"icon": main_logo, "thumb": main_logo})
    xbmcplugin.addDirectoryItem(HANDLE, trakt_sync_url, li_ts, isFolder=False)

    refresh_url = build_plugin_url({"action": "root", "refresh": "1"})
    li_refresh = xbmcgui.ListItem(label="Actualizar catálogos (PeLiS y Reborn)")
    if main_logo:
        li_refresh.setArt({"icon": main_logo, "thumb": main_logo})
    xbmcplugin.addDirectoryItem(HANDLE, refresh_url, li_refresh, isFolder=False)

    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=False)


def list_section_menu(cfg, params):
    if HANDLE < 0:
        return

    section = normalize_section_type(params.get("section"))
    is_series = section == "series"

    pelis_manifest, _ = fetch_manifest(cfg.get("manifest_url"), cache_key="pelis")
    reborn_manifest, _ = fetch_manifest(cfg.get("reborn_manifest_url"), cache_key="reborn")

    pelis_logo = str(pelis_manifest.get("logo") or "").strip()
    reborn_logo = str(reborn_manifest.get("logo") or pelis_logo).strip()

    if cfg.get("manifest_url"):
        url_pelis = build_plugin_url({"action": "provider_catalogs", "source": "pelis", "section": section})
        li_p = xbmcgui.ListItem(label="Catálogos PeLiS")
        if pelis_logo:
            li_p.setArt({"icon": pelis_logo, "thumb": pelis_logo, "fanart": pelis_logo})
        xbmcplugin.addDirectoryItem(HANDLE, url_pelis, li_p, isFolder=True)

    if cfg.get("reborn_manifest_url"):
        url_reborn = build_plugin_url({"action": "provider_catalogs", "source": "reborn", "section": section})
        li_r = xbmcgui.ListItem(label="Catálogos Reborn")
        if reborn_logo:
            li_r.setArt({"icon": reborn_logo, "thumb": reborn_logo, "fanart": reborn_logo})
        xbmcplugin.addDirectoryItem(HANDLE, url_reborn, li_r, isFolder=True)

    if is_series:
        url_prog = build_plugin_url({"action": "trakt_progress"})
        li_prog = xbmcgui.ListItem(label="Trakt · Series en progreso")
        if pelis_logo:
            li_prog.setArt({"icon": pelis_logo, "thumb": pelis_logo})
        xbmcplugin.addDirectoryItem(HANDLE, url_prog, li_prog, isFolder=True)

    url_wl = build_plugin_url({
        "action": "trakt_watchlist",
        "media_type": "shows" if is_series else "movies",
    })
    li_wl = xbmcgui.ListItem(label="Trakt · Watchlist")
    if pelis_logo:
        li_wl.setArt({"icon": pelis_logo, "thumb": pelis_logo})
    xbmcplugin.addDirectoryItem(HANDLE, url_wl, li_wl, isFolder=True)

    url_lists = build_plugin_url({"action": "trakt_lists", "section": section})
    li_lists = xbmcgui.ListItem(label="Trakt · Mis listas")
    if pelis_logo:
        li_lists.setArt({"icon": pelis_logo, "thumb": pelis_logo})
    xbmcplugin.addDirectoryItem(HANDLE, url_lists, li_lists, isFolder=True)

    url_search = build_plugin_url({"action": "search", "section": section})
    li_search = xbmcgui.ListItem(label="Buscar por título")
    if reborn_logo or pelis_logo:
        ic_s = reborn_logo or pelis_logo
        li_search.setArt({"icon": ic_s, "thumb": ic_s})
    xbmcplugin.addDirectoryItem(HANDLE, url_search, li_search, isFolder=True)

    url_genres = build_plugin_url({"action": "genre_folder", "section": section})
    li_genres = xbmcgui.ListItem(label="Buscar por géneros")
    if reborn_logo or pelis_logo:
        ic_g = reborn_logo or pelis_logo
        li_genres.setArt({"icon": ic_g, "thumb": ic_g})
    xbmcplugin.addDirectoryItem(HANDLE, url_genres, li_genres, isFolder=True)

    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=True)


def list_provider_catalogs(cfg, params):
    if HANDLE < 0:
        return

    source = str(params.get("source") or "pelis").strip().lower()
    section = normalize_section_type(params.get("section"))
    manifest = get_source_manifest(cfg, source)
    catalogs = manifest.get("catalogs") if isinstance(manifest.get("catalogs"), list) else []
    logo = str(manifest.get("logo") or "").strip()

    filtered = []
    for cat in catalogs:
        if not isinstance(cat, dict):
            continue
        cid = str(cat.get("id") or "").strip()
        if not cid:
            continue
        if source == "reborn" and cid in REBORN_SEARCH_IDS:
            continue
        ctype = str(cat.get("type") or "movie").strip().lower()
        cat_sec = normalize_section_type(ctype)
        if cat_sec == section:
            filtered.append(cat)

    if source == "reborn":
        root_cats = [c for c in filtered if str(c.get("id") or "").strip() in REBORN_ROOT_IDS]
        genre_cats = [c for c in filtered if str(c.get("id") or "").strip() not in REBORN_ROOT_IDS]
        for cat in root_cats:
            add_catalog_directory_item(cat, source="reborn", logo=logo)
        if genre_cats:
            rg_url = build_plugin_url({"action": "reborn_genres", "section": section})
            li_rg = xbmcgui.ListItem(label=f"Por Género ({len(genre_cats)})")
            if logo:
                li_rg.setArt({"icon": logo, "thumb": logo, "fanart": logo})
            xbmcplugin.addDirectoryItem(HANDLE, rg_url, li_rg, isFolder=True)
    else:
        for cat in filtered:
            add_catalog_directory_item(cat, source=source, logo=logo)

    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=True)


def list_reborn_genres(cfg, params=None):
    if HANDLE < 0:
        return
    section = normalize_section_type((params or {}).get("section"))
    reborn_manifest, _ = fetch_manifest(cfg.get("reborn_manifest_url"), cache_key="reborn")
    reborn_catalogs = reborn_manifest.get("catalogs") if isinstance(reborn_manifest.get("catalogs"), list) else []
    reborn_logo = str(reborn_manifest.get("logo") or "").strip()

    for cat in reborn_catalogs:
        if not isinstance(cat, dict):
            continue
        cid = str(cat.get("id") or "").strip()
        if not cid or cid in REBORN_SEARCH_IDS or cid in REBORN_ROOT_IDS:
            continue
        if normalize_section_type(cat.get("type")) != section:
            continue
        add_catalog_directory_item(cat, source="reborn", logo=reborn_logo)

    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=True)


def collect_section_genres(cfg, section):
    sources_order = []
    if cfg.get("manifest_url"):
        sources_order.append(("pelis", fetch_manifest(cfg["manifest_url"], cache_key="pelis")[0]))
    if cfg.get("reborn_manifest_url"):
        sources_order.append(("reborn", fetch_manifest(cfg["reborn_manifest_url"], cache_key="reborn")[0]))

    genres_map = {}
    for s_key, man in sources_order:
        cats = man.get("catalogs") if isinstance(man.get("catalogs"), list) else []
        for cat in cats:
            if not isinstance(cat, dict):
                continue
            cid = str(cat.get("id") or "").strip()
            if not cid or cid in REBORN_SEARCH_IDS:
                continue
            if normalize_section_type(cat.get("type")) != section:
                continue
            g_opts, _, _ = get_catalog_extra_info(cat)
            if g_opts:
                for g in g_opts:
                    genres_map.setdefault(g, (s_key, str(cat.get("type") or section), cid))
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

    pelis_manifest, _ = fetch_manifest(cfg.get("manifest_url"), cache_key="pelis")
    reborn_manifest, _ = fetch_manifest(cfg.get("reborn_manifest_url"), cache_key="reborn")
    logo = str(reborn_manifest.get("logo") or pelis_manifest.get("logo") or "").strip()

    for g_name in sorted(genres_map.keys(), key=lambda x: x.lower()):
        s_key, c_type, c_id = genres_map[g_name]
        url = build_plugin_url({
            "action": "catalog",
            "source": s_key,
            "type": c_type,
            "id": c_id,
            "genre": g_name,
            "sort_recent": "1",
        })
        li = xbmcgui.ListItem(label=g_name)
        if logo:
            li.setArt({"icon": logo, "thumb": logo, "fanart": logo})
        xbmcplugin.addDirectoryItem(HANDLE, url, li, isFolder=True)

    xbmcplugin.setContent(HANDLE, "files")
    close_handle(succeeded=True, cache_to_disc=True)


def extract_best_trakt_id(ids_obj):
    if not isinstance(ids_obj, dict):
        return ""
    imdb_id = str(ids_obj.get("imdb") or "").strip()
    if imdb_id.startswith("tt"):
        return imdb_id
    tmdb_id = ids_obj.get("tmdb")
    if tmdb_id not in (None, ""):
        clean_t = re.sub(r"\D", "", str(tmdb_id))
        if clean_t:
            return f"tmdb:{clean_t}"
    trakt_id = ids_obj.get("trakt")
    if trakt_id not in (None, ""):
        clean_tr = re.sub(r"\D", "", str(trakt_id))
        if clean_tr:
            return f"trakt:{clean_tr}"
    return ""


def fetch_tmdb_summaries_parallel(items_spec, max_workers=10):
    unique_specs = []
    seen = set()
    for tid, ser, iid in items_spec:
        clean_t = re.sub(r"\D", "", str(tid or ""))
        clean_i = str(iid or "").strip() if str(iid or "").strip().startswith("tt") else ""
        if not clean_t and not clean_i:
            continue
        key = (clean_t or clean_i, bool(ser), clean_t, clean_i)
        if key not in seen:
            seen.add(key)
            unique_specs.append(key)

    out = {}
    if not unique_specs:
        return out

    def _one(k):
        lookup_k, is_s, t_id, i_id = k
        info, dirty = fetch_tmdb_full_meta(t_id, is_series=is_s, imdb_id=i_id)
        if not info:
            return (lookup_k, is_s), {}, dirty
        return (lookup_k, is_s), {
            "title_es": info.get("title_es") or "",
            "overview": info.get("overview") or "",
            "poster": info.get("poster") or "",
            "background": info.get("background") or "",
            "description": info.get("overview") or "",
            "year": str(info.get("year") or "") if info.get("year") else "",
            "runtime": str(int(info.get("runtime_sec") or 0) // 60) if info.get("runtime_sec") else "",
            "rating": str(info.get("rating") or "") if info.get("rating") else "",
            "seasons_meta": info.get("seasons_meta") if isinstance(info.get("seasons_meta"), dict) else {},
        }, dirty

    any_dirty = False
    with ThreadPoolExecutor(max_workers=min(max_workers, len(unique_specs))) as pool:
        futs = [pool.submit(_one, k) for k in unique_specs]
        for fut in as_completed(futs):
            try:
                out_k, summ, d_flag = fut.result()
                if d_flag:
                    any_dirty = True
                if summ:
                    out[out_k] = summ
            except Exception:
                pass

    if any_dirty:
        save_artwork_cache(load_artwork_cache())
    return out


def _episode_has_streams_with_cache(cfg, base_id, season_num, ep_num, cache_store, now_ts, timeout_sec=2.0):
    clean_base = clean_val(base_id)
    if not clean_base or season_num <= 0 or ep_num <= 0:
        return False, False

    cache_k = f"{clean_base}:{season_num}:{ep_num}"
    with _STREAMS_CACHE_LOCK:
        entry = cache_store.get(cache_k)
    if isinstance(entry, dict):
        has_flag = bool(entry.get("has"))
        ts_val = float(entry.get("ts") or 0.0)
        ttl = STREAM_FOUND_TTL if has_flag else STREAM_EMPTY_TTL
        if (now_ts - ts_val) < ttl:
            return has_flag, False

    ep_id = f"{clean_base}:{season_num}:{ep_num}"
    endpoints = []
    if cfg.get("manifest_url") and clean_base.startswith(("tt", "tmdb:")):
        endpoints.append((build_stream_url(cfg["manifest_url"], "series", ep_id), "pelis"))
    if cfg.get("reborn_manifest_url"):
        endpoints.append((build_stream_url(cfg["reborn_manifest_url"], "series", ep_id), "reborn"))

    has_any = False
    for ep_url, s_key in endpoints:
        try:
            r, skipped_cd = _http_get_with_provider_health(ep_url, source_key=s_key, timeout=timeout_sec)
            if skipped_cd or r is None:
                continue
            if r.ok:
                js = r.json()
                st = js.get("streams") if isinstance(js, dict) and isinstance(js.get("streams"), list) else []
                if len(st) > 0:
                    has_any = True
                    break
        except Exception:
            pass

    with _STREAMS_CACHE_LOCK:
        cache_store[cache_k] = {"has": has_any, "ts": now_ts}
    return has_any, True


def filter_episodes_with_streams_parallel(cfg, base_id, episodes, season_num, watched_ep_nums=None, max_workers=5):
    if not episodes or not cfg.get("filter_empty_episodes"):
        return episodes
    if not cfg.get("manifest_url") and not cfg.get("reborn_manifest_url"):
        return episodes

    watched_nums = watched_ep_nums if isinstance(watched_ep_nums, set) else set()
    cache_store = load_streams_cache()
    now_ts = time.time()
    dirty = False

    pending_nums = []
    results_by_num = {}
    cached_hits = 0

    for ep in episodes:
        en = parse_int_safe(ep.get("episode"), default=0)
        if en <= 0:
            results_by_num[en] = True
            continue
        if en in watched_nums:
            results_by_num[en] = True
            continue
        cache_k = f"{clean_val(base_id)}:{season_num}:{en}"
        entry = cache_store.get(cache_k)
        if isinstance(entry, dict):
            has_flag = bool(entry.get("has"))
            ts_val = float(entry.get("ts") or 0.0)
            ttl = STREAM_FOUND_TTL if has_flag else STREAM_EMPTY_TTL
            if (now_ts - ts_val) < ttl:
                results_by_num[en] = has_flag
                cached_hits += 1
                continue
        if en not in pending_nums:
            pending_nums.append(en)

    t_net = time.time()

    def _task(en):
        return _episode_has_streams_with_cache(cfg, base_id, season_num, en, cache_store, now_ts, timeout_sec=2.0)

    if pending_nums:
        with ThreadPoolExecutor(max_workers=min(max_workers, len(pending_nums))) as pool:
            fut_map = {pool.submit(_task, en): en for en in pending_nums}
            for fut in as_completed(fut_map):
                en = fut_map[fut]
                try:
                    ok, chg = fut.result()
                    if chg:
                        dirty = True
                    results_by_num[en] = ok
                except Exception:
                    results_by_num[en] = False

    if dirty:
        save_streams_cache(cache_store)

    net_ms = int((time.time() - t_net) * 1000)
    diag(
        f"filter_episodes S{season_num}: total={len(episodes)} vistos_saltados={len(watched_nums)} "
        f"cache_hits={cached_hits} red_consultados={len(pending_nums)} en {net_ms} ms"
    )

    return [
        ep for ep in episodes
        if results_by_num.get(parse_int_safe(ep.get("episode"), default=0), False)
    ]


def list_trakt_progress(cfg):
    if HANDLE < 0:
        return
    ensure_trakt_db_fresh(cfg, show_progress=False, notify_result=False, force_full=False)
    data = trakt_fetch_paginated("/sync/watched/shows", cfg, base_params={"extended": "noseasons"}, limit=TRAKT_PAGE_LIMIT)
    if not isinstance(data, list):
        close_handle(succeeded=False)
        return

    db = _load_trakt_db_disk()
    sp = db.get("shows_progress") if isinstance(db.get("shows_progress"), dict) else {}
    pb_map = db.get("playback") if isinstance(db.get("playback"), dict) else {}

    active_rows = []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        show = entry.get("show") if isinstance(entry.get("show"), dict) else {}
        ids = show.get("ids") if isinstance(show.get("ids"), dict) else {}
        sid = extract_best_trakt_id(ids)
        if not sid:
            continue
        title = str(show.get("title") or "Serie").strip()
        year = str(show.get("year") or "").strip()
        tmdb_num = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
        imdb_val = str(ids.get("imdb") or "").strip()

        keys = _build_show_lookup_keys(media_id=sid, imdb_id=imdb_val, tmdb_id=tmdb_num, title=title)
        prog_rec = {}
        for k in keys:
            if isinstance(sp.get(k), dict):
                prog_rec = sp[k]
                break

        completed = parse_int_safe(prog_rec.get("completed"), default=0)
        aired = parse_int_safe(prog_rec.get("aired"), default=0)
        has_playback = _has_any_show_playback_progress(pb_map, imdb_id=imdb_val, tmdb_id=tmdb_num, media_id=sid)

        if aired > 0 and completed >= aired and not has_playback:
            continue

        last_watched_str = str(entry.get("last_watched_at") or "").strip()
        active_rows.append((last_watched_str, sid, title, year, tmdb_num, imdb_val))

    active_rows.sort(key=lambda r: r[0], reverse=True)
    active_rows = active_rows[:WIDGET_MAX_ITEMS]

    specs = [(r[4], True, r[5]) for r in active_rows if r[4] or r[5]]
    summaries = fetch_tmdb_summaries_parallel(specs)

    metas = []
    for _, sid, title, year, tmdb_num, imdb_val in active_rows:
        lk = tmdb_num or imdb_val
        t_sum = summaries.get((lk, True), {}) if lk else {}
        es_title = str(t_sum.get("title_es") or "").strip() or title
        overview_es = str(t_sum.get("overview") or t_sum.get("description") or "").strip()
        metas.append({
            "id": sid,
            "type": "series",
            "name": es_title,
            "orig_title": title,
            "tmdb_id": tmdb_num,
            "imdb_id": imdb_val,
            "poster": t_sum.get("poster") or "",
            "background": t_sum.get("background") or "",
            "description": overview_es,
            "overview": overview_es,
            "releaseInfo": year or t_sum.get("year") or "",
            "runtime": t_sum.get("runtime") or "",
            "imdbRating": t_sum.get("rating") or "",
        })

    render_metas_directory(cfg, metas, default_type="series", source="pelis")
    xbmcplugin.setContent(HANDLE, "tvshows")
    close_handle(succeeded=True, cache_to_disc=False)


def list_trakt_watchlist(cfg, params):
    if HANDLE < 0:
        return
    mtype = str(params.get("media_type") or "movies").strip().lower()
    if mtype not in ("movies", "shows"):
        mtype = "movies"
    is_series = mtype == "shows"

    data = trakt_request("GET", f"/sync/watchlist/{mtype}", cfg, auth_required=True)
    if not isinstance(data, list):
        data = trakt_request("GET", "/sync/watchlist", cfg, params={"extended": "full"}, auth_required=True)
    if not isinstance(data, list):
        close_handle(succeeded=False)
        return

    raw_rows = []
    specs = []
    for entry in data:
        if len(raw_rows) >= WIDGET_MAX_ITEMS:
            break
        if not isinstance(entry, dict):
            continue
        etype = str(entry.get("type") or "").strip().lower()
        if etype in ("movie", "show", "episode"):
            if is_series and etype == "movie":
                continue
            if (not is_series) and etype in ("show", "episode"):
                continue

        obj = entry.get("show" if is_series else "movie")
        if not isinstance(obj, dict):
            obj = entry.get("movie") if isinstance(entry.get("movie"), dict) else entry.get("show")
        if not isinstance(obj, dict):
            continue

        ids = obj.get("ids") if isinstance(obj.get("ids"), dict) else {}
        mid = extract_best_trakt_id(ids)
        if not mid:
            continue
        title = str(obj.get("title") or "Sin título").strip()
        year = str(obj.get("year") or "").strip()
        tmdb_num = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
        imdb_val = str(ids.get("imdb") or "").strip()
        if tmdb_num or imdb_val:
            specs.append((tmdb_num, is_series, imdb_val))
        raw_rows.append((mid, title, year, tmdb_num, imdb_val))

    summaries = fetch_tmdb_summaries_parallel(specs)
    metas = []
    for mid, title, year, tmdb_num, imdb_val in raw_rows:
        lk = tmdb_num or imdb_val
        t_sum = summaries.get((lk, is_series), {}) if lk else {}
        es_title = str(t_sum.get("title_es") or "").strip() or title
        overview_es = str(t_sum.get("overview") or t_sum.get("description") or "").strip()
        metas.append({
            "id": mid,
            "type": "series" if is_series else "movie",
            "name": es_title,
            "orig_title": title,
            "tmdb_id": tmdb_num,
            "imdb_id": imdb_val,
            "poster": t_sum.get("poster") or "",
            "background": t_sum.get("background") or "",
            "description": overview_es,
            "overview": overview_es,
            "releaseInfo": year or t_sum.get("year") or "",
            "runtime": t_sum.get("runtime") or "",
            "imdbRating": t_sum.get("rating") or "",
        })

    render_metas_directory(cfg, metas, default_type="series" if is_series else "movie", source="pelis")
    xbmcplugin.setContent(HANDLE, "tvshows" if is_series else "movies")
    close_handle(succeeded=True, cache_to_disc=False)


def list_trakt_user_lists(cfg, params):
    if HANDLE < 0:
        return

    section = normalize_section_type(params.get("section"))
    user_slug = str(params.get("user_slug") or "").strip()
    list_slug = str(params.get("list_slug") or "").strip()
    popular_mode = str(params.get("popular") or "").strip() == "1"

    if not user_slug or not list_slug:
        if popular_mode:
            pop_data = trakt_request("GET", "/lists/popular", cfg, params={"limit": "40"}, auth_required=False, notify_missing=False)
            if not isinstance(pop_data, list):
                close_handle(succeeded=False)
                return

            for entry in pop_data:
                if not isinstance(entry, dict):
                    continue
                lst = entry.get("list") if isinstance(entry.get("list"), dict) else entry
                if not isinstance(lst, dict):
                    continue
                l_name = str(lst.get("name") or "Lista popular").strip()
                l_ids = lst.get("ids") if isinstance(lst.get("ids"), dict) else {}
                l_slug = str(l_ids.get("slug") or l_ids.get("trakt") or "").strip()
                usr = lst.get("user") if isinstance(lst.get("user"), dict) else {}
                u_ids = usr.get("ids") if isinstance(usr.get("ids"), dict) else {}
                u_slug = str(u_ids.get("slug") or usr.get("username") or "").strip()
                if not l_slug or not u_slug:
                    continue
                url = build_plugin_url({
                    "action": "trakt_lists",
                    "user_slug": u_slug,
                    "list_slug": l_slug,
                    "section": section,
                })
                li = xbmcgui.ListItem(label=f"{l_name} ({u_slug})")
                xbmcplugin.addDirectoryItem(HANDLE, url, li, isFolder=True)

            xbmcplugin.setContent(HANDLE, "files")
            close_handle(succeeded=True, cache_to_disc=False)
            return

        pop_folder_url = build_plugin_url({
            "action": "trakt_lists",
            "popular": "1",
            "section": section,
        })
        li_pop = xbmcgui.ListItem(label="Listas públicas populares")
        xbmcplugin.addDirectoryItem(HANDLE, pop_folder_url, li_pop, isFolder=True)

        lists_data = trakt_request("GET", "/users/me/lists", cfg, auth_required=True)
        if isinstance(lists_data, list):
            for lst in lists_data:
                if not isinstance(lst, dict):
                    continue
                l_name = str(lst.get("name") or "Lista").strip()
                l_ids = lst.get("ids") if isinstance(lst.get("ids"), dict) else {}
                l_slug = str(l_ids.get("slug") or l_ids.get("trakt") or "").strip()
                usr = lst.get("user") if isinstance(lst.get("user"), dict) else {}
                u_ids = usr.get("ids") if isinstance(usr.get("ids"), dict) else {}
                u_slug = str(u_ids.get("slug") or usr.get("username") or "me").strip()
                if not l_slug:
                    continue
                url = build_plugin_url({
                    "action": "trakt_lists",
                    "user_slug": u_slug,
                    "list_slug": l_slug,
                    "section": section,
                })
                li = xbmcgui.ListItem(label=l_name)
                xbmcplugin.addDirectoryItem(HANDLE, url, li, isFolder=True)

        xbmcplugin.setContent(HANDLE, "files")
        close_handle(succeeded=True, cache_to_disc=False)
        return

    items_data = trakt_request("GET", f"/users/{user_slug}/lists/{list_slug}/items", cfg, auth_required=True)
    if not isinstance(items_data, list):
        items_data = trakt_request("GET", f"/users/{user_slug}/lists/{list_slug}/items", cfg, auth_required=False, notify_missing=False)
    if not isinstance(items_data, list) and user_slug != "me":
        items_data = trakt_request("GET", f"/users/me/lists/{list_slug}/items", cfg, auth_required=True)
    if not isinstance(items_data, list):
        close_handle(succeeded=False)
        return

    raw_rows = []
    specs = []
    for entry in items_data:
        if len(raw_rows) >= WIDGET_MAX_ITEMS:
            break
        if not isinstance(entry, dict):
            continue
        itype = str(entry.get("type") or "").strip().lower()
        obj = entry.get("show") if isinstance(entry.get("show"), dict) else (
            entry.get("movie") if isinstance(entry.get("movie"), dict) else None
        )
        if not isinstance(obj, dict):
            continue
        is_series = (itype in ("show", "series", "tv", "episode")) or ("show" in entry and not isinstance(entry.get("movie"), dict))
        if (section == "series" and not is_series) or (section == "movie" and is_series):
            continue

        ids = obj.get("ids") if isinstance(obj.get("ids"), dict) else {}
        mid = extract_best_trakt_id(ids)
        if not mid:
            continue
        title = str(obj.get("title") or "Sin título").strip()
        year = str(obj.get("year") or "").strip()
        tmdb_num = re.sub(r"\D", "", str(ids.get("tmdb") or ""))
        imdb_val = str(ids.get("imdb") or "").strip()
        if tmdb_num or imdb_val:
            specs.append((tmdb_num, is_series, imdb_val))
        raw_rows.append((mid, is_series, title, year, tmdb_num, imdb_val))

    summaries = fetch_tmdb_summaries_parallel(specs)
    metas = []
    for mid, is_ser, title, year, tmdb_num, imdb_val in raw_rows:
        lk = tmdb_num or imdb_val
        t_sum = summaries.get((lk, is_ser), {}) if lk else {}
        es_title = str(t_sum.get("title_es") or "").strip() or title
        overview_es = str(t_sum.get("overview") or t_sum.get("description") or "").strip()
        metas.append({
            "id": mid,
            "type": "series" if is_ser else "movie",
            "name": es_title,
            "orig_title": title,
            "tmdb_id": tmdb_num,
            "imdb_id": imdb_val,
            "poster": t_sum.get("poster") or "",
            "background": t_sum.get("background") or "",
            "description": overview_es,
            "overview": overview_es,
            "releaseInfo": year or t_sum.get("year") or "",
            "runtime": t_sum.get("runtime") or "",
            "imdbRating": t_sum.get("rating") or "",
        })

    render_metas_directory(cfg, metas, default_type=section, source="pelis")
    xbmcplugin.setContent(HANDLE, "tvshows" if section == "series" else "movies")
    close_handle(succeeded=True, cache_to_disc=False)


def get_source_manifest_url(cfg, source):
    if source == "reborn" and cfg.get("reborn_manifest_url"):
        return cfg["reborn_manifest_url"]
    return cfg["manifest_url"]


def get_source_manifest(cfg, source):
    if source == "reborn" and cfg.get("reborn_manifest_url"):
        data, _ = fetch_manifest(cfg["reborn_manifest_url"], cache_key="reborn")
        return data
    data, _ = fetch_manifest(cfg["manifest_url"], cache_key="pelis")
    return data


def render_metas_directory(cfg, metas, default_type="movie", source="pelis"):
    deduped_metas = _dedupe_metas(metas)
    limited_metas = deduped_metas[:WIDGET_MAX_ITEMS]
    tmdb_by_idx = enrich_metas_with_tmdb(limited_metas, default_type=default_type)
    count = 0

    for idx, meta in enumerate(limited_metas):
        if not isinstance(meta, dict):
            continue
        item_id = str(meta.get("id") or "").strip()
        item_type = str(meta.get("type") or default_type).strip().lower()
        t_info = tmdb_by_idx.get(idx) if isinstance(tmdb_by_idx.get(idx), dict) else {}
        base_title = str(t_info.get("title_es") or meta.get("name") or meta.get("title") or "Sin título").strip()
        orig_title = str(meta.get("orig_title") or meta.get("name") or meta.get("title") or base_title).strip()
        if not item_id:
            continue

        clearlogo_url = str(t_info.get("clearlogo") or "").strip()
        poster_url = str(t_info.get("poster") or meta.get("poster") or "").strip()
        bg_url = str(t_info.get("background") or meta.get("background") or meta.get("fanart") or "").strip()
        is_series = item_type in ("series", "tv", "show", "anime", "anime.series")
        tmdb_id = extract_tmdb_id(meta)
        imdb_id = extract_imdb_id(meta)
        duration_sec = int(t_info.get("runtime_sec") or 0) or extract_duration_seconds(meta)

        watched_flag = False
        resume_info = None
        show_watched_eps = 0
        show_total_eps = 0

        if is_series:
            seasons_m = t_info.get("seasons_meta") if isinstance(t_info.get("seasons_meta"), dict) else {}
            pos_seasons = [
                (parse_int_safe(k_s, default=-1), s_val)
                for k_s, s_val in seasons_m.items()
                if parse_int_safe(k_s, default=-1) > 0 and isinstance(s_val, dict)
            ]
            if pos_seasons:
                for _, s_val in pos_seasons:
                    show_total_eps += parse_int_safe(s_val.get("episode_count"), default=0)
            elif "0" in seasons_m and isinstance(seasons_m["0"], dict):
                show_total_eps += parse_int_safe(seasons_m["0"].get("episode_count"), default=0)

            w_orig = get_show_watched_count(cfg, media_id=item_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=orig_title)
            w_es = get_show_watched_count(cfg, media_id=item_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=base_title)
            show_watched_eps = max(w_orig, w_es)
            watched_flag = (show_watched_eps > 0 and show_total_eps > 0 and show_watched_eps >= show_total_eps)
        else:
            resume_info = get_trakt_resume_info(
                cfg,
                media_id=item_id,
                imdb_id=imdb_id,
                tmdb_id=tmdb_id,
                is_series=False,
                duration_sec=duration_sec,
            )
            if not resume_info:
                watched_flag = is_item_watched_in_trakt(
                    cfg,
                    media_id=item_id,
                    imdb_id=imdb_id,
                    tmdb_id=tmdb_id,
                    title=orig_title,
                    is_series=False,
                ) or is_item_watched_in_trakt(
                    cfg,
                    media_id=item_id,
                    imdb_id=imdb_id,
                    tmdb_id=tmdb_id,
                    title=base_title,
                    is_series=False,
                )

        li = xbmcgui.ListItem(label=base_title)
        apply_meta_artwork_and_info(
            li,
            meta,
            default_mediatype="tvshow" if is_series else "movie",
            clearlogo_url=clearlogo_url,
            is_watched=watched_flag,
            resume_info=resume_info,
            tmdb_info=t_info,
        )

        if is_series:
            apply_episode_counts_to_listitem(li, watched_count=show_watched_eps, total_count=show_total_eps)
            best_series_id = extract_pelis_compatible_id(meta, fallback_id=item_id)
            add_trakt_context_menu(li, media_id=best_series_id, media_type="series", title=base_title)
            target_url = build_plugin_url({
                "action": "seasons",
                "source": source,
                "meta_type": item_type,
                "series_id": item_id,
                "title": base_title,
                "poster": poster_url,
                "background": bg_url,
                "clearlogo": clearlogo_url,
            })
            xbmcplugin.addDirectoryItem(HANDLE, target_url, li, isFolder=True)
        else:
            best_movie_id = extract_pelis_compatible_id(meta, fallback_id=item_id)
            add_trakt_context_menu(li, media_id=best_movie_id, media_type="movie", title=base_title)
            li.setProperty("IsPlayable", "true")
            target_url = build_plugin_url({
                "action": "play",
                "source": source,
                "meta_type": item_type,
                "media_type": "movie",
                "media_id": item_id,
                "title": base_title,
                "duration_sec": str(duration_sec) if duration_sec > 0 else "",
                "poster": poster_url,
                "background": bg_url,
                "clearlogo": clearlogo_url,
            })
            xbmcplugin.addDirectoryItem(HANDLE, target_url, li, isFolder=False)
        count += 1
    return count


def list_catalog_items(cfg, params):
    if HANDLE < 0:
        return

    source = str(params.get("source") or "pelis").strip().lower()
    media_type = str(params.get("type") or "movie").strip()
    catalog_id = str(params.get("id") or "").strip()
    genre_val = str(params.get("genre") or "").strip()
    skip_str = str(params.get("skip") or "").strip()
    sort_recent = str(params.get("sort_recent") or "").strip() == "1"

    if not catalog_id:
        close_handle(succeeded=False)
        return

    source_manifest = get_source_manifest(cfg, source)
    cat_def = get_catalog_definition(source_manifest, media_type, catalog_id)
    genre_options, default_genre, supports_skip = get_catalog_extra_info(cat_def)

    if str(params.get("pick_genre") or "") == "1" and genre_options:
        idx = xbmcgui.Dialog().select("Filtrar por género / categoría", genre_options)
        if idx >= 0:
            genre_val = genre_options[idx]
            skip_str = ""

    active_genre = genre_val or default_genre
    extra_args = {}
    if active_genre:
        extra_args["genre"] = active_genre
    if skip_str.isdigit() and int(skip_str) > 0:
        extra_args["skip"] = int(skip_str)

    source_manifest_url = get_source_manifest_url(cfg, source)
    cat_url = build_catalog_url(source_manifest_url, media_type, catalog_id, extra_args=extra_args)
    log(f"Consultando catálogo ({source}): {cat_url}")

    try:
        resp, skipped_cd = _http_get_with_provider_health(cat_url, source_key=source, timeout=TIMEOUT)
        if skipped_cd or resp is None:
            close_handle(succeeded=False)
            return
        payload = resp.json()
    except Exception as exc:
        log(f"Error consultando catálogo '{cat_url}': {exc}", xbmc.LOGERROR)
        notify(ADDON_NAME, "Error al cargar el catálogo", xbmcgui.NOTIFICATION_ERROR)
        close_handle(succeeded=False)
        return

    if cfg.get("show_filter_in_catalogs") and len(genre_options) > 1:
        filter_label = f"Filtrar por género / categoría ({active_genre or 'Todos'})..."
        filter_url = build_plugin_url({
            "action": "catalog",
            "source": source,
            "type": media_type,
            "id": catalog_id,
            "pick_genre": "1",
        })
        li_filter = xbmcgui.ListItem(label=filter_label)
        xbmcplugin.addDirectoryItem(HANDLE, filter_url, li_filter, isFolder=True)

    metas = _dedupe_metas(payload.get("metas") if isinstance(payload.get("metas"), list) else [])
    if sort_recent and metas:
        tmdb_tmp = enrich_metas_with_tmdb(metas, default_type=media_type)
        ordered_pairs = sorted(
            enumerate(metas),
            key=lambda pair: (
                int((tmdb_tmp.get(pair[0]) or {}).get("year") or 0) or extract_year_value(pair[1]),
                -pair[0],
            ),
            reverse=True,
        )
        metas = [item for _, item in ordered_pairs]

    rendered_count = render_metas_directory(cfg, metas, default_type=media_type, source=source)

    page_size = int(cat_def.get("pageSize") or 50)
    current_skip = int(skip_str) if skip_str.isdigit() else 0
    if supports_skip and rendered_count >= min(page_size, 20):
        next_skip = current_skip + rendered_count
        next_url = build_plugin_url({
            "action": "catalog",
            "source": source,
            "type": media_type,
            "id": catalog_id,
            "genre": active_genre,
            "skip": str(next_skip),
            "sort_recent": "1" if sort_recent else "",
        })
        li_next = xbmcgui.ListItem(label=f"Página siguiente » ({next_skip + 1}+)")
        xbmcplugin.addDirectoryItem(HANDLE, next_url, li_next, isFolder=True)

    xbmcplugin.setContent(HANDLE, "tvshows" if media_type in ("series", "tv", "anime") else "movies")
    close_handle(succeeded=True, cache_to_disc=False)


def _search_single_provider(source_key, manifest_url, section, query):
    if not manifest_url:
        return []
    in_cd, rem = is_provider_in_cooldown(source_key)
    if in_cd:
        diag(f"Búsqueda omitida en '{source_key}' por cooldown ({rem}s restantes).")
        return []

    manifest, _ = fetch_manifest(manifest_url, cache_key=source_key)
    cat_id = find_search_catalog_id(manifest, section)
    if not cat_id:
        if source_key == "reborn":
            cat_id = "reborn-series" if section == "series" else "reborn-movies"
        else:
            cat_id = "search"

    search_endpoint = build_catalog_url(manifest_url, section, cat_id, extra_args={"search": query})
    log(f"Buscando en {source_key} ({section}): {search_endpoint}")
    try:
        resp, skipped_cd = _http_get_with_provider_health(search_endpoint, source_key=source_key, timeout=TIMEOUT)
        if skipped_cd or resp is None:
            return []
        data = resp.json()
        metas = data.get("metas") if isinstance(data, dict) and isinstance(data.get("metas"), list) else []
        return [m for m in metas if isinstance(m, dict)]
    except Exception as exc:
        log(f"Error buscando en {source_key} ({section}): {exc}", xbmc.LOGWARNING)
        return []


def search_catalogs(cfg, params):
    if HANDLE < 0:
        return

    section = normalize_section_type(params.get("section"))
    is_series = section == "series"
    query = clean_val(params.get("q"))
    if not query:
        prompt_lbl = "Buscar serie" if is_series else "Buscar película"
        entered = xbmcgui.Dialog().input(prompt_lbl, type=xbmcgui.INPUT_ALPHANUM)
        if not entered:
            close_handle(succeeded=False)
            return
        query = entered.strip()

    targets = []
    if cfg.get("reborn_manifest_url"):
        targets.append(("reborn", cfg["reborn_manifest_url"]))
    if cfg.get("manifest_url"):
        targets.append(("pelis", cfg["manifest_url"]))

    if not targets:
        notify(ADDON_NAME, "No hay proveedores configurados", xbmcgui.NOTIFICATION_WARNING)
        close_handle(succeeded=False)
        return

    combined_metas = []
    if len(targets) == 1:
        s_key, s_url = targets[0]
        combined_metas = _search_single_provider(s_key, s_url, section, query)
    else:
        with ThreadPoolExecutor(max_workers=len(targets)) as pool:
            futs = [pool.submit(_search_single_provider, s_key, s_url, section, query) for s_key, s_url in targets]
            for fut in as_completed(futs):
                try:
                    combined_metas.extend(fut.result() or [])
                except Exception:
                    pass

    if not combined_metas:
        notify(ADDON_NAME, f"Sin resultados para '{query}'", xbmcgui.NOTIFICATION_INFO)
        close_handle(succeeded=False)
        return

    primary_source = "reborn" if cfg.get("reborn_manifest_url") else "pelis"
    render_metas_directory(cfg, combined_metas, default_type=section, source=primary_source)
    xbmcplugin.setContent(HANDLE, "tvshows" if is_series else "movies")
    close_handle(succeeded=True, cache_to_disc=False)


def extract_pelis_compatible_id(meta_obj, fallback_id=""):
    if isinstance(meta_obj, dict):
        imdb_id = clean_val(meta_obj.get("imdb_id"))
        if imdb_id.startswith("tt"):
            return imdb_id

        moviedb_id = clean_val(meta_obj.get("moviedb_id") or meta_obj.get("tmdb_id"))
        if moviedb_id:
            clean_num = re.sub(r"\D", "", moviedb_id)
            if clean_num:
                return f"tmdb:{clean_num}"

        raw_id = clean_val(meta_obj.get("id"))
        if raw_id.startswith(("tt", "tmdb:")):
            return raw_id

    return clean_val(fallback_id)


def _fetch_tmdb_tv_videos(tmdb_num):
    clean_t = re.sub(r"\D", "", str(tmdb_num or ""))
    if not clean_t:
        return []
    videos = []
    try:
        r_show = requests.get(
            f"https://api.themoviedb.org/3/tv/{clean_t}",
            params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES"},
            timeout=5,
        )
        if not r_show.ok:
            return []
        seasons_list = r_show.json().get("seasons") or []
        s_nums = []
        for s in seasons_list:
            if not isinstance(s, dict):
                continue
            sn = parse_int_safe(s.get("season_number"), default=-1)
            air_d = str(s.get("air_date") or "").strip()
            if sn >= 0 and air_d and is_aired_date(air_d, require_valid_date=True):
                s_nums.append(sn)

        def _fetch_season(sn):
            out_eps = []
            try:
                r_ep = requests.get(
                    f"https://api.themoviedb.org/3/tv/{clean_t}/season/{sn}",
                    params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES"},
                    timeout=5,
                )
                if r_ep.ok:
                    eps = r_ep.json().get("episodes") or []
                    for e in eps:
                        if not isinstance(e, dict):
                            continue
                        en = parse_int_safe(e.get("episode_number"), default=0)
                        air_e = str(e.get("air_date") or "").strip()
                        if en > 0 and air_e and is_aired_date(air_e, require_valid_date=True):
                            ep_rate = 0.0
                            try:
                                ep_rate = round(float(e.get("vote_average") or 0.0), 1)
                            except Exception:
                                ep_rate = 0.0
                            out_eps.append({
                                "season": sn,
                                "episode": en,
                                "title": e.get("name") or f"Episodio {en}",
                                "overview": e.get("overview") or "",
                                "thumbnail": f"https://image.tmdb.org/t/p/w500{e['still_path']}" if e.get("still_path") else "",
                                "runtime": e.get("runtime") or "",
                                "released": air_e,
                                "rating": ep_rate,
                            })
            except Exception:
                pass
            return out_eps

        if s_nums:
            with ThreadPoolExecutor(max_workers=min(8, len(s_nums))) as pool:
                for res_list in pool.map(_fetch_season, s_nums):
                    videos.extend(res_list)
    except Exception as exc:
        log(f"Error obteniendo episodios de TMDb TV {clean_t}: {exc}", xbmc.LOGWARNING)
    return videos


def _merge_provider_and_tmdb_videos(provider_videos, tmdb_videos):
    merged_by_key = {}
    for tv in (tmdb_videos or []):
        if not isinstance(tv, dict):
            continue
        sn = parse_int_safe(tv.get("season"), default=-1)
        en = parse_int_safe(tv.get("episode"), default=0)
        if sn >= 0 and en > 0:
            merged_by_key[(sn, en)] = dict(tv)

    for pv in (provider_videos or []):
        if not isinstance(pv, dict):
            continue
        sn = parse_int_safe(pv.get("season"), default=-1)
        en = parse_int_safe(pv.get("episode"), default=0)
        if sn < 0:
            continue
        key = (sn, en)
        base = dict(merged_by_key.get(key) or {})
        for k, v in pv.items():
            if v not in (None, ""):
                base[k] = v
        merged_by_key[key] = base

    return list(merged_by_key.values())


def fetch_series_meta(cfg, series_id, source="pelis", meta_type="series", series_title=""):
    clean_sid = clean_val(series_id)
    if not clean_sid:
        return {}

    t0 = time.time()
    cache_key = f"{source}:{meta_type}:{clean_sid}"
    now_ts = time.time()
    meta_cache = load_series_meta_cache()
    cached_entry = meta_cache.get(cache_key)
    if isinstance(cached_entry, dict) and isinstance(cached_entry.get("meta"), dict):
        if (now_ts - float(cached_entry.get("ts") or 0.0)) < SERIES_META_CACHE_TTL:
            diag(f"fetch_series_meta CACHE HIT ({cache_key}) en {int((time.time()-t0)*1000)} ms")
            return cached_entry["meta"]

    bridged_id = bridge_foreign_id_to_pelis(cfg, clean_sid, meta_type="series", title=series_title)
    candidate_ids = [clean_sid]
    if bridged_id and bridged_id not in candidate_ids:
        candidate_ids.append(bridged_id)

    urls_to_try = []
    types_to_try = ["series"]
    if meta_type and meta_type not in ("series",):
        types_to_try.insert(0, meta_type)

    if source == "reborn" and cfg.get("reborn_manifest_url"):
        for cid in candidate_ids:
            for t in types_to_try:
                u = build_meta_url(cfg["reborn_manifest_url"], t, cid)
                if (u, "reborn") not in urls_to_try:
                    urls_to_try.append((u, "reborn"))

    if cfg.get("manifest_url"):
        for cid in candidate_ids:
            if not cid.startswith(("tt", "tmdb:")):
                continue
            for t in types_to_try:
                u = build_meta_url(cfg["manifest_url"], t, cid)
                if (u, "pelis") not in urls_to_try:
                    urls_to_try.append((u, "pelis"))

    if source != "reborn" and cfg.get("reborn_manifest_url"):
        for cid in candidate_ids:
            for t in types_to_try:
                u = build_meta_url(cfg["reborn_manifest_url"], t, cid)
                if (u, "reborn") not in urls_to_try:
                    urls_to_try.append((u, "reborn"))

    fallback_meta = {}
    best_provider_meta = {}
    best_count = 0

    for meta_url, s_key in urls_to_try:
        log(f"Consultando meta de serie: {meta_url}")
        try:
            resp, skipped_cd = _http_get_with_provider_health(meta_url, source_key=s_key, timeout=6.0)
            if skipped_cd or resp is None:
                continue
            data = resp.json()
            if isinstance(data, dict) and isinstance(data.get("meta"), dict):
                meta_obj = data["meta"]
                if not fallback_meta:
                    fallback_meta = meta_obj
                vids = meta_obj.get("videos") if isinstance(meta_obj.get("videos"), list) else []
                if len(vids) > best_count:
                    best_count = len(vids)
                    best_provider_meta = meta_obj
        except Exception as exc:
            log(f"Error consultando meta de serie '{meta_url}': {exc}", xbmc.LOGWARNING)

    base_meta = best_provider_meta or fallback_meta
    prov_videos = base_meta.get("videos") if isinstance(base_meta.get("videos"), list) else []

    tmdb_num = (
        extract_tmdb_id(base_meta)
        or (bridged_id.split(":", 1)[1] if bridged_id.startswith("tmdb:") else "")
        or (clean_sid.split(":", 1)[1] if clean_sid.startswith("tmdb:") else "")
    )
    imdb_id = (
        extract_imdb_id(base_meta)
        or (bridged_id.split(":", 1)[0] if bridged_id.startswith("tt") else "")
        or (clean_sid.split(":", 1)[0] if clean_sid.startswith("tt") else "")
    )
    if not tmdb_num and imdb_id:
        tmdb_num = resolve_tmdb_id_from_imdb(imdb_id, is_series=True)

    final_meta = base_meta
    if tmdb_num:
        tmdb_vids = _fetch_tmdb_tv_videos(tmdb_num)
        if tmdb_vids:
            merged = dict(base_meta)
            merged["videos"] = _merge_provider_and_tmdb_videos(prov_videos, tmdb_vids)
            if not merged.get("tmdb_id"):
                merged["tmdb_id"] = tmdb_num
            if imdb_id and not merged.get("imdb_id"):
                merged["imdb_id"] = imdb_id
            final_meta = merged

    if isinstance(final_meta, dict) and final_meta:
        meta_cache[cache_key] = {"ts": now_ts, "meta": final_meta}
        save_series_meta_cache(meta_cache)

    diag(f"fetch_series_meta RED ({cache_key}) en {int((time.time()-t0)*1000)} ms")
    return final_meta


def list_series_seasons(cfg, params):
    if HANDLE < 0:
        return

    t_start = time.time()
    try:
        source = str(params.get("source") or "pelis").strip().lower()
        meta_type = str(params.get("meta_type") or "series").strip().lower()
        series_id = str(params.get("series_id") or "").strip()
        series_title = str(params.get("title") or "Serie").strip()
        poster = str(params.get("poster") or "").strip()
        background = str(params.get("background") or "").strip()
        clearlogo = str(params.get("clearlogo") or "").strip()

        if not series_id:
            close_handle(succeeded=False)
            return

        meta = fetch_series_meta(cfg, series_id, source=source, meta_type=meta_type, series_title=series_title)
        videos = meta.get("videos") if isinstance(meta.get("videos"), list) else []
        tmdb_id = extract_tmdb_id(meta) or (series_id.split(":", 1)[1] if series_id.startswith("tmdb:") else "")
        imdb_id = extract_imdb_id(meta) or (series_id.split(":", 1)[0] if series_id.startswith("tt") else "")

        tmdb_full = {}
        if tmdb_id or imdb_id:
            tmdb_full, dirty = fetch_tmdb_full_meta(tmdb_id, is_series=True, imdb_id=imdb_id)
            if dirty:
                save_artwork_cache(load_artwork_cache())

        series_title_es = str(tmdb_full.get("title_es") or "").strip() or series_title
        orig_show_title = str(meta.get("name") or series_title).strip()
        poster = str(tmdb_full.get("poster") or poster or meta.get("poster") or "").strip()
        background = str(tmdb_full.get("background") or background or meta.get("background") or "").strip()
        clearlogo = str(clearlogo or tmdb_full.get("clearlogo") or meta.get("logo") or meta.get("clearlogo") or "").strip()
        show_rating = float(tmdb_full.get("rating") or 0.0) or extract_rating_value(meta)
        seasons_meta = tmdb_full.get("seasons_meta") if isinstance(tmdb_full.get("seasons_meta"), dict) else {}

        pelis_base_id = extract_pelis_compatible_id(meta, fallback_id=series_id)

        aired_season_eps = {}
        season_dates = {}
        for v in videos:
            if not isinstance(v, dict):
                continue
            sn = parse_int_safe(v.get("season"), default=-1)
            if sn < 0:
                continue
            rel_d = str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip()
            if not is_aired_date(rel_d, require_valid_date=False):
                continue
            aired_season_eps[sn] = aired_season_eps.get(sn, 0) + 1
            if rel_d and sn not in season_dates:
                season_dates[sn] = rel_d

        valid_seasons = set()
        for sn, cnt in aired_season_eps.items():
            if cnt > 0:
                s_info = seasons_meta.get(str(sn)) if isinstance(seasons_meta.get(str(sn)), dict) else {}
                s_air = str(s_info.get("air_date") or season_dates.get(sn) or "").strip()
                if not s_air or is_aired_date(s_air, require_valid_date=True):
                    valid_seasons.add(sn)

        for k_str, s_info in seasons_meta.items():
            sn = parse_int_safe(k_str, default=-1)
            if sn < 0 or not isinstance(s_info, dict):
                continue
            s_air = str(s_info.get("air_date") or "").strip()
            ep_cnt = parse_int_safe(s_info.get("episode_count"), default=0)
            if s_air and is_aired_date(s_air, require_valid_date=True) and ep_cnt > 0:
                valid_seasons.add(sn)
                if sn not in aired_season_eps:
                    aired_season_eps[sn] = ep_cnt
                season_dates[sn] = s_air

        positive_seasons = sorted(sn for sn in valid_seasons if sn > 0)
        seasons_found = positive_seasons if positive_seasons else (
            [0] if 0 in valid_seasons else []
        )

        if not seasons_found:
            notify(ADDON_NAME, "No se encontraron temporadas estrenadas", xbmcgui.NOTIFICATION_INFO)
            close_handle(succeeded=False)
            return

        _get_trakt_show_progress_detail(
            cfg,
            media_id=pelis_base_id or series_id,
            imdb_id=imdb_id,
            tmdb_id=tmdb_id,
            title=orig_show_title,
        )

        for s_num in seasons_found:
            s_info = seasons_meta.get(str(s_num)) if isinstance(seasons_meta.get(str(s_num)), dict) else {}
            air_date = str(s_info.get("air_date") or season_dates.get(s_num) or "").strip()
            ep_total = aired_season_eps.get(s_num) or parse_int_safe(s_info.get("episode_count"), default=0)
            s_rating = float(s_info.get("rating") or 0.0) or show_rating
            s_poster = str(s_info.get("poster") or poster).strip()

            sub_parts = []
            if air_date:
                sub_parts.append(air_date[:10])
            if ep_total > 0:
                sub_parts.append(f"{ep_total} episodios")
            sub_label = " · ".join(sub_parts)

            w_orig = get_season_watched_count(cfg, media_id=pelis_base_id or series_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=orig_show_title, season=s_num)
            w_es = get_season_watched_count(cfg, media_id=pelis_base_id or series_id, imdb_id=imdb_id, tmdb_id=tmdb_id, title=series_title_es, season=s_num)
            s_watched_cnt = max(w_orig, w_es)
            season_watched = (s_watched_cnt > 0 and ep_total > 0 and s_watched_cnt >= ep_total)

            url = build_plugin_url({
                "action": "episodes",
                "source": source,
                "meta_type": meta_type,
                "series_id": series_id,
                "pelis_base_id": pelis_base_id,
                "season": str(s_num),
                "title": series_title_es,
                "poster": s_poster,
                "background": background,
                "clearlogo": clearlogo,
            })
            label = f"Temporada {s_num}" if s_num > 0 else "Especiales / Temporada 0"
            li = xbmcgui.ListItem(label=label, label2=sub_label)
            if sub_label:
                li.setLabel2(sub_label)
            info_tag = li.getVideoInfoTag()
            info_tag.setTitle(label)
            info_tag.setTvShowTitle(series_title_es)
            info_tag.setSeason(s_num)
            if s_rating > 0.0:
                info_tag.setRating(s_rating)
            if air_date:
                yr = parse_int_safe(air_date[:4], default=0)
                if yr > 1900:
                    info_tag.setYear(yr)
            if season_watched:
                info_tag.setPlaycount(1)
            info_tag.setMediaType("season")
            apply_episode_counts_to_listitem(li, watched_count=s_watched_cnt, total_count=ep_total)
            add_trakt_context_menu(
                li,
                media_id=pelis_base_id or series_id,
                media_type="series",
                title=series_title_es,
                season=s_num,
            )
            art = build_art_dict(poster=s_poster, background=background, clearlogo=clearlogo)
            if art:
                li.setArt(art)
            xbmcplugin.addDirectoryItem(HANDLE, url, li, isFolder=True)

        xbmcplugin.setContent(HANDLE, "seasons")
        close_handle(succeeded=True, cache_to_disc=False)
        diag(f"list_series_seasons ({series_id}) total {int((time.time()-t_start)*1000)} ms ({len(seasons_found)} temps)")
    except Exception as exc:
        log(f"Error listando temporadas de serie: {exc}", xbmc.LOGERROR)
        notify(ADDON_NAME, "Error al cargar las temporadas", xbmcgui.NOTIFICATION_ERROR)
        close_handle(succeeded=False)


def _dedupe_season_episodes(episodes):
    deduped = {}
    order = []
    for ep in (episodes or []):
        if not isinstance(ep, dict):
            continue
        en = parse_int_safe(ep.get("episode"), default=0)
        key = en if en > 0 else id(ep)
        if key not in deduped:
            deduped[key] = dict(ep)
            order.append(key)
        else:
            existing = deduped[key]
            for k, v in ep.items():
                if v not in (None, "") and not existing.get(k):
                    existing[k] = v
    return [deduped[k] for k in order]


def list_season_episodes(cfg, params):
    if HANDLE < 0:
        return

    t_start = time.time()
    try:
        source = str(params.get("source") or "pelis").strip().lower()
        meta_type = str(params.get("meta_type") or "series").strip().lower()
        series_id = str(params.get("series_id") or "").strip()
        pelis_base_id = str(params.get("pelis_base_id") or "").strip()
        season_str = str(params.get("season") or "1").strip()
        series_title = str(params.get("title") or "Serie").strip()
        poster = str(params.get("poster") or "").strip()
        background = str(params.get("background") or "").strip()
        clearlogo = str(params.get("clearlogo") or "").strip()

        if not series_id:
            close_handle(succeeded=False)
            return

        target_season = parse_int_safe(season_str, default=1)

        meta = fetch_series_meta(cfg, series_id, source=source, meta_type=meta_type, series_title=series_title)
        videos = meta.get("videos") if isinstance(meta.get("videos"), list) else []
        tmdb_id = extract_tmdb_id(meta) or (series_id.split(":", 1)[1] if series_id.startswith("tmdb:") else "")
        imdb_id = extract_imdb_id(meta) or (series_id.split(":", 1)[0] if series_id.startswith("tt") else "")

        tmdb_full = {}
        if tmdb_id or imdb_id:
            tmdb_full, dirty = fetch_tmdb_full_meta(tmdb_id, is_series=True, imdb_id=imdb_id)
            if dirty:
                save_artwork_cache(load_artwork_cache())

        series_title_es = str(tmdb_full.get("title_es") or "").strip() or series_title
        orig_show_title = str(meta.get("name") or series_title).strip()
        poster = str(tmdb_full.get("poster") or poster or meta.get("poster") or "").strip()
        background = str(tmdb_full.get("background") or background or meta.get("background") or "").strip()
        clearlogo = str(clearlogo or tmdb_full.get("clearlogo") or meta.get("logo") or meta.get("clearlogo") or "").strip()
        show_rating = float(tmdb_full.get("rating") or 0.0) or extract_rating_value(meta)
        resolved_base_id = pelis_base_id or extract_pelis_compatible_id(meta, fallback_id=series_id)

        default_ep_duration = int(tmdb_full.get("runtime_sec") or 0) or extract_duration_seconds(meta)

        episodes = [
            v for v in videos
            if isinstance(v, dict)
            and parse_int_safe(v.get("season"), default=-1) == target_season
            and is_aired_date(v.get("released") or v.get("firstAired") or v.get("air_date") or "", require_valid_date=False)
        ]
        episodes = _dedupe_season_episodes(episodes)
        episodes.sort(key=lambda v: parse_int_safe(v.get("episode"), default=0))

        _get_trakt_show_progress_detail(
            cfg,
            media_id=resolved_base_id or series_id,
            imdb_id=imdb_id,
            tmdb_id=tmdb_id,
            title=orig_show_title,
        )

        watched_ep_nums = set()
        watched_by_ep_num = {}
        for ep in episodes:
            ep_num = parse_int_safe(ep.get("episode"), default=0)
            if ep_num <= 0:
                continue
            w_flag = (
                is_item_watched_in_trakt(
                    cfg,
                    media_id=resolved_base_id or series_id,
                    imdb_id=imdb_id,
                    tmdb_id=tmdb_id,
                    title=orig_show_title,
                    is_series=True,
                    season=target_season,
                    episode=ep_num,
                )
                or is_item_watched_in_trakt(
                    cfg,
                    media_id=resolved_base_id or series_id,
                    imdb_id=imdb_id,
                    tmdb_id=tmdb_id,
                    title=series_title_es,
                    is_series=True,
                    season=target_season,
                    episode=ep_num,
                )
            )
            watched_by_ep_num[ep_num] = bool(w_flag)
            if w_flag:
                watched_ep_nums.add(ep_num)

        episodes = filter_episodes_with_streams_parallel(
            cfg,
            base_id=resolved_base_id or series_id,
            episodes=episodes,
            season_num=target_season,
            watched_ep_nums=watched_ep_nums,
            max_workers=5,
        )
        episodes = _dedupe_season_episodes(episodes)
        episodes.sort(key=lambda v: parse_int_safe(v.get("episode"), default=0))

        if not episodes:
            notify(ADDON_NAME, "No hay episodios con enlaces en esta temporada", xbmcgui.NOTIFICATION_INFO)
            xbmcplugin.setContent(HANDLE, "episodes")
            close_handle(succeeded=True, cache_to_disc=False)
            diag(f"list_season_episodes ({series_id} S{target_season}) 0 episodios en {int((time.time()-t_start)*1000)} ms")
            return

        seen_ep_nums = set()
        for ep in episodes:
            ep_num = parse_int_safe(ep.get("episode"), default=0)
            if ep_num > 0:
                if ep_num in seen_ep_nums:
                    continue
                seen_ep_nums.add(ep_num)

            raw_title = str(ep.get("title") or ep.get("name") or f"Episodio {ep_num}").strip()
            raw_ep_id = str(ep.get("id") or "").strip()
            if resolved_base_id.startswith(("tt", "tmdb:")) and ep_num > 0:
                ep_id = f"{resolved_base_id}:{target_season}:{ep_num}"
            else:
                ep_id = raw_ep_id or f"{series_id}:{target_season}:{ep_num}"

            overview = sanitize_plot_text(ep.get("overview") or "")
            thumb = str(ep.get("thumbnail") or poster or background).strip()
            duration_sec = extract_duration_seconds(ep) or default_ep_duration
            air_date = str(ep.get("released") or ep.get("firstAired") or ep.get("air_date") or "").strip()
            ep_rating = 0.0
            try:
                ep_rating = round(float(ep.get("rating") or 0.0), 1)
            except Exception:
                ep_rating = 0.0
            if ep_rating <= 0.0:
                ep_rating = show_rating

            ep_resume = get_trakt_resume_info(
                cfg,
                media_id=resolved_base_id or series_id,
                imdb_id=imdb_id,
                tmdb_id=tmdb_id,
                is_series=True,
                season=target_season,
                episode=ep_num,
                duration_sec=duration_sec,
            )
            ep_watched = bool(watched_by_ep_num.get(ep_num, False)) and not ep_resume

            display_label = f"{target_season}x{ep_num:02d} - {raw_title}" if ep_num > 0 else raw_title
            full_title = f"{series_title_es} ({display_label})"
            sub_ep = air_date[:10] if air_date else ""

            li = xbmcgui.ListItem(label=display_label, label2=sub_ep)
            if sub_ep:
                li.setLabel2(sub_ep)
            li.setProperty("IsPlayable", "true")
            info_tag = li.getVideoInfoTag()
            info_tag.setTitle(display_label)
            info_tag.setTvShowTitle(series_title_es)
            info_tag.setSeason(target_season)
            if ep_num > 0:
                info_tag.setEpisode(ep_num)
            if overview:
                info_tag.setPlot(overview)
            if duration_sec > 0:
                info_tag.setDuration(duration_sec)
            if ep_rating > 0.0:
                info_tag.setRating(ep_rating)
            if air_date:
                try:
                    info_tag.setFirstAired(air_date[:10])
                except Exception:
                    pass
                yr = parse_int_safe(air_date[:4], default=0)
                if yr > 1900:
                    info_tag.setYear(yr)
            if isinstance(ep_resume, dict) and float(ep_resume.get("progress") or 0.0) > 0.0:
                pct = float(ep_resume["progress"])
                tot_sec = float(duration_sec or ep_resume.get("total_sec") or 2700.0)
                res_sec = (pct / 100.0) * tot_sec if tot_sec > 0 else float(ep_resume.get("resume_sec") or 0.0)
                try:
                    info_tag.setResumePoint(res_sec, tot_sec)
                except Exception:
                    pass
                try:
                    info_tag.setProgressPercentage(pct)
                except Exception:
                    pass
                try:
                    li.setProperties({
                        "PercentPlayed": str(int(round(pct))),
                        "percentplayed": str(int(round(pct))),
                        "IsResumable": "true",
                    })
                except Exception:
                    pass
            elif ep_watched:
                info_tag.setPlaycount(1)
                try:
                    li.setProperties({"PlayCount": "1", "Overlay": "5"})
                except Exception:
                    pass
            info_tag.setMediaType("episode")

            add_trakt_context_menu(
                li,
                media_id=ep_id,
                media_type="series",
                title=series_title_es,
                season=target_season,
                episode=ep_num,
            )

            art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo, thumb=thumb)
            if art:
                li.setArt(art)

            play_url = build_plugin_url({
                "action": "play",
                "source": source,
                "meta_type": meta_type,
                "media_type": "series",
                "media_id": ep_id,
                "title": full_title,
                "series_title": series_title_es,
                "season": str(target_season),
                "episode": str(ep_num),
                "duration_sec": str(duration_sec) if duration_sec > 0 else "",
                "poster": poster,
                "background": background,
                "clearlogo": clearlogo,
            })
            xbmcplugin.addDirectoryItem(HANDLE, play_url, li, isFolder=False)

        xbmcplugin.addSortMethod(HANDLE, xbmcplugin.SORT_METHOD_NONE)
        xbmcplugin.setContent(HANDLE, "episodes")
        close_handle(succeeded=True, cache_to_disc=False)
        diag(f"list_season_episodes ({series_id} S{target_season}) total {int((time.time()-t_start)*1000)} ms ({len(episodes)} eps)")
    except Exception as exc:
        log(f"Error listando episodios de temporada: {exc}", xbmc.LOGERROR)
        notify(ADDON_NAME, "Error al cargar los episodios", xbmcgui.NOTIFICATION_ERROR)
        close_handle(succeeded=False)


def bridge_foreign_id_to_pelis(cfg, media_id, meta_type="movie", title=""):
    clean_id = clean_val(media_id)
    if clean_id.startswith(("tt", "tmdb:")):
        return clean_id

    parts = clean_id.split(":")
    base_prefix_id = ":".join(parts[:2]) if len(parts) >= 2 else clean_id
    suffix = ":" + ":".join(parts[2:]) if len(parts) > 2 else ""

    if clean_id.startswith("reborn:") and cfg.get("reborn_manifest_url"):
        try:
            u = build_meta_url(cfg["reborn_manifest_url"], meta_type or "movie", base_prefix_id)
            resp, skipped_cd = _http_get_with_provider_health(u, source_key="reborn", timeout=10)
            if not skipped_cd and resp is not None and resp.ok:
                meta_obj = resp.json().get("meta") if isinstance(resp.json(), dict) else {}
                bridged = extract_pelis_compatible_id(meta_obj, fallback_id="")
                if bridged.startswith(("tt", "tmdb:")):
                    log(f"Puente Reborn {clean_id} -> {bridged}{suffix}")
                    return f"{bridged}{suffix}"
        except Exception as exc:
            log(f"Error haciendo puente de ID '{clean_id}' en Reborn: {exc}", xbmc.LOGWARNING)

    if title:
        clean_t = re.sub(r"\s*\(\d+x\d+.*\)$", "", title).strip()
        is_series = bool(suffix) or (meta_type in ("series", "tv", "anime.series"))
        ep_type = "tv" if is_series else "movie"
        try:
            resp = requests.get(
                f"https://api.themoviedb.org/3/search/{ep_type}",
                params={"api_key": TMDB_PUBLIC_API_KEY, "query": clean_t, "language": "es-ES"},
                timeout=10,
            )
            if resp.ok:
                results = resp.json().get("results") or []
                if results and results[0].get("id"):
                    tid = str(results[0]["id"]).strip()
                    log(f"Puente TMDb '{clean_t}' -> tmdb:{tid}{suffix}")
                    return f"tmdb:{tid}{suffix}"
        except Exception as exc:
            log(f"Error haciendo puente TMDb para '{clean_t}': {exc}", xbmc.LOGWARNING)

    return clean_id


def read_last_tmdbhelper_play_from_log():
    if not os.path.exists(KODI_LOG_PATH):
        return {}
    try:
        file_size = os.path.getsize(KODI_LOG_PATH)
        read_bytes = min(file_size, 65536)
        with open(KODI_LOG_PATH, "rb") as f:
            if file_size > read_bytes:
                f.seek(file_size - read_bytes)
            chunk = f.read().decode("utf-8", errors="ignore")

        matches = re.findall(r"Attempting to play item\s*(\{[^\r\n]+\})", chunk)
        if not matches:
            return {}

        parsed = ast.literal_eval(matches[-1].strip())
        if not isinstance(parsed, dict):
            return {}

        tmdb_id = clean_val(parsed.get("tmdb_id") or parsed.get("id"))
        imdb_id = clean_val(parsed.get("imdb_id") or parsed.get("imdb"))
        tmdb_type = clean_val(parsed.get("tmdb_type") or parsed.get("type")).lower()
        season = clean_val(parsed.get("season"))
        episode = clean_val(parsed.get("episode"))
        title = clean_val(parsed.get("title") or parsed.get("showname"))
        year = clean_val(parsed.get("year"))

        is_series = (tmdb_type in ("tv", "episode", "series", "season")) or bool(season and episode)
        return {
            "imdb_id": imdb_id,
            "tmdb_id": tmdb_id,
            "title": title,
            "year": year,
            "season": season,
            "episode": episode,
            "is_series": is_series,
        }
    except Exception as exc:
        log(f"Error leyendo contexto desde kodi.log: {exc}", xbmc.LOGWARNING)
        return {}


def resolve_metadata_from_tmdb_id(tmdb_id, is_series=False):
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    if not clean_tmdb:
        return "", "", ""
    endpoint_type = "tv" if is_series else "movie"
    imdb_val = ""
    title_val = ""
    year_val = ""
    try:
        resp = requests.get(
            f"https://api.themoviedb.org/3/{endpoint_type}/{clean_tmdb}",
            params={
                "api_key": TMDB_PUBLIC_API_KEY,
                "language": "es-ES",
                "append_to_response": "external_ids",
            },
            timeout=10,
        )
        if resp.ok:
            data = resp.json()
            ext = data.get("external_ids") if isinstance(data.get("external_ids"), dict) else {}
            imdb_val = str(ext.get("imdb_id") or data.get("imdb_id") or "").strip()
            title_val = str(data.get("title") or data.get("name") or "").strip()
            date_str = str(data.get("release_date") or data.get("first_air_date") or "")
            m = re.search(r"\b(\d{4})\b", date_str)
            if m:
                year_val = m.group(1)
    except Exception as exc:
        log(f"Error consultando TMDb ID {clean_tmdb}: {exc}", xbmc.LOGWARNING)
    return imdb_val, title_val, year_val


def format_bytes_short(size_bytes):
    try:
        val = float(size_bytes)
    except Exception:
        return ""
    if val <= 0:
        return ""
    units = ["B", "KB", "MB", "GB", "TB"]
    idx = 0
    while val >= 1024.0 and idx < len(units) - 1:
        val /= 1024.0
        idx += 1
    if units[idx] in ("GB", "TB"):
        return f"{val:.1f} {units[idx]}"
    return f"{int(round(val))} {units[idx]}"


def clean_line(text):
    if not text:
        return ""
    s = re.sub(r"[\U00010000-\U0010ffff]", "", str(text))
    s = "".join(ch for ch in s if ord(ch) < 0x2600 or (0x2600 <= ord(ch) <= 0x27BF and ord(ch) not in (0x26A1,)))
    s = s.replace("⚡", "").strip()
    return re.sub(r"\s+", " ", s).strip()


def extract_stream_size_bytes(stream_obj):
    if not isinstance(stream_obj, dict):
        return 0.0
    hints = stream_obj.get("behaviorHints") if isinstance(stream_obj.get("behaviorHints"), dict) else {}
    for raw_val in (hints.get("videoSize"), stream_obj.get("size")):
        try:
            fval = float(raw_val)
            if fval > 0:
                return fval
        except Exception:
            pass

    combined_text = f"{stream_obj.get('name') or ''}\n{stream_obj.get('description') or ''}"
    m = re.search(r"\b(\d+(?:[.,]\d+)?)\s*(TB|GB|MB|KB)\b", combined_text, re.IGNORECASE)
    if m:
        num = float(m.group(1).replace(",", "."))
        unit = m.group(2).upper()
        mult = {"TB": 1024**4, "GB": 1024**3, "MB": 1024**2, "KB": 1024}
        return num * mult.get(unit, 1)
    return 0.0


def extract_resolution(combined_text):
    low = combined_text.lower()
    if re.search(r"\b(4k|2160p|uhd)\b", low):
        return "4K"
    if re.search(r"\b1080p\b", low):
        return "1080p"
    if re.search(r"\b720p\b", low):
        return "720p"
    m = re.search(r"\b(\d{3,4}p)\b", low)
    if m:
        return m.group(1)
    return ""


def extract_hdr_tags(combined_text):
    tags = []
    if re.search(r"\b(dolby\s*vision|dv)\b", combined_text, re.IGNORECASE):
        tags.append("DV")
    if re.search(r"\bhdr10\+\b", combined_text, re.IGNORECASE):
        tags.append("HDR10+")
    elif re.search(r"\bhdr10\b", combined_text, re.IGNORECASE):
        tags.append("HDR10")
    elif re.search(r"\bhdr\b", combined_text, re.IGNORECASE):
        tags.append("HDR")
    return " ".join(tags)


def extract_lang_tags(combined_text):
    low = combined_text.lower()
    found = []

    has_cast = "castellano" in low or re.search(r"\b(spa|es-es|cast)\b", low)
    has_esp = "español" in low and not has_cast
    has_lat = "latino" in low or re.search(r"\b(lat|es-419)\b", low)
    has_eng = "inglés" in low or "english" in low or re.search(r"\b(eng|en)\b", low)
    has_dual = "dual" in low
    has_vose = "vose" in low or "sub" in low

    if has_cast:
        found.append("CAST")
    elif has_esp:
        found.append("ES")
    if has_lat:
        found.append("LAT")
    if has_eng:
        found.append("EN")
    if has_dual and not found:
        found.append("DUAL")
    if has_vose and "VOSE" not in found:
        found.append("VOSE")

    return "/".join(found)


def extract_audio_codecs(combined_text):
    norm = re.sub(r"[._/]", " ", combined_text)
    codecs = []
    patterns = [
        (r"\btrue\s*hd\b|\btruehd\b", "TrueHD"),
        (r"\batmos\b", "Atmos"),
        (r"\bdts\s*x\b|\bdts\s*hd\s*ma\b|\bdts\s*hd\b", "DTS-HD"),
        (r"\bdts\b", "DTS"),
        (r"\be\s*ac\s*3\b|\bddp\b|\bdd\+", "E-AC3"),
        (r"\bac\s*3\b|\bdd5\s*1\b|\bdd2\s*0\b|\bdd\b", "AC3"),
        (r"\baac\b", "AAC"),
        (r"\bflac\b", "FLAC"),
        (r"\bopus\b", "OPUS"),
    ]
    for pat, label in patterns:
        if re.search(pat, norm, re.IGNORECASE) and label not in codecs:
            codecs.append(label)

    ch_match = re.search(r"\b(7\.1|5\.1|2\.0)\b", norm)
    if ch_match:
        ch_str = ch_match.group(1)
        if codecs:
            codecs[0] = f"{codecs[0]} {ch_str}"
        else:
            codecs.append(ch_str)

    return " ".join(codecs)


def format_stream_label(stream_obj):
    if not isinstance(stream_obj, dict):
        return "Enlace"

    provider_code = str(stream_obj.get("_provider") or "").strip().upper()
    prefix = f"[{provider_code}] " if provider_code in ("P", "R") else ""

    raw_name = clean_line(stream_obj.get("name") or "")
    raw_desc = clean_line(stream_obj.get("description") or "")
    hints = stream_obj.get("behaviorHints") if isinstance(stream_obj.get("behaviorHints"), dict) else {}
    filename = clean_line(hints.get("filename") or "")

    combined = f"{raw_name} {raw_desc} {filename}"

    size_bytes = extract_stream_size_bytes(stream_obj)
    if size_bytes > 0:
        size_str = format_bytes_short(size_bytes)
    else:
        m_sz = re.search(r"\b(\d+(?:[.,]\d+)?\s*(?:TB|GB|MB|KB))\b", combined, re.IGNORECASE)
        size_str = m_sz.group(1).replace(",", ".").upper() if m_sz else "? GB"

    res_str = extract_resolution(combined)
    hdr_str = extract_hdr_tags(combined)
    lang_str = extract_lang_tags(combined)
    audio_str = extract_audio_codecs(combined)

    parts = [size_str]
    if res_str:
        parts.append(res_str)
    if hdr_str:
        parts.append(hdr_str)
    if lang_str:
        parts.append(lang_str)
    if audio_str:
        parts.append(audio_str)

    return f"{prefix}{' | '.join(parts)}"


def follow_pelis_play_url(play_url):
    try:
        resp = requests.get(play_url, allow_redirects=True, stream=True, timeout=TIMEOUT)
        final_url = resp.url
        content_type = (resp.headers.get("Content-Type") or "").lower()
        status = resp.status_code
        log(f"PeLiS /play/ -> status={status} final_url={final_url} content_type={content_type}")

        if "application/json" in content_type or final_url.endswith(".json"):
            try:
                data = resp.json()
                for k in ("url", "link", "stream", "download_url"):
                    if isinstance(data, dict) and isinstance(data.get(k), str) and data[k].startswith("http"):
                        resp.close()
                        return data[k]
            except Exception:
                pass
        resp.close()
        if status < 400 and final_url:
            return final_url
    except Exception as exc:
        log(f"Error siguiendo URL de PeLiS: {exc}", xbmc.LOGWARNING)
    return play_url


def ad_unrestrict(apikey, link):
    if not apikey or not link:
        return link
    try:
        resp = requests.get(
            "https://api.alldebrid.com/v4/link/unlock",
            params={"agent": "KodiPelisDirect", "apikey": apikey, "link": link},
            timeout=TIMEOUT,
        )
        data = resp.json()
        if data.get("status") == "success":
            unlocked = data.get("data", {}).get("link")
            if unlocked:
                return unlocked
    except Exception as exc:
        log(f"Error unlocking link in AllDebrid: {exc}", xbmc.LOGWARNING)
    return link


def resolve_stream_target(stream_obj, apikey, resolve_enabled):
    if not isinstance(stream_obj, dict):
        return None
    direct_url = str(stream_obj.get("url") or stream_obj.get("stream") or stream_obj.get("link") or "").strip()
    if not direct_url:
        return None

    if "pelis-addon.com" in direct_url and "/play/" in direct_url:
        return follow_pelis_play_url(direct_url)

    if resolve_enabled and apikey and ("alldebrid" not in direct_url.lower()) and ("debrid.it" not in direct_url.lower()):
        return ad_unrestrict(apikey, direct_url)

    return direct_url


def fetch_streams_from_endpoint(endpoint_url, provider_label, provider_code="", source_key=""):
    s_key = (source_key or provider_label or "pelis").strip().lower()
    log(f"Consultando stream endpoint de {provider_label}: {endpoint_url}")
    try:
        resp, skipped_cd = _http_get_with_provider_health(endpoint_url, source_key=s_key, timeout=TIMEOUT)
        if skipped_cd or resp is None:
            return []
        payload = resp.json()
        streams = payload.get("streams") if isinstance(payload, dict) and isinstance(payload.get("streams"), list) else []
        tagged = []
        for s in streams:
            if isinstance(s, dict):
                item = dict(s)
                if provider_code:
                    item["_provider"] = provider_code
                tagged.append(item)
        return tagged
    except Exception as exc:
        log(f"Error consultando {provider_label} '{endpoint_url}': {exc}", xbmc.LOGWARNING)
        return []


def play_media(cfg, params):
    poster = clean_val(params.get("poster"))
    background = clean_val(params.get("background"))
    clearlogo = clean_val(params.get("clearlogo"))
    source = clean_val(params.get("source")).lower() or "pelis"

    if not cfg["manifest_url"] and not cfg["reborn_manifest_url"]:
        cfg = configure_dialog(prompt_if_missing=True)
    if not cfg or (not cfg["manifest_url"] and not cfg["reborn_manifest_url"]):
        notify(ADDON_NAME, "Falta URL de PeLiS o Reborn en Ajustes", xbmcgui.NOTIFICATION_ERROR)
        abort_resolved_play_silently(poster=poster, background=background, clearlogo=clearlogo)
        return

    apikey = cfg["ad_apikey"]
    resolve_enabled = cfg["resolve_unrestricted"]

    direct_media_id = clean_val(params.get("media_id"))
    direct_media_type = clean_val(params.get("media_type")).lower()
    meta_type = clean_val(params.get("meta_type")).lower() or direct_media_type
    title = clean_val(params.get("title"))
    series_title = clean_val(params.get("series_title"))
    season = clean_val(params.get("season"))
    episode = clean_val(params.get("episode"))
    dur_param_str = clean_val(params.get("duration_sec"))
    known_duration_sec = int(dur_param_str) if dur_param_str.isdigit() else 0

    if direct_media_id:
        media_id = bridge_foreign_id_to_pelis(cfg, direct_media_id, meta_type=meta_type, title=series_title or title)
        media_type = direct_media_type if direct_media_type in ("movie", "series") else ("series" if media_id.count(":") >= 3 else "movie")
    else:
        log_ctx = read_last_tmdbhelper_play_from_log()
        imdb_id = clean_val(params.get("imdb_id") or params.get("imdb")) or clean_val(log_ctx.get("imdb_id"))
        tmdb_id = clean_val(params.get("tmdb_id") or params.get("tmdb") or params.get("id")) or clean_val(log_ctx.get("tmdb_id"))
        title = title or clean_val(params.get("title") or params.get("showname")) or clean_val(log_ctx.get("title"))
        season = season or clean_val(log_ctx.get("season"))
        episode = episode or clean_val(log_ctx.get("episode"))
        is_series = bool(season and episode) or bool(log_ctx.get("is_series"))

        if tmdb_id and (not imdb_id or not title):
            conv_imdb, conv_title, _ = resolve_metadata_from_tmdb_id(tmdb_id, is_series=is_series)
            imdb_id = imdb_id or conv_imdb
            title = title or conv_title

        base_id = imdb_id if imdb_id else (f"tmdb:{tmdb_id}" if tmdb_id else "")
        if season and episode and base_id:
            media_type = "series"
            media_id = f"{base_id}:{int(season)}:{int(episode)}"
        else:
            media_type = "movie"
            media_id = base_id

    if not media_id:
        notify(ADDON_NAME, "No se pudo obtener ID de contenido", xbmcgui.NOTIFICATION_WARNING)
        abort_resolved_play_silently(poster=poster, background=background, clearlogo=clearlogo)
        return

    if media_type == "series" and season and episode:
        parts_m = media_id.split(":")
        if len(parts_m) < 3 and parts_m[0].startswith(("tt", "tmdb:")):
            media_id = f"{parts_m[0]}:{int(season)}:{int(episode)}"

    if known_duration_sec <= 0:
        parts_d = media_id.split(":")
        base_d = ":".join(parts_d[:2]) if parts_d and parts_d[0] in ("tmdb", "trakt") and len(parts_d) >= 2 else (parts_d[0] if parts_d else "")
        t_num_d = base_d.split(":", 1)[1] if base_d.startswith("tmdb:") else ""
        i_num_d = base_d if base_d.startswith("tt") else ""
        if t_num_d or i_num_d:
            t_meta_d, d_dirty = fetch_tmdb_full_meta(t_num_d, is_series=(media_type == "series"), imdb_id=i_num_d)
            if d_dirty:
                save_artwork_cache(load_artwork_cache())
            known_duration_sec = int((t_meta_d or {}).get("runtime_sec") or 0)

    resume_start_sec = 0.0
    if get_trakt_access_token(cfg, notify_missing=False):
        res_info = get_trakt_resume_info(
            cfg,
            media_id=media_id,
            is_series=(media_type == "series"),
            season=season,
            episode=episode,
            duration_sec=known_duration_sec,
        )
        if isinstance(res_info, dict) and 0.5 <= float(res_info.get("progress") or 0.0) < 90.0:
            pct_val = float(res_info["progress"])
            est_total = float(known_duration_sec or (5400 if media_type == "movie" else 2700))
            res_sec_val = (pct_val / 100.0) * est_total
            time_str = format_seconds_hhmmss(res_sec_val)
            choice = xbmcgui.Dialog().select(
                title or "Reanudar reproducción",
                [
                    f"Reanudar desde {time_str}",
                    "Empezar desde el principio",
                ],
            )
            if choice < 0:
                abort_resolved_play_silently(poster=poster, background=background, clearlogo=clearlogo)
                return
            if choice == 0:
                resume_start_sec = float(res_sec_val)

    raw_streams = _collect_raw_streams_for_target(
        cfg,
        media_type=media_type,
        media_id=media_id,
        direct_media_id=direct_media_id,
        season=season,
        episode=episode,
    )

    if not raw_streams:
        notify(ADDON_NAME, "No se encontraron enlaces", xbmcgui.NOTIFICATION_INFO)
        abort_resolved_play_silently(poster=poster, background=background, clearlogo=clearlogo)
        return

    streams = sorted(raw_streams, key=extract_stream_size_bytes, reverse=True)
    labels = [format_stream_label(s) for s in streams]

    idx = xbmcgui.Dialog().select(f"Selecciona enlace: {title or 'PelisDirect'}", labels)
    if idx < 0:
        abort_resolved_play_silently(poster=poster, background=background, clearlogo=clearlogo)
        return

    chosen = streams[idx]
    final_url = resolve_stream_target(chosen, apikey, resolve_enabled)
    if not final_url:
        notify(ADDON_NAME, "No se pudo resolver el enlace", xbmcgui.NOTIFICATION_ERROR)
        abort_resolved_play_silently(poster=poster, background=background, clearlogo=clearlogo)
        return

    item = xbmcgui.ListItem(label=title or labels[idx], path=final_url)
    item.setPath(final_url)
    item.setProperty("IsPlayable", "true")
    art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo)
    if art:
        item.setArt(art)

    if get_trakt_access_token(cfg, notify_missing=False):
        monitor_playback_for_trakt(
            cfg,
            media_id=media_id,
            media_type=media_type,
            title=title,
            season=season,
            episode=episode,
            resume_start_sec=resume_start_sec,
            source=source,
            meta_type=meta_type or "series",
            series_title=series_title,
            poster=poster,
            background=background,
            clearlogo=clearlogo,
        )

    if HANDLE >= 0:
        xbmcplugin.setResolvedUrl(HANDLE, True, item)
    else:
        log(f"Reproduciendo -> {final_url}")
        xbmc.Player().play(final_url, item)


def main():
    raw_query = sys.argv[2][1:] if len(sys.argv) > 2 and sys.argv[2].startswith("?") else ""
    params = dict(urllib.parse.parse_qsl(raw_query))
    action = str(params.get("action") or "").strip().lower()
    log(f"Arranque con argv={sys.argv[1:]} action={action} params={params}")

    cfg = load_config()
    if not cfg["manifest_url"] and not cfg["reborn_manifest_url"] and action not in ("configure", "trakt_auth", "settings_menu"):
        cfg = configure_dialog(prompt_if_missing=True) or cfg

    if action == "settings_menu":
        list_settings_menu(cfg)
    elif action == "configure":
        configure_dialog(prompt_if_missing=False)
        close_handle(succeeded=False)
    elif action == "trakt_auth":
        authorize_trakt_dialog(cfg)
        close_handle(succeeded=False)
    elif action == "trakt_sync":
        ok_s, _, _ = sync_trakt_database(cfg, show_progress=True, notify_result=True)
        if ok_s:
            invalidate_state_caches_and_refresh(delay_ms=300)
        close_handle(succeeded=False)
    elif action == "section_menu":
        list_section_menu(cfg, params)
    elif action == "provider_catalogs":
        list_provider_catalogs(cfg, params)
    elif action == "genre_folder":
        list_genre_folder(cfg, params)
    elif action == "trakt_progress":
        list_trakt_progress(cfg)
    elif action == "trakt_watchlist":
        list_trakt_watchlist(cfg, params)
    elif action == "trakt_lists":
        list_trakt_user_lists(cfg, params)
    elif action == "trakt_set_watched":
        ok = send_trakt_watched_state(
            cfg,
            mark_watched=(str(params.get("watched") or "1") == "1"),
            media_id=clean_val(params.get("media_id")),
            media_type=clean_val(params.get("media_type")),
            title=clean_val(params.get("title")),
            season=clean_val(params.get("season")),
            episode=clean_val(params.get("episode")),
            silent=False,
        )
        if ok:
            invalidate_state_caches_and_refresh(delay_ms=200)
        close_handle(succeeded=False)
    elif action == "trakt_reset_progress":
        ok = reset_trakt_progress_state(
            cfg,
            media_id=clean_val(params.get("media_id")),
            media_type=clean_val(params.get("media_type")),
            title=clean_val(params.get("title")),
            season=clean_val(params.get("season")),
            episode=clean_val(params.get("episode")),
            silent=False,
        )
        if ok:
            invalidate_state_caches_and_refresh(delay_ms=200)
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
        want_refresh = (str(params.get("refresh") or "") == "1")
        if want_refresh and not _should_allow_root_refresh(cooldown_sec=60.0):
            want_refresh = False
        list_root_catalogs(cfg, force_refresh=want_refresh)


if __name__ == "__main__":
    main()