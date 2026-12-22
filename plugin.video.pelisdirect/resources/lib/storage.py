import json
import os
import threading
import time
import urllib.parse
import requests
from requests.adapters import HTTPAdapter
import xbmc
import xbmcaddon
import xbmcgui
import xbmcplugin
import xbmcvfs

try:
    import fcntl
except ImportError:
    fcntl = None

ADDON_ID = "plugin.video.pelisdirect"
ADDON_NAME = "PelisDirect"
TIMEOUT = 10
MANIFEST_CACHE_TTL = 3600
ARTWORK_CACHE_TTL = 86400 * 7
SERIES_META_CACHE_TTL = 86400
STREAM_FOUND_TTL = 86400 * 15
STREAM_EMPTY_TTL = 1800
PAGE_SIZE = 25
PROVIDER_COOLDOWN_SHORT_SEC = 1200
PROVIDER_COOLDOWN_LONG_SEC = 3600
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
    "reborn-tendencia", "reborn-estrenos", "reborn-parati",
    "reborn-nuevos", "reborn-populares", "reborn-valoradas", "reborn-todo",
}

_HTTP_SESSION = None
_HTTP_SESSION_LOCK = threading.Lock()
_PROVIDER_HEALTH_MEM = None
_PROVIDER_HEALTH_LOCK = threading.Lock()
_LAST_WIDGET_REFRESH_TS = 0.0


def get_http_session():
    global _HTTP_SESSION
    with _HTTP_SESSION_LOCK:
        if _HTTP_SESSION is None:
            sess = requests.Session()
            adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16)
            sess.mount("https://", adapter)
            sess.mount("http://", adapter)
            _HTTP_SESSION = sess
        return _HTTP_SESSION


def log(msg, level=xbmc.LOGINFO):
    xbmc.log(f"[{ADDON_ID}] {msg}", level)


def diag(msg):
    xbmc.log(f"[{ADDON_ID}] [DIAG] {msg}", xbmc.LOGINFO)


def notify(title, message, icon=xbmcgui.NOTIFICATION_INFO):
    try:
        xbmcgui.Dialog().notification(title, message, icon)
    except Exception:
        pass


def close_handle(handle, succeeded=False, cache_to_disc=False):
    if handle >= 0:
        try:
            xbmcplugin.endOfDirectory(handle, succeeded=succeeded, cacheToDisc=cache_to_disc)
        except Exception:
            pass


def atomic_write_json(target_path, data):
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
                lock_fd.close()
            except Exception:
                pass


def sync_from_kodi_settings(cfg):
    """Sincroniza valores no vacíos de settings.xml hacia config.json."""
    try:
        addon = xbmcaddon.Addon(ADDON_ID)
    except Exception:
        return cfg, False

    updated = dict(cfg)
    changed = False

    for key in ("manifest_url", "reborn_manifest_url", "ad_apikey"):
        val = str(addon.getSetting(key) or "").strip()
        if val and val != str(updated.get(key) or "").strip():
            updated[key] = val
            changed = True

    for key, default_bool in (("resolve_unrestricted", False), ("show_filter_in_catalogs", False), ("filter_empty_episodes", True)):
        raw = str(addon.getSetting(key) or "").strip().lower()
        if raw in ("true", "false"):
            val_bool = raw == "true"
            if val_bool != bool(updated.get(key, default_bool)):
                updated[key] = val_bool
                changed = True

    return updated, changed


def load_config():
    cfg = dict(DEFAULT_CONFIG)
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                cfg["manifest_url"] = str(data.get("manifest_url") or data.get("pelis_manifest_url") or data.get("pelis_url") or "").strip()
                cfg["reborn_manifest_url"] = str(data.get("reborn_manifest_url") or data.get("reborn_url") or "").strip()
                cfg["ad_apikey"] = str(data.get("ad_apikey") or data.get("alldebrid_apikey") or data.get("apikey") or "").strip()
                cfg["resolve_unrestricted"] = bool(data.get("resolve_unrestricted", False))
                cfg["show_filter_in_catalogs"] = bool(data.get("show_filter_in_catalogs", False))
                cfg["filter_empty_episodes"] = bool(data.get("filter_empty_episodes", True))
                for k in ("trakt_client_id", "trakt_client_secret"):
                    if str(data.get(k) or "").strip():
                        cfg[k] = str(data.get(k)).strip()
        except Exception as exc:
            log(f"Error leyendo config.json: {exc}", xbmc.LOGWARNING)

    cfg, changed = sync_from_kodi_settings(cfg)
    if changed:
        save_config(cfg)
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
    for k in ("trakt_client_id", "trakt_client_secret"):
        if str(cfg.get(k) or "").strip():
            clean_cfg[k] = str(cfg.get(k)).strip()
    return atomic_write_json(CONFIG_PATH, clean_cfg)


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
        atomic_write_json(PROVIDER_HEALTH_PATH, clean)


def is_provider_in_cooldown(source_key, ignore_cooldown=False):
    if ignore_cooldown:
        return False, 0
    key = str(source_key or "pelis").strip().lower()
    health = load_provider_health(force_reload=True)
    entry = health.get(key) if isinstance(health.get(key), dict) else {}
    until_ts = float(entry.get("cooldown_until") or 0.0)
    now = time.time()
    return (True, int(until_ts - now)) if until_ts > now else (False, 0)


def record_provider_success(source_key):
    key = str(source_key or "pelis").strip().lower()
    health = dict(load_provider_health(force_reload=True))
    if key in health:
        health.pop(key, None)
        save_provider_health(health)


def record_provider_failure(source_key, reason=""):
    key = str(source_key or "pelis").strip().lower()
    health = dict(load_provider_health(force_reload=True))
    entry = dict(health.get(key) if isinstance(health.get(key), dict) else {})
    attempts = int(entry.get("failed_attempts") or 0) + 1
    now = time.time()
    cooldown_sec = PROVIDER_COOLDOWN_LONG_SEC if attempts >= PROVIDER_COOLDOWN_ESCALATE_ATTEMPTS else PROVIDER_COOLDOWN_SHORT_SEC
    entry.update({
        "failed_attempts": attempts,
        "last_error": str(reason or "")[:200],
        "last_fail_ts": now,
        "cooldown_sec": cooldown_sec,
        "cooldown_until": now + cooldown_sec,
    })
    health[key] = entry
    save_provider_health(health)
    return attempts, cooldown_sec


def http_get_with_provider_health(url, source_key, timeout=TIMEOUT, ignore_cooldown=False):
    in_cd, rem_sec = is_provider_in_cooldown(source_key, ignore_cooldown=ignore_cooldown)
    if in_cd:
        diag(f"Cooldown activo en '{source_key}' ({rem_sec}s): {url}")
        return None, True
    try:
        resp = get_http_session().get(url, timeout=timeout)
        status = int(resp.status_code or 0)
        if status in (403, 429) or status >= 500:
            record_provider_failure(source_key, reason=f"HTTP {status}")
            resp.raise_for_status()
        if status == 404:
            return resp, False
        resp.raise_for_status()
        record_provider_success(source_key)
        return resp, False
    except requests.HTTPError as exc:
        status = exc.response.status_code if exc.response is not None else 0
        if status not in (403, 404, 429) and status < 500:
            record_provider_failure(source_key, reason=f"HTTP {status}")
        raise
    except Exception as exc:
        record_provider_failure(source_key, reason=str(exc))
        raise


def should_allow_root_refresh(cooldown_sec=60.0):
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


def trigger_kodi_widgets_refresh(delay_ms=0, allow_container_refresh=False):
    def _do_refresh():
        global _LAST_WIDGET_REFRESH_TS
        if delay_ms > 0:
            xbmc.sleep(int(delay_ms))
        now = time.time()
        if (now - _LAST_WIDGET_REFRESH_TS) < 2.0:
            return
        _LAST_WIDGET_REFRESH_TS = now
        try:
            win = xbmcgui.Window(10000)
            ts = str(int(now * 1000))
            win.setProperty("Widgets.Reload", ts)
            win.setProperty("TMDbHelper.Widgets.Reload", ts)
            win.setProperty("PelisDirect.Widgets.Reload", ts)
        except Exception:
            pass
        if allow_container_refresh and not xbmc.getCondVisibility("Window.IsVisible(videoosd) | Window.IsVisible(fullscreenvideo)"):
            try:
                xbmc.executebuiltin("Container.Refresh")
            except Exception:
                pass

    if delay_ms > 0:
        threading.Thread(target=_do_refresh, daemon=True).start()
    else:
        _do_refresh()


def build_plugin_url(addon_url, query_params):
    clean_params = {k: str(v) for k, v in query_params.items() if v is not None and str(v) != ""}
    if not clean_params:
        return addon_url
    return f"{addon_url}?{urllib.parse.urlencode(clean_params)}"