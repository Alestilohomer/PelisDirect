import copy
import hashlib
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

TRAKT_API_URL = "https://api.trakt.tv"
TRAKT_WATCH_THRESHOLD = 0.98
TRAKT_PROGRESS_MIN_THRESHOLD = 1.0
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
    "extra_catalog_urls": [],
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


def _serialize_json_safe(data):
    try:
        return json.dumps(data, ensure_ascii=False)
    except RuntimeError:
        snap = copy.deepcopy(data)
        return json.dumps(snap, ensure_ascii=False)


def atomic_write_json(target_path, data):
    os.makedirs(DATA_DIR, exist_ok=True)
    lock_path = f"{target_path}.lock"
    tmp_path = f"{target_path}.{os.getpid()}.{threading.get_ident()}.tmp"
    lock_fd = None
    try:
        encoded = _serialize_json_safe(data)
        lock_fd = open(lock_path, "a+", encoding="utf-8")
        if fcntl is not None:
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX)
        with open(tmp_path, "w", encoding="utf-8") as f:
            f.write(encoded)
            f.flush()
            if target_path in (CONFIG_PATH, TRAKT_AUTH_PATH):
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


def normalize_extra_catalog_urls(raw_urls):
    if not isinstance(raw_urls, list):
        return []
    cleaned, seen = [], set()
    for item in raw_urls:
        url = str(item or "").strip()
        if not url or url in seen:
            continue
        seen.add(url)
        cleaned.append(url)
    return cleaned


def extra_catalog_source_key(url):
    digest = hashlib.sha1(str(url or "").strip().encode("utf-8")).hexdigest()[:8]
    return f"extra_{digest}"


def _parse_bool_setting(raw_val, default=False):
    s = str(raw_val if raw_val is not None else "").strip().lower()
    if s in ("true", "1", "yes", "on"):
        return True
    if s in ("false", "0", "no", "off"):
        return False
    return bool(default)


def sync_from_kodi_settings(cfg):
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

    for bkey in ("resolve_unrestricted", "show_filter_in_catalogs", "filter_empty_episodes"):
        raw = str(addon.getSetting(bkey) or "").strip()
        if raw != "":
            parsed = _parse_bool_setting(raw, bool(updated.get(bkey, False)))
            if parsed != bool(updated.get(bkey, False)):
                updated[bkey] = parsed
                changed = True

    return updated, changed


def _push_config_to_kodi_settings(clean_cfg):
    try:
        addon = xbmcaddon.Addon(ADDON_ID)
    except Exception:
        return
    for key in ("manifest_url", "reborn_manifest_url", "ad_apikey"):
        try:
            addon.setSetting(key, str(clean_cfg.get(key) or "").strip())
        except Exception:
            pass
    for bkey in ("resolve_unrestricted", "show_filter_in_catalogs", "filter_empty_episodes"):
        try:
            addon.setSetting(bkey, "true" if bool(clean_cfg.get(bkey, False)) else "false")
        except Exception:
            pass


def load_config():
    cfg = dict(DEFAULT_CONFIG)
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                cfg["manifest_url"] = str(data.get("manifest_url") or data.get("pelis_manifest_url") or data.get("pelis_url") or "").strip()
                cfg["reborn_manifest_url"] = str(data.get("reborn_manifest_url") or data.get("reborn_url") or "").strip()
                raw_extras = data.get("extra_catalog_urls") if "extra_catalog_urls" in data else data.get("extra_manifest_urls")
                cfg["extra_catalog_urls"] = normalize_extra_catalog_urls(raw_extras or [])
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
        save_config(cfg, push_to_kodi=False)
    return cfg


def save_config(cfg, push_to_kodi=True):
    clean_cfg = {
        "manifest_url": str(cfg.get("manifest_url") or "").strip(),
        "reborn_manifest_url": str(cfg.get("reborn_manifest_url") or "").strip(),
        "extra_catalog_urls": normalize_extra_catalog_urls(cfg.get("extra_catalog_urls") or []),
        "ad_apikey": str(cfg.get("ad_apikey") or "").strip(),
        "resolve_unrestricted": bool(cfg.get("resolve_unrestricted", False)),
        "show_filter_in_catalogs": bool(cfg.get("show_filter_in_catalogs", False)),
        "filter_empty_episodes": bool(cfg.get("filter_empty_episodes", True)),
    }
    for k in ("trakt_client_id", "trakt_client_secret"):
        if str(cfg.get(k) or "").strip():
            clean_cfg[k] = str(cfg.get(k)).strip()
    ok = atomic_write_json(CONFIG_PATH, clean_cfg)
    if ok and push_to_kodi:
        _push_config_to_kodi_settings(clean_cfg)
    return ok


def load_provider_health(force_reload=False):
    return {}


def save_provider_health(health_dict):
    try:
        if not health_dict and os.path.exists(PROVIDER_HEALTH_PATH):
            os.remove(PROVIDER_HEALTH_PATH)
    except Exception:
        pass


def is_provider_in_cooldown(source_key, ignore_cooldown=False):
    return False, 0


def record_provider_success(source_key):
    pass


def record_provider_failure(source_key, reason=""):
    return 0, 0


def http_get_with_provider_health(url, source_key, timeout=TIMEOUT, ignore_cooldown=False):
    resp = get_http_session().get(url, timeout=timeout)
    status = int(resp.status_code or 0)
    if status == 404:
        return resp, False
    resp.raise_for_status()
    return resp, False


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