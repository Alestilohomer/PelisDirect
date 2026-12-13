import ast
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

ADDON_ID = "plugin.video.pelisdirect"
ADDON_NAME = "PelisDirect"
ADDON_URL = sys.argv[0] if len(sys.argv) > 0 and sys.argv[0] else f"plugin://{ADDON_ID}/"
HANDLE = int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].lstrip("-").isdigit() else -1
TIMEOUT = 20
MANIFEST_CACHE_TTL = 3600
ARTWORK_CACHE_TTL = 86400 * 7
TRAKT_API_URL = "https://api.trakt.tv"
TRAKT_WATCH_THRESHOLD = 0.90
DEFAULT_TRAKT_CLIENT_ID = "GpkelFtGwC1LNyBZuQY6egILzJQg4h3uTdOKuubNOn4"

TMDB_PUBLIC_API_KEY = "8265bd1679663a7ea12ac168da84d2e8"

DATA_DIR = xbmcvfs.translatePath(f"special://profile/addon_data/{ADDON_ID}/")
CONFIG_PATH = os.path.join(DATA_DIR, "config.json")
MANIFEST_CACHE_PATH = os.path.join(DATA_DIR, "manifest_cache.json")
ARTWORK_CACHE_PATH = os.path.join(DATA_DIR, "artwork_cache.json")
TRAKT_AUTH_PATH = os.path.join(DATA_DIR, "trakt_auth.json")
KODI_LOG_PATH = os.path.join(xbmcvfs.translatePath("special://logpath/"), "kodi.log")

DEFAULT_CONFIG = {
    "manifest_url": "",
    "reborn_manifest_url": "",
    "aiometadata_manifest_url": "",
    "ad_apikey": "",
    "resolve_unrestricted": True,
    "show_filter_in_catalogs": False,
    "trakt_client_id": "",
    "trakt_client_secret": "",
}

INTERNAL_AIO_IDS = {"search.movie", "search.series", "calendar-videos", "aiom.similar"}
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
_TRAKT_WATCHED_MEM = None
_TRAKT_PLAYBACK_MEM = None


def log(msg, level=xbmc.LOGINFO):
    xbmc.log(f"[{ADDON_ID}] {msg}", level)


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


def trigger_kodi_widgets_refresh():
    try:
        xbmc.executebuiltin("Container.Refresh")
    except Exception:
        pass
    try:
        win = xbmcgui.Window(10000)
        ts = str(int(time.time()))
        win.setProperty("Widgets.Reload", ts)
        win.setProperty("TMDbHelper.Widgets.Reload", ts)
    except Exception:
        pass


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
    """Cierra la petición de reproducción e intenta limpiar diálogos de error rápidos."""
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


def load_config():
    cfg = dict(DEFAULT_CONFIG)
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                raw_pelis = data.get("manifest_url") or data.get("pelis_manifest_url") or data.get("pelis_url") or ""
                raw_reborn = data.get("reborn_manifest_url") or data.get("reborn_url") or ""
                raw_aio = data.get("aiometadata_manifest_url") or data.get("aio_manifest_url") or data.get("aio_url") or ""
                raw_key = data.get("ad_apikey") or data.get("alldebrid_apikey") or data.get("apikey") or ""
                cfg["manifest_url"] = str(raw_pelis).strip()
                cfg["reborn_manifest_url"] = str(raw_reborn).strip()
                cfg["aiometadata_manifest_url"] = str(raw_aio).strip()
                cfg["ad_apikey"] = str(raw_key).strip()
                cfg["resolve_unrestricted"] = bool(data.get("resolve_unrestricted", True))
                cfg["show_filter_in_catalogs"] = bool(data.get("show_filter_in_catalogs", False))
                cfg["trakt_client_id"] = str(data.get("trakt_client_id") or "").strip()
                cfg["trakt_client_secret"] = str(data.get("trakt_client_secret") or "").strip()
        except Exception as exc:
            log(f"Error leyendo config.json: {exc}", xbmc.LOGWARNING)
    return cfg


def save_config(cfg):
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        clean_cfg = {
            "manifest_url": str(cfg.get("manifest_url") or "").strip(),
            "reborn_manifest_url": str(cfg.get("reborn_manifest_url") or "").strip(),
            "aiometadata_manifest_url": str(cfg.get("aiometadata_manifest_url") or "").strip(),
            "ad_apikey": str(cfg.get("ad_apikey") or "").strip(),
            "resolve_unrestricted": bool(cfg.get("resolve_unrestricted", True)),
            "show_filter_in_catalogs": bool(cfg.get("show_filter_in_catalogs", False)),
            "trakt_client_id": str(cfg.get("trakt_client_id") or "").strip(),
            "trakt_client_secret": str(cfg.get("trakt_client_secret") or "").strip(),
        }
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(clean_cfg, f, indent=4, ensure_ascii=False)
        return True
    except Exception as exc:
        log(f"Error guardando config.json: {exc}", xbmc.LOGERROR)
        return False


def get_effective_trakt_client_id(cfg):
    custom_id = str(cfg.get("trakt_client_id") or "").strip()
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
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(TRAKT_AUTH_PATH, "w", encoding="utf-8") as f:
            json.dump(auth_data, f, indent=4, ensure_ascii=False)
        return True
    except Exception as exc:
        log(f"Error guardando trakt_auth.json: {exc}", xbmc.LOGERROR)
        return False


def refresh_trakt_token_if_needed(cfg, auth):
    token = str(auth.get("access_token") or "").strip()
    refresh_token = str(auth.get("refresh_token") or "").strip()
    created_at = float(auth.get("created_at") or 0)
    expires_in = float(auth.get("expires_in") or 0)
    client_id = get_effective_trakt_client_id(cfg)
    client_secret = str(cfg.get("trakt_client_secret") or "").strip()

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


def trakt_request(method, path, cfg, params=None, payload=None, auth_required=True, notify_missing=True):
    client_id = get_effective_trakt_client_id(cfg)
    if not client_id:
        return None
    headers = {
        "Content-Type": "application/json",
        "trakt-api-version": "2",
        "trakt-api-key": client_id,
    }
    if auth_required:
        token = get_trakt_access_token(cfg, notify_missing=notify_missing)
        if not token:
            return None
        headers["Authorization"] = f"Bearer {token}"

    url = f"{TRAKT_API_URL}{path}"
    try:
        resp = requests.request(
            method=method.upper(),
            url=url,
            headers=headers,
            params=params,
            json=payload,
            timeout=TIMEOUT,
        )
        resp.raise_for_status()
        if resp.text:
            return resp.json()
        return {}
    except Exception as exc:
        log(f"Error en petición Trakt {method} {path}: {exc}", xbmc.LOGERROR)
        return None


def get_trakt_watched_sets(cfg):
    """Consulta en memoria los IDs vistos en Trakt (películas y episodios) sin guardar caché en disco."""
    global _TRAKT_WATCHED_MEM
    if isinstance(_TRAKT_WATCHED_MEM, dict):
        return _TRAKT_WATCHED_MEM

    empty_sets = {"movie_imdb": set(), "movie_tmdb": set(), "episodes": set()}
    if not get_trakt_access_token(cfg, notify_missing=False):
        _TRAKT_WATCHED_MEM = empty_sets
        return _TRAKT_WATCHED_MEM

    movie_imdb = set()
    movie_tmdb = set()
    episodes_set = set()

    movies_data = trakt_request("GET", "/sync/watched/movies", cfg, auth_required=True, notify_missing=False)
    if isinstance(movies_data, list):
        for entry in movies_data:
            if not isinstance(entry, dict):
                continue
            m = entry.get("movie") if isinstance(entry.get("movie"), dict) else {}
            ids = m.get("ids") if isinstance(m.get("ids"), dict) else {}
            imdb = str(ids.get("imdb") or "").strip()
            tmdb = str(ids.get("tmdb") or "").strip()
            if imdb:
                movie_imdb.add(imdb)
            if tmdb:
                movie_tmdb.add(tmdb)

    shows_data = trakt_request("GET", "/sync/watched/shows", cfg, auth_required=True, notify_missing=False)
    if isinstance(shows_data, list):
        for entry in shows_data:
            if not isinstance(entry, dict):
                continue
            sh = entry.get("show") if isinstance(entry.get("show"), dict) else {}
            ids = sh.get("ids") if isinstance(sh.get("ids"), dict) else {}
            imdb = str(ids.get("imdb") or "").strip()
            tmdb = str(ids.get("tmdb") or "").strip()
            seasons = entry.get("seasons") if isinstance(entry.get("seasons"), list) else []
            for s in seasons:
                if not isinstance(s, dict):
                    continue
                s_num = int(s.get("number") or 0)
                eps = s.get("episodes") if isinstance(s.get("episodes"), list) else []
                for e in eps:
                    if not isinstance(e, dict):
                        continue
                    e_num = int(e.get("number") or 0)
                    if s_num > 0 and e_num > 0:
                        if imdb:
                            episodes_set.add(f"{imdb}:{s_num}:{e_num}")
                        if tmdb:
                            episodes_set.add(f"tmdb:{tmdb}:{s_num}:{e_num}")

    _TRAKT_WATCHED_MEM = {
        "movie_imdb": movie_imdb,
        "movie_tmdb": movie_tmdb,
        "episodes": episodes_set,
    }
    return _TRAKT_WATCHED_MEM


def is_item_watched_in_trakt(cfg, media_id="", imdb_id="", tmdb_id="", is_series=False, season=0, episode=0):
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

    if int(season or 0) > 0 and int(episode or 0) > 0:
        s_num = int(season)
        e_num = int(episode)
        if clean_imdb and f"{clean_imdb}:{s_num}:{e_num}" in watched["episodes"]:
            return True
        if clean_tmdb and f"tmdb:{clean_tmdb}:{s_num}:{e_num}" in watched["episodes"]:
            return True
    return False


def get_trakt_playback_map(cfg):
    """Consulta en memoria los elementos en progreso en Trakt (/sync/playback)."""
    global _TRAKT_PLAYBACK_MEM
    if isinstance(_TRAKT_PLAYBACK_MEM, dict):
        return _TRAKT_PLAYBACK_MEM

    pb_map = {}
    if not get_trakt_access_token(cfg, notify_missing=False):
        _TRAKT_PLAYBACK_MEM = pb_map
        return _TRAKT_PLAYBACK_MEM

    data = trakt_request("GET", "/sync/playback", cfg, auth_required=True, notify_missing=False)
    if isinstance(data, list):
        for entry in data:
            if not isinstance(entry, dict):
                continue
            pct = float(entry.get("progress") or 0.0)
            pb_id = entry.get("id")
            if pct <= 0.0 or pct >= 99.0:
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
                    tmdb = str(ids.get("tmdb") or "").strip()
                    rec = {"progress": pct, "playback_id": pb_id}
                    if imdb:
                        pb_map[f"{imdb}:{s_num}:{e_num}"] = rec
                    if tmdb:
                        pb_map[f"tmdb:{tmdb}:{s_num}:{e_num}"] = rec
            else:
                movie = entry.get("movie") if isinstance(entry.get("movie"), dict) else {}
                ids = movie.get("ids") if isinstance(movie.get("ids"), dict) else {}
                imdb = str(ids.get("imdb") or "").strip()
                tmdb = str(ids.get("tmdb") or "").strip()
                rec = {"progress": pct, "playback_id": pb_id}
                if imdb:
                    pb_map[imdb] = rec
                if tmdb:
                    pb_map[f"tmdb:{tmdb}"] = rec

    _TRAKT_PLAYBACK_MEM = pb_map
    return _TRAKT_PLAYBACK_MEM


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

    for k in keys:
        rec = pb_map.get(k)
        if isinstance(rec, dict):
            pct = float(rec.get("progress") or 0.0)
            if 0.5 <= pct < 90.0:
                eff_total = float(duration_sec or 5400)
                resume_sec = (pct / 100.0) * eff_total
                return {
                    "progress": pct,
                    "resume_sec": resume_sec,
                    "total_sec": eff_total,
                    "playback_id": rec.get("playback_id"),
                }
    return None


def send_trakt_playback_progress(cfg, progress_pct, media_id="", media_type="movie", title="", season="", episode=""):
    global _TRAKT_PLAYBACK_MEM
    info = parse_media_identifiers(media_id=media_id, media_type=media_type, title=title, season=season, episode=episode)
    ids = info["ids"]
    if not ids:
        return False

    clamped = max(1.0, min(89.9, round(float(progress_pct), 2)))
    if info["is_series"]:
        if info["season"] <= 0 or info["episode"] <= 0:
            return False
        body = {
            "show": {"ids": ids},
            "episode": {"season": info["season"], "number": info["episode"]},
            "progress": clamped,
        }
    else:
        body = {
            "movie": {"ids": ids},
            "progress": clamped,
        }

    res = trakt_request("POST", "/sync/playback", cfg, payload=body, auth_required=True, notify_missing=False)
    if res is not None:
        _TRAKT_PLAYBACK_MEM = None
        return True
    return False


def clear_trakt_playback_if_present(cfg, media_id="", imdb_id="", tmdb_id="", is_series=False, season=0, episode=0):
    global _TRAKT_PLAYBACK_MEM
    rec = get_trakt_resume_info(
        cfg,
        media_id=media_id,
        imdb_id=imdb_id,
        tmdb_id=tmdb_id,
        is_series=is_series,
        season=season,
        episode=episode,
    )
    if rec and rec.get("playback_id"):
        trakt_request("DELETE", f"/sync/playback/{rec['playback_id']}", cfg, auth_required=True, notify_missing=False)
        _TRAKT_PLAYBACK_MEM = None


def authorize_trakt_dialog(cfg):
    client_id = get_effective_trakt_client_id(cfg)
    client_secret = str(cfg.get("trakt_client_secret") or "").strip()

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
        notify(ADDON_NAME, "Cuenta de Trakt vinculada correctamente", xbmcgui.NOTIFICATION_INFO)
    else:
        notify(ADDON_NAME, "Autorización de Trakt cancelada o caducada", xbmcgui.NOTIFICATION_WARNING)


def parse_media_identifiers(media_id="", media_type="movie", title="", season="", episode=""):
    clean_id = clean_val(media_id)
    mtype = str(media_type or "movie").strip().lower()
    s_num = int(season) if str(season or "").isdigit() and int(season) > 0 else 0
    e_num = int(episode) if str(episode or "").isdigit() and int(episode) > 0 else 0

    parts = clean_id.split(":")
    base_id = parts[0] if parts else ""
    if len(parts) >= 3 and parts[1].isdigit() and parts[2].isdigit():
        mtype = "series"
        if s_num <= 0:
            s_num = int(parts[1])
        if e_num <= 0:
            e_num = int(parts[2])

    ids = {}
    if base_id.startswith("tt"):
        ids["imdb"] = base_id
    elif base_id.startswith("tmdb:"):
        num = re.sub(r"\D", "", base_id.split(":", 1)[1])
        if num:
            ids["tmdb"] = int(num)
    elif clean_id.startswith("tt"):
        ids["imdb"] = clean_id
    elif clean_id.isdigit():
        ids["tmdb"] = int(clean_id)

    is_series = (mtype in ("series", "tv", "show", "episode", "anime.series")) or (s_num > 0 and e_num > 0)
    clean_title = re.sub(r"\s*\(\d+x\d+.*\)$", "", str(title or "")).strip()

    return {
        "is_series": is_series,
        "ids": ids,
        "title": clean_title,
        "season": s_num,
        "episode": e_num,
    }


def build_trakt_sync_payload(media_id="", media_type="movie", title="", season="", episode=""):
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
        return {"shows": [show_obj]}

    movie_obj = {"ids": ids}
    if info["title"]:
        movie_obj["title"] = info["title"]
    return {"movies": [movie_obj]}


def send_trakt_watched_state(cfg, mark_watched=True, media_id="", media_type="movie", title="", season="", episode="", silent=False):
    global _TRAKT_WATCHED_MEM
    payload = build_trakt_sync_payload(
        media_id=media_id,
        media_type=media_type,
        title=title,
        season=season,
        episode=episode,
    )
    if not payload:
        if not silent:
            notify(ADDON_NAME, "Sin ID válido para Trakt", xbmcgui.NOTIFICATION_WARNING)
        return False

    endpoint = "/sync/history" if mark_watched else "/sync/history/remove"
    res = trakt_request("POST", endpoint, cfg, payload=payload, auth_required=True, notify_missing=not silent)
    if res is not None:
        _TRAKT_WATCHED_MEM = None
        if mark_watched:
            clear_trakt_playback_if_present(
                cfg,
                media_id=media_id,
                is_series=(str(media_type or "").lower() in ("series", "tv", "show")),
                season=season,
                episode=episode,
            )
        if not silent:
            label = title or media_id
            msg = f"Marcado como visto en Trakt: {label}" if mark_watched else f"Quitado de vistos en Trakt: {label}"
            notify(ADDON_NAME, msg, xbmcgui.NOTIFICATION_INFO)
        return True
    return False


def monitor_playback_for_trakt(cfg, media_id="", media_type="movie", title="", season="", episode="", resume_start_sec=0.0):
    def _worker():
        xbmc.sleep(2500)
        player = xbmc.Player()
        saw_playback = False
        seeked_done = float(resume_start_sec or 0.0) <= 5.0
        last_progress = 0.0
        max_progress = 0.0

        for _ in range(14400):
            if not player.isPlayingVideo():
                if saw_playback:
                    break
                xbmc.sleep(500)
                continue
            saw_playback = True
            try:
                total_time = float(player.getTotalTime() or 0.0)
                if not seeked_done and total_time > 30.0 and float(resume_start_sec or 0.0) > 5.0:
                    target_seek = min(float(resume_start_sec), max(0.0, total_time - 15.0))
                    if target_seek > 5.0:
                        xbmc.sleep(800)
                        player.seekTime(target_seek)
                    seeked_done = True

                curr_time = float(player.getTime() or 0.0)
                if total_time > 0 and curr_time >= 0:
                    ratio = curr_time / total_time
                    last_progress = ratio
                    if ratio > max_progress:
                        max_progress = ratio
            except Exception:
                pass
            xbmc.sleep(1000)

        if max_progress >= TRAKT_WATCH_THRESHOLD:
            log(f"Reproducción alcanzó {max_progress*100:.1f}% (>=90%). Marcando en Trakt silenciosamente: {title or media_id}")
            ok = send_trakt_watched_state(
                cfg,
                mark_watched=True,
                media_id=media_id,
                media_type=media_type,
                title=title,
                season=season,
                episode=episode,
                silent=True,
            )
            if ok:
                trigger_kodi_widgets_refresh()
        elif last_progress >= 0.01:
            pct = last_progress * 100.0
            log(f"Guardando progreso ({pct:.1f}%) en Trakt para: {title or media_id}")
            ok_pb = send_trakt_playback_progress(
                cfg,
                progress_pct=pct,
                media_id=media_id,
                media_type=media_type,
                title=title,
                season=season,
                episode=episode,
            )
            if ok_pb:
                trigger_kodi_widgets_refresh()

    threading.Thread(target=_worker, daemon=True).start()


def clear_manifest_cache():
    try:
        if os.path.exists(MANIFEST_CACHE_PATH):
            os.remove(MANIFEST_CACHE_PATH)
    except Exception:
        pass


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
    _ARTWORK_CACHE_MEM = cache_dict
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(ARTWORK_CACHE_PATH, "w", encoding="utf-8") as f:
            json.dump(cache_dict, f, ensure_ascii=False)
    except Exception as exc:
        log(f"Error guardando artwork_cache.json: {exc}", xbmc.LOGWARNING)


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
            timeout=5,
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


def fetch_tmdb_artwork_and_runtime(tmdb_id, is_series=False, need_logo=True, need_runtime=True, imdb_id=""):
    clean_id = re.sub(r"\D", "", str(tmdb_id or ""))
    resolved_from_imdb = False
    if not clean_id and imdb_id:
        clean_id = resolve_tmdb_id_from_imdb(imdb_id, is_series=is_series)
        resolved_from_imdb = bool(clean_id)
    if not clean_id:
        return "", 0, resolved_from_imdb

    cache = load_artwork_cache()
    ep_type = "tv" if is_series else "movie"
    cache_key = f"{ep_type}:{clean_id}"
    now = time.time()

    entry = cache.get(cache_key) if isinstance(cache.get(cache_key), dict) else {}
    is_fresh = bool(entry) and (now - float(entry.get("ts") or 0)) < ARTWORK_CACHE_TTL

    has_logo_cached = "clearlogo" in entry
    has_runtime_cached = "runtime_sec" in entry

    if is_fresh and (not need_logo or has_logo_cached) and (not need_runtime or has_runtime_cached):
        return (
            str(entry.get("clearlogo") or "").strip(),
            int(entry.get("runtime_sec") or 0),
            resolved_from_imdb,
        )

    logo_url = str(entry.get("clearlogo") or "").strip()
    runtime_sec = int(entry.get("runtime_sec") or 0)
    dirty = resolved_from_imdb

    if need_logo and (not is_fresh or not has_logo_cached):
        try:
            resp = requests.get(
                f"https://api.themoviedb.org/3/{ep_type}/{clean_id}/images",
                params={
                    "api_key": TMDB_PUBLIC_API_KEY,
                    "include_image_language": "es,en,null",
                },
                timeout=5,
            )
            if resp.ok:
                logos = resp.json().get("logos") or []
                picked_path = ""
                for lang_pref in ("es", "en", None):
                    for lg in logos:
                        if isinstance(lg, dict) and lg.get("iso_639_1") == lang_pref and lg.get("file_path"):
                            picked_path = str(lg["file_path"]).strip()
                            break
                    if picked_path:
                        break
                if not picked_path and logos and isinstance(logos[0], dict) and logos[0].get("file_path"):
                    picked_path = str(logos[0]["file_path"]).strip()
                logo_url = f"https://image.tmdb.org/t/p/w500{picked_path}" if picked_path else ""
                dirty = True
        except Exception as exc:
            log(f"Error obteniendo clearlogo TMDb ({cache_key}): {exc}", xbmc.LOGWARNING)

    if need_runtime and (not is_fresh or not has_runtime_cached):
        try:
            resp_d = requests.get(
                f"https://api.themoviedb.org/3/{ep_type}/{clean_id}",
                params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES"},
                timeout=5,
            )
            if resp_d.ok:
                d_json = resp_d.json()
                mins = 0
                if is_series:
                    ep_rt = d_json.get("episode_run_time")
                    if isinstance(ep_rt, list) and ep_rt:
                        mins = int(ep_rt[0] or 0)
                    elif isinstance(d_json.get("last_episode_to_air"), dict):
                        mins = int(d_json["last_episode_to_air"].get("runtime") or 0)
                else:
                    mins = int(d_json.get("runtime") or 0)
                runtime_sec = mins * 60 if mins > 0 else 0
                dirty = True
        except Exception as exc:
            log(f"Error obteniendo duración TMDb ({cache_key}): {exc}", xbmc.LOGWARNING)

    if dirty:
        updated_entry = dict(entry)
        updated_entry["ts"] = now
        if need_logo or has_logo_cached:
            updated_entry["clearlogo"] = logo_url
        if need_runtime or has_runtime_cached:
            updated_entry["runtime_sec"] = runtime_sec
        cache[cache_key] = updated_entry

    return logo_url, runtime_sec, dirty


def fetch_tmdb_clearlogo(tmdb_id, is_series=False):
    logo_url, _, dirty = fetch_tmdb_artwork_and_runtime(
        tmdb_id,
        is_series=is_series,
        need_logo=True,
        need_runtime=False,
    )
    return logo_url, dirty


def enrich_metas_with_artwork_and_runtime(metas, default_type="movie", max_workers=8):
    if not isinstance(metas, list) or not metas:
        return {}, {}

    logos_by_idx = {}
    runtimes_by_idx = {}
    to_fetch = []
    cache = load_artwork_cache()
    now = time.time()

    for idx, meta in enumerate(metas):
        if not isinstance(meta, dict):
            continue

        item_type = str(meta.get("type") or default_type).strip().lower()
        is_series = item_type in ("series", "tv", "show", "anime", "anime.series")
        direct_logo = str(meta.get("logo") or meta.get("clearlogo") or "").strip()
        existing_dur = extract_duration_seconds(meta)

        if direct_logo:
            logos_by_idx[idx] = direct_logo
        if existing_dur > 0:
            runtimes_by_idx[idx] = existing_dur

        need_logo = not bool(direct_logo)
        need_runtime = existing_dur <= 0
        if not need_logo and not need_runtime:
            continue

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
                logo_ok = (not need_logo) or ("clearlogo" in entry)
                rt_ok = (not need_runtime) or ("runtime_sec" in entry)
                if logo_ok and rt_ok:
                    if need_logo and str(entry.get("clearlogo") or "").strip():
                        logos_by_idx[idx] = str(entry["clearlogo"]).strip()
                    if need_runtime and int(entry.get("runtime_sec") or 0) > 0:
                        runtimes_by_idx[idx] = int(entry["runtime_sec"])
                    continue

        to_fetch.append((idx, tmdb_id, is_series, need_logo, need_runtime, imdb_id))

    if to_fetch:
        cache_dirty = False
        with ThreadPoolExecutor(max_workers=min(max_workers, len(to_fetch))) as pool:
            future_map = {
                pool.submit(
                    fetch_tmdb_artwork_and_runtime,
                    tid,
                    ser,
                    n_logo,
                    n_rt,
                    iid,
                ): idx
                for idx, tid, ser, n_logo, n_rt, iid in to_fetch
            }
            for fut in as_completed(future_map):
                idx = future_map[fut]
                try:
                    logo_url, runtime_sec, dirty = fut.result()
                    if dirty:
                        cache_dirty = True
                    if logo_url:
                        logos_by_idx[idx] = logo_url
                    if runtime_sec > 0:
                        runtimes_by_idx[idx] = runtime_sec
                except Exception:
                    pass
        if cache_dirty:
            save_artwork_cache(cache)

    return logos_by_idx, runtimes_by_idx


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

    new_aio_url = dialog.input(
        "URL del manifest.json de AIOMetadata (opcional)",
        defaultt=cfg["aiometadata_manifest