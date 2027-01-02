import ast
import os
import re
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
import xbmc
import xbmcgui
import xbmcplugin
from .providers import (
    bridge_foreign_id_to_pelis, build_catalog_url, clear_manifest_cache,
    clean_val, collect_raw_streams_for_target, extract_pelis_compatible_id,
    fetch_manifest, fetch_series_meta, filter_episodes_with_streams_parallel,
    get_source_manifest, get_source_manifest_url, is_aired_date,
    normalize_section_type, normalize_title_key, parse_int_safe,
    resolve_stream_target, sanitize_plot_text,
)
from .storage import (
    ADDON_NAME, ARTWORK_CACHE_TTL, KODI_LOG_PATH, PAGE_SIZE,
    REBORN_ROOT_IDS, REBORN_SEARCH_IDS, TIMEOUT, TRAKT_PAGE_LIMIT,
    TRAKT_PROGRESS_MIN_THRESHOLD, TRAKT_WATCH_THRESHOLD, TMDB_PUBLIC_API_KEY,
    build_plugin_url, close_handle, diag, extra_catalog_source_key,
    get_http_session, http_get_with_provider_health, log,
    normalize_extra_catalog_urls, notify, save_config,
    trigger_kodi_widgets_refresh,
)
from .tmdb_meta import (
    enrich_metas_with_tmdb, extract_imdb_id, extract_tmdb_id,
    fetch_tmdb_full_meta, fetch_tmdb_summaries_parallel, load_artwork_cache,
)
from .trakt_sync import (
    authorize_trakt_dialog, get_season_watched_count, get_show_watched_count,
    get_trakt_access_token, get_trakt_playback_map, get_trakt_resume_info,
    get_trakt_watched_sets, has_any_show_playback_progress,
    invalidate_trakt_db_mem, is_item_watched_in_trakt, load_trakt_db_disk,
    monitor_playback_for_trakt, reset_trakt_progress_state,
    send_trakt_watched_state, sync_trakt_database, trakt_fetch_paginated,
    trakt_request,
)

try:
    from .episode_cache import (
        invalidate_season_missing_cache, is_episode_cache_fresh,
        is_provider_in_cooldown, record_episode_availability,
        set_provider_cooldown,
    )
    _HAS_EP_CACHE = True
except Exception:
    _HAS_EP_CACHE = False

try:
    from .id_graph import link_and_resolve_canon
    _HAS_ID_GRAPH = True
except Exception:
    _HAS_ID_GRAPH = False

__all__ = [
    "authorize_trakt_dialog",
    "clear_manifest_cache",
    "configure_dialog",
    "extract_catalog_name_from_url",
    "invalidate_trakt_db_mem",
    "list_catalog_items",
    "list_extra_catalogs",
    "list_genre_folder",
    "list_provider_catalogs",
    "list_reborn_genres",
    "list_root_catalogs",
    "list_season_episodes",
    "list_section_menu",
    "list_series_seasons",
    "list_settings_menu",
    "list_trakt_progress",
    "list_trakt_user_lists",
    "list_trakt_watchlist",
    "play_media",
    "reset_trakt_progress_state",
    "search_catalogs",
    "send_trakt_watched_state",
    "sync_trakt_database",
    "trigger_kodi_widgets_refresh",
]

_LIST_CACHE = {}
_LIST_CACHE_LOCK = threading.Lock()
LIST_CACHE_TTL = 600.0
SEARCH_GENRE_PAGE_SIZE = 25
_RE_NEEDS_PLOT_SANITIZE = re.compile(r"<[^>]+>|\\r|\\n|\n{2,}")

_TMDB_GENRE_IDS = {
    "acción": 28, "accion": 28, "action": 28,
    "aventura": 12, "adventure": 12,
    "animación": 16, "animacion": 16, "animation": 16,
    "comedia": 35, "comedy": 35,
    "crimen": 80, "crime": 80,
    "documental": 99, "documentary": 99,
    "drama": 18,
    "familia": 10751, "family": 10751,
    "fantasía": 14, "fantasia": 14, "fantasy": 14,
    "historia": 36, "history": 36,
    "terror": 27, "horror": 27,
    "música": 10402, "musica": 10402, "music": 10402,
    "misterio": 9648, "mystery": 9648,
    "romance": 10749,
    "ciencia ficción": 878, "ciencia ficcion": 878, "science fiction": 878, "sci-fi": 878,
    "suspense": 53, "thriller": 53,
    "bélica": 10752, "belica": 10752, "war": 10752,
    "western": 37,
}


def _get_cached_list(key, ttl=LIST_CACHE_TTL):
    now = time.time()
    with _LIST_CACHE_LOCK:
        entry = _LIST_CACHE.get(key)
        if isinstance(entry, tuple) and (now - entry[0]) < ttl:
            return entry[1]
    return None


def _set_cached_list(key, value):
    with _LIST_CACHE_LOCK:
        _LIST_CACHE[key] = (time.time(), value)


def format_seconds_hhmmss(seconds_val):
    sec = max(0, int(round(float(seconds_val or 0.0))))
    return f"{sec // 3600:02d}:{(sec % 3600) // 60:02d}:{sec % 60:02d}"


def build_art_dict(poster="", background="", clearlogo="", thumb="", clearart=""):
    art = {}
    p, bg, lg, ca = [str(x or "").strip() for x in (poster, background, clearlogo, clearart)]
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


def _build_seasons_url(addon_url, source, meta_type, series_id, pelis_base_id, title, poster, background, clearlogo):
    return build_plugin_url(addon_url, {
        "action": "seasons",
        "source": source or "pelis",
        "meta_type": meta_type or "series",
        "series_id": series_id,
        "pelis_base_id": pelis_base_id or "",
        "title": title or "Serie",
        "poster": poster or "",
        "background": background or "",
        "clearlogo": clearlogo or "",
    })


def _return_to_season_episodes(addon_url, source, meta_type, series_id, pelis_base_id, season, title, poster, background, clearlogo, from_widget=False):
    if not series_id:
        return
    if xbmc.getCondVisibility("Window.IsVisible(fullscreenvideo)"):
        return
    seasons_url = _build_seasons_url(addon_url, source, meta_type, series_id, pelis_base_id, title, poster, background, clearlogo)
    cur_folder = xbmc.getInfoLabel("Container.FolderPath") or ""
    if "action=seasons" in cur_folder:
        return
    try:
        xbmc.executebuiltin(f"ActivateWindow(Videos,{seasons_url},return)")
    except Exception:
        pass


def abort_resolved_play_silently(handle, poster="", background="", clearlogo="", return_cb=None):
    if handle >= 0:
        try:
            li = xbmcgui.ListItem(path="")
            li.setProperty("IsPlayable", "false")
            art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo)
            if art:
                li.setArt(art)
            xbmcplugin.setResolvedUrl(handle, False, li)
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
    if callable(return_cb):
        return_cb()


def extract_catalog_name_from_url(url):
    raw = str(url or "").strip()
    if not raw:
        return "Catálogo extra"
    parsed = urllib.parse.urlparse(raw)
    parts = [urllib.parse.unquote(p).strip() for p in (parsed.path or "").split("/") if p.strip()]
    if parts and parts[-1].lower().endswith(".json"):
        parts = parts[:-1]
    candidate = ""
    for seg in reversed(parts):
        if seg.lower() not in ("addon", "manifest", "stremio"):
            candidate = seg
            break
    if not candidate:
        candidate = (parsed.netloc or raw).split(":")[0]
    cleaned = re.sub(r"[-_]+", " ", candidate).strip()
    return cleaned.title() if cleaned else "Catálogo extra"


def _resolve_extra_catalog_label(extra_url, extra_manifest):
    manifest_name = str((extra_manifest or {}).get("name") or "").strip()
    if manifest_name:
        return manifest_name
    return extract_catalog_name_from_url(extra_url)


def _manifest_has_section_catalogs(manifest, section):
    for cat in (manifest.get("catalogs") or []):
        if not isinstance(cat, dict):
            continue
        if not str(cat.get("id") or "").strip():
            continue
        if normalize_section_type(cat.get("type")) == section:
            return True
    return False


def configure_dialog(prompt_if_missing=False):
    from .storage import load_config
    cfg, dialog = load_config(), xbmcgui.Dialog()
    if prompt_if_missing and cfg["manifest_url"]:
        return cfg

    new_pelis_url = dialog.input("URL del manifest.json de PeLiS", defaultt=cfg["manifest_url"], type=xbmcgui.INPUT_ALPHANUM)
    if new_pelis_url is False or (new_pelis_url == "" and not cfg["manifest_url"]):
        return None
    new_reborn_url = dialog.input("URL del manifest.json de Reborn (opcional)", defaultt=cfg["reborn_manifest_url"], type=xbmcgui.INPUT_ALPHANUM)
    cfg["manifest_url"] = str(new_pelis_url or cfg["manifest_url"]).strip()
    if new_reborn_url is not False:
        reborn_clean = str(new_reborn_url or "").strip()
        if reborn_clean == cfg["manifest_url"]:
            notify(ADDON_NAME, "La URL de Reborn no puede ser igual a PeLiS", xbmcgui.NOTIFICATION_WARNING)
        else:
            cfg["reborn_manifest_url"] = reborn_clean

    existing_extras = normalize_extra_catalog_urls(cfg.get("extra_catalog_urls") or [])
    if dialog.yesno("Catálogos extra", "¿Deseas añadir o revisar URLs extra de catálogos?"):
        reviewed_extras = []
        total_existing = len(existing_extras)
        for idx, old_url in enumerate(existing_extras, start=1):
            val = dialog.input(
                f"Revisar URL extra ({idx}/{total_existing}) · Vacío o cancelar = borrar",
                defaultt=old_url,
                type=xbmcgui.INPUT_ALPHANUM,
            )
            if val is False or str(val or "").strip() == "":
                continue
            clean_val_url = str(val).strip()
            if clean_val_url not in reviewed_extras:
                reviewed_extras.append(clean_val_url)

        while True:
            added = dialog.input(
                f"Nueva URL extra de catálogos (#{len(reviewed_extras) + 1}) · Vacío o cancelar = terminar",
                defaultt="",
                type=xbmcgui.INPUT_ALPHANUM,
            )
            if added is False or str(added or "").strip() == "":
                break
            clean_added = str(added).strip()
            if clean_added not in reviewed_extras:
                reviewed_extras.append(clean_added)

        cfg["extra_catalog_urls"] = reviewed_extras

    if save_config(cfg):
        clear_manifest_cache()
        notify(ADDON_NAME, "Configuración guardada en config.json y Kodi", xbmcgui.NOTIFICATION_INFO)
        return cfg
    return None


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
    for cat in (manifest.get("catalogs") or []):
        if isinstance(cat, dict) and normalize_section_type(cat.get("type")) == section:
            if any(isinstance(ex, dict) and str(ex.get("name") or "").strip() == "search" for ex in (cat.get("extra") or [])):
                cid = str(cat.get("id") or "").strip()
                if cid:
                    return cid
    return ""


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


def extract_rating_value(meta_obj):
    if not isinstance(meta_obj, dict):
        return 0.0
    for key in ("imdbRating", "rating", "vote_average"):
        try:
            val = float(str(meta_obj.get(key) or "").replace(",", "."))
            if val > 0.0:
                return round(val, 1)
        except Exception:
            pass
    return 0.0


def extract_year_value(meta_obj):
    if not isinstance(meta_obj, dict):
        return 0
    m = re.search(r"\b(19\d{2}|20\d{2})\b", str(meta_obj.get("releaseInfo") or meta_obj.get("year") or "").strip())
    return int(m.group(1)) if m else 0


def _extract_release_sort_key(meta_obj, tmdb_info=None):
    t_info = tmdb_info if isinstance(tmdb_info, dict) else {}
    for raw in (
        t_info.get("release_date"), t_info.get("first_air_date"),
        (meta_obj or {}).get("released"), (meta_obj or {}).get("releaseDate"),
    ):
        s = str(raw or "").strip()[:10]
        digits = re.sub(r"\D", "", s)
        if len(digits) >= 8:
            return int(digits[:8])
    yr = int(t_info.get("year") or 0) or extract_year_value(meta_obj)
    return yr * 10000 if yr > 0 else 0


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
    w = int(watched_count or 0)
    t = int(total_count or 0)
    if t <= 0 and w <= 0:
        return
    eff_total = t if t >= w else w
    unwatched = eff_total - w
    if unwatched < 0:
        unwatched = 0
    props = {
        "TotalEpisodes": str(eff_total),
        "WatchedEpisodes": str(w),
        "UnWatchedEpisodes": str(unwatched),
    }
    if w > 0 and eff_total > 0 and w >= eff_total:
        props["PlayCount"] = "1"
        props["Overlay"] = "5"
    elif w > 0:
        pct = int(round((w / float(eff_total)) * 100.0))
        if pct < 1:
            pct = 1
        elif pct > 99:
            pct = 99
        pct_str = str(pct)
        props["PercentPlayed"] = pct_str
        props["percentplayed"] = pct_str
        props["IsResumable"] = "true"
        try:
            list_item.getVideoInfoTag().setProgressPercentage(float(pct))
        except Exception:
            pass
    try:
        list_item.setProperties(props)
    except Exception:
        pass


def _build_catalog_label2(year_val, duration_sec, rating_val, clean_genres, is_watched, resume_info):
    parts = []
    if year_val > 0:
        parts.append(str(year_val))
    if duration_sec > 0:
        parts.append(f"{max(1, int(round(duration_sec / 60.0)))} min")
    if rating_val > 0.0:
        parts.append(f"★ {rating_val:.1f}")
    if clean_genres:
        parts.append(" / ".join(clean_genres[:2]))
    if isinstance(resume_info, dict) and float(resume_info.get("progress") or 0.0) >= TRAKT_PROGRESS_MIN_THRESHOLD:
        parts.append(f"{int(round(float(resume_info['progress'])))}%")
    elif is_watched:
        parts.append("Visto")
    return " · ".join(parts)


def apply_meta_artwork_and_info(list_item, meta_obj, default_mediatype="movie", clearlogo_url="", is_watched=False, resume_info=None, tmdb_info=None):
    if not isinstance(meta_obj, dict):
        return
    t_info = tmdb_info if isinstance(tmdb_info, dict) else {}
    title = str(t_info.get("title_es") or meta_obj.get("name") or meta_obj.get("title") or "").strip()
    raw_plot = t_info.get("overview") or meta_obj.get("description") or meta_obj.get("overview") or ""
    if raw_plot and _RE_NEEDS_PLOT_SANITIZE.search(str(raw_plot)):
        plot = sanitize_plot_text(raw_plot)
    else:
        plot = str(raw_plot).strip()

    year_val = int(t_info.get("year") or 0) or extract_year_value(meta_obj)
    rating_val = float(t_info.get("rating") or 0.0) or extract_rating_value(meta_obj)
    duration_sec = int(t_info.get("runtime_sec") or 0) or extract_duration_seconds(meta_obj)
    genres = t_info.get("genres") or meta_obj.get("genres") or meta_obj.get("genre") or []
    clean_genres = [str(g).strip() for g in genres if str(g).strip()] if isinstance(genres, list) else []

    label2 = _build_catalog_label2(year_val, duration_sec, rating_val, clean_genres, is_watched, resume_info)
    if label2:
        list_item.setLabel2(label2)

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
    res_pct = float(resume_info.get("progress") or 0.0) if isinstance(resume_info, dict) else 0.0
    if resume_info and TRAKT_PROGRESS_MIN_THRESHOLD <= res_pct <= (TRAKT_WATCH_THRESHOLD * 100.0):
        tot_sec = float(duration_sec or resume_info.get("total_sec") or 5400.0)
        pct_str = str(int(round(res_pct)))
        try:
            info_tag.setResumePoint((res_pct / 100.0) * tot_sec if tot_sec > 0 else float(resume_info.get("resume_sec") or 0.0), tot_sec)
            info_tag.setProgressPercentage(res_pct)
            list_item.setProperties({"PercentPlayed": pct_str, "percentplayed": pct_str, "IsResumable": "true"})
        except Exception:
            pass
    elif is_watched:
        info_tag.setPlaycount(1)
        try:
            list_item.setProperties({"PlayCount": "1", "Overlay": "5"})
        except Exception:
            pass
    info_tag.setMediaType(default_mediatype)
    tmdb_id = extract_tmdb_id(meta_obj) or str(t_info.get("tmdb_id") or "").strip()
    imdb_id = extract_imdb_id(meta_obj) or str(t_info.get("imdb_id") or "").strip()
    if tmdb_id or imdb_id:
        uids = {k: v for k, v in (("tmdb", tmdb_id), ("imdb", imdb_id)) if v}
        info_tag.setUniqueIDs(uids, "tmdb" if tmdb_id else "imdb")
    poster = str(t_info.get("poster") or meta_obj.get("poster") or "").strip()
    background = str(t_info.get("background") or meta_obj.get("background") or meta_obj.get("fanart") or "").strip()
    resolved_logo = str(clearlogo_url or t_info.get("clearlogo") or meta_obj.get("logo") or meta_obj.get("clearlogo") or "").strip()
    thumb = str(meta_obj.get("thumbnail") or poster or background).strip()
    art = build_art_dict(poster=poster, background=background, clearlogo=resolved_logo, thumb=thumb)
    if art:
        list_item.setArt(art)


def add_trakt_context_menu(addon_url, list_item, media_id="", media_type="movie", title="", season="", episode=""):
    s_num, e_num = parse_int_safe(season, 0), parse_int_safe(episode, 0)
    is_series = str(media_type or "").strip().lower() in ("series", "tv", "show", "season", "episode")
    lbl_watch = "Marcar serie como vista en Trakt" if (is_series and s_num <= 0 and e_num <= 0) else ("Marcar temporada como vista en Trakt" if (is_series and s_num > 0 and e_num <= 0) else "Marcar como visto en Trakt")
    lbl_unwatch = "Quitar serie de vistos en Trakt" if (is_series and s_num <= 0 and e_num <= 0) else ("Quitar temporada de vistos en Trakt" if (is_series and s_num > 0 and e_num <= 0) else "Quitar visto en Trakt")
    common = {"media_id": media_id, "media_type": media_type, "title": title, "season": str(season or ""), "episode": str(episode or "")}
    list_item.addContextMenuItems([
        (lbl_watch, f"RunPlugin({build_plugin_url(addon_url, {'action': 'trakt_set_watched', **common, 'watched': '1'})})"),
        (lbl_unwatch, f"RunPlugin({build_plugin_url(addon_url, {'action': 'trakt_set_watched', **common, 'watched': '0'})})"),
        ("Restablecer progreso en Trakt", f"RunPlugin({build_plugin_url(addon_url, {'action': 'trakt_reset_progress', **common})})"),
    ])


def add_catalog_directory_item(handle, addon_url, cat, source, logo=""):
    cat_id, cat_type = str(cat.get("id") or "").strip(), str(cat.get("type") or "movie").strip()
    if not cat_id:
        return
    label = str(cat.get("name") or cat.get("id") or "").strip() if source == "reborn" else str(cat.get("name") or f"{cat_type} - {cat_id}").strip()
    li = xbmcgui.ListItem(label=label)
    if logo:
        li.setArt({"icon": logo, "thumb": logo, "fanart": logo})
    xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": "catalog", "source": source, "type": cat_type, "id": cat_id}), li, isFolder=True)


def list_root_catalogs(handle, addon_url, cfg, force_refresh=False):
    if handle < 0 and not force_refresh:
        return
    pelis_manifest, pelis_ok = fetch_manifest(cfg.get("manifest_url") or "", "pelis", force_refresh)
    reborn_manifest, reborn_ok = (fetch_manifest(cfg.get("reborn_manifest_url") or "", "reborn", force_refresh) if cfg.get("reborn_manifest_url") else ({}, False))
    for extra_url in normalize_extra_catalog_urls(cfg.get("extra_catalog_urls") or []):
        fetch_manifest(extra_url, extra_catalog_source_key(extra_url), force_refresh)
    if force_refresh:
        with _LIST_CACHE_LOCK:
            _LIST_CACHE.clear()
        if not cfg.get("manifest_url") and not cfg.get("reborn_manifest_url"):
            notify(ADDON_NAME, "Falta URL de PeLiS o Reborn en Ajustes", xbmcgui.NOTIFICATION_WARNING)
        elif not pelis_ok and not reborn_ok:
            notify(ADDON_NAME, "Error descargando catálogos (0 añadidos)", xbmcgui.NOTIFICATION_ERROR)
        else:
            notify(ADDON_NAME, "Catálogos actualizados", xbmcgui.NOTIFICATION_INFO)
    if handle < 0:
        if force_refresh:
            trigger_kodi_widgets_refresh(allow_container_refresh=False)
        return
    main_logo = str(pelis_manifest.get("logo") or reborn_manifest.get("logo") or "").strip()
    for label, params in (("Películas", {"action": "section_menu", "section": "movie"}), ("Series", {"action": "section_menu", "section": "series"}), ("Ajustes", {"action": "settings_menu"})):
        li = xbmcgui.ListItem(label=label)
        if main_logo:
            li.setArt({"icon": main_logo, "thumb": main_logo, "fanart": main_logo})
        xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, params), li, isFolder=True)
    xbmcplugin.setContent(handle, "files")
    close_handle(handle, succeeded=True, cache_to_disc=not force_refresh)


def list_settings_menu(handle, addon_url, cfg):
    if handle < 0:
        return
    main_logo = str(fetch_manifest(cfg.get("manifest_url"), "pelis")[0].get("logo") or fetch_manifest(cfg.get("reborn_manifest_url"), "reborn")[0].get("logo") or "").strip()
    for label, act in (("URLs de manifiestos (PeLiS, Reborn y extras)", "configure"), ("Vincular / Autorizar cuenta de Trakt", "trakt_auth"), ("Sincronizar Trakt ahora", "trakt_sync")):
        li = xbmcgui.ListItem(label=label)
        if main_logo:
            li.setArt({"icon": main_logo, "thumb": main_logo})
        xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": act}), li, isFolder=False)
    li_r = xbmcgui.ListItem(label="Actualizar catálogos (PeLiS y Reborn)")
    if main_logo:
        li_r.setArt({"icon": main_logo, "thumb": main_logo})
    xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": "root", "refresh": "1"}), li_r, isFolder=False)
    xbmcplugin.setContent(handle, "files")
    close_handle(handle, succeeded=True, cache_to_disc=False)


def list_section_menu(handle, addon_url, cfg, params):
    if handle < 0:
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
    for idx, extra_url in enumerate(normalize_extra_catalog_urls(cfg.get("extra_catalog_urls") or [])):
        extra_manifest, _ = fetch_manifest(extra_url, extra_catalog_source_key(extra_url))
        if _manifest_has_section_catalogs(extra_manifest, section):
            extra_label = _resolve_extra_catalog_label(extra_url, extra_manifest)
            extra_logo = str(extra_manifest.get("logo") or pelis_logo).strip()
            entries.append((extra_label, {"action": "extra_catalogs", "extra_idx": str(idx), "section": section}, extra_logo, True))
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
        xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, qp), li, isFolder=True)
    xbmcplugin.setContent(handle, "files")
    close_handle(handle, succeeded=True, cache_to_disc=True)


def list_extra_catalogs(handle, addon_url, cfg, params):
    if handle < 0:
        return
    section = normalize_section_type(params.get("section"))
    extras = normalize_extra_catalog_urls(cfg.get("extra_catalog_urls") or [])
    extra_idx = parse_int_safe(params.get("extra_idx"), -1)
    if extra_idx < 0 or extra_idx >= len(extras):
        notify(ADDON_NAME, "Catálogo extra no encontrado", xbmcgui.NOTIFICATION_WARNING)
        close_handle(handle, succeeded=False)
        return
    extra_url = extras[extra_idx]
    src_key = extra_catalog_source_key(extra_url)
    manifest, _ = fetch_manifest(extra_url, src_key)
    logo = str(manifest.get("logo") or "").strip()
    added = 0
    for cat in (manifest.get("catalogs") or []):
        if not isinstance(cat, dict):
            continue
        cat_id = str(cat.get("id") or "").strip()
        if not cat_id or normalize_section_type(cat.get("type")) != section:
            continue
        li = xbmcgui.ListItem(label=str(cat.get("name") or cat_id).strip())
        if logo:
            li.setArt({"icon": logo, "thumb": logo, "fanart": logo})
        xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": "catalog", "source": src_key, "manifest_url": extra_url, "type": str(cat.get("type") or section).strip(), "id": cat_id}), li, isFolder=True)
        added += 1
    if added == 0:
        notify(ADDON_NAME, "Sin listas disponibles en este catálogo", xbmcgui.NOTIFICATION_INFO)
    xbmcplugin.setContent(handle, "files")
    close_handle(handle, succeeded=True, cache_to_disc=True)


def list_provider_catalogs(handle, addon_url, cfg, params):
    if handle < 0:
        return
    source, section = str(params.get("source") or "pelis").strip().lower(), normalize_section_type(params.get("section"))
    manifest = get_source_manifest(cfg, source)
    logo = str(manifest.get("logo") or "").strip()
    filtered = [c for c in (manifest.get("catalogs") or []) if isinstance(c, dict) and str(c.get("id") or "").strip() and not (source == "reborn" and str(c.get("id") or "").strip() in REBORN_SEARCH_IDS) and normalize_section_type(c.get("type")) == section]
    if source == "reborn":
        for cat in [c for c in filtered if str(c.get("id") or "").strip() in REBORN_ROOT_IDS]:
            add_catalog_directory_item(handle, addon_url, cat, "reborn", logo)
        genre_cats = [c for c in filtered if str(c.get("id") or "").strip() not in REBORN_ROOT_IDS]
        if genre_cats:
            li_rg = xbmcgui.ListItem(label=f"Por Género ({len(genre_cats)})")
            if logo:
                li_rg.setArt({"icon": logo, "thumb": logo, "fanart": logo})
            xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": "reborn_genres", "section": section}), li_rg, isFolder=True)
    else:
        for cat in filtered:
            add_catalog_directory_item(handle, addon_url, cat, source, logo)
    xbmcplugin.setContent(handle, "files")
    close_handle(handle, succeeded=True, cache_to_disc=True)


def list_reborn_genres(handle, addon_url, cfg, params=None):
    if handle < 0:
        return
    section = normalize_section_type((params or {}).get("section"))
    reborn_manifest, _ = fetch_manifest(cfg.get("reborn_manifest_url"), "reborn")
    logo = str(reborn_manifest.get("logo") or "").strip()
    for cat in (reborn_manifest.get("catalogs") or []):
        if isinstance(cat, dict) and str(cat.get("id") or "").strip() not in REBORN_SEARCH_IDS | REBORN_ROOT_IDS and normalize_section_type(cat.get("type")) == section:
            add_catalog_directory_item(handle, addon_url, cat, "reborn", logo)
    xbmcplugin.setContent(handle, "files")
    close_handle(handle, succeeded=True, cache_to_disc=True)


def list_genre_folder(handle, addon_url, cfg, params):
    if handle < 0:
        return
    section = normalize_section_type(params.get("section"))
    sources_order = ([("pelis", fetch_manifest(cfg["manifest_url"], "pelis")[0])] if cfg.get("manifest_url") else []) + ([("reborn", fetch_manifest(cfg["reborn_manifest_url"], "reborn")[0])] if cfg.get("reborn_manifest_url") else [])
    genres_set = set()
    for _, man in sources_order:
        for cat in (man.get("catalogs") or []):
            if isinstance(cat, dict) and str(cat.get("id") or "").strip() not in REBORN_SEARCH_IDS and normalize_section_type(cat.get("type")) == section:
                g_opts, _, _ = get_catalog_extra_info(cat)
                for g in g_opts:
                    genres_set.add(g)
    if not genres_set:
        genres_set = {"Acción", "Animación", "Aventura", "Bélica", "Ciencia ficción", "Comedia", "Crimen", "Drama", "Familia", "Fantasía", "Misterio", "Romance", "Suspense", "Terror"}
    logo = str(fetch_manifest(cfg.get("reborn_manifest_url"), "reborn")[0].get("logo") or fetch_manifest(cfg.get("manifest_url"), "pelis")[0].get("logo") or "").strip()
    for g_name in sorted(genres_set, key=lambda x: x.lower()):
        li = xbmcgui.ListItem(label=g_name)
        if logo:
            li.setArt({"icon": logo, "thumb": logo, "fanart": logo})
        xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": "catalog", "source": "tmdb_genre", "type": section, "id": "genre_all", "genre": g_name, "sort_recent": "1"}), li, isFolder=True)
    xbmcplugin.setContent(handle, "files")
    close_handle(handle, succeeded=True, cache_to_disc=True)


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


def _add_next_page_item(handle, next_url, next_offset):
    xbmcplugin.addDirectoryItem(handle, next_url, xbmcgui.ListItem(label=f"Página siguiente » ({next_offset + 1}+)"), isFolder=True)


def _dedupe_preserve_order(items):
    seen, out = set(), []
    for x in (items or []):
        s = str(x or "").strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def _resolve_trakt_item_state(
    cfg, item_id, canonical_id, imdb_id, tmdb_id, orig_title, base_title,
    is_series, duration_sec, pb_map, has_trakt, watched_sets=None, db_obj=None,
    watched_cache=None, stats=None,
):
    ids_to_check = _dedupe_preserve_order((imdb_id, f"tmdb:{tmdb_id}" if tmdb_id else "", canonical_id, item_id))
    titles_to_check = _dedupe_preserve_order((orig_title, base_title))
    if is_series:
        show_watched_eps = 0
        for cid in ids_to_check:
            cache_k = (cid, imdb_id, tmdb_id, "")
            if watched_cache is not None and cache_k in watched_cache:
                cnt = watched_cache[cache_k]
                if stats is not None:
                    stats["hits"] = stats.get("hits", 0) + 1
            else:
                cnt = get_show_watched_count(cfg, cid, imdb_id, tmdb_id, "", watched_sets, db_obj)
                if watched_cache is not None:
                    watched_cache[cache_k] = cnt
                if stats is not None:
                    stats["calls"] = stats.get("calls", 0) + 1
            if cnt > show_watched_eps:
                show_watched_eps = cnt
            if show_watched_eps > 0 and cid in (imdb_id, f"tmdb:{tmdb_id}" if tmdb_id else ""):
                break

        if show_watched_eps == 0:
            anchor_id = imdb_id or canonical_id or item_id
            for t_val in titles_to_check:
                cache_k = (anchor_id, imdb_id, tmdb_id, t_val)
                if watched_cache is not None and cache_k in watched_cache:
                    cnt = watched_cache[cache_k]
                    if stats is not None:
                        stats["hits"] = stats.get("hits", 0) + 1
                else:
                    cnt = get_show_watched_count(cfg, anchor_id, imdb_id, tmdb_id, t_val, watched_sets, db_obj)
                    if watched_cache is not None:
                        watched_cache[cache_k] = cnt
                    if stats is not None:
                        stats["calls"] = stats.get("calls", 0) + 1
                if cnt > show_watched_eps:
                    show_watched_eps = cnt
                    break

        has_pb = has_trakt and any(has_any_show_playback_progress(pb_map, imdb_id, tmdb_id, cid) for cid in ids_to_check)
        return False, None, show_watched_eps, has_pb

    resume_info = None
    for cid in ids_to_check:
        resume_info = get_trakt_resume_info(cfg, cid, imdb_id, tmdb_id, False, duration_sec=duration_sec, pb_map_override=pb_map)
        if resume_info:
            break
    watched_flag = False
    if not resume_info:
        for cid in ids_to_check:
            for t_val in (titles_to_check[:1] or [""]):
                if is_item_watched_in_trakt(cfg, cid, imdb_id, tmdb_id, t_val, False, watched_sets=watched_sets, db_obj=db_obj):
                    watched_flag = True
                    break
            if watched_flag:
                break
    return watched_flag, resume_info, 0, False


def _build_trakt_episode_index(watched_sets, pb_map):
    ep_pairs_by_prefix = {}
    eps_set = (watched_sets or {}).get("episodes") or set()
    for ek in eps_set:
        s_ek = str(ek or "")
        if ":" not in s_ek:
            continue
        parts = s_ek.rsplit(":", 2)
        if len(parts) == 3 and parts[1].isdigit() and parts[2].isdigit():
            prefix = parts[0] + ":"
            ep_pairs_by_prefix.setdefault(prefix, set()).add((int(parts[1]), int(parts[2])))

    pb_prefixes = set()
    for k, rec in (pb_map or {}).items():
        if not isinstance(rec, dict):
            continue
        pct = float(rec.get("progress") or 0.0)
        if pct < TRAKT_PROGRESS_MIN_THRESHOLD:
            continue
        s_k = str(k or "")
        parts = s_k.rsplit(":", 2)
        if len(parts) == 3 and parts[1].isdigit() and parts[2].isdigit():
            pb_prefixes.add(parts[0] + ":")
    return ep_pairs_by_prefix, tuple(pb_prefixes)


def _find_next_episode_to_watch(cfg, series_id, imdb_id, tmdb_id, title, source="pelis", meta_type="series", pb_map=None, watched_sets=None, db_obj=None):
    if pb_map is None:
        pb_map = get_trakt_playback_map(cfg, False) if get_trakt_access_token(cfg, False) else {}
    clean_mid = clean_val(series_id)
    clean_imdb = clean_val(imdb_id)
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    prefixes = ([f"{clean_imdb}:"] if clean_imdb else []) + ([f"tmdb:{clean_tmdb}:"] if clean_tmdb else [])
    max_pct = TRAKT_WATCH_THRESHOLD * 100.0

    meta = fetch_series_meta(cfg, clean_mid, source, meta_type or "series", title)
    resolved_base = extract_pelis_compatible_id(meta, clean_mid)
    lookup_base_id = clean_imdb if clean_imdb else (resolved_base or clean_mid)
    default_dur = extract_duration_seconds(meta)
    vids = sorted(
        [v for v in (meta.get("videos") or []) if isinstance(v, dict) and parse_int_safe(v.get("season"), 0) > 0 and parse_int_safe(v.get("episode"), 0) > 0 and is_aired_date(str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip(), False)],
        key=lambda v: (parse_int_safe(v.get("season"), 0), parse_int_safe(v.get("episode"), 0)),
    )

    watched_pairs = set()
    for v in vids:
        sn, en = parse_int_safe(v.get("season"), 0), parse_int_safe(v.get("episode"), 0)
        if is_item_watched_in_trakt(cfg, lookup_base_id, clean_imdb, clean_tmdb, title, True, sn, en, watched_sets=watched_sets, db_obj=db_obj):
            watched_pairs.add((sn, en))

    first_unwatched = None
    for v in vids:
        sn, en = parse_int_safe(v.get("season"), 0), parse_int_safe(v.get("episode"), 0)
        if (sn, en) not in watched_pairs:
            first_unwatched = (sn, en, v)
            break

    best_pb = None
    for k, rec in (pb_map or {}).items():
        if not isinstance(rec, dict):
            continue
        pct = float(rec.get("progress") or 0.0)
        if not (TRAKT_PROGRESS_MIN_THRESHOLD <= pct <= max_pct):
            continue
        if any(str(k).startswith(p) for p in prefixes):
            parts = str(k).split(":")
            if len(parts) >= 3 and parts[-2].isdigit() and parts[-1].isdigit():
                pair = (int(parts[-2]), int(parts[-1]))
                if pair not in watched_pairs and (best_pb is None or pair > best_pb):
                    best_pb = pair

    if best_pb and (first_unwatched is None or best_pb <= (first_unwatched[0], first_unwatched[1])):
        sn, en = best_pb
        matched = next((v for v in vids if parse_int_safe(v.get("season"), 0) == sn and parse_int_safe(v.get("episode"), 0) == en), {})
        ep_id = f"{resolved_base}:{sn}:{en}" if resolved_base.startswith(("tt", "tmdb:")) else f"{clean_mid}:{sn}:{en}"
        raw_t = str(matched.get("title") or matched.get("name") or f"Episodio {en}").strip()
        return sn, en, ep_id, f"{sn}x{en:02d} - {raw_t}", extract_duration_seconds(matched) or default_dur

    if first_unwatched:
        sn, en, v = first_unwatched
        ep_id = f"{resolved_base}:{sn}:{en}" if resolved_base.startswith(("tt", "tmdb:")) else f"{clean_mid}:{sn}:{en}"
        raw_t = str(v.get("title") or v.get("name") or f"Episodio {en}").strip()
        return sn, en, ep_id, f"{sn}x{en:02d} - {raw_t}", extract_duration_seconds(v) or default_dur
    return None


def _parse_iso_timestamp_safe(ts_str):
    raw = str(ts_str or "").strip()
    if not raw:
        return 0.0
    try:
        from datetime import datetime, timezone
        norm = raw.replace("Z", "+00:00")
        dt = datetime.fromisoformat(norm)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return 0.0


def _is_returning_series_meta(meta_obj, tmdb_info):
    for src in (tmdb_info or {}, meta_obj or {}):
        if not isinstance(src, dict):
            continue
        status = str(src.get("status") or src.get("tv_status") or "").strip().lower()
        if any(k in status for k in ("returning", "regreso", "retorno", "continuing", "en emisión")):
            return True
        if bool(src.get("in_production")):
            return True
    return False


def _latest_season_air_date_score(tmdb_info, fallback_year=0):
    seasons_m = (tmdb_info or {}).get("seasons_meta") if isinstance((tmdb_info or {}).get("seasons_meta"), dict) else {}
    best_date = ""
    for k_s, info in seasons_m.items():
        if parse_int_safe(k_s, -1) <= 0 or not isinstance(info, dict):
            continue
        ad = str(info.get("air_date") or "").strip()[:10]
        if ad and ad > best_date:
            best_date = ad
    if best_date:
        digits = re.sub(r"\D", "", best_date)
        return float(int(digits)) if digits else 0.0
    yr = int((tmdb_info or {}).get("year") or fallback_year or 0)
    return float(yr * 10000) if yr > 0 else 0.0


def _get_show_latest_activity_ts(last_watched_ts, pb_map, imdb_val, tmdb_num, sid):
    best_ts = float(last_watched_ts or 0.0)
    prefixes = ([f"{imdb_val}:"] if imdb_val else []) + ([f"tmdb:{tmdb_num}:"] if tmdb_num else []) + ([f"{sid}:"] if sid else [])
    for k, rec in (pb_map or {}).items():
        if not isinstance(rec, dict):
            continue
        if prefixes and any(str(k).startswith(p) for p in prefixes):
            ts = float(rec.get("updated_ts") or rec.get("ts") or 0.0)
            if ts > best_ts:
                best_ts = ts
    return best_ts


def _has_unwatched_aired_season(prog_rec, tmdb_info):
    if not isinstance(prog_rec, dict) or not isinstance(tmdb_info, dict):
        return False
    seasons_m = tmdb_info.get("seasons_meta")
    if not isinstance(seasons_m, dict) or not seasons_m:
        return False
    completed = parse_int_safe(prog_rec.get("completed"), 0)
    aired = parse_int_safe(prog_rec.get("aired"), 0)
    seasons_watched = prog_rec.get("seasons_watched") if isinstance(prog_rec.get("seasons_watched"), dict) else {}

    max_aired_season = 0
    for k_s, s_info in seasons_m.items():
        sn = parse_int_safe(k_s, -1)
        if sn <= 0 or not isinstance(s_info, dict):
            continue
        ep_cnt = parse_int_safe(s_info.get("episode_count"), 0)
        if ep_cnt > 0:
            max_aired_season = max(max_aired_season, sn)
            watched_in_season = parse_int_safe(seasons_watched.get(str(sn)), 0)
            if watched_in_season < ep_cnt:
                return True

    if aired > completed and max_aired_season > 0:
        return True
    return False


def _tmdb_discover_page(section, genre_val, tmdb_page):
    if not TMDB_PUBLIC_API_KEY:
        return []
    is_series = section == "series"
    endpoint = "tv" if is_series else "movie"
    genre_id = _TMDB_GENRE_IDS.get(str(genre_val or "").strip().lower())
    today_str = time.strftime("%Y-%m-%d")

    params = {
        "api_key": TMDB_PUBLIC_API_KEY,
        "language": "es-ES",
        "sort_by": "first_air_date.desc" if is_series else "primary_release_date.desc",
        "page": int(tmdb_page),
    }
    if is_series:
        params["first_air_date.lte"] = today_str
        params["vote_count.gte"] = "5"
    else:
        params["region"] = "ES"
        params["with_release_type"] = "3|4|5|6"
        params["release_date.lte"] = today_str
        params["primary_release_date.lte"] = today_str

    if genre_id:
        params["with_genres"] = str(genre_id)

    try:
        resp = get_http_session().get(f"https://api.themoviedb.org/3/discover/{endpoint}", params=params, timeout=6.0)
        if not resp.ok:
            return []
        results = (resp.json() or {}).get("results") or []
        out = []
        for r in results:
            if not isinstance(r, dict):
                continue
            tid = str(r.get("id") or "").strip()
            if not tid:
                continue
            date_str = str((r.get("first_air_date") if is_series else r.get("release_date")) or "").strip()
            if not date_str or not is_aired_date(date_str, False):
                continue
            title = str((r.get("name") if is_series else r.get("title")) or r.get("title") or r.get("name") or "").strip()
            yr = date_str[:4]
            poster = f"https://image.tmdb.org/t/p/w500{r['poster_path']}" if r.get("poster_path") else ""
            bg = f"https://image.tmdb.org/t/p/w1280{r['backdrop_path']}" if r.get("backdrop_path") else ""
            vote = round(float(r.get("vote_average") or 0.0), 1)
            out.append({
                "id": f"tmdb:{tid}",
                "tmdb_id": tid,
                "type": "series" if is_series else "movie",
                "name": title,
                "orig_title": str((r.get("original_name") if is_series else r.get("original_title")) or title).strip(),
                "year": yr,
                "releaseInfo": yr,
                "released": date_str,
                "poster": poster,
                "background": bg,
                "description": sanitize_plot_text(r.get("overview") or ""),
                "overview": sanitize_plot_text(r.get("overview") or ""),
                "rating": vote,
                "imdbRating": str(vote) if vote > 0 else "",
            })
        return out
    except Exception:
        return []


def _tmdb_search_page(section, query, tmdb_page):
    if not TMDB_PUBLIC_API_KEY or not query:
        return []
    is_series = section == "series"
    endpoint = "tv" if is_series else "movie"
    params = {
        "api_key": TMDB_PUBLIC_API_KEY,
        "language": "es-ES",
        "query": query,
        "page": int(tmdb_page),
    }
    try:
        resp = get_http_session().get(f"https://api.themoviedb.org/3/search/{endpoint}", params=params, timeout=6.0)
        if not resp.ok:
            return []
        results = (resp.json() or {}).get("results") or []
        out = []
        for r in results:
            if not isinstance(r, dict):
                continue
            tid = str(r.get("id") or "").strip()
            if not tid:
                continue
            title = str((r.get("name") if is_series else r.get("title")) or r.get("title") or r.get("name") or "").strip()
            date_str = str((r.get("first_air_date") if is_series else r.get("release_date")) or "").strip()
            yr = date_str[:4]
            poster = f"https://image.tmdb.org/t/p/w500{r['poster_path']}" if r.get("poster_path") else ""
            bg = f"https://image.tmdb.org/t/p/w1280{r['backdrop_path']}" if r.get("backdrop_path") else ""
            vote = round(float(r.get("vote_average") or 0.0), 1)
            out.append({
                "id": f"tmdb:{tid}",
                "tmdb_id": tid,
                "type": "series" if is_series else "movie",
                "name": title,
                "orig_title": str((r.get("original_name") if is_series else r.get("original_title")) or title).strip(),
                "year": yr,
                "releaseInfo": yr,
                "released": date_str,
                "poster": poster,
                "background": bg,
                "description": sanitize_plot_text(r.get("overview") or ""),
                "overview": sanitize_plot_text(r.get("overview") or ""),
                "rating": vote,
                "imdbRating": str(vote) if vote > 0 else "",
            })
        return out
    except Exception:
        return []


def _fetch_tmdb_genre_slice(section, genre_val, offset, limit=SEARCH_GENRE_PAGE_SIZE, force_refresh=False):
    cache_key = ("tmdb_genre_pool", section, genre_val.lower())
    pool = None if force_refresh else _get_cached_list(cache_key)
    if not isinstance(pool, list):
        pool = []
    target_len = offset + limit + 1
    tmdb_page = (len(pool) // 20) + 1
    max_pages = tmdb_page + 2
    while len(pool) < target_len and tmdb_page <= max_pages:
        batch = _tmdb_discover_page(section, genre_val, tmdb_page)
        if not batch:
            break
        pool = _dedupe_metas(pool + batch)
        tmdb_page += 1
    _set_cached_list(cache_key, pool)
    has_more = (offset + limit) < len(pool)
    return pool[offset:offset + limit], has_more


def render_metas_directory(handle, addon_url, cfg, metas, default_type="movie", source="pelis", limit=None, from_progress=False, smart_resume=False, is_widget=False):
    t_r0 = time.time()
    deduped = _dedupe_metas(metas)
    limited_metas = deduped[:limit] if (isinstance(limit, int) and limit > 0) else deduped

    t_tmdb0 = time.time()
    tmdb_by_idx = enrich_metas_with_tmdb(limited_metas, default_type, sanitize_plot_fn=sanitize_plot_text, is_aired_fn=is_aired_date, parse_int_fn=parse_int_safe)
    tmdb_ms = int((time.time() - t_tmdb0) * 1000)

    t_trakt0 = time.time()
    has_trakt = bool(get_trakt_access_token(cfg, False))
    db_cache_key = ("trakt_db_burst",)
    db_obj = {}
    if has_trakt:
        if from_progress:
            db_obj = load_trakt_db_disk(force_reload=True)
        else:
            db_obj = _get_cached_list(db_cache_key, ttl=2.5) if is_widget else None
            if not isinstance(db_obj, dict):
                db_obj = load_trakt_db_disk(force_reload=False)
                if is_widget:
                    _set_cached_list(db_cache_key, db_obj)
    watched_sets = get_trakt_watched_sets(cfg, False) if has_trakt else {"movie_imdb": set(), "movie_tmdb": set(), "show_watched": {}, "season_watched": {}, "episodes": set()}
    pb_map = (db_obj.get("playback") or {}) if has_trakt else {}
    ep_pairs_by_prefix, pb_prefixes = _build_trakt_episode_index(watched_sets, pb_map) if has_trakt else ({}, ())
    watched_cache = {}
    wc_stats = {"calls": 0, "hits": 0}
    trakt_read_ms = int((time.time() - t_trakt0) * 1000)

    t_loop0 = time.time()
    trakt_acc = 0.0
    art_acc = 0.0
    url_acc = 0.0
    count = 0
    row_state_cache = {}
    for idx, meta in enumerate(limited_metas):
        if not isinstance(meta, dict):
            continue
        item_id = str(meta.get("id") or "").strip()
        if not item_id:
            continue
        item_type = str(meta.get("type") or default_type).strip().lower()
        t_info = tmdb_by_idx.get(idx) if isinstance(tmdb_by_idx.get(idx), dict) else {}
        tmdb_id = extract_tmdb_id(meta) or str(t_info.get("tmdb_id") or "").strip()
        imdb_id = extract_imdb_id(meta) or str(t_info.get("imdb_id") or "").strip()
        is_series = item_type in ("series", "tv", "show", "anime", "anime.series")
        base_title = str(t_info.get("title_es") or meta.get("name") or meta.get("title") or "Sin título").strip()
        orig_title = str(meta.get("orig_title") or meta.get("name") or meta.get("title") or base_title).strip()
        year_val = int(t_info.get("year") or 0) or extract_year_value(meta)
        canonical_id = extract_pelis_compatible_id(meta, imdb_id or (f"tmdb:{tmdb_id}" if tmdb_id else item_id)) or item_id
        poster_url = str(t_info.get("poster") or meta.get("poster") or "").strip()
        bg_url = str(t_info.get("background") or meta.get("background") or meta.get("fanart") or "").strip()
        clearlogo_url = str(t_info.get("clearlogo") or "").strip()
        duration_sec = int(t_info.get("runtime_sec") or 0) or extract_duration_seconds(meta)

        state_key = (is_series, imdb_id or (f"tmdb:{tmdb_id}" if tmdb_id else canonical_id))
        t_tk = time.perf_counter()
        cached_state = row_state_cache.get(state_key)
        if cached_state is not None:
            watched_flag, resume_info, show_watched_eps, has_series_pb = cached_state
        else:
            watched_flag, resume_info, show_watched_eps, has_series_pb = False, None, 0, False
            if is_series:
                _, _, show_watched_eps, _ = _resolve_trakt_item_state(
                    cfg, item_id, canonical_id, imdb_id, tmdb_id, orig_title, base_title,
                    True, duration_sec, pb_map, has_trakt, watched_sets, db_obj, watched_cache, wc_stats,
                )
                prefixes = _dedupe_preserve_order((
                    f"{imdb_id}:" if imdb_id else "",
                    f"tmdb:{tmdb_id}:" if tmdb_id else "",
                    f"{canonical_id}:" if canonical_id else "",
                    f"{item_id}:" if item_id else "",
                ))
                if ep_pairs_by_prefix:
                    matched_pairs = set()
                    for p in prefixes:
                        ep_set = ep_pairs_by_prefix.get(p)
                        if ep_set:
                            matched_pairs.update(ep_set)
                    if matched_pairs and len(matched_pairs) > show_watched_eps:
                        show_watched_eps = len(matched_pairs)
                if has_trakt and pb_prefixes:
                    has_series_pb = any(p in pb_prefixes for p in prefixes)
            else:
                watched_flag, resume_info, _, _ = _resolve_trakt_item_state(
                    cfg, item_id, canonical_id, imdb_id, tmdb_id, orig_title, base_title,
                    False, duration_sec, pb_map, has_trakt, watched_sets, db_obj, watched_cache, wc_stats,
                )
            row_state_cache[state_key] = (watched_flag, resume_info, show_watched_eps, has_series_pb)

        show_total_eps = 0
        if is_series:
            seasons_m = t_info.get("seasons_meta") if isinstance(t_info.get("seasons_meta"), dict) else {}
            if seasons_m:
                pos_total = 0
                for k_s, v in seasons_m.items():
                    if isinstance(v, dict) and parse_int_safe(k_s, -1) > 0:
                        pos_total += parse_int_safe(v.get("episode_count"), 0)
                if pos_total > 0:
                    show_total_eps = pos_total
                elif isinstance(seasons_m.get("0"), dict):
                    show_total_eps = parse_int_safe(seasons_m["0"].get("episode_count"), 0)
            watched_flag = bool(show_watched_eps > 0 and show_total_eps > 0 and show_watched_eps >= show_total_eps)
        trakt_acc += time.perf_counter() - t_tk

        t_art = time.perf_counter()
        li = xbmcgui.ListItem(label=base_title)
        apply_meta_artwork_and_info(li, meta, "tvshow" if is_series else "movie", clearlogo_url, watched_flag, resume_info, t_info)
        if is_series:
            apply_episode_counts_to_listitem(li, show_watched_eps, show_total_eps)
        art_acc += time.perf_counter() - t_art

        t_url = time.perf_counter()
        if is_series:
            add_trakt_context_menu(addon_url, li, imdb_id or canonical_id, "series", base_title)
            has_series_progress = (show_watched_eps > 0 or has_series_pb)
            want_smart_play = (from_progress or (is_widget and smart_resume and has_series_progress and not watched_flag))
            if want_smart_play:
                li.setProperty("IsPlayable", "true")
                xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {
                    "action": "play", "source": source, "meta_type": item_type, "media_type": "series",
                    "smart_play": "1",
                    "series_id": item_id, "pelis_base_id": canonical_id,
                    "imdb_id": imdb_id, "tmdb_id": tmdb_id,
                    "title": base_title, "series_title": base_title,
                    "orig_title": orig_title,
                    "duration_sec": str(duration_sec) if duration_sec > 0 else "",
                    "poster": poster_url, "background": bg_url, "clearlogo": clearlogo_url,
                    "return_to_season": "1",
                    "from_widget": "1" if is_widget else "0",
                }), li, isFolder=False)
                url_acc += time.perf_counter() - t_url
                count += 1
                continue
            xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {
                "action": "seasons", "source": source, "meta_type": item_type,
                "series_id": item_id, "pelis_base_id": canonical_id,
                "title": base_title, "poster": poster_url, "background": bg_url, "clearlogo": clearlogo_url,
            }), li, isFolder=True)
        else:
            add_trakt_context_menu(addon_url, li, canonical_id, "movie", base_title)
            li.setProperty("IsPlayable", "true")
            xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {
                "action": "play", "source": source, "meta_type": item_type, "media_type": "movie",
                "media_id": item_id, "title": base_title, "year": str(year_val) if year_val > 0 else "",
                "duration_sec": str(duration_sec) if duration_sec > 0 else "",
                "poster": poster_url, "background": bg_url, "clearlogo": clearlogo_url,
            }), li, isFolder=False)
        url_acc += time.perf_counter() - t_url
        count += 1
    li_loop_ms = int((time.time() - t_loop0) * 1000)
    total_ms = int((time.time() - t_r0) * 1000)
    diag(
        f"render_metas_directory source={source} from_progress={from_progress} rendered={count} "
        f"next_ep_tasks=0 wc_calls={wc_stats['calls']}(hits={wc_stats['hits']}) tmdb={tmdb_ms}ms trakt_read={trakt_read_ms}ms "
        f"li_loop={li_loop_ms}ms(trakt={int(trakt_acc*1000)}ms,art={int(art_acc*1000)}ms,url={int(url_acc*1000)}ms) "
        f"total={total_ms}ms"
    )
    return count


def list_trakt_progress(handle, addon_url, cfg, params=None):
    if handle < 0:
        return
    t0 = time.time()
    offset = max(0, parse_int_safe((params or {}).get("offset") or "0", 0))
    explicit_widget = str((params or {}).get("widget") or (params or {}).get("from_widget") or "").strip() == "1"
    in_video_nav = bool(xbmc.getCondVisibility("Window.IsActive(MyVideoNav.xml)"))
    is_widget = explicit_widget or (not in_video_nav)
    data = trakt_fetch_paginated("/sync/watched/shows", cfg, {"extended": "noseasons"}, TRAKT_PAGE_LIMIT)
    if not isinstance(data, list):
        close_handle(handle, succeeded=False)
        return
    db = load_trakt_db_disk(force_reload=True)
    sp, sw, pb_map = db.get("shows_progress") or {}, db.get("show_watched") or {}, db.get("playback") or {}

    def _lookup_keys(media_id, imdb_val, tmdb_num, trakt_num, title_val):
        keys = [k for k in (imdb_val, f"tmdb:{tmdb_num}" if tmdb_num else "", f"trakt:{trakt_num}" if trakt_num else "", media_id) if k]
        t_key = normalize_title_key(title_val)
        if t_key:
            keys.append(f"title:{t_key}")
        return keys

    candidates = []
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
        trakt_num = re.sub(r"\D", "", str(ids.get("trakt") or ""))
        keys = _lookup_keys(sid, imdb_val, tmdb_num, trakt_num, title)
        prog_rec = next((sp[k] for k in keys if isinstance(sp.get(k), dict)), {})
        completed, aired = parse_int_safe(prog_rec.get("completed"), 0), parse_int_safe(prog_rec.get("aired"), 0)
        watched_cnt = max([completed] + [parse_int_safe(sw.get(k), 0) for k in keys])
        has_own_pb = has_any_show_playback_progress(pb_map, imdb_val, tmdb_num, sid)

        is_completed_no_pb = (not has_own_pb) and ((aired > 0 and completed >= aired) or (aired <= 0 and watched_cnt > 0 and not prog_rec))
        if is_completed_no_pb:
            continue

        last_watched_ts = _parse_iso_timestamp_safe(str(entry.get("last_watched_at") or "").strip())
        activity_ts = _get_show_latest_activity_ts(last_watched_ts, pb_map, imdb_val, tmdb_num, sid)
        candidates.append((activity_ts, last_watched_ts, sid, title, year, tmdb_num, imdb_val, prog_rec, has_own_pb, watched_cnt))

    cutoff_30d = time.time() - (30 * 86400)
    prelim_rows = []
    for activity_ts, last_watched_ts, sid, title, year, tmdb_num, imdb_val, prog_rec, has_own_pb, watched_cnt in candidates:
        completed = parse_int_safe((prog_rec or {}).get("completed"), 0)
        aired = parse_int_safe((prog_rec or {}).get("aired"), 0)
        if not has_own_pb and ((aired > 0 and completed >= aired) or (aired <= 0 and watched_cnt > 0 and not prog_rec)):
            continue
        group = 0 if activity_ts >= cutoff_30d else 1
        prelim_rows.append((group, -activity_ts, sid, title, year, tmdb_num, imdb_val, prog_rec, has_own_pb, watched_cnt, activity_ts))

    prelim_rows.sort(key=lambda r: (r[0], r[1], r[2].lower()))
    page_candidates = prelim_rows[offset:offset + PAGE_SIZE]

    t_sum0 = time.time()
    summaries = fetch_tmdb_summaries_parallel(
        [(r[5], True, r[6]) for r in page_candidates if r[5] or r[6]],
        sanitize_plot_fn=sanitize_plot_text,
        is_aired_fn=is_aired_date,
        parse_int_fn=parse_int_safe,
    )
    sum_ms = int((time.time() - t_sum0) * 1000)

    ordered_rows = []
    for group_pre, _, sid, title, year, tmdb_num, imdb_val, prog_rec, has_own_pb, watched_cnt, activity_ts in page_candidates:
        t_sum = summaries.get((tmdb_num or imdb_val, True), {}) if (tmdb_num or imdb_val) else {}
        has_new_season = _has_unwatched_aired_season(prog_rec, t_sum)
        completed = parse_int_safe((prog_rec or {}).get("completed"), 0)
        aired = parse_int_safe((prog_rec or {}).get("aired"), 0)
        if not has_own_pb and not has_new_season and ((aired > 0 and completed >= aired) or (aired <= 0 and watched_cnt > 0)):
            continue
        if activity_ts >= cutoff_30d:
            group, secondary = 0, activity_ts
        elif _is_returning_series_meta(None, t_sum) or has_new_season:
            group = 1
            season_score = _latest_season_air_date_score(t_sum, parse_int_safe(year, 0))
            secondary = season_score if season_score > 0 else activity_ts
        else:
            group, secondary = 2, activity_ts
        ordered_rows.append((group, -secondary, -activity_ts, sid, title, year, tmdb_num, imdb_val, t_sum))

    ordered_rows.sort(key=lambda r: (r[0], r[1], r[2], r[3].lower()))
    metas = [
        {
            "id": sid,
            "type": "series",
            "name": str(t_sum.get("title_es") or "").strip() or title,
            "orig_title": title,
            "tmdb_id": tmdb_num,
            "imdb_id": imdb_val,
            "poster": t_sum.get("poster") or "",
            "background": t_sum.get("background") or "",
            "description": str(t_sum.get("overview") or t_sum.get("description") or "").strip(),
            "overview": str(t_sum.get("overview") or t_sum.get("description") or "").strip(),
            "releaseInfo": year or t_sum.get("year") or "",
            "runtime": t_sum.get("runtime") or "",
            "imdbRating": t_sum.get("rating") or "",
        }
        for _, _, _, sid, title, year, tmdb_num, imdb_val, t_sum in ordered_rows
    ]
    diag(f"trakt_progress_prep total_cand={len(candidates)} page_rows={len(page_candidates)} tmdb_sum_ms={sum_ms}")
    render_metas_directory(handle, addon_url, cfg, metas, "series", "pelis", limit=PAGE_SIZE, from_progress=True, smart_resume=is_widget, is_widget=is_widget)
    if (offset + PAGE_SIZE) < len(prelim_rows):
        _add_next_page_item(
            handle,
            build_plugin_url(addon_url, {"action": "trakt_progress", "offset": str(offset + PAGE_SIZE)}),
            offset + PAGE_SIZE,
        )
    xbmcplugin.setContent(handle, "tvshows")
    close_handle(handle, succeeded=True, cache_to_disc=False)
    diag(f"trakt_progress offset={offset} total_rows={len(prelim_rows)} en {int((time.time()-t0)*1000)} ms")


def list_trakt_watchlist(handle, addon_url, cfg, params):
    if handle < 0:
        return
    mtype = str(params.get("media_type") or "movies").strip().lower()
    is_series = (mtype if mtype in ("movies", "shows") else "movies") == "shows"
    offset = max(0, parse_int_safe(params.get("offset") or "0", 0))
    explicit_widget = str((params or {}).get("widget") or (params or {}).get("from_widget") or "").strip() == "1"
    in_video_nav = bool(xbmc.getCondVisibility("Window.IsActive(MyVideoNav.xml)"))
    is_widget = explicit_widget or (not in_video_nav)
    data = trakt_request("GET", f"/sync/watchlist/{'shows' if is_series else 'movies'}", cfg, auth_required=True)
    if not isinstance(data, list):
        data = trakt_request("GET", "/sync/watchlist", cfg, {"extended": "full"}, auth_required=True)
    if not isinstance(data, list):
        close_handle(handle, succeeded=False)
        return
    raw_rows = []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        obj = entry.get("show" if is_series else "movie") or entry.get("movie" if is_series else "show")
        if not isinstance(obj, dict):
            continue
        mid = extract_best_trakt_id(obj.get("ids") or {})
        if not mid:
            continue
        ids = obj.get("ids") or {}
        raw_rows.append((mid, str(obj.get("title") or "Sin título").strip(), str(obj.get("year") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or "")), str(ids.get("imdb") or "").strip()))
    page_rows = raw_rows[offset:offset + PAGE_SIZE]
    summaries = fetch_tmdb_summaries_parallel([(r[3], is_series, r[4]) for r in page_rows if r[3] or r[4]], sanitize_plot_fn=sanitize_plot_text, is_aired_fn=is_aired_date, parse_int_fn=parse_int_safe)
    metas = [{"id": mid, "type": "series" if is_series else "movie", "name": str(t_sum.get("title_es") or "").strip() or title, "orig_title": title, "tmdb_id": tmdb_num, "imdb_id": imdb_val, "poster": t_sum.get("poster") or "", "background": t_sum.get("background") or "", "description": str(t_sum.get("overview") or t_sum.get("description") or "").strip(), "overview": str(t_sum.get("overview") or t_sum.get("description") or "").strip(), "releaseInfo": year or t_sum.get("year") or "", "runtime": t_sum.get("runtime") or "", "imdbRating": t_sum.get("rating") or ""} for mid, title, year, tmdb_num, imdb_val in page_rows for t_sum in [summaries.get((tmdb_num or imdb_val, is_series), {}) if (tmdb_num or imdb_val) else {}]]
    render_metas_directory(handle, addon_url, cfg, metas, "series" if is_series else "movie", "pelis", limit=PAGE_SIZE, smart_resume=(is_widget and is_series), is_widget=is_widget)
    if (offset + PAGE_SIZE) < len(raw_rows):
        _add_next_page_item(handle, build_plugin_url(addon_url, {"action": "trakt_watchlist", "media_type": "shows" if is_series else "movies", "offset": str(offset + PAGE_SIZE)}), offset + PAGE_SIZE)
    xbmcplugin.setContent(handle, "tvshows" if is_series else "movies")
    close_handle(handle, succeeded=True, cache_to_disc=False)


def list_trakt_user_lists(handle, addon_url, cfg, params):
    if handle < 0:
        return
    section = normalize_section_type(params.get("section"))
    user_slug, list_slug = str(params.get("user_slug") or "").strip(), str(params.get("list_slug") or "").strip()
    offset = max(0, parse_int_safe(params.get("offset") or "0", 0))
    if not user_slug or not list_slug:
        if str(params.get("popular") or "").strip() == "1":
            pop_data = trakt_request("GET", "/lists/popular", cfg, {"limit": "40"}, auth_required=False, notify_missing=False)
            if not isinstance(pop_data, list):
                close_handle(handle, succeeded=False)
                return
            for entry in pop_data:
                lst = (entry or {}).get("list") if isinstance((entry or {}).get("list"), dict) else entry
                if isinstance(lst, dict):
                    l_slug, u_slug = str((lst.get("ids") or {}).get("slug") or (lst.get("ids") or {}).get("trakt") or "").strip(), str(((lst.get("user") or {}).get("ids") or {}).get("slug") or (lst.get("user") or {}).get("username") or "").strip()
                    if l_slug and u_slug:
                        xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": "trakt_lists", "user_slug": u_slug, "list_slug": l_slug, "section": section}), xbmcgui.ListItem(label=f"{str(lst.get('name') or 'Lista popular').strip()} ({u_slug})"), isFolder=True)
            xbmcplugin.setContent(handle, "files")
            close_handle(handle, succeeded=True, cache_to_disc=False)
            return
        xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": "trakt_lists", "popular": "1", "section": section}), xbmcgui.ListItem(label="Listas públicas populares"), isFolder=True)
        for lst in (trakt_request("GET", "/users/me/lists", cfg, auth_required=True) or []):
            if isinstance(lst, dict):
                l_slug, u_slug = str((lst.get("ids") or {}).get("slug") or (lst.get("ids") or {}).get("trakt") or "").strip(), str(((lst.get("user") or {}).get("ids") or {}).get("slug") or (lst.get("user") or {}).get("username") or "me").strip()
                if l_slug:
                    xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": "trakt_lists", "user_slug": u_slug, "list_slug": l_slug, "section": section}), xbmcgui.ListItem(label=str(lst.get("name") or "Lista").strip()), isFolder=True)
        xbmcplugin.setContent(handle, "files")
        close_handle(handle, succeeded=True, cache_to_disc=False)
        return
    items_data = trakt_request("GET", f"/users/{user_slug}/lists/{list_slug}/items", cfg, auth_required=True) or trakt_request("GET", f"/users/{user_slug}/lists/{list_slug}/items", cfg, auth_required=False, notify_missing=False)
    if not isinstance(items_data, list):
        close_handle(handle, succeeded=False)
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
        mid = extract_best_trakt_id(obj.get("ids") or {})
        if mid:
            ids = obj.get("ids") or {}
            raw_rows.append((mid, is_series, str(obj.get("title") or "Sin título").strip(), str(obj.get("year") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or "")), str(ids.get("imdb") or "").strip()))
    page_rows = raw_rows[offset:offset + PAGE_SIZE]
    summaries = fetch_tmdb_summaries_parallel([(r[4], r[1], r[5]) for r in page_rows if r[4] or r[5]], sanitize_plot_fn=sanitize_plot_text, is_aired_fn=is_aired_date, parse_int_fn=parse_int_safe)
    metas = [{"id": mid, "type": "series" if is_ser else "movie", "name": str(t_sum.get("title_es") or "").strip() or title, "orig_title": title, "tmdb_id": tmdb_num, "imdb_id": imdb_val, "poster": t_sum.get("poster") or "", "background": t_sum.get("background") or "", "description": str(t_sum.get("overview") or t_sum.get("description") or "").strip(), "overview": str(t_sum.get("overview") or t_sum.get("description") or "").strip(), "releaseInfo": year or t_sum.get("year") or "", "runtime": t_sum.get("runtime") or "", "imdbRating": t_sum.get("rating") or ""} for mid, is_ser, title, year, tmdb_num, imdb_val in page_rows for t_sum in [summaries.get((tmdb_num or imdb_val, is_ser), {}) if (tmdb_num or imdb_val) else {}]]
    render_metas_directory(handle, addon_url, cfg, metas, section, "pelis", limit=PAGE_SIZE)
    if (offset + PAGE_SIZE) < len(raw_rows):
        _add_next_page_item(handle, build_plugin_url(addon_url, {"action": "trakt_lists", "user_slug": user_slug, "list_slug": list_slug, "section": section, "offset": str(offset + PAGE_SIZE)}), offset + PAGE_SIZE)
    xbmcplugin.setContent(handle, "tvshows" if section == "series" else "movies")
    close_handle(handle, succeeded=True, cache_to_disc=False)


def list_catalog_items(handle, addon_url, cfg, params):
    if handle < 0:
        return
    source, media_type, catalog_id = str(params.get("source") or "pelis").strip().lower(), str(params.get("type") or "movie").strip(), str(params.get("id") or "").strip()
    genre_val, skip_str, sort_recent = str(params.get("genre") or "").strip(), str(params.get("skip") or "").strip(), str(params.get("sort_recent") or "").strip() == "1"
    force_refresh = str(params.get("refresh") or "").strip() == "1"
    explicit_widget = str(params.get("widget") or params.get("from_widget") or "").strip() == "1"
    in_video_nav = bool(xbmc.getCondVisibility("Window.IsActive(MyVideoNav.xml)"))
    is_widget = explicit_widget or (not in_video_nav)
    current_skip = int(skip_str) if skip_str.isdigit() else 0

    if source == "tmdb_genre" and genre_val:
        section = normalize_section_type(media_type)
        page_metas, has_more = _fetch_tmdb_genre_slice(section, genre_val, current_skip, SEARCH_GENRE_PAGE_SIZE, force_refresh=force_refresh)
        if not page_metas and current_skip == 0:
            notify(ADDON_NAME, f"Sin resultados en TMDb para '{genre_val}'", xbmcgui.NOTIFICATION_INFO)
            close_handle(handle, succeeded=False)
            return
        render_metas_directory(handle, addon_url, cfg, page_metas, section, "pelis", limit=SEARCH_GENRE_PAGE_SIZE, smart_resume=(is_widget and section == "series"), is_widget=is_widget)
        if has_more:
            next_skip = current_skip + SEARCH_GENRE_PAGE_SIZE
            _add_next_page_item(handle, build_plugin_url(addon_url, {"action": "catalog", "source": "tmdb_genre", "type": section, "id": "genre_all", "genre": genre_val, "skip": str(next_skip), "sort_recent": "1"}), next_skip)
        xbmcplugin.setContent(handle, "tvshows" if section == "series" else "movies")
        close_handle(handle, succeeded=True, cache_to_disc=False)
        return

    if not catalog_id:
        close_handle(handle, succeeded=False)
        return
    extra_manifest_url = str(params.get("manifest_url") or "").strip()
    is_extra = source.startswith("extra_") and bool(extra_manifest_url)
    source_manifest_url = extra_manifest_url if is_extra else get_source_manifest_url(cfg, source)
    source_manifest = fetch_manifest(source_manifest_url, source)[0] if is_extra else get_source_manifest(cfg, source)
    cat_def = get_catalog_definition(source_manifest, media_type, catalog_id)
    genre_options, default_genre, supports_skip = get_catalog_extra_info(cat_def)
    if str(params.get("pick_genre") or "") == "1" and genre_options:
        idx = xbmcgui.Dialog().select("Filtrar por género / categoría", genre_options)
        if idx >= 0:
            genre_val, skip_str = genre_options[idx], ""
            current_skip = 0
    active_genre = genre_val or default_genre
    extra_args = {k: v for k, v in (("genre", active_genre), ("skip", current_skip if (supports_skip and current_skip > 0) else None)) if v is not None}
    cat_url = build_catalog_url(source_manifest_url, media_type, catalog_id, extra_args)
    cache_key = ("cat", cat_url)
    payload = None if force_refresh else _get_cached_list(cache_key)
    if payload is None:
        try:
            resp, skipped_cd = http_get_with_provider_health(cat_url, source, TIMEOUT)
            if skipped_cd or resp is None:
                close_handle(handle, succeeded=False)
                return
            payload = resp.json()
            if isinstance(payload, dict):
                _set_cached_list(cache_key, payload)
        except Exception as exc:
            log(f"Error consultando catálogo '{cat_url}': {exc}", xbmc.LOGERROR)
            notify(ADDON_NAME, "Error al cargar el catálogo", xbmcgui.NOTIFICATION_ERROR)
            close_handle(handle, succeeded=False)
            return
    if cfg.get("show_filter_in_catalogs") and len(genre_options) > 1:
        xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": "catalog", "source": source, "manifest_url": extra_manifest_url, "type": media_type, "id": catalog_id, "pick_genre": "1"}), xbmcgui.ListItem(label=f"Filtrar por género / categoría ({active_genre or 'Todos'})..."), isFolder=True)
    metas = _dedupe_metas((payload or {}).get("metas") or [])
    render_source = "pelis" if is_extra else source
    use_smart_resume = is_widget and (media_type in ("series", "tv", "anime"))
    page_metas = metas if supports_skip else metas[current_skip:current_skip + PAGE_SIZE]
    if sort_recent and page_metas:
        sort_pool = page_metas if (is_widget and not supports_skip) else metas
        tmdb_tmp = enrich_metas_with_tmdb(sort_pool, media_type, sanitize_plot_fn=sanitize_plot_text, is_aired_fn=is_aired_date, parse_int_fn=parse_int_safe)
        sorted_pool = [item for _, item in sorted(enumerate(sort_pool), key=lambda p: (_extract_release_sort_key(p[1], tmdb_tmp.get(p[0])), -p[0]), reverse=True)]
        if is_widget and not supports_skip:
            page_metas = sorted_pool
        else:
            metas = sorted_pool
            page_metas = metas if supports_skip else metas[current_skip:current_skip + PAGE_SIZE]
    diag(f"catalog_prep source={source} id={catalog_id} metas={len(metas)} sort_recent={int(sort_recent)}")
    rendered_count = render_metas_directory(handle, addon_url, cfg, page_metas, media_type, render_source, limit=PAGE_SIZE, smart_resume=use_smart_resume, is_widget=is_widget)
    next_skip = (current_skip + rendered_count) if supports_skip else (current_skip + PAGE_SIZE)
    if (supports_skip and rendered_count >= PAGE_SIZE) or ((not supports_skip) and (current_skip + PAGE_SIZE) < len(metas)):
        _add_next_page_item(handle, build_plugin_url(addon_url, {"action": "catalog", "source": source, "manifest_url": extra_manifest_url, "type": media_type, "id": catalog_id, "genre": active_genre, "skip": str(next_skip), "sort_recent": "1" if sort_recent else ""}), next_skip)
    xbmcplugin.setContent(handle, "tvshows" if media_type in ("series", "tv", "anime") else "movies")
    close_handle(handle, succeeded=True, cache_to_disc=False)


def _search_single_provider(source_key, manifest_url, section, query):
    if not manifest_url:
        return []
    manifest, _ = fetch_manifest(manifest_url, source_key)
    cat_id = find_search_catalog_id(manifest, section) or (("reborn-series" if section == "series" else "reborn-movies") if source_key == "reborn" else "")
    if not cat_id:
        return []
    try:
        resp, skipped_cd = http_get_with_provider_health(build_catalog_url(manifest_url, section, cat_id, {"search": query}), source_key, TIMEOUT)
        if skipped_cd or resp is None or int(resp.status_code or 0) == 404:
            return []
        return [m for m in ((resp.json() or {}).get("metas") or []) if isinstance(m, dict)]
    except Exception:
        return []


def search_catalogs(handle, addon_url, cfg, params):
    if handle < 0:
        return
    section = normalize_section_type(params.get("section"))
    is_series = section == "series"
    offset = max(0, parse_int_safe(params.get("offset") or "0", 0))
    query = clean_val(params.get("q"))
    if not query:
        entered = xbmcgui.Dialog().input("Buscar serie" if is_series else "Buscar película", type=xbmcgui.INPUT_ALPHANUM)
        if not entered:
            close_handle(handle, succeeded=False)
            return
        query = entered.strip()

    cache_key = ("tmdb_search_pool", section, query.lower())
    pool = _get_cached_list(cache_key)
    if not isinstance(pool, list):
        pool = []
    target_len = offset + SEARCH_GENRE_PAGE_SIZE + 1
    tmdb_page = (len(pool) // 20) + 1
    max_pages = tmdb_page + 2
    while len(pool) < target_len and tmdb_page <= max_pages:
        batch = _tmdb_search_page(section, query, tmdb_page)
        if not batch:
            break
        pool = _dedupe_metas(pool + batch)
        tmdb_page += 1
    if not pool:
        targets = ([("pelis", cfg["manifest_url"])] if cfg.get("manifest_url") else []) + ([("reborn", cfg["reborn_manifest_url"])] if cfg.get("reborn_manifest_url") else [])
        combined_metas = []
        with ThreadPoolExecutor(max_workers=max(1, len(targets))) as pool_ex:
            for fut in as_completed([pool_ex.submit(_search_single_provider, k, u, section, query) for k, u in targets]):
                try:
                    combined_metas.extend(fut.result() or [])
                except Exception:
                    pass
        pool = _dedupe_metas(combined_metas)
    if not pool:
        notify(ADDON_NAME, f"Sin resultados para '{query}'", xbmcgui.NOTIFICATION_INFO)
        close_handle(handle, succeeded=False)
        return
    _set_cached_list(cache_key, pool)
    page_metas = pool[offset:offset + SEARCH_GENRE_PAGE_SIZE]
    render_metas_directory(handle, addon_url, cfg, page_metas, section, "pelis", limit=SEARCH_GENRE_PAGE_SIZE, smart_resume=False)
    if (offset + SEARCH_GENRE_PAGE_SIZE) < len(pool):
        _add_next_page_item(handle, build_plugin_url(addon_url, {"action": "search", "section": section, "q": query, "offset": str(offset + SEARCH_GENRE_PAGE_SIZE)}), offset + SEARCH_GENRE_PAGE_SIZE)
    xbmcplugin.setContent(handle, "tvshows" if is_series else "movies")
    close_handle(handle, succeeded=True, cache_to_disc=False)


def list_series_seasons(handle, addon_url, cfg, params):
    if handle < 0:
        return
    source, meta_type, series_id = str(params.get("source") or "pelis").strip().lower(), str(params.get("meta_type") or "series").strip().lower(), str(params.get("series_id") or "").strip()
    pelis_base_param = str(params.get("pelis_base_id") or "").strip()
    series_title, poster, background, clearlogo = str(params.get("title") or "Serie").strip(), str(params.get("poster") or "").strip(), str(params.get("background") or "").strip(), str(params.get("clearlogo") or "").strip()
    if not series_id:
        close_handle(handle, succeeded=False)
        return
    meta = fetch_series_meta(cfg, series_id, source, meta_type, series_title)
    videos = meta.get("videos") if isinstance(meta.get("videos"), list) else []
    tmdb_id = extract_tmdb_id(meta) or (series_id.split(":", 1)[1] if series_id.startswith("tmdb:") else "")
    imdb_id = extract_imdb_id(meta) or (series_id.split(":", 1)[0] if series_id.startswith("tt") else "")
    tmdb_full = fetch_tmdb_full_meta(tmdb_id, True, imdb_id, sanitize_plot_text, is_aired_date, parse_int_safe)[0] if (tmdb_id or imdb_id) else {}
    tmdb_id = tmdb_id or str(tmdb_full.get("tmdb_id") or "").strip()
    imdb_id = imdb_id or str(tmdb_full.get("imdb_id") or "").strip()
    series_title_es, orig_show_title = str(tmdb_full.get("title_es") or "").strip() or series_title, str(meta.get("name") or series_title).strip()
    poster, background = str(tmdb_full.get("poster") or poster or meta.get("poster") or "").strip(), str(tmdb_full.get("background") or background or meta.get("background") or "").strip()
    clearlogo = str(clearlogo or tmdb_full.get("clearlogo") or meta.get("logo") or meta.get("clearlogo") or "").strip()
    show_rating = float(tmdb_full.get("rating") or 0.0) or extract_rating_value(meta)
    seasons_meta = tmdb_full.get("seasons_meta") if isinstance(tmdb_full.get("seasons_meta"), dict) else {}
    pelis_base_id = pelis_base_param or extract_pelis_compatible_id(meta, series_id)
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
    if not seasons_found:
        notify(ADDON_NAME, "No se encontraron temporadas estrenadas", xbmcgui.NOTIFICATION_INFO)
        close_handle(handle, succeeded=False)
        return

    db_obj = load_trakt_db_disk(force_reload=True)
    watched_sets = get_trakt_watched_sets(cfg, False)
    lookup_base_id = imdb_id if (imdb_id and str(imdb_id).startswith("tt")) else (pelis_base_id or series_id)
    for s_num in seasons_found:
        s_info = seasons_meta.get(str(s_num)) if isinstance(seasons_meta.get(str(s_num)), dict) else {}
        air_date = str(s_info.get("air_date") or season_dates.get(s_num) or "").strip()[:10]
        ep_total = parse_int_safe(s_info.get("episode_count"), 0) or parse_int_safe(aired_season_eps.get(s_num), 0)
        s_poster = str(s_info.get("poster") or poster).strip()
        s_watched_cnt = 0
        for sid_chk in (imdb_id, pelis_base_id, series_id):
            if not sid_chk:
                continue
            for t_chk in (orig_show_title, series_title_es):
                s_watched_cnt = max(s_watched_cnt, get_season_watched_count(cfg, sid_chk, imdb_id, tmdb_id, t_chk, s_num, watched_sets, db_obj))
        ep_nums_in_season = {parse_int_safe(v.get("episode"), 0) for v in videos if isinstance(v, dict) and parse_int_safe(v.get("season"), -1) == s_num and parse_int_safe(v.get("episode"), 0) > 0}
        if ep_nums_in_season:
            watched_from_eps = sum(
                1 for en in ep_nums_in_season
                if (
                    is_item_watched_in_trakt(cfg, lookup_base_id, imdb_id, tmdb_id, orig_show_title, True, s_num, en, watched_sets=watched_sets, db_obj=db_obj)
                    or is_item_watched_in_trakt(cfg, lookup_base_id, imdb_id, tmdb_id, series_title_es, True, s_num, en, watched_sets=watched_sets, db_obj=db_obj)
                )
            )
            s_watched_cnt = max(s_watched_cnt, watched_from_eps)
        ratio_lbl = f"{s_watched_cnt}/{ep_total}" if ep_total > 0 else f"{s_watched_cnt}/?"
        li = xbmcgui.ListItem(label=f"Temporada {s_num}" if s_num > 0 else "Especiales / Temporada 0", label2=air_date or ratio_lbl)
        li.setProperty("SeasonAirDate", air_date)
        li.setProperty("SeasonWatchedRatio", ratio_lbl)
        info_tag = li.getVideoInfoTag()
        info_tag.setTitle(f"Temporada {s_num}" if s_num > 0 else "Especiales / Temporada 0")
        info_tag.setTvShowTitle(series_title_es)
        info_tag.setSeason(s_num)
        info_tag.setRating(float(s_info.get("rating") or 0.0) or show_rating)
        if air_date:
            try:
                info_tag.setPremiered(air_date)
            except Exception:
                pass
        if s_watched_cnt > 0 and ep_total > 0 and s_watched_cnt >= ep_total:
            info_tag.setPlaycount(1)
        info_tag.setMediaType("season")
        apply_episode_counts_to_listitem(li, s_watched_cnt, ep_total)
        add_trakt_context_menu(addon_url, li, lookup_base_id, "series", series_title_es, s_num)
        art = build_art_dict(poster=s_poster, background=background, clearlogo=clearlogo)
        if art:
            li.setArt(art)
        xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {"action": "episodes", "source": source, "meta_type": meta_type, "series_id": series_id, "pelis_base_id": pelis_base_id, "season": str(s_num), "title": series_title_es, "poster": s_poster, "background": background, "clearlogo": clearlogo}), li, isFolder=True)
    xbmcplugin.setContent(handle, "seasons")
    close_handle(handle, succeeded=True, cache_to_disc=False)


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


def list_season_episodes(handle, addon_url, cfg, params):
    if handle < 0:
        return
    source, meta_type, series_id = str(params.get("source") or "pelis").strip().lower(), str(params.get("meta_type") or "series").strip().lower(), str(params.get("series_id") or "").strip()
    pelis_base_id, target_season = str(params.get("pelis_base_id") or "").strip(), parse_int_safe(params.get("season") or "1", 1)
    smart_season = str(params.get("smart_season") or "").strip() == "1"
    from_widget = str(params.get("from_widget") or "").strip() == "1"
    series_title, poster, background, clearlogo = str(params.get("title") or "Serie").strip(), str(params.get("poster") or "").strip(), str(params.get("background") or "").strip(), str(params.get("clearlogo") or "").strip()
    force_refresh = str(params.get("refresh") or "").strip() == "1"
    if not series_id:
        close_handle(handle, succeeded=False)
        return
    meta = fetch_series_meta(cfg, series_id, source, meta_type, series_title)
    tmdb_id = extract_tmdb_id(meta) or (series_id.split(":", 1)[1] if series_id.startswith("tmdb:") else "")
    imdb_id = extract_imdb_id(meta) or (series_id.split(":", 1)[0] if series_id.startswith("tt") else "")
    tmdb_full = fetch_tmdb_full_meta(tmdb_id, True, imdb_id, sanitize_plot_text, is_aired_date, parse_int_safe)[0] if (tmdb_id or imdb_id) else {}
    tmdb_id = tmdb_id or str(tmdb_full.get("tmdb_id") or "").strip()
    imdb_id = imdb_id or str(tmdb_full.get("imdb_id") or "").strip()
    series_title_es, orig_show_title = str(tmdb_full.get("title_es") or "").strip() or series_title, str(meta.get("name") or series_title).strip()
    poster, background = str(tmdb_full.get("poster") or poster or meta.get("poster") or "").strip(), str(tmdb_full.get("background") or background or meta.get("background") or "").strip()
    clearlogo = str(clearlogo or tmdb_full.get("clearlogo") or meta.get("logo") or meta.get("clearlogo") or "").strip()
    resolved_base_id = pelis_base_id or extract_pelis_compatible_id(meta, series_id)
    lookup_base_id = imdb_id if (imdb_id and str(imdb_id).startswith("tt")) else (resolved_base_id or series_id)
    canon_key = link_and_resolve_canon(lookup_base_id, imdb_id, tmdb_id, "", orig_show_title, is_series=True, persist=False)[0] if _HAS_ID_GRAPH else lookup_base_id
    default_ep_duration = int(tmdb_full.get("runtime_sec") or 0) or extract_duration_seconds(meta)

    db_obj = load_trakt_db_disk(force_reload=True)
    watched_sets = get_trakt_watched_sets(cfg, False)
    pb_map = db_obj.get("playback") or {}

    all_aired_videos = [v for v in (meta.get("videos") or []) if isinstance(v, dict) and parse_int_safe(v.get("season"), -1) > 0 and is_aired_date(str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip(), False)]
    if smart_season and all_aired_videos:
        seasons_nums = sorted({parse_int_safe(v.get("season"), 0) for v in all_aired_videos if parse_int_safe(v.get("season"), 0) > 0})
        picked_season = None
        for sn in seasons_nums:
            s_eps = [parse_int_safe(v.get("episode"), 0) for v in all_aired_videos if parse_int_safe(v.get("season"), 0) == sn and parse_int_safe(v.get("episode"), 0) > 0]
            if any(not (
                is_item_watched_in_trakt(cfg, lookup_base_id, imdb_id, tmdb_id, orig_show_title, True, sn, en, watched_sets=watched_sets, db_obj=db_obj)
                or is_item_watched_in_trakt(cfg, lookup_base_id, imdb_id, tmdb_id, series_title_es, True, sn, en, watched_sets=watched_sets, db_obj=db_obj)
            ) for en in s_eps):
                picked_season = sn
                break
        target_season = picked_season if picked_season is not None else seasons_nums[-1]

    episodes = sorted(_dedupe_season_episodes([v for v in (meta.get("videos") or []) if isinstance(v, dict) and parse_int_safe(v.get("season"), -1) == target_season and is_aired_date(str(v.get("released") or v.get("firstAired") or v.get("air_date") or "").strip(), False)]), key=lambda v: parse_int_safe(v.get("episode"), 0))

    watched_ep_nums, watched_by_ep_num, unwatched_eps = set(), {}, []
    for ep in episodes:
        en = parse_int_safe(ep.get("episode"), 0)
        if en > 0:
            wf = bool(
                is_item_watched_in_trakt(cfg, lookup_base_id, imdb_id, tmdb_id, orig_show_title, True, target_season, en, watched_sets=watched_sets, db_obj=db_obj)
                or is_item_watched_in_trakt(cfg, lookup_base_id, imdb_id, tmdb_id, series_title_es, True, target_season, en, watched_sets=watched_sets, db_obj=db_obj)
            )
            watched_by_ep_num[en] = wf
            if wf:
                watched_ep_nums.add(en)
            else:
                unwatched_eps.append(ep)

    shown_unwatched = []
    to_probe = []
    if _HAS_EP_CACHE and not is_provider_in_cooldown(source):
        if force_refresh:
            invalidate_season_missing_cache(canon_key, target_season)
        for ep in unwatched_eps:
            en = parse_int_safe(ep.get("episode"), 0)
            fresh, cached_has = is_episode_cache_fresh(canon_key, target_season, en, is_recent_season=(target_season >= 2), force_refresh=force_refresh)
            if fresh:
                if cached_has:
                    shown_unwatched.append(ep)
            else:
                to_probe.append(ep)
        if to_probe:
            probed_ok = filter_episodes_with_streams_parallel(cfg, resolved_base_id or series_id, to_probe, target_season, watched_ep_nums, 4)
            probed_ok_nums = {parse_int_safe(x.get("episode"), 0) for x in (probed_ok or [])}
            for ep in to_probe:
                en = parse_int_safe(ep.get("episode"), 0)
                has_s = en in probed_ok_nums
                record_episode_availability(canon_key, target_season, en, has_s, 1 if has_s else 0)
                if has_s:
                    shown_unwatched.append(ep)
    else:
        shown_unwatched = filter_episodes_with_streams_parallel(cfg, resolved_base_id or series_id, unwatched_eps, target_season, watched_ep_nums, 4)

    watched_eps_list = [ep for ep in episodes if parse_int_safe(ep.get("episode"), 0) in watched_ep_nums]
    episodes = sorted(_dedupe_season_episodes(watched_eps_list + shown_unwatched), key=lambda v: parse_int_safe(v.get("episode"), 0))
    if not episodes:
        notify(ADDON_NAME, "No hay episodios con enlaces en esta temporada", xbmcgui.NOTIFICATION_INFO)
        xbmcplugin.setContent(handle, "episodes")
        close_handle(handle, succeeded=True, cache_to_disc=False)
        return
    for ep in episodes:
        en = parse_int_safe(ep.get("episode"), 0)
        raw_title = str(ep.get("title") or ep.get("name") or f"Episodio {en}").strip()
        rel_date = str(ep.get("released") or ep.get("firstAired") or ep.get("air_date") or "").strip()[:10]
        ep_rating = extract_rating_value(ep)
        ep_id = f"{resolved_base_id}:{target_season}:{en}" if (resolved_base_id.startswith(("tt", "tmdb:")) and en > 0) else str(ep.get("id") or f"{series_id}:{target_season}:{en}").strip()
        duration_sec = extract_duration_seconds(ep) or default_ep_duration
        ep_resume = get_trakt_resume_info(cfg, lookup_base_id, imdb_id, tmdb_id, True, target_season, en, duration_sec, pb_map_override=pb_map)
        ep_watched = bool(watched_by_ep_num.get(en, False)) and not ep_resume
        display_label = f"{target_season}x{en:02d} - {raw_title}" if en > 0 else raw_title
        li = xbmcgui.ListItem(label=display_label, label2=rel_date)
        li.setProperty("IsPlayable", "true")
        info_tag = li.getVideoInfoTag()
        info_tag.setTitle(display_label)
        info_tag.setTvShowTitle(series_title_es)
        info_tag.setSeason(target_season)
        if en > 0:
            info_tag.setEpisode(en)
        if rel_date:
            try:
                info_tag.setFirstAired(rel_date)
            except Exception:
                pass
        info_tag.setRating(ep_rating if ep_rating > 0.0 else 0.0)
        if sanitize_plot_text(ep.get("overview") or ""):
            info_tag.setPlot(sanitize_plot_text(ep.get("overview") or ""))
        if duration_sec > 0:
            info_tag.setDuration(duration_sec)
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
                li.setProperties({"PlayCount": "1", "Overlay": "5"})
            except Exception:
                pass
        info_tag.setMediaType("episode")
        add_trakt_context_menu(addon_url, li, ep_id, "series", series_title_es, target_season, en)
        art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo, thumb=str(ep.get("thumbnail") or poster or background).strip())
        if art:
            li.setArt(art)
        xbmcplugin.addDirectoryItem(handle, build_plugin_url(addon_url, {
            "action": "play", "source": source, "meta_type": meta_type, "media_type": "series",
            "media_id": ep_id, "series_id": series_id, "pelis_base_id": resolved_base_id,
            "title": f"{series_title_es} ({display_label})", "series_title": series_title_es,
            "season": str(target_season), "episode": str(en),
            "duration_sec": str(duration_sec) if duration_sec > 0 else "",
            "poster": poster, "background": background, "clearlogo": clearlogo,
            "return_to_season": "1",
            "from_widget": "1" if from_widget else "0",
        }), li, isFolder=False)
    xbmcplugin.addSortMethod(handle, xbmcplugin.SORT_METHOD_NONE)
    xbmcplugin.setContent(handle, "episodes")
    close_handle(handle, succeeded=True, cache_to_disc=False)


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


def _prompt_next_episode_countdown(addon_url, cfg, next_info, source="pelis", meta_type="series", poster="", background="", clearlogo="", return_cb=None):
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
                prefetch_holder["raw_streams"] = collect_raw_streams_for_target(cfg, "series", bridged_next, next_media_id, next_s, next_e)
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
        if callable(return_cb):
            return_cb()
        return
    deadline = time.time() + 4.0
    while not prefetch_done.is_set() and time.time() < deadline:
        xbmc.sleep(50)
    raw_streams, bridged_id = prefetch_holder.get("raw_streams") or [], prefetch_holder.get("bridged_id") or next_media_id
    if not raw_streams and prefetch_done.is_set():
        xbmc.executebuiltin(f"RunPlugin({build_plugin_url(addon_url, {'action': 'play', 'source': source or 'pelis', 'meta_type': meta_type or 'series', 'media_type': 'series', 'media_id': next_media_id, 'title': full_next_title, 'series_title': clean_s_title, 'season': next_s, 'episode': next_e, 'duration_sec': str(dur_sec) if dur_sec > 0 else '', 'poster': poster, 'background': background, 'clearlogo': clearlogo})})")
        return
    if not raw_streams:
        notify(ADDON_NAME, "No se encontraron enlaces", xbmcgui.NOTIFICATION_INFO)
        return
    streams = sorted(raw_streams, key=extract_stream_size_bytes, reverse=True)
    idx = xbmcgui.Dialog().select(f"Selecciona enlace: {full_next_title}", [format_stream_label(s) for s in streams])
    if idx < 0:
        if callable(return_cb):
            return_cb()
        return
    final_url = resolve_stream_target(streams[idx], cfg.get("ad_apikey") or "", bool(cfg.get("resolve_unrestricted")))
    if not final_url:
        return
    item = xbmcgui.ListItem(label=full_next_title, path=final_url)
    item.setPath(final_url)
    item.setProperty("IsPlayable", "true")
    art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo)
    if art:
        item.setArt(art)
    if get_trakt_access_token(cfg, False):
        nxt = _find_next_episode_info(cfg, next_media_id, clean_s_title, next_s, next_e, source, meta_type or "series")
        next_cb = (lambda: _prompt_next_episode_countdown(addon_url, cfg, nxt, source, meta_type or "series", poster, background, clearlogo, return_cb=return_cb)) if nxt else return_cb
        monitor_playback_for_trakt(cfg, bridged_id, "series", full_next_title, next_s, next_e, 0.0, next_cb)
    xbmc.Player().play(final_url, item)


def _read_last_tmdbhelper_play_from_log():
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


def _resolve_metadata_from_tmdb_id(tmdb_id, is_series=False):
    from .tmdb_meta import resolve_metadata_from_tmdb_id as _resolve_tmdb
    return _resolve_tmdb(tmdb_id, is_series)


def _hydrate_playback_artwork_and_meta(media_id, is_series, title, year_str, dur_str, poster, background, clearlogo):
    dur_sec = int(dur_str) if str(dur_str or "").isdigit() else 0
    year_val = parse_int_safe(year_str, 0)
    parts = clean_val(media_id).split(":")
    base = ":".join(parts[:2]) if parts and parts[0] in ("tmdb", "trakt") and len(parts) >= 2 else (parts[0] if parts else "")
    imdb_id = base if base.startswith("tt") else ""
    tmdb_id = base.split(":", 1)[1] if base.startswith("tmdb:") else ""
    cache = load_artwork_cache()
    now = time.time()
    cache_key = f"{'tv' if is_series else 'movie'}:{tmdb_id}" if tmdb_id else ""
    entry = cache.get(cache_key) if (cache_key and isinstance(cache.get(cache_key), dict)) else {}
    if entry and (now - float(entry.get("ts") or 0)) < ARTWORK_CACHE_TTL:
        poster = poster or str(entry.get("poster") or "").strip()
        background = background or str(entry.get("background") or "").strip()
        clearlogo = clearlogo or str(entry.get("clearlogo") or "").strip()
        if dur_sec <= 0:
            dur_sec = int(entry.get("runtime_sec") or 0)
        if year_val <= 0:
            year_val = int(entry.get("year") or 0)
        title = title or str(entry.get("title_es") or "").strip()
    elif tmdb_id or imdb_id:
        t_meta, _ = fetch_tmdb_full_meta(tmdb_id, is_series=is_series, imdb_id=imdb_id, sanitize_plot_fn=sanitize_plot_text, is_aired_fn=is_aired_date, parse_int_fn=parse_int_safe)
        if isinstance(t_meta, dict) and t_meta:
            poster = poster or str(t_meta.get("poster") or "").strip()
            background = background or str(t_meta.get("background") or "").strip()
            clearlogo = clearlogo or str(t_meta.get("clearlogo") or "").strip()
            if dur_sec <= 0:
                dur_sec = int(t_meta.get("runtime_sec") or 0)
            if year_val <= 0:
                year_val = int(t_meta.get("year") or 0)
            title = title or str(t_meta.get("title_es") or "").strip()
    return title, year_val, dur_sec, poster, background, clearlogo, imdb_id, tmdb_id


def play_media(handle, addon_url, cfg, params):
    log(f"play_media enter handle={handle} params={params}")
    poster, background, clearlogo = clean_val(params.get("poster")), clean_val(params.get("background")), clean_val(params.get("clearlogo"))
    year_param = clean_val(params.get("year"))
    source = clean_val(params.get("source")).lower() or "pelis"
    series_id_param = clean_val(params.get("series_id"))
    pelis_base_param = clean_val(params.get("pelis_base_id"))
    return_to_season = str(params.get("return_to_season") or "") == "1"
    from_widget = str(params.get("from_widget") or "").strip() == "1"
    smart_play = str(params.get("smart_play") or "").strip() == "1"

    def _return_cb():
        if return_to_season and series_id_param:
            _return_to_season_episodes(
                addon_url, source, clean_val(params.get("meta_type")) or "series",
                series_id_param, pelis_base_param, clean_val(params.get("season")),
                clean_val(params.get("series_title")) or clean_val(params.get("title")),
                poster, background, clearlogo, from_widget=from_widget,
            )

    if not cfg["manifest_url"] and not cfg["reborn_manifest_url"]:
        cfg = configure_dialog(True)
    if not cfg or (not cfg["manifest_url"] and not cfg["reborn_manifest_url"]):
        notify(ADDON_NAME, "Falta URL de PeLiS o Reborn en Ajustes", xbmcgui.NOTIFICATION_ERROR)
        abort_resolved_play_silently(handle, poster, background, clearlogo)
        return

    direct_media_id, direct_media_type = clean_val(params.get("media_id")), clean_val(params.get("media_type")).lower()
    meta_type = clean_val(params.get("meta_type")).lower() or direct_media_type
    title, series_title = clean_val(params.get("title")), clean_val(params.get("series_title"))
    season, episode = clean_val(params.get("season")), clean_val(params.get("episode"))
    dur_param = clean_val(params.get("duration_sec"))

    if smart_play and not (parse_int_safe(season, 0) > 0 and parse_int_safe(episode, 0) > 0):
        db_obj = load_trakt_db_disk(force_reload=True) if get_trakt_access_token(cfg, False) else {}
        watched_sets = get_trakt_watched_sets(cfg, False) if get_trakt_access_token(cfg, False) else None
        pb_map = (db_obj.get("playback") or {}) if isinstance(db_obj, dict) else {}
        lookup_sid = pelis_base_param or series_id_param
        nxt = _find_next_episode_to_watch(
            cfg, lookup_sid,
            clean_val(params.get("imdb_id")),
            clean_val(params.get("tmdb_id")),
            clean_val(params.get("orig_title")) or series_title or title,
            source, meta_type or "series", pb_map, watched_sets, db_obj,
        )
        if nxt:
            sn, en, ep_id, disp_lbl, ep_dur = nxt
            direct_media_id = ep_id
            direct_media_type = "series"
            season = str(sn)
            episode = str(en)
            title = f"{series_title or title} ({disp_lbl})" if (series_title or title) else disp_lbl
            if ep_dur and ep_dur > 0:
                dur_param = str(ep_dur)
        else:
            abort_resolved_play_silently(handle, poster, background, clearlogo, return_cb=_return_cb)
            return

    if direct_media_id:
        media_id = bridge_foreign_id_to_pelis(cfg, direct_media_id, meta_type, series_title or title)
        has_ep_coords = parse_int_safe(season, 0) > 0 and parse_int_safe(episode, 0) > 0
        media_type = direct_media_type if direct_media_type in ("movie", "series") else ("series" if (meta_type in ("series", "tv", "show", "episode", "anime.series") or has_ep_coords) else "movie")
    else:
        log_ctx = _read_last_tmdbhelper_play_from_log()
        imdb_id = clean_val(params.get("imdb_id") or params.get("imdb")) or clean_val(log_ctx.get("imdb_id"))
        tmdb_id = clean_val(params.get("tmdb_id") or params.get("tmdb") or params.get("id")) or clean_val(log_ctx.get("tmdb_id"))
        title = title or clean_val(log_ctx.get("title"))
        season, episode = season or clean_val(log_ctx.get("season")), episode or clean_val(log_ctx.get("episode"))
        is_series = bool(season and episode) or bool(log_ctx.get("is_series"))
        if tmdb_id and (not imdb_id or not title):
            conv_imdb, conv_title, _ = _resolve_metadata_from_tmdb_id(tmdb_id, is_series)
            imdb_id, title = imdb_id or conv_imdb, title or conv_title
        base_id = imdb_id or (f"tmdb:{tmdb_id}" if tmdb_id else "")
        media_type, media_id = ("series", f"{base_id}:{int(season)}:{int(episode)}") if (season and episode and base_id) else ("movie", base_id)
    if not media_id:
        notify(ADDON_NAME, "No se pudo obtener ID de contenido", xbmcgui.NOTIFICATION_WARNING)
        abort_resolved_play_silently(handle, poster, background, clearlogo)
        return
    if media_type == "series" and season and episode and media_id.count(":") < 2 and media_id.startswith(("tt", "tmdb:")):
        media_id = f"{media_id}:{int(season)}:{int(episode)}"
    title, year_val, known_duration_sec, poster, background, clearlogo, imdb_id, tmdb_id = _hydrate_playback_artwork_and_meta(
        media_id, is_series=(media_type == "series"), title=title, year_str=year_param,
        dur_str=dur_param, poster=poster, background=background, clearlogo=clearlogo,
    )
    resume_start_sec = 0.0
    if get_trakt_access_token(cfg, False):
        res_info = get_trakt_resume_info(
            cfg, media_id, imdb_id, tmdb_id,
            is_series=(media_type == "series"),
            season=parse_int_safe(season, 0),
            episode=parse_int_safe(episode, 0),
            duration_sec=known_duration_sec,
        )
        if isinstance(res_info, dict):
            pct = float(res_info.get("progress") or 0.0)
            if TRAKT_PROGRESS_MIN_THRESHOLD <= pct <= (TRAKT_WATCH_THRESHOLD * 100.0):
                sec_lbl = format_seconds_hhmmss(res_info.get("resume_sec") or 0.0)
                if xbmcgui.Dialog().yesno(
                    "Reanudar reproducción",
                    f"Te quedaste en el {pct:.0f}% ({sec_lbl}). ¿Quieres reanudar?",
                    nolabel="Desde el principio",
                    yeslabel="Reanudar",
                ):
                    resume_start_sec = float(res_info.get("resume_sec") or 0.0)
    raw_streams = collect_raw_streams_for_target(cfg, media_type, media_id, direct_media_id, season, episode)
    log(f"play_media start handle={handle} type={media_type} id={media_id} direct={direct_media_id} streams={len(raw_streams or [])}")
    if not raw_streams:
        if _HAS_EP_CACHE:
            set_provider_cooldown(source)
        notify(ADDON_NAME, "No se encontraron enlaces", xbmcgui.NOTIFICATION_INFO)
        abort_resolved_play_silently(handle, poster, background, clearlogo, return_cb=_return_cb)
        return
    streams = sorted(raw_streams, key=extract_stream_size_bytes, reverse=True)
    idx = xbmcgui.Dialog().select(f"Selecciona enlace: {title or 'PelisDirect'}", [format_stream_label(s) for s in streams])
    if idx < 0:
        abort_resolved_play_silently(handle, poster, background, clearlogo, return_cb=_return_cb)
        return
    final_url = resolve_stream_target(streams[idx], cfg["ad_apikey"], cfg["resolve_unrestricted"])
    if not final_url:
        abort_resolved_play_silently(handle, poster, background, clearlogo, return_cb=_return_cb)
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
    if resume_start_sec > 0.0:
        eff_tot = float(known_duration_sec or 5400.0)
        try:
            info_tag.setResumePoint(resume_start_sec, eff_tot)
            item.setProperty("StartOffset", str(resume_start_sec))
        except Exception:
            pass
    art = build_art_dict(poster=poster, background=background, clearlogo=clearlogo, thumb=poster or background)
    if art:
        item.setArt(art)
    if get_trakt_access_token(cfg, False):
        nxt = _find_next_episode_info(cfg, media_id, series_title or title, season, episode, source, meta_type or "series") if (media_type == "series" and parse_int_safe(season, 0) > 0 and parse_int_safe(episode, 0) > 0) else None
        next_cb = (lambda: _prompt_next_episode_countdown(addon_url, cfg, nxt, source, meta_type or "series", poster, background, clearlogo, return_cb=_return_cb)) if nxt else _return_cb
        monitor_playback_for_trakt(cfg, media_id, media_type, series_title or title, season, episode, resume_start_sec, next_cb)
    if handle >= 0:
        xbmcplugin.setResolvedUrl(handle, True, item)
    else:
        xbmc.Player().play(final_url, item)