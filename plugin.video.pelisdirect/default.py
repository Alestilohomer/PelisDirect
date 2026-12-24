import sys
import threading
import urllib.parse
import xbmc
import xbmcgui
from resources.lib.storage import (
    ADDON_ID, ADDON_NAME, close_handle, load_config, log, notify,
)
from resources.lib.ui import (
    authorize_trakt_dialog, clear_manifest_cache, configure_dialog,
    invalidate_trakt_db_mem, list_catalog_items, list_extra_catalogs,
    list_genre_folder, list_provider_catalogs, list_reborn_genres,
    list_root_catalogs, list_season_episodes, list_section_menu,
    list_series_seasons, list_settings_menu, list_trakt_progress,
    list_trakt_user_lists, list_trakt_watchlist, play_media,
    reset_trakt_progress_state, search_catalogs, send_trakt_watched_state,
    sync_trakt_database, trigger_kodi_widgets_refresh,
)

try:
    from resources.lib.id_graph import invalidate_graph_mem as _invalidate_graph_mem
except Exception:
    _invalidate_graph_mem = None

ADDON_URL = sys.argv[0] if len(sys.argv) > 0 else f"plugin://{ADDON_ID}/"
try:
    HANDLE = int(sys.argv[1]) if len(sys.argv) > 1 else -1
except Exception:
    HANDLE = -1
RAW_QUERY = sys.argv[2] if len(sys.argv) > 2 else ""


def parse_query_params(raw_query):
    q = str(raw_query or "").strip()
    if q.startswith("?"):
        q = q[1:]
    parsed = urllib.parse.parse_qs(q, keep_blank_values=True)
    return {k: (v[0] if isinstance(v, list) and v else "") for k, v in parsed.items()}


def _invalidate_all_local_mem():
    invalidate_trakt_db_mem()
    if callable(_invalidate_graph_mem):
        try:
            _invalidate_graph_mem()
        except Exception:
            pass


def run_trakt_sync_dialog(cfg, header_title="Sincronizando Trakt"):
    _invalidate_all_local_mem()
    dlg = xbmcgui.DialogProgressBG()
    try:
        dlg.create(ADDON_NAME, header_title)
    except Exception:
        dlg = None

    done = threading.Event()
    errors = []

    def _worker():
        try:
            sync_trakt_database(cfg, show_progress=False, notify_result=False)
        except Exception as exc:
            errors.append(exc)
        finally:
            done.set()

    threading.Thread(target=_worker, daemon=True).start()
    pct = 5
    while not done.is_set():
        if dlg is not None:
            try:
                dlg.update(min(95, pct), "Descargando historial, progreso y watchlist...")
            except Exception:
                pass
        pct = min(95, pct + 7)
        xbmc.sleep(350)

    if dlg is not None:
        try:
            dlg.update(100, "Trakt sincronizado")
            xbmc.sleep(250)
            dlg.close()
        except Exception:
            pass

    if errors:
        log(f"Error en sync_trakt_database: {errors[0]}", xbmc.LOGERROR)
        notify(ADDON_NAME, "Error sincronizando Trakt", xbmcgui.NOTIFICATION_ERROR)
    else:
        notify(ADDON_NAME, "Trakt sincronizado", xbmcgui.NOTIFICATION_INFO)
    trigger_kodi_widgets_refresh(delay_ms=300, allow_container_refresh=False)


def main():
    params = parse_query_params(RAW_QUERY)
    action = str(params.get("action") or "").strip().lower()
    log(f"Arranque con argv={sys.argv!r} action={action}")
    cfg = load_config()

    if action == "configure":
        configure_dialog(prompt_if_missing=False)
        close_handle(HANDLE, succeeded=False)
    elif action == "settings_menu":
        list_settings_menu(HANDLE, ADDON_URL, cfg)
    elif action == "section_menu":
        list_section_menu(HANDLE, ADDON_URL, cfg, params)
    elif action == "provider_catalogs":
        list_provider_catalogs(HANDLE, ADDON_URL, cfg, params)
    elif action == "extra_catalogs":
        list_extra_catalogs(HANDLE, ADDON_URL, cfg, params)
    elif action == "reborn_genres":
        list_reborn_genres(HANDLE, ADDON_URL, cfg, params)
    elif action == "genre_folder":
        list_genre_folder(HANDLE, ADDON_URL, cfg, params)
    elif action == "catalog":
        list_catalog_items(HANDLE, ADDON_URL, cfg, params)
    elif action == "search":
        search_catalogs(HANDLE, ADDON_URL, cfg, params)
    elif action == "seasons":
        list_series_seasons(HANDLE, ADDON_URL, cfg, params)
    elif action == "episodes":
        list_season_episodes(HANDLE, ADDON_URL, cfg, params)
    elif action == "play":
        play_media(HANDLE, ADDON_URL, cfg, params)
    elif action == "trakt_progress":
        list_trakt_progress(HANDLE, ADDON_URL, cfg, params)
    elif action == "trakt_watchlist":
        list_trakt_watchlist(HANDLE, ADDON_URL, cfg, params)
    elif action == "trakt_lists":
        list_trakt_user_lists(HANDLE, ADDON_URL, cfg, params)
    elif action == "trakt_auth":
        authorize_trakt_dialog(cfg)
        close_handle(HANDLE, succeeded=False)
    elif action == "trakt_sync":
        run_trakt_sync_dialog(cfg, "Sincronizando Trakt...")
        close_handle(HANDLE, succeeded=False)
    elif action == "trakt_set_watched":
        watched_val = str(params.get("watched") or "1").strip() in ("1", "true", "yes")
        send_trakt_watched_state(
            cfg,
            mark_watched=watched_val,
            media_id=params.get("media_id") or "",
            media_type=params.get("media_type") or "movie",
            title=params.get("title") or "",
            season=params.get("season") or "",
            episode=params.get("episode") or "",
        )
        close_handle(HANDLE, succeeded=False)
    elif action == "trakt_reset_progress":
        reset_trakt_progress_state(
            cfg,
            media_id=params.get("media_id") or "",
            media_type=params.get("media_type") or "movie",
            title=params.get("title") or "",
            season=params.get("season") or "",
            episode=params.get("episode") or "",
        )
        close_handle(HANDLE, succeeded=False)
    elif action == "refresh_catalogs":
        clear_manifest_cache()
        _invalidate_all_local_mem()
        list_root_catalogs(HANDLE, ADDON_URL, cfg, force_refresh=True)
    else:
        force_refresh = str(params.get("refresh") or "").strip() == "1"
        if force_refresh:
            _invalidate_all_local_mem()
        list_root_catalogs(HANDLE, ADDON_URL, cfg, force_refresh=force_refresh)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log(f"ERROR NO CAPTURADO:\n{exc}", xbmc.LOGERROR)
        import traceback
        xbmc.log(traceback.format_exc(), xbmc.LOGERROR)
        close_handle(HANDLE, succeeded=False)