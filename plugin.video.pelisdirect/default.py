import sys
import traceback
import urllib.parse
import xbmc
from resources.lib.storage import (
    ADDON_ID, close_handle, load_config, log,
    should_allow_root_refresh, trigger_kodi_widgets_refresh,
)
from resources.lib.ui import (
    authorize_trakt_dialog, configure_dialog, list_catalog_items,
    list_genre_folder, list_provider_catalogs, list_reborn_genres,
    list_root_catalogs, list_season_episodes, list_section_menu,
    list_series_seasons, list_settings_menu, list_trakt_progress,
    list_trakt_user_lists, list_trakt_watchlist, play_media,
    reset_trakt_progress_state, search_catalogs, send_trakt_watched_state,
    sync_trakt_database,
)

ADDON_URL = sys.argv[0] if len(sys.argv) > 0 and sys.argv[0] else f"plugin://{ADDON_ID}/"
HANDLE = int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].lstrip("-").isdigit() else -1


def main():
    raw_query = sys.argv[2][1:] if len(sys.argv) > 2 and sys.argv[2].startswith("?") else ""
    params = dict(urllib.parse.parse_qsl(raw_query))
    action = str(params.get("action") or "").strip().lower()
    log(f"Arranque con argv={sys.argv[1:]} action={action}")

    cfg = load_config()
    if not cfg["manifest_url"] and not cfg["reborn_manifest_url"] and action not in ("configure", "trakt_auth", "settings_menu"):
        cfg = configure_dialog(True) or cfg

    if action == "settings_menu":
        list_settings_menu(HANDLE, ADDON_URL, cfg)
    elif action == "configure":
        configure_dialog(False)
        close_handle(HANDLE, succeeded=False)
    elif action == "trakt_auth":
        authorize_trakt_dialog(cfg)
        close_handle(HANDLE, succeeded=False)
    elif action == "trakt_sync":
        if sync_trakt_database(cfg, True, True)[0]:
            trigger_kodi_widgets_refresh(delay_ms=300, allow_container_refresh=False)
        close_handle(HANDLE, succeeded=False)
    elif action == "section_menu":
        list_section_menu(HANDLE, ADDON_URL, cfg, params)
    elif action == "provider_catalogs":
        list_provider_catalogs(HANDLE, ADDON_URL, cfg, params)
    elif action == "genre_folder":
        list_genre_folder(HANDLE, ADDON_URL, cfg, params)
    elif action == "trakt_progress":
        list_trakt_progress(HANDLE, ADDON_URL, cfg, params)
    elif action == "trakt_watchlist":
        list_trakt_watchlist(HANDLE, ADDON_URL, cfg, params)
    elif action == "trakt_lists":
        list_trakt_user_lists(HANDLE, ADDON_URL, cfg, params)
    elif action == "trakt_set_watched":
        if send_trakt_watched_state(
            cfg,
            str(params.get("watched") or "1") == "1",
            urllib.parse.unquote(str(params.get("media_id") or "")).strip(),
            urllib.parse.unquote(str(params.get("media_type") or "")).strip(),
            urllib.parse.unquote(str(params.get("title") or "")).strip(),
            urllib.parse.unquote(str(params.get("season") or "")).strip(),
            urllib.parse.unquote(str(params.get("episode") or "")).strip(),
            False,
        ):
            trigger_kodi_widgets_refresh(delay_ms=200, allow_container_refresh=True)
        close_handle(HANDLE, succeeded=False)
    elif action == "trakt_reset_progress":
        if reset_trakt_progress_state(
            cfg,
            urllib.parse.unquote(str(params.get("media_id") or "")).strip(),
            urllib.parse.unquote(str(params.get("media_type") or "")).strip(),
            urllib.parse.unquote(str(params.get("title") or "")).strip(),
            urllib.parse.unquote(str(params.get("season") or "")).strip(),
            urllib.parse.unquote(str(params.get("episode") or "")).strip(),
            False,
        ):
            trigger_kodi_widgets_refresh(delay_ms=200, allow_container_refresh=True)
        close_handle(HANDLE, succeeded=False)
    elif action == "reborn_genres":
        list_reborn_genres(HANDLE, ADDON_URL, cfg, params)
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
    else:
        want_refresh = (str(params.get("refresh") or "") == "1") and should_allow_root_refresh(60.0)
        list_root_catalogs(HANDLE, ADDON_URL, cfg, force_refresh=want_refresh)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        log(f"ERROR NO CAPTURADO:\n{traceback.format_exc()}", xbmc.LOGERROR)
        close_handle(HANDLE, succeeded=False)