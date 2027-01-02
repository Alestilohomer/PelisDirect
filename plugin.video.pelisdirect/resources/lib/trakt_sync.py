import json
import os
import re
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
import xbmc
import xbmcgui
from .storage import (
    ADDON_NAME, DATA_DIR, TRAKT_API_URL, TRAKT_AUTH_PATH, TRAKT_AUTO_CHECK_SECONDS,
    TRAKT_DB_PATH, TRAKT_FULL_SYNC_SECONDS, TRAKT_MAX_PAGES, TRAKT_PAGE_LIMIT,
    TRAKT_PROGRESS_MIN_THRESHOLD, TRAKT_SYNC_LOCK_PATH, TRAKT_WATCH_THRESHOLD,
    atomic_write_json, diag, fcntl, get_http_session, log, notify,
    trigger_kodi_widgets_refresh,
)
from .tmdb_meta import (
    extract_imdb_id, extract_tmdb_id,
    resolve_metadata_from_tmdb_id, resolve_tmdb_id_from_imdb,
)

try:
    from .id_graph import (
        GRAPH_PATH as _ID_GRAPH_PATH,
        enqueue_pending_trakt_op, get_bridged_imdb_for_tmdb,
        get_pending_trakt_ops, invalidate_graph_mem, link_and_resolve_canon,
        load_graph, normalize_title_key, record_bridge, save_graph,
        set_pending_trakt_ops,
    )
    _HAS_ID_GRAPH = True
except Exception:
    _ID_GRAPH_PATH = ""
    _HAS_ID_GRAPH = False

_TRAKT_DB_MEM = None
_TRAKT_DB_LOCK = threading.Lock()
_TRAKT_PAGE_CACHE = {}
_TRAKT_PAGE_CACHE_LOCK = threading.Lock()
TRAKT_PAGE_CACHE_TTL = 180.0
_MONITOR_GEN = 0
_MONITOR_LOCK = threading.Lock()
_ALIAS_MAP_MEM = {}
_ALIAS_MAP_LOCK = threading.Lock()
_LAST_CHECK_LOCK = threading.Lock()
_LAST_ACTIVITY_CHECK_TS = 0.0
TRAKT_ACTIVITY_COOLDOWN_SEC = 180.0

_SHOW_WATCHED_MEM_CACHE = {}
_SHOW_WATCHED_MEM_LOCK = threading.Lock()
_SHOW_WATCHED_MEM_TTL = 120.0

_GRAPH_ALIAS_INDEX_MEM = {"mtime": -1.0, "canon_to_keys": {}, "alias_to_canon": {}}
_GRAPH_ALIAS_INDEX_LOCK = threading.Lock()


def _get_file_mtime_safe(path):
    try:
        if path and os.path.exists(path):
            return os.path.getmtime(path)
    except Exception:
        pass
    return 0.0


def _invalidate_show_watched_cache():
    with _SHOW_WATCHED_MEM_LOCK:
        _SHOW_WATCHED_MEM_CACHE.clear()
    with _GRAPH_ALIAS_INDEX_LOCK:
        _GRAPH_ALIAS_INDEX_MEM["mtime"] = -1.0
        _GRAPH_ALIAS_INDEX_MEM["canon_to_keys"].clear()
        _GRAPH_ALIAS_INDEX_MEM["alias_to_canon"].clear()


def _get_graph_alias_index_cached():
    if not _HAS_ID_GRAPH:
        return {}, {}
    mtime = _get_file_mtime_safe(_ID_GRAPH_PATH)
    with _GRAPH_ALIAS_INDEX_LOCK:
        if _GRAPH_ALIAS_INDEX_MEM["mtime"] == mtime and _GRAPH_ALIAS_INDEX_MEM["canon_to_keys"]:
            return _GRAPH_ALIAS_INDEX_MEM["canon_to_keys"], _GRAPH_ALIAS_INDEX_MEM["alias_to_canon"]
    graph = load_graph()
    alias_to_canon = dict((graph or {}).get("alias_to_canon") or {})
    canon_to_keys = {}
    for al, ck in alias_to_canon.items():
        if not ck:
            continue
        bucket = canon_to_keys.setdefault(ck, [])
        if al.startswith("imdb:"):
            v = al.split(":", 1)[1]
            if v and v not in bucket:
                bucket.append(v)
        elif al.startswith("tmdb:tv:"):
            v = f"tmdb:{al.split(':')[-1]}"
            if v not in bucket:
                bucket.append(v)
        elif al.startswith("title:"):
            if al not in bucket:
                bucket.append(al)
    for br_k, br_v in ((graph or {}).get("bridges") or {}).items():
        if not isinstance(br_v, dict):
            continue
        imdb_b = str(br_v.get("imdb") or "").strip()
        tmdb_b = re.sub(r"\D", "", str(br_v.get("tmdb") or ""))
        ck = alias_to_canon.get(f"imdb:{imdb_b}") or alias_to_canon.get(f"tmdb:tv:{tmdb_b}") or (f"imdb:{imdb_b}" if imdb_b else "")
        if not ck:
            continue
        bucket = canon_to_keys.setdefault(ck, [])
        if imdb_b and imdb_b not in bucket:
            bucket.append(imdb_b)
        if tmdb_b and f"tmdb:{tmdb_b}" not in bucket:
            bucket.append(f"tmdb:{tmdb_b}")
    with _GRAPH_ALIAS_INDEX_LOCK:
        _GRAPH_ALIAS_INDEX_MEM["mtime"] = mtime
        _GRAPH_ALIAS_INDEX_MEM["canon_to_keys"] = canon_to_keys
        _GRAPH_ALIAS_INDEX_MEM["alias_to_canon"] = alias_to_canon
    return canon_to_keys, alias_to_canon


def _clean_val(val):
    s = urllib.parse.unquote(str(val or "")).strip()
    if not s or "{" in s or "}" in s or s.lower() in ("none", "null"):
        return ""
    return s


def _parse_int_safe(val, default=-1):
    if val is None or isinstance(val, bool):
        return default
    if isinstance(val, (int, float)):
        return int(val)
    m = re.match(r"^(-?\d+)(?:\.\d+)?$", str(val).strip())
    return int(m.group(1)) if m else default


def _normalize_title_key(raw_title):
    s = re.sub(r"\s*\(\d{4}\)\s*$", "", str(raw_title or "")).strip().lower()
    return re.sub(r"[^a-z0-9áéíóúüñ]+", "", s)


def get_effective_trakt_client_id(cfg):
    from .storage import DEFAULT_TRAKT_CLIENT_ID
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
    return atomic_write_json(TRAKT_AUTH_PATH, auth_data if isinstance(auth_data, dict) else {})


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
        resp = get_http_session().post(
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
        resp = get_http_session().request(
            method=method.upper(), url=url, headers=headers, params=params, json=payload, timeout=timeout_sec,
        )
        dt_ms = int((time.time() - t0) * 1000)
        resp.raise_for_status()
        parsed = resp.json() if resp.text else {}
        resp_headers = {str(k).lower(): str(v) for k, v in (resp.headers or {}).items()}
        diag(f"Trakt {method} {path} -> {resp.status_code} en {dt_ms} ms")
        return parsed, resp_headers
    except Exception as exc:
        dt_ms = int((time.time() - t0) * 1000)
        log(f"Error en petición Trakt {method} {path} ({dt_ms} ms): {exc}", xbmc.LOGERROR)
        return None, {}


def trakt_request(method, path, cfg, params=None, payload=None, auth_required=True, notify_missing=True, timeout_sec=6.0):
    parsed, _ = trakt_request_with_headers(
        method=method, path=path, cfg=cfg, params=params, payload=payload,
        auth_required=auth_required, notify_missing=notify_missing, timeout_sec=timeout_sec,
    )
    return parsed


def trakt_fetch_paginated(path, cfg, base_params=None, limit=TRAKT_PAGE_LIMIT, max_pages=TRAKT_MAX_PAGES, timeout_sec=8.0, cache_ttl=TRAKT_PAGE_CACHE_TTL):
    p_key = (path, tuple(sorted((base_params or {}).items())), int(limit or TRAKT_PAGE_LIMIT))
    now = time.time()
    if cache_ttl > 0:
        with _TRAKT_PAGE_CACHE_LOCK:
            cached = _TRAKT_PAGE_CACHE.get(p_key)
            if isinstance(cached, tuple) and (now - cached[0]) < cache_ttl:
                diag(f"Trakt cache hit {path}")
                return list(cached[1])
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
        total_pages_hdr = _parse_int_safe(r_headers.get("x-pagination-page-count"), 0)
        if (total_pages_hdr > 0 and page >= total_pages_hdr) or len(data) < page_limit:
            break
        page += 1
    if cache_ttl > 0 and isinstance(all_items, list):
        with _TRAKT_PAGE_CACHE_LOCK:
            _TRAKT_PAGE_CACHE[p_key] = (time.time(), list(all_items))
    return all_items


def _empty_trakt_db():
    return {
        "last_check_ts": 0.0, "last_full_sync_ts": 0.0, "activities": {},
        "movies_count": 0, "shows_count": 0, "movie_imdb": [], "movie_tmdb": [],
        "show_watched": {}, "season_watched": {}, "episodes": [],
        "shows_progress": {}, "playback": {},
    }


def _extract_alias_ids(media_id="", imdb_id="", tmdb_id=""):
    clean_mid = _clean_val(media_id)
    clean_imdb = _clean_val(imdb_id)
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    clean_trakt = ""
    parts = clean_mid.split(":") if clean_mid else []
    if parts:
        if parts[0] == "tmdb" and len(parts) >= 2:
            clean_tmdb = clean_tmdb or re.sub(r"\D", "", parts[1])
        elif parts[0] == "trakt" and len(parts) >= 2:
            clean_trakt = re.sub(r"\D", "", parts[1])
        elif parts[0].startswith("tt"):
            clean_imdb = clean_imdb or parts[0]
    if clean_imdb.startswith("tt"):
        clean_imdb = clean_imdb.split(":", 1)[0]
    else:
        clean_imdb = ""
    return clean_imdb, clean_tmdb, clean_trakt


def _resolve_trakt_alias_keys(db, media_id="", imdb_id="", tmdb_id="", title="", allow_remote_bridge=False):
    clean_imdb, clean_tmdb, clean_trakt = _extract_alias_ids(media_id, imdb_id, tmdb_id)
    t_key = _normalize_title_key(title)
    keys = []
    for k in (
        clean_imdb,
        f"tmdb:{clean_tmdb}" if clean_tmdb else "",
        f"trakt:{clean_trakt}" if clean_trakt else "",
        f"title:{t_key}" if t_key else "",
    ):
        if k and k not in keys:
            keys.append(k)

    if _HAS_ID_GRAPH:
        canon_to_keys, alias_to_canon = _get_graph_alias_index_cached()
        matched_canons = []
        for cand in (
            f"imdb:{clean_imdb}" if clean_imdb else "",
            f"tmdb:tv:{clean_tmdb}" if clean_tmdb else "",
            f"title:{t_key}" if t_key else "",
        ):
            ck = alias_to_canon.get(cand)
            if ck and ck not in matched_canons:
                matched_canons.append(ck)
        for ck in matched_canons:
            for gk in canon_to_keys.get(ck) or ():
                if gk not in keys:
                    keys.append(gk)
        if clean_tmdb and not clean_imdb:
            bridged_imdb = get_bridged_imdb_for_tmdb(clean_tmdb, True)
            if bridged_imdb and bridged_imdb not in keys:
                keys.insert(0, bridged_imdb)

    sp = (db or {}).get("shows_progress") or {}
    sw = (db or {}).get("show_watched") or {}
    if any((k in sp) or (k in sw) for k in keys):
        return keys

    alias_lookup_key = f"tmdb:{clean_tmdb}" if clean_tmdb else (clean_imdb or (f"title:{t_key}" if t_key else ""))
    if alias_lookup_key:
        with _ALIAS_MAP_LOCK:
            mapped = _ALIAS_MAP_MEM.get(alias_lookup_key)
        if isinstance(mapped, list):
            for mk in mapped:
                if mk not in keys:
                    keys.append(mk)
            return keys

    if not allow_remote_bridge:
        return keys

    bridge_keys = []
    if clean_tmdb and not clean_imdb:
        ri, rt_title, _ = resolve_metadata_from_tmdb_id(clean_tmdb, True)
        if ri and str(ri).startswith("tt"):
            imdb_found = str(ri).strip()
            bridge_keys.append(imdb_found)
            if _HAS_ID_GRAPH:
                record_bridge(imdb_found, clean_tmdb, rt_title, True)
            rt = resolve_tmdb_id_from_imdb(imdb_found, True)
            if rt and re.sub(r"\D", "", str(rt)):
                bridge_keys.append(f"tmdb:{re.sub(r'\D', '', str(rt))}")
        norm_rt = _normalize_title_key(rt_title)
        if norm_rt:
            bridge_keys.append(f"title:{norm_rt}")
    elif clean_imdb and not clean_tmdb:
        rt = resolve_tmdb_id_from_imdb(clean_imdb, True)
        if rt and re.sub(r"\D", "", str(rt)):
            tmdb_found = re.sub(r"\D", "", str(rt))
            bridge_keys.append(f"tmdb:{tmdb_found}")
            if _HAS_ID_GRAPH:
                record_bridge(clean_imdb, tmdb_found, title, True)

    if alias_lookup_key:
        with _ALIAS_MAP_LOCK:
            _ALIAS_MAP_MEM[alias_lookup_key] = list(bridge_keys)
    for bk in bridge_keys:
        if bk not in keys:
            keys.append(bk)
    return keys


def _build_show_lookup_keys(media_id="", imdb_id="", tmdb_id="", title=""):
    clean_imdb, clean_tmdb, clean_trakt = _extract_alias_ids(media_id, imdb_id, tmdb_id)
    t_key = _normalize_title_key(title)
    keys = []
    for k in (
        clean_imdb,
        f"tmdb:{clean_tmdb}" if clean_tmdb else "",
        f"trakt:{clean_trakt}" if clean_trakt else "",
        f"title:{t_key}" if t_key else "",
    ):
        if k and k not in keys:
            keys.append(k)
    return keys


def load_trakt_db_disk(force_reload=False):
    global _TRAKT_DB_MEM
    with _TRAKT_DB_LOCK:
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


def save_trakt_db_disk(db_obj):
    global _TRAKT_DB_MEM
    with _TRAKT_DB_LOCK:
        clean = _empty_trakt_db()
        if isinstance(db_obj, dict):
            clean.update(db_obj)
        _TRAKT_DB_MEM = clean
        atomic_write_json(TRAKT_DB_PATH, clean)
    _invalidate_show_watched_cache()


def invalidate_trakt_db_mem():
    global _TRAKT_DB_MEM, _LAST_ACTIVITY_CHECK_TS
    with _TRAKT_DB_LOCK:
        _TRAKT_DB_MEM = None
    with _LAST_CHECK_LOCK:
        _LAST_ACTIVITY_CHECK_TS = 0.0
    with _ALIAS_MAP_LOCK:
        _ALIAS_MAP_MEM.clear()
    with _TRAKT_PAGE_CACHE_LOCK:
        _TRAKT_PAGE_CACHE.clear()
    _invalidate_show_watched_cache()
    if _HAS_ID_GRAPH:
        invalidate_graph_mem()


def _mirror_watched_to_kodi_library(mark_watched, imdb_id="", tmdb_id="", title="", is_series=False, season=0, episode=0):
    try:
        playcount = 1 if mark_watched else 0
        if not is_series:
            res = xbmc.executeJSONRPC(json.dumps({
                "jsonrpc": "2.0", "id": 1,
                "method": "VideoLibrary.GetMovies",
                "params": {"properties": ["title", "imdbnumber", "uniqueid", "playcount"]},
            }))
            movies = ((json.loads(res).get("result") or {}).get("movies") or [])
            target = None
            for m in movies:
                uids = m.get("uniqueid") or {}
                if (imdb_id and (m.get("imdbnumber") == imdb_id or uids.get("imdb") == imdb_id)) or (
                    tmdb_id and str(uids.get("tmdb") or "") == str(tmdb_id)
                ):
                    target = m
                    break
            if target and target.get("movieid"):
                params = {"movieid": int(target["movieid"]), "playcount": playcount}
                if mark_watched:
                    params["resume"] = {"position": 0.0, "total": 0.0}
                xbmc.executeJSONRPC(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "VideoLibrary.SetMovieDetails", "params": params}))
        elif int(season or 0) > 0 and int(episode or 0) > 0:
            res = xbmc.executeJSONRPC(json.dumps({
                "jsonrpc": "2.0", "id": 1,
                "method": "VideoLibrary.GetTVShows",
                "params": {"properties": ["title", "imdbnumber", "uniqueid"]},
            }))
            shows = ((json.loads(res).get("result") or {}).get("tvshows") or [])
            t_norm = _normalize_title_key(title)
            matched_show = next((
                s for s in shows
                if (imdb_id and (s.get("imdbnumber") == imdb_id or (s.get("uniqueid") or {}).get("imdb") == imdb_id))
                or (tmdb_id and str((s.get("uniqueid") or {}).get("tmdb") or "") == str(tmdb_id))
                or (t_norm and _normalize_title_key(s.get("title")) == t_norm)
            ), None)
            if matched_show and matched_show.get("tvshowid"):
                ep_res = xbmc.executeJSONRPC(json.dumps({
                    "jsonrpc": "2.0", "id": 3,
                    "method": "VideoLibrary.GetEpisodes",
                    "params": {"tvshowid": int(matched_show["tvshowid"]), "season": int(season), "properties": ["episode"]},
                }))
                eps = ((json.loads(ep_res).get("result") or {}).get("episodes") or [])
                ep_obj = next((e for e in eps if int(e.get("episode") or 0) == int(episode)), None)
                if ep_obj and ep_obj.get("episodeid"):
                    params = {"episodeid": int(ep_obj["episodeid"]), "playcount": playcount}
                    if mark_watched:
                        params["resume"] = {"position": 0.0, "total": 0.0}
                    xbmc.executeJSONRPC(json.dumps({"jsonrpc": "2.0", "id": 4, "method": "VideoLibrary.SetEpisodeDetails", "params": params}))
    except Exception:
        pass


def flush_pending_trakt_queue(cfg):
    if not _HAS_ID_GRAPH:
        return
    ops = get_pending_trakt_ops()
    if not ops:
        return
    remaining = []
    for op in ops:
        endpoint = str(op.get("endpoint") or "").strip()
        payload = op.get("payload")
        if not endpoint or not isinstance(payload, dict):
            continue
        res = trakt_request("POST", endpoint, cfg, payload=payload, auth_required=True, notify_missing=False, timeout_sec=5.0)
        if res is None:
            remaining.append(op)
    set_pending_trakt_ops(remaining)


def _fetch_single_show_progress_remote(cfg, lookup_id):
    prog = trakt_request("GET", f"/shows/{lookup_id}/progress/watched", cfg, auth_required=True, notify_missing=False, timeout_sec=4.0)
    if not isinstance(prog, dict):
        return None
    seasons_watched, ep_list, total_comp = {}, [], 0
    for s in (prog.get("seasons") if isinstance(prog.get("seasons"), list) else []):
        if not isinstance(s, dict):
            continue
        sn = _parse_int_safe(s.get("number"), 0)
        if sn <= 0:
            continue
        s_comp = 0
        for e in (s.get("episodes") if isinstance(s.get("episodes"), list) else []):
            if isinstance(e, dict) and e.get("completed"):
                en = _parse_int_safe(e.get("number"), 0)
                if en > 0:
                    s_comp += 1
                    total_comp += 1
                    ep_list.append(f"{sn}:{en}")
        if s_comp > 0:
            seasons_watched[str(sn)] = s_comp
    return {
        "completed": max(_parse_int_safe(prog.get("completed"), 0), total_comp),
        "aired": _parse_int_safe(prog.get("aired"), 0),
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
                pct_p = float((prev_pb.get(k) or {}).get("progress") or 0.0)
                if k and k not in merged_pb and TRAKT_PROGRESS_MIN_THRESHOLD <= pct_p <= (TRAKT_WATCH_THRESHOLD * 100.0):
                    merged_pb[k] = dict(prev_pb[k])
    hist_shows = trakt_request("GET", "/users/me/history/shows", cfg, params={"page": "1", "limit": "25"}, auth_required=True, notify_missing=False, timeout_sec=4.0)
    if isinstance(hist_shows, list):
        for entry in hist_shows:
            if not isinstance(entry, dict):
                continue
            ids = ((entry.get("show") or {}).get("ids") or {})
            ep = entry.get("episode") or {}
            imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
            sn, en = _parse_int_safe(ep.get("season"), 0), _parse_int_safe(ep.get("number"), 0)
            if sn <= 0 or en <= 0:
                continue
            cand_keys = ([f"{imdb}:{sn}:{en}"] if imdb else []) + ([f"tmdb:{tmdb}:{sn}:{en}"] if tmdb else [])
            if any(ck in episodes_set for ck in cand_keys):
                continue
            for k in cand_keys:
                pct_p = float((prev_pb.get(k) or {}).get("progress") or 0.0)
                if k and k not in merged_pb and TRAKT_PROGRESS_MIN_THRESHOLD <= pct_p <= (TRAKT_WATCH_THRESHOLD * 100.0):
                    merged_pb[k] = dict(prev_pb[k])
    return merged_pb


def _build_playback_map_from_remote(pb_data, movie_imdb, movie_tmdb, episodes_set, bridges_batch=None):
    pb_map = {}
    max_pct = TRAKT_WATCH_THRESHOLD * 100.0
    for entry in (pb_data or []):
        if not isinstance(entry, dict):
            continue
        pct, pb_id = float(entry.get("progress") or 0.0), entry.get("id")
        if pct < TRAKT_PROGRESS_MIN_THRESHOLD or pct > max_pct:
            continue
        if str(entry.get("type") or "movie").strip().lower() == "episode":
            ids = ((entry.get("show") or {}).get("ids") or {})
            ep = entry.get("episode") or {}
            s_num, e_num = int(ep.get("season") or 0), int(ep.get("number") or 0)
            if s_num > 0 and e_num > 0:
                imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
                if imdb and tmdb:
                    if isinstance(bridges_batch, list):
                        bridges_batch.append((imdb, tmdb, str((entry.get("show") or {}).get("title") or ""), True))
                    elif _HAS_ID_GRAPH:
                        record_bridge(imdb, tmdb, str((entry.get("show") or {}).get("title") or ""), True)
                if any(ck in episodes_set for ck in (([f"{imdb}:{s_num}:{e_num}"] if imdb else []) + ([f"tmdb:{tmdb}:{s_num}:{e_num}"] if tmdb else []))):
                    continue
                rec = {"progress": pct, "playback_id": pb_id}
                if imdb:
                    pb_map[f"{imdb}:{s_num}:{e_num}"] = rec
                if tmdb:
                    pb_map[f"tmdb:{tmdb}:{s_num}:{e_num}"] = rec
        else:
            ids = ((entry.get("movie") or {}).get("ids") or {})
            imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
            if imdb and tmdb:
                if isinstance(bridges_batch, list):
                    bridges_batch.append((imdb, tmdb, str((entry.get("movie") or {}).get("title") or ""), False))
                elif _HAS_ID_GRAPH:
                    record_bridge(imdb, tmdb, str((entry.get("movie") or {}).get("title") or ""), False)
            if (imdb and imdb in movie_imdb) or (tmdb and tmdb in movie_tmdb):
                continue
            rec = {"progress": pct, "playback_id": pb_id}
            if imdb:
                pb_map[imdb] = rec
            if tmdb:
                pb_map[f"tmdb:{tmdb}"] = rec
    return pb_map


def refresh_trakt_playback_only(cfg):
    if not get_trakt_access_token(cfg, notify_missing=False):
        return False
    pb_data = trakt_fetch_paginated("/sync/playback", cfg, limit=TRAKT_PAGE_LIMIT, timeout_sec=6.0, cache_ttl=0.0)
    if not isinstance(pb_data, list):
        return False
    db = load_trakt_db_disk(force_reload=True)
    movie_imdb = set(db.get("movie_imdb") or [])
    movie_tmdb = set(db.get("movie_tmdb") or [])
    episodes_set = set(db.get("episodes") or [])
    pb_map = _build_playback_map_from_remote(pb_data, movie_imdb, movie_tmdb, episodes_set)
    db["playback"] = pb_map
    db["last_check_ts"] = time.time()
    save_trakt_db_disk(db)
    with _TRAKT_PAGE_CACHE_LOCK:
        _TRAKT_PAGE_CACHE.clear()
    return True


def _run_trakt_sync_core(cfg, show_progress=False, notify_result=False):
    global _LAST_ACTIVITY_CHECK_TS
    t_start = time.time()
    flush_pending_trakt_queue(cfg)
    prev_db = load_trakt_db_disk(force_reload=True)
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

    bridges_batch = []
    movie_imdb, movie_tmdb = set(), set()
    for entry in (movies_data or []):
        if isinstance(entry, dict):
            mv = entry.get("movie") or {}
            ids = (mv.get("ids") or {})
            imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
            if imdb:
                movie_imdb.add(imdb)
            if tmdb:
                movie_tmdb.add(tmdb)
            if imdb and tmdb:
                bridges_batch.append((imdb, tmdb, str(mv.get("title") or ""), False))

    show_watched, season_watched, episodes_set, show_lookup_targets = {}, {}, set(), []
    for entry in (shows_data or []):
        if not isinstance(entry, dict):
            continue
        sh = entry.get("show") or {}
        ids = sh.get("ids") or {}
        imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
        trakt_id, sh_title = str(ids.get("trakt") or "").strip(), str(sh.get("title") or "").strip()
        if imdb and tmdb:
            bridges_batch.append((imdb, tmdb, sh_title, True))
        base_keys = _build_show_lookup_keys(imdb, tmdb, f"trakt:{trakt_id}" if trakt_id else "", sh_title)
        total_watched_regular = 0
        for s in (entry.get("seasons") if isinstance(entry.get("seasons"), list) else []):
            if not isinstance(s, dict):
                continue
            s_num = _parse_int_safe(s.get("number"), 0)
            ep_cnt = 0
            for e in (s.get("episodes") if isinstance(s.get("episodes"), list) else []):
                en = _parse_int_safe(e.get("number") if isinstance(e, dict) else e, 0)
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
                    p_res = fut.result()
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

    pb_map = _build_playback_map_from_remote(pb_data, movie_imdb, movie_tmdb, episodes_set, bridges_batch=bridges_batch)
    pb_map = _merge_history_fallback_into_playback(cfg, pb_map, movie_imdb, movie_tmdb, episodes_set, prev_playback)

    if _HAS_ID_GRAPH:
        try:
            graph = load_graph()
            now_b = time.time()
            canon_groups = {}

            for imdb_b, tmdb_b, title_b, is_ser_b in bridges_batch:
                canon, _ = link_and_resolve_canon(imdb_id=imdb_b, tmdb_id=tmdb_b, title=title_b, is_series=is_ser_b, persist=False)
                kind_b = "tv" if is_ser_b else "movie"
                graph["bridges"][f"imdb:{imdb_b}"] = {"imdb": imdb_b, "tmdb": tmdb_b, "title": title_b, "ts": now_b}
                graph["bridges"][f"tmdb:{kind_b}:{tmdb_b}"] = {"imdb": imdb_b, "tmdb": tmdb_b, "title": title_b, "ts": now_b}
                if not is_ser_b:
                    continue
                grp = canon_groups.setdefault(canon or f"imdb:{imdb_b}", set())
                if imdb_b:
                    grp.add(imdb_b)
                if tmdb_b:
                    grp.add(f"tmdb:{tmdb_b}")
                tk = normalize_title_key(title_b)
                if tk:
                    grp.add(f"title:{tk}")

            c_info_map = graph.get("canon_info") or {}
            for ck, info in c_info_map.items():
                if not isinstance(info, dict) or info.get("media_type") != "series":
                    continue
                grp = canon_groups.setdefault(ck, set())
                if info.get("imdb"):
                    grp.add(str(info["imdb"]).strip())
                if info.get("tmdb"):
                    grp.add(f"tmdb:{str(info['tmdb']).strip()}")
                tk = normalize_title_key(info.get("title") or "")
                if tk:
                    grp.add(f"title:{tk}")

            for grp in canon_groups.values():
                present = [k for k in grp if (k in show_watched) or (k in shows_progress)]
                if not present:
                    continue
                best_sw = max([int(show_watched.get(k) or 0) for k in present] + [0])
                best_sp = next((shows_progress[k] for k in present if isinstance(shows_progress.get(k), dict)), None)
                for k in grp:
                    if best_sw > 0:
                        show_watched[k] = max(int(show_watched.get(k) or 0), best_sw)
                    if isinstance(best_sp, dict) and k not in shows_progress:
                        shows_progress[k] = best_sp

                eps_list = list(episodes_set)
                for src_k in list(grp):
                    prefix = f"{src_k}:"
                    for ek in eps_list:
                        if ek.startswith(prefix):
                            suffix = ek[len(prefix):]
                            for dst_k in grp:
                                episodes_set.add(f"{dst_k}:{suffix}")
                    for sw_k, sw_v in list(season_watched.items()):
                        if sw_k.startswith(prefix):
                            suffix = sw_k[len(prefix):]
                            for dst_k in grp:
                                season_watched[f"{dst_k}:{suffix}"] = max(int(season_watched.get(f"{dst_k}:{suffix}") or 0), int(sw_v or 0))

            save_graph(graph)
        except Exception:
            pass

    movies_cnt, shows_cnt, now_ts = len(movies_data or []), len(shows_data or []), time.time()
    diag(f"sync_trakt_database completado en {int((now_ts - t_start) * 1000)} ms")
    save_trakt_db_disk({
        "last_check_ts": now_ts, "last_full_sync_ts": now_ts,
        "activities": acts if isinstance(acts, dict) else {},
        "movies_count": movies_cnt, "shows_count": shows_cnt,
        "movie_imdb": sorted(movie_imdb), "movie_tmdb": sorted(movie_tmdb),
        "show_watched": show_watched, "season_watched": season_watched,
        "episodes": sorted(episodes_set), "shows_progress": shows_progress, "playback": pb_map,
    })
    with _LAST_CHECK_LOCK:
        _LAST_ACTIVITY_CHECK_TS = now_ts
    with _ALIAS_MAP_LOCK:
        _ALIAS_MAP_MEM.clear()
    with _TRAKT_PAGE_CACHE_LOCK:
        _TRAKT_PAGE_CACHE.clear()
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
            if fcntl is not None:
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX)
            db_done = load_trakt_db_disk(force_reload=True)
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
    global _LAST_ACTIVITY_CHECK_TS
    if not get_trakt_access_token(cfg, notify_missing=notify_result):
        return False
    db = load_trakt_db_disk()
    now = time.time()
    has_data = bool(db.get("movie_imdb") or db.get("movie_tmdb") or db.get("show_watched") or float(db.get("last_check_ts") or 0.0) > 0)
    if force_full or not has_data or (now - float(db.get("last_full_sync_ts") or db.get("last_check_ts") or 0.0)) >= TRAKT_FULL_SYNC_SECONDS:
        return sync_trakt_database(cfg, show_progress=show_progress, notify_result=notify_result)[0]
    if (now - float(db.get("last_check_ts") or 0.0)) < TRAKT_AUTO_CHECK_SECONDS:
        return True

    with _LAST_CHECK_LOCK:
        now_locked = time.time()
        if (now_locked - _LAST_ACTIVITY_CHECK_TS) < TRAKT_ACTIVITY_COOLDOWN_SEC:
            return True
        _LAST_ACTIVITY_CHECK_TS = now_locked

    acts = trakt_request("GET", "/sync/last_activities", cfg, auth_required=True, notify_missing=False, timeout_sec=5.0)
    db_disk = load_trakt_db_disk(force_reload=True)
    if isinstance(acts, dict) and acts != (db_disk.get("activities") or {}):
        db_disk["last_check_ts"] = now_locked
        save_trakt_db_disk(db_disk)
        return sync_trakt_database(cfg, show_progress=show_progress, notify_result=notify_result)[0]
    with _TRAKT_DB_LOCK:
        db_disk["last_check_ts"] = now_locked
        if isinstance(_TRAKT_DB_MEM, dict):
            _TRAKT_DB_MEM["last_check_ts"] = now_locked
    flush_pending_trakt_queue(cfg)
    return True


def _get_trakt_show_progress_detail(db, media_id="", imdb_id="", tmdb_id="", title=""):
    sp = ((db or {}).get("shows_progress") or {})
    for k in _resolve_trakt_alias_keys(db, media_id, imdb_id, tmdb_id, title, allow_remote_bridge=False):
        if isinstance(sp.get(k), dict):
            rec = sp[k]
            return {
                "completed": int(rec.get("completed") or 0),
                "aired": int(rec.get("aired") or 0),
                "seasons_watched": {_parse_int_safe(sk, 0): int(sv or 0) for sk, sv in (rec.get("seasons_watched") or {}).items() if _parse_int_safe(sk, 0) > 0},
                "episodes": set(rec.get("episodes") or []),
            }
    return {"completed": 0, "aired": 0, "seasons_watched": {}, "episodes": set()}


def get_trakt_watched_sets(cfg, refresh_if_stale=False):
    if refresh_if_stale:
        ensure_trakt_db_fresh(cfg, False, False, False)
    db = load_trakt_db_disk()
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


def _compute_show_watched_count_impl(cfg, media_id="", imdb_id="", tmdb_id="", title="", watched_sets=None, db_obj=None):
    watched = watched_sets if isinstance(watched_sets, dict) else get_trakt_watched_sets(cfg, False)
    db = db_obj if isinstance(db_obj, dict) else load_trakt_db_disk()
    keys = _resolve_trakt_alias_keys(db, media_id, imdb_id, tmdb_id, title, allow_remote_bridge=False)
    best_w = max([int(watched["show_watched"].get(k) or 0) for k in keys] + [_count_episodes_from_sets_for_show(watched["episodes"], keys, 0)])
    if best_w > 0:
        return best_w
    detail = _get_trakt_show_progress_detail(db, media_id, imdb_id, tmdb_id, title)
    return max(int(detail.get("completed") or 0), len(detail.get("episodes") or set()))


def get_show_watched_count(cfg, media_id="", imdb_id="", tmdb_id="", title="", watched_sets=None, db_obj=None):
    keys = tuple(_build_show_lookup_keys(media_id, imdb_id, tmdb_id, title))
    if not keys:
        return 0
    mtime = _get_file_mtime_safe(TRAKT_DB_PATH)
    graph_mtime = _get_file_mtime_safe(_ID_GRAPH_PATH) if _HAS_ID_GRAPH else 0.0
    db_id = id(db_obj) if isinstance(db_obj, dict) else 0
    cache_key = (keys, mtime, graph_mtime, db_id)
    now = time.time()
    with _SHOW_WATCHED_MEM_LOCK:
        entry = _SHOW_WATCHED_MEM_CACHE.get(cache_key)
        if entry is not None and (now - entry[0]) < _SHOW_WATCHED_MEM_TTL:
            return entry[1]
    val = _compute_show_watched_count_impl(cfg, media_id, imdb_id, tmdb_id, title, watched_sets, db_obj)
    with _SHOW_WATCHED_MEM_LOCK:
        if len(_SHOW_WATCHED_MEM_CACHE) > 2048:
            expired = [k for k, v in _SHOW_WATCHED_MEM_CACHE.items() if (now - v[0]) >= _SHOW_WATCHED_MEM_TTL]
            for k in expired:
                _SHOW_WATCHED_MEM_CACHE.pop(k, None)
        _SHOW_WATCHED_MEM_CACHE[cache_key] = (now, val)
    return val


def get_season_watched_count(cfg, media_id="", imdb_id="", tmdb_id="", title="", season=0, watched_sets=None, db_obj=None):
    s_num = int(season or 0)
    if s_num <= 0:
        return 0
    watched = watched_sets if isinstance(watched_sets, dict) else get_trakt_watched_sets(cfg, False)
    db = db_obj if isinstance(db_obj, dict) else load_trakt_db_disk()
    keys = _resolve_trakt_alias_keys(db, media_id, imdb_id, tmdb_id, title, allow_remote_bridge=False)
    best_cnt = max([int(watched["season_watched"].get(f"{k}:{s_num}") or 0) for k in keys] + [_count_episodes_from_sets_for_show(watched["episodes"], keys, s_num)])
    if best_cnt > 0:
        return best_cnt
    detail = _get_trakt_show_progress_detail(db, media_id, imdb_id, tmdb_id, title)
    return max(int((detail.get("seasons_watched") or {}).get(s_num) or 0), sum(1 for ep_k in (detail.get("episodes") or set()) if str(ep_k).startswith(f"{s_num}:")))


def is_item_watched_in_trakt(cfg, media_id="", imdb_id="", tmdb_id="", title="", is_series=False, season=0, episode=0, total_episodes=0, watched_sets=None, db_obj=None):
    watched = watched_sets if isinstance(watched_sets, dict) else get_trakt_watched_sets(cfg, False)
    clean_imdb, clean_tmdb, _ = _extract_alias_ids(media_id, imdb_id, tmdb_id)
    if not is_series:
        return bool((clean_imdb and clean_imdb in watched["movie_imdb"]) or (clean_tmdb and clean_tmdb in watched["movie_tmdb"]))
    s_num, e_num = int(season or 0), int(episode or 0)
    db = db_obj if isinstance(db_obj, dict) else load_trakt_db_disk()
    keys = _resolve_trakt_alias_keys(db, media_id, imdb_id, tmdb_id, title, allow_remote_bridge=False)
    if s_num > 0 and e_num > 0:
        return any(f"{k}:{s_num}:{e_num}" in watched["episodes"] for k in keys) or (f"{s_num}:{e_num}" in (_get_trakt_show_progress_detail(db, media_id, imdb_id, tmdb_id, title).get("episodes") or set()))
    tot = int(total_episodes or 0)
    return (get_season_watched_count(cfg, media_id, imdb_id, tmdb_id, title, s_num, watched, db) >= tot > 0) if s_num > 0 else (get_show_watched_count(cfg, media_id, imdb_id, tmdb_id, title, watched, db) >= tot > 0)


def get_trakt_playback_map(cfg, refresh_if_stale=False):
    if refresh_if_stale:
        ensure_trakt_db_fresh(cfg, False, False, False)
    return (load_trakt_db_disk().get("playback") or {})


def has_any_show_playback_progress(pb_map, imdb_id="", tmdb_id="", media_id=""):
    clean_imdb, clean_tmdb, _ = _extract_alias_ids(media_id, imdb_id, tmdb_id)
    prefixes = ([f"{clean_imdb}:"] if clean_imdb else []) + ([f"tmdb:{clean_tmdb}:"] if clean_tmdb else [])
    max_pct = TRAKT_WATCH_THRESHOLD * 100.0
    if prefixes and any(isinstance(rec, dict) and TRAKT_PROGRESS_MIN_THRESHOLD <= float(rec.get("progress") or 0.0) <= max_pct and any(str(k).startswith(p) for p in prefixes) for k, rec in (pb_map or {}).items()):
        return True
    if clean_tmdb and not clean_imdb:
        ri = get_bridged_imdb_for_tmdb(clean_tmdb, True) if _HAS_ID_GRAPH else ""
        if not ri:
            ri, _, _ = resolve_metadata_from_tmdb_id(clean_tmdb, True)
            if ri and _HAS_ID_GRAPH:
                record_bridge(str(ri).strip(), clean_tmdb, "", True)
        if ri and str(ri).startswith("tt"):
            p_imdb = f"{str(ri).strip()}:"
            return any(isinstance(rec, dict) and TRAKT_PROGRESS_MIN_THRESHOLD <= float(rec.get("progress") or 0.0) <= max_pct and str(k).startswith(p_imdb) for k, rec in (pb_map or {}).items())
    return False


def get_trakt_resume_info(cfg, media_id="", imdb_id="", tmdb_id="", is_series=False, season=0, episode=0, duration_sec=0, pb_map_override=None):
    pb_map = pb_map_override if isinstance(pb_map_override, dict) else get_trakt_playback_map(cfg, False)
    clean_imdb, clean_tmdb, _ = _extract_alias_ids(media_id, imdb_id, tmdb_id)
    if is_series and int(season or 0) > 0 and int(episode or 0) > 0:
        sn, en = int(season), int(episode)
        keys = ([f"{clean_imdb}:{sn}:{en}"] if clean_imdb else []) + ([f"tmdb:{clean_tmdb}:{sn}:{en}"] if clean_tmdb else [])
        if clean_tmdb and not clean_imdb:
            ri = get_bridged_imdb_for_tmdb(clean_tmdb, True) if _HAS_ID_GRAPH else ""
            if not ri:
                ri, _, _ = resolve_metadata_from_tmdb_id(clean_tmdb, True)
                if ri and _HAS_ID_GRAPH:
                    record_bridge(str(ri).strip(), clean_tmdb, "", True)
            if ri and str(ri).startswith("tt"):
                keys.append(f"{str(ri).strip()}:{sn}:{en}")
    else:
        keys = ([clean_imdb] if clean_imdb else []) + ([f"tmdb:{clean_tmdb}"] if clean_tmdb else [])
    max_pct = TRAKT_WATCH_THRESHOLD * 100.0
    stale_keys, matched = [], None
    for k in keys:
        rec = pb_map.get(k)
        if isinstance(rec, dict):
            pct = float(rec.get("progress") or 0.0)
            if pct > max_pct or pct < TRAKT_PROGRESS_MIN_THRESHOLD:
                stale_keys.append(k)
            elif TRAKT_PROGRESS_MIN_THRESHOLD <= pct <= max_pct and matched is None:
                eff_total = float(duration_sec or 5400)
                matched = {"progress": pct, "resume_sec": (pct / 100.0) * eff_total, "total_sec": eff_total, "playback_id": rec.get("playback_id")}
    if stale_keys:
        db = load_trakt_db_disk(force_reload=True)
        pb_disk = dict(db.get("playback") or {})
        for sk in stale_keys:
            pb_disk.pop(sk, None)
        db["playback"] = pb_disk
        save_trakt_db_disk(db)
    return matched


def parse_media_identifiers(media_id="", media_type="movie", title="", season="", episode=""):
    clean_id, mtype = _clean_val(media_id), str(media_type or "movie").strip().lower()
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
    return {
        "is_series": (mtype in ("series", "tv", "show", "season", "episode", "anime.series")) or (s_num > 0),
        "ids": ids,
        "title": re.sub(r"\s*\(\d+x\d+.*\)$", "", str(title or "")).strip(),
        "season": s_num,
        "episode": e_num,
    }


def _resolve_ids_for_trakt(info, media_id="", title=""):
    ids, clean_title = dict(info.get("ids") or {}), str(info.get("title") or title or "").strip()
    if not ids:
        return ids, clean_title
    is_ser = bool(info.get("is_series"))
    if "tmdb" not in ids and ids.get("imdb"):
        rt = resolve_tmdb_id_from_imdb(ids["imdb"], is_ser)
        if rt and re.sub(r"\D", "", str(rt)):
            ids["tmdb"] = int(re.sub(r"\D", "", str(rt)))
            if _HAS_ID_GRAPH:
                record_bridge(ids["imdb"], str(ids["tmdb"]), clean_title, is_ser)
    elif "imdb" not in ids and ids.get("tmdb"):
        ri = get_bridged_imdb_for_tmdb(ids["tmdb"], is_ser) if _HAS_ID_GRAPH else ""
        if not ri:
            ri, rt_title, _ = resolve_metadata_from_tmdb_id(ids["tmdb"], is_ser)
            clean_title = clean_title or rt_title
        if ri and str(ri).startswith("tt"):
            ids["imdb"] = str(ri).strip()
            if _HAS_ID_GRAPH:
                record_bridge(ids["imdb"], str(ids["tmdb"]), clean_title, is_ser)
    return ids, clean_title


def _build_scrobble_payload(info, ids, pct):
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
        ids, _ = _resolve_ids_for_trakt(info, media_id, title)
        pct_val = max(0.0, min(100.0, round(float(progress_pct or 0.0), 2)))
        body = _build_scrobble_payload(info, ids, pct_val) if ids else None
        if not body:
            return False
        res, _ = trakt_request_with_headers("POST", f"/scrobble/{act}", cfg, payload=body, auth_required=True, notify_missing=False, timeout_sec=4.0)
        if res is None and act == "stop" and _HAS_ID_GRAPH:
            enqueue_pending_trakt_op({"endpoint": "/scrobble/stop", "payload": body})
        return res is not None

    if background:
        threading.Thread(target=_run, daemon=True).start()
        return True
    return _run()


def clear_trakt_playback_if_present(cfg, media_id="", imdb_id="", tmdb_id="", is_series=False, season=0, episode=0, delete_remote=False, title=""):
    db = load_trakt_db_disk(force_reload=True)
    pb = dict(db.get("playback") or {})
    clean_imdb, clean_tmdb, _ = _extract_alias_ids(media_id, imdb_id, tmdb_id)
    s_num, e_num = _parse_int_safe(season, 0), _parse_int_safe(episode, 0)
    candidate_keys = (([f"{clean_imdb}:{s_num}:{e_num}"] if clean_imdb else []) + ([f"tmdb:{clean_tmdb}:{s_num}:{e_num}"] if clean_tmdb else [])) if (is_series and s_num > 0 and e_num > 0) else (([clean_imdb] if clean_imdb else []) + ([f"tmdb:{clean_tmdb}"] if clean_tmdb else []))
    pb_ids_to_delete = {str(pb.pop(ck)["playback_id"]).strip() for ck in candidate_keys if isinstance(pb.get(ck), dict) and pb[ck].get("playback_id") not in (None, "")}
    db["playback"], db["last_check_ts"] = pb, time.time()
    save_trakt_db_disk(db)
    if delete_remote:
        target_title_key = _normalize_title_key(title)
        for entry in (trakt_request("GET", "/sync/playback", cfg, auth_required=True, notify_missing=False, timeout_sec=5.0) or []):
            if not isinstance(entry, dict) or entry.get("id") in (None, ""):
                continue
            etype = str(entry.get("type") or "movie").strip().lower()
            if is_series and etype == "episode":
                ep, ids = entry.get("episode") or {}, (entry.get("show") or {}).get("ids") or {}
                if _parse_int_safe(ep.get("season"), 0) == s_num and _parse_int_safe(ep.get("number"), 0) == e_num and ((clean_imdb and ids.get("imdb") == clean_imdb) or (clean_tmdb and re.sub(r"\D", "", str(ids.get("tmdb") or "")) == clean_tmdb)):
                    pb_ids_to_delete.add(str(entry["id"]).strip())
            elif (not is_series) and etype != "episode":
                mv, ids = entry.get("movie") or {}, (entry.get("movie") or {}).get("ids") or {}
                if (clean_imdb and ids.get("imdb") == clean_imdb) or (clean_tmdb and re.sub(r"\D", "", str(ids.get("tmdb") or "")) == clean_tmdb) or (target_title_key and _normalize_title_key(mv.get("title") or "") == target_title_key):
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
    clear_trakt_playback_if_present(cfg, media_id, str(ids.get("imdb") or ""), str(ids.get("tmdb") or ""), bool(info.get("is_series")), info.get("season") or season, info.get("episode") or episode, True, clean_title or title)
    invalidate_trakt_db_mem()
    trigger_kodi_widgets_refresh(delay_ms=400, allow_container_refresh=True)
    if not silent:
        notify(ADDON_NAME, f"Progreso restablecido: {clean_title or title or media_id}", xbmcgui.NOTIFICATION_INFO)
    return True


def _get_cached_aired_episodes_for_show(ids, title="", season_filter=0):
    from .providers import load_series_meta_cache
    imdb, tmdb, t_key = str((ids or {}).get("imdb") or "").strip(), re.sub(r"\D", "", str((ids or {}).get("tmdb") or "")), _normalize_title_key(title)
    cache = load_series_meta_cache()
    matched_meta = next((e["meta"] for e in cache.values() if isinstance(e, dict) and isinstance(e.get("meta"), dict) and ((imdb and extract_imdb_id(e["meta"]) == imdb) or (tmdb and extract_tmdb_id(e["meta"]) == tmdb) or (t_key and _normalize_title_key(e["meta"].get("name") or e["meta"].get("title") or "") == t_key))), None)
    if not isinstance(matched_meta, dict):
        return {}
    by_season = {}
    for v in (matched_meta.get("videos") or []):
        if isinstance(v, dict):
            sn, en = _parse_int_safe(v.get("season"), 0), _parse_int_safe(v.get("episode"), 0)
            if sn > 0 and en > 0 and (season_filter <= 0 or sn == season_filter):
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
    db = load_trakt_db_disk(force_reload=True)
    imdb, tmdb = str(ids.get("imdb") or "").strip(), re.sub(r"\D", "", str(ids.get("tmdb") or ""))
    if not info["is_series"]:
        m_imdb, m_tmdb = set(db.get("movie_imdb") or []), set(db.get("movie_tmdb") or [])
        for s_set, val in ((m_imdb, imdb), (m_tmdb, tmdb)):
            if val:
                s_set.add(val) if mark_watched else s_set.discard(val)
        db["movie_imdb"], db["movie_tmdb"], db["movies_count"] = sorted(m_imdb), sorted(m_tmdb), max(len(m_imdb), len(m_tmdb))
    else:
        keys = _build_show_lookup_keys(media_id, imdb, tmdb, title)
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
                else:
                    sw.pop(k, None)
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
        else:
            for k in keys:
                if mark_watched:
                    sw[k] = max(int(sw.get(k) or 0), 1)
                else:
                    sw.pop(k, None)
                    sp.pop(k, None)
        db["episodes"], db["show_watched"], db["season_watched"], db["shows_progress"] = sorted(eps_set), sw, sew, sp
    db["last_check_ts"] = time.time()
    save_trakt_db_disk(db)


def send_trakt_watched_state(cfg, mark_watched=True, media_id="", media_type="movie", title="", season="", episode="", silent=False):
    info = parse_media_identifiers(media_id, media_type, title, season, episode)
    ids, clean_title = _resolve_ids_for_trakt(info, media_id, title)
    aired_by_season = _get_cached_aired_episodes_for_show(ids, clean_title or title, info["season"]) if (info["is_series"] and info["episode"] <= 0) else None
    payload = build_trakt_sync_payload(media_id, media_type, title, season, episode, aired_by_season)
    if not payload:
        if not silent:
            notify(ADDON_NAME, "Sin ID válido para Trakt", xbmcgui.NOTIFICATION_WARNING)
        return False
    endpoint = "/sync/history" if mark_watched else "/sync/history/remove"
    res = trakt_request("POST", endpoint, cfg, payload=payload, auth_required=True, notify_missing=not silent)
    if res is None and _HAS_ID_GRAPH:
        enqueue_pending_trakt_op({"endpoint": endpoint, "payload": payload})
    _update_local_db_after_watched(mark_watched, media_id, media_type, title, season, episode, aired_by_season)
    clear_trakt_playback_if_present(cfg, media_id, str(ids.get("imdb") or ""), str(ids.get("tmdb") or ""), bool(info.get("is_series")), season, episode, True, clean_title or title)
    _mirror_watched_to_kodi_library(mark_watched, str(ids.get("imdb") or ""), str(ids.get("tmdb") or ""), clean_title or title, bool(info.get("is_series")), info["season"], info["episode"])
    if res is not None and info["is_series"] and info["episode"] <= 0:
        lookup_id = str(ids.get("imdb") or "").strip() or (f"tmdb:{ids['tmdb']}" if ids.get("tmdb") else "") or str(ids.get("trakt") or "")
        if lookup_id:
            p_res = _fetch_single_show_progress_remote(cfg, lookup_id)
            if isinstance(p_res, dict):
                db_ref = load_trakt_db_disk(force_reload=True)
                _apply_single_show_progress_to_db(db_ref, _build_show_lookup_keys(media_id, str(ids.get("imdb") or ""), str(ids.get("tmdb") or ""), clean_title or title), p_res)
                save_trakt_db_disk(db_ref)
    invalidate_trakt_db_mem()
    trigger_kodi_widgets_refresh(delay_ms=400, allow_container_refresh=True)
    if res is not None or not mark_watched or _HAS_ID_GRAPH:
        if not silent:
            s_num, e_num = _parse_int_safe(season, 0), _parse_int_safe(episode, 0)
            base_lbl = title or media_id
            label = f"{base_lbl} ({s_num}x{e_num:02d})" if (s_num > 0 and e_num > 0) else (f"{base_lbl} · Temporada {s_num}" if s_num > 0 else base_lbl)
            msg = f"Marcado como visto en Trakt: {label}" if mark_watched else f"Quitado de vistos en Trakt: {label}"
            if res is None:
                msg = f"Guardado local (pendiente Trakt): {label}"
            notify(ADDON_NAME, msg, xbmcgui.NOTIFICATION_INFO)
        return True
    if not silent:
        notify(ADDON_NAME, "No se pudo sincronizar con Trakt", xbmcgui.NOTIFICATION_ERROR)
    return False


def authorize_trakt_dialog(cfg):
    client_id, client_secret = get_effective_trakt_client_id(cfg), str((cfg or {}).get("trakt_client_secret") or "").strip()
    try:
        resp = get_http_session().post(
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
        return False
    device_code, user_code = str(code_data.get("device_code") or "").strip(), str(code_data.get("user_code") or "").strip()
    verification_url = str(code_data.get("verification_url") or "https://trakt.tv/activate").strip()
    interval, expires_in = max(2, int(code_data.get("interval") or 5)), int(code_data.get("expires_in") or 300)
    if not device_code or not user_code:
        return False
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
            tok_resp = get_http_session().post(
                f"{TRAKT_API_URL}/oauth/device/token",
                json=body,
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
            invalidate_trakt_db_mem()
            trigger_kodi_widgets_refresh(delay_ms=300, allow_container_refresh=False)
        return True
    notify(ADDON_NAME, "Autorización de Trakt cancelada o caducada", xbmcgui.NOTIFICATION_WARNING)
    return False


def monitor_playback_for_trakt(cfg, media_id="", media_type="movie", title="", season="", episode="", resume_start_sec=0.0, on_completed_next_episode=None):
    global _MONITOR_GEN
    with _MONITOR_LOCK:
        _MONITOR_GEN += 1
        my_gen = _MONITOR_GEN

    def _is_superseded():
        with _MONITOR_LOCK:
            return my_gen != _MONITOR_GEN

    def _worker():
        xbmc.sleep(1500)
        if _is_superseded():
            return
        player = xbmc.Player()
        saw_playback, active_seconds, start_sent = False, 0, False
        last_progress, max_progress = None, 0.0
        clean_show_title = re.sub(r"\s*\(\d+x\d+.*\)$", "", str(title or "")).strip() or title
        for _ in range(14400):
            if _is_superseded():
                return
            if not player.isPlayingVideo():
                if saw_playback:
                    break
                xbmc.sleep(400)
                continue
            saw_playback = True
            active_seconds += 1
            try:
                total_time = float(player.getTotalTime() or 0.0)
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

        if _is_superseded():
            return
        final_ratio = float(last_progress or 0.0)
        final_pct = final_ratio * 100.0
        max_pct = max_progress * 100.0
        info = parse_media_identifiers(media_id, media_type, clean_show_title, season, episode)
        ids, clean_title = _resolve_ids_for_trakt(info, media_id, clean_show_title)
        if max_pct > 98.0 or final_pct > 98.0:
            if start_sent:
                send_trakt_scrobble_action("stop", cfg, 100.0, media_id, media_type, clean_show_title, season, episode, False)
            clear_trakt_playback_if_present(
                cfg, media_id, str(ids.get("imdb") or ""), str(ids.get("tmdb") or ""),
                bool(info.get("is_series")), season, episode, True, clean_title or clean_show_title,
            )
            ok = send_trakt_watched_state(cfg, True, media_id, media_type, clean_show_title, season, episode, silent=True)
            load_trakt_db_disk(force_reload=True)
            if callable(on_completed_next_episode):
                on_completed_next_episode()
            elif ok:
                invalidate_trakt_db_mem()
                trigger_kodi_widgets_refresh(delay_ms=1100, allow_container_refresh=False)
        elif TRAKT_PROGRESS_MIN_THRESHOLD <= final_pct <= 98.0:
            if start_sent:
                send_trakt_scrobble_action("stop", cfg, min(98.0, max(TRAKT_PROGRESS_MIN_THRESHOLD, final_pct)), media_id, media_type, clean_show_title, season, episode, False)
            xbmc.sleep(1200)
            if refresh_trakt_playback_only(cfg):
                invalidate_trakt_db_mem()
                trigger_kodi_widgets_refresh(delay_ms=600, allow_container_refresh=False)
        else:
            if start_sent:
                send_trakt_scrobble_action("stop", cfg, 0.0, media_id, media_type, clean_show_title, season, episode, False)
            clear_trakt_playback_if_present(
                cfg, media_id, str(ids.get("imdb") or ""), str(ids.get("tmdb") or ""),
                bool(info.get("is_series")), season, episode, True, clean_title or clean_show_title,
            )
            invalidate_trakt_db_mem()
            trigger_kodi_widgets_refresh(delay_ms=600, allow_container_refresh=False)

    threading.Thread(target=_worker, daemon=True).start()