import json
import os
import re
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
import xbmc
from .storage import (
    MANIFEST_CACHE_PATH, MANIFEST_CACHE_TTL, REBORN_SEARCH_IDS,
    SERIES_META_CACHE_PATH, SERIES_META_CACHE_TTL, STREAM_EMPTY_TTL,
    STREAM_FOUND_TTL, STREAMS_CACHE_PATH, TIMEOUT, atomic_write_json,
    diag, get_http_session, http_get_with_provider_health, log,
    save_provider_health,
)
from .tmdb_meta import (
    extract_imdb_id, extract_tmdb_id, resolve_tmdb_id_from_imdb,
)

try:
    from .id_graph import record_bridge as _record_id_bridge
    _HAS_ID_GRAPH = True
except Exception:
    _record_id_bridge = None
    _HAS_ID_GRAPH = False

_SERIES_META_CACHE_MEM = None
_SERIES_META_CACHE_LOCK = threading.Lock()
_STREAMS_CACHE_MEM = None
_STREAMS_CACHE_LOCK = threading.Lock()


def _safe_record_bridge(imdb_id="", tmdb_id="", title="", is_series=False):
    if not _HAS_ID_GRAPH or not callable(_record_id_bridge):
        return
    try:
        _record_id_bridge(imdb_id=imdb_id, tmdb_id=tmdb_id, title=title, is_series=is_series)
    except Exception:
        pass


def clean_val(val):
    s = urllib.parse.unquote(str(val or "")).strip()
    if not s or "{" in s or "}" in s or s.lower() in ("none", "null"):
        return ""
    return s


def normalize_section_type(raw_type):
    t = str(raw_type or "movie").strip().lower()
    return "series" if t in ("series", "tv", "show", "episode", "anime.series") else "movie"


def normalize_title_key(raw_title):
    s = re.sub(r"\s*\(\d{4}\)\s*$", "", str(raw_title or "")).strip().lower()
    return re.sub(r"[^a-z0-9áéíóúüñ]+", "", s)


def parse_int_safe(val, default=-1):
    if val is None or isinstance(val, bool):
        return default
    if isinstance(val, (int, float)):
        return int(val)
    m = re.match(r"^(-?\d+)(?:\.\d+)?$", str(val).strip())
    return int(m.group(1)) if m else default


def parse_iso_date(date_str):
    from datetime import datetime
    ds = str(date_str or "").strip()
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", ds[:10])
    if not m:
        return None
    try:
        return datetime(int(m.group(1)), int(m.group(2)), int(m.group(3))).date()
    except Exception:
        return None


def is_aired_date(date_str, require_valid_date=False):
    from datetime import datetime
    dt = parse_iso_date(date_str)
    if dt is None:
        return not require_valid_date
    return dt <= datetime.now().date()


def sanitize_plot_text(raw_plot):
    txt = str(raw_plot or "").strip()
    if not txt:
        return ""
    txt = re.sub(r"^\s*\d+\s*h\s*\d*\s*m(?:in)?\s*[·|•-]*\s*", "", txt, flags=re.IGNORECASE)
    return re.sub(r"^\s*\d+\s*min(?:utos)?\s*[·|•-]*\s*", "", txt, flags=re.IGNORECASE).strip()


def clear_manifest_cache():
    try:
        if os.path.exists(MANIFEST_CACHE_PATH):
            os.remove(MANIFEST_CACHE_PATH)
    except Exception:
        pass
    save_provider_health({})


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
    atomic_write_json(MANIFEST_CACHE_PATH, store if isinstance(store, dict) else {})


def fetch_manifest(manifest_url, cache_key="pelis", force_refresh=False):
    clean_url = str(manifest_url or "").strip()
    if not clean_url:
        return {}, False
    store = load_cache_store()
    entry = store.get(cache_key) if isinstance(store.get(cache_key), dict) else {}
    if not force_refresh and entry.get("url") == clean_url and (time.time() - float(entry.get("ts") or 0)) < MANIFEST_CACHE_TTL and isinstance(entry.get("manifest"), dict):
        return entry["manifest"], True
    try:
        resp, skipped_cd = http_get_with_provider_health(clean_url, cache_key, TIMEOUT, force_refresh)
        if skipped_cd or resp is None:
            return entry.get("manifest") if isinstance(entry.get("manifest"), dict) else {}, False
        manifest_data = resp.json()
        if isinstance(manifest_data, dict):
            store[cache_key] = {"url": clean_url, "ts": time.time(), "manifest": manifest_data}
            save_cache_store(store)
            return manifest_data, True
    except Exception as exc:
        log(f"Error descargando manifest ({cache_key}) '{clean_url}': {exc}", xbmc.LOGERROR)
    return entry.get("manifest") if isinstance(entry.get("manifest"), dict) else {}, False


def get_source_manifest_url(cfg, source):
    return cfg["reborn_manifest_url"] if (source == "reborn" and cfg.get("reborn_manifest_url")) else cfg["manifest_url"]


def get_source_manifest(cfg, source):
    if source == "reborn" and cfg.get("reborn_manifest_url"):
        return fetch_manifest(cfg["reborn_manifest_url"], "reborn")[0]
    return fetch_manifest(cfg["manifest_url"], "pelis")[0]


def get_base_addon_url(manifest_url):
    clean = str(manifest_url or "").strip()
    return clean[:-len("/manifest.json")] if clean.endswith("/manifest.json") else clean.rstrip("/")


def build_catalog_url(manifest_url, media_type, catalog_id, extra_args=None):
    base = get_base_addon_url(manifest_url)
    enc_type, enc_id = urllib.parse.quote(str(media_type), safe=""), urllib.parse.quote(str(catalog_id), safe="")
    parts = [f"{urllib.parse.quote(str(k), safe='')}={urllib.parse.quote(str(v), safe='')}" for k, v in (extra_args or {}).items() if v is not None and str(v) != ""]
    return f"{base}/catalog/{enc_type}/{enc_id}/{'&'.join(parts)}.json" if parts else f"{base}/catalog/{enc_type}/{enc_id}.json"


def build_meta_url(manifest_url, media_type, media_id):
    return f"{get_base_addon_url(manifest_url)}/meta/{urllib.parse.quote(str(media_type), safe='')}/{urllib.parse.quote(str(media_id), safe=':')}.json"


def build_stream_url(manifest_url, media_type, media_id):
    return f"{get_base_addon_url(manifest_url)}/stream/{urllib.parse.quote(str(media_type), safe='')}/{urllib.parse.quote(str(media_id), safe=':')}.json"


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
        _SERIES_META_CACHE_MEM = cache_dict if isinstance(cache_dict, dict) else {}
        atomic_write_json(SERIES_META_CACHE_PATH, _SERIES_META_CACHE_MEM)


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
        _STREAMS_CACHE_MEM = cache_dict if isinstance(cache_dict, dict) else {}
        atomic_write_json(STREAMS_CACHE_PATH, _STREAMS_CACHE_MEM)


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


def bridge_foreign_id_to_pelis(cfg, media_id, meta_type="movie", title=""):
    from .storage import TMDB_PUBLIC_API_KEY
    clean_id = clean_val(media_id)
    if clean_id.startswith(("tt", "tmdb:")):
        return clean_id
    parts = clean_id.split(":")
    base_prefix_id, suffix = ":".join(parts[:2]) if len(parts) >= 2 else clean_id, (":" + ":".join(parts[2:]) if len(parts) > 2 else "")
    is_ser = bool(suffix or meta_type in ("series", "tv", "anime.series"))
    if clean_id.startswith("reborn:") and cfg.get("reborn_manifest_url"):
        try:
            resp, skipped_cd = http_get_with_provider_health(build_meta_url(cfg["reborn_manifest_url"], meta_type or "movie", base_prefix_id), "reborn", 10)
            if not skipped_cd and resp is not None and resp.ok:
                meta_obj = (resp.json() or {}).get("meta") or {}
                bridged = extract_pelis_compatible_id(meta_obj, "")
                if bridged.startswith(("tt", "tmdb:")):
                    imdb_v = extract_imdb_id(meta_obj)
                    tmdb_v = extract_tmdb_id(meta_obj)
                    if imdb_v and tmdb_v:
                        _safe_record_bridge(imdb_v, tmdb_v, str(meta_obj.get("name") or title or ""), is_ser)
                    return f"{bridged}{suffix}"
        except Exception:
            pass
    if title:
        try:
            clean_title = re.sub(r"\s*\(\d+x\d+.*\)$", "", title).strip()
            resp = get_http_session().get(
                f"https://api.themoviedb.org/3/search/{'tv' if is_ser else 'movie'}",
                params={"api_key": TMDB_PUBLIC_API_KEY, "query": clean_title, "language": "es-ES"},
                timeout=10,
            )
            if resp.ok and (resp.json().get("results") or []):
                tmdb_hit = str(resp.json()["results"][0]["id"])
                return f"tmdb:{tmdb_hit}{suffix}"
        except Exception:
            pass
    return clean_id


def _fetch_tmdb_tv_videos(tmdb_num):
    from .storage import TMDB_PUBLIC_API_KEY
    clean_t = re.sub(r"\D", "", str(tmdb_num or ""))
    if not clean_t:
        return []
    videos = []
    try:
        r_show = get_http_session().get(f"https://api.themoviedb.org/3/tv/{clean_t}", params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES"}, timeout=5)
        if not r_show.ok:
            return []
        s_nums = [parse_int_safe(s.get("season_number"), -1) for s in (r_show.json().get("seasons") or []) if isinstance(s, dict) and parse_int_safe(s.get("season_number"), -1) >= 0 and is_aired_date(str(s.get("air_date") or "").strip(), True)]

        def _fetch_season(sn):
            out = []
            try:
                r_ep = get_http_session().get(f"https://api.themoviedb.org/3/tv/{clean_t}/season/{sn}", params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES"}, timeout=5)
                if r_ep.ok:
                    for e in (r_ep.json().get("episodes") or []):
                        if isinstance(e, dict) and parse_int_safe(e.get("episode_number"), 0) > 0 and is_aired_date(str(e.get("air_date") or "").strip(), True):
                            out.append({
                                "season": sn,
                                "episode": parse_int_safe(e.get("episode_number"), 0),
                                "title": e.get("name") or f"Episodio {e.get('episode_number')}",
                                "overview": e.get("overview") or "",
                                "thumbnail": f"https://image.tmdb.org/t/p/w500{e['still_path']}" if e.get("still_path") else "",
                                "runtime": e.get("runtime") or "",
                                "released": str(e.get("air_date") or "").strip(),
                                "rating": round(float(e.get("vote_average") or 0.0), 1),
                            })
            except Exception:
                pass
            return out

        if s_nums:
            with ThreadPoolExecutor(max_workers=min(8, len(s_nums))) as pool:
                for res_list in pool.map(_fetch_season, s_nums):
                    videos.extend(res_list)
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
            base.update({k: v for k, v in pv.items() if v not in (None, "")})
            merged_by_key[key] = base
    return list(merged_by_key.values())


def fetch_series_meta(cfg, series_id, source="pelis", meta_type="series", series_title=""):
    clean_sid = clean_val(series_id)
    if not clean_sid:
        return {}
    t0, cache_key, now_ts = time.time(), f"{source}:{meta_type}:{clean_sid}", time.time()
    meta_cache = load_series_meta_cache()
    cached_entry = meta_cache.get(cache_key)
    if isinstance(cached_entry, dict) and isinstance(cached_entry.get("meta"), dict) and (now_ts - float(cached_entry.get("ts") or 0.0)) < SERIES_META_CACHE_TTL:
        c_meta = cached_entry["meta"]
        c_tmdb = extract_tmdb_id(c_meta) or (clean_sid.split(":", 1)[1] if clean_sid.startswith("tmdb:") else "")
        c_imdb = extract_imdb_id(c_meta) or (clean_sid.split(":", 1)[0] if clean_sid.startswith("tt") else "")
        if c_imdb and c_tmdb:
            _safe_record_bridge(c_imdb, c_tmdb, str(c_meta.get("name") or series_title or ""), True)
        return c_meta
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
        try:
            resp, skipped_cd = http_get_with_provider_health(meta_url, s_key, 6.0)
            if not skipped_cd and resp is not None and resp.ok:
                meta_obj = (resp.json() or {}).get("meta")
                if isinstance(meta_obj, dict):
                    fallback_meta = fallback_meta or meta_obj
                    vids = meta_obj.get("videos") if isinstance(meta_obj.get("videos"), list) else []
                    if len(vids) > best_count:
                        best_count, best_provider_meta = len(vids), meta_obj
        except Exception as exc:
            log(f"Error consultando meta de serie '{meta_url}': {exc}", xbmc.LOGWARNING)
    base_meta = best_provider_meta or fallback_meta
    tmdb_num = extract_tmdb_id(base_meta) or (bridged_id.split(":", 1)[1] if bridged_id.startswith("tmdb:") else "") or (clean_sid.split(":", 1)[1] if clean_sid.startswith("tmdb:") else "")
    imdb_id = extract_imdb_id(base_meta) or (bridged_id.split(":", 1)[0] if bridged_id.startswith("tt") else "") or (clean_sid.split(":", 1)[0] if clean_sid.startswith("tt") else "")
    if not tmdb_num and imdb_id:
        tmdb_num = resolve_tmdb_id_from_imdb(imdb_id, True)
    if imdb_id and tmdb_num:
        _safe_record_bridge(imdb_id, tmdb_num, str(base_meta.get("name") or series_title or ""), True)
    final_meta = base_meta
    if tmdb_num:
        tmdb_vids = _fetch_tmdb_tv_videos(tmdb_num)
        if tmdb_vids:
            final_meta = dict(base_meta)
            final_meta["videos"] = _merge_provider_and_tmdb_videos(base_meta.get("videos") or [], tmdb_vids)
    if final_meta:
        meta_cache[cache_key] = {"ts": now_ts, "meta": final_meta}
        save_series_meta_cache(meta_cache)
    diag(f"fetch_series_meta RED ({cache_key}) en {int((time.time()-t0)*1000)} ms")
    return final_meta


def _episode_has_streams_with_cache(cfg, base_id, season_num, ep_num, cache_store, now_ts, timeout_sec=2.0):
    clean_base = clean_val(base_id)
    if not clean_base or season_num <= 0 or ep_num <= 0:
        return False, False
    cache_k = f"{clean_base}:{season_num}:{ep_num}"
    with _STREAMS_CACHE_LOCK:
        entry = cache_store.get(cache_k)
    if isinstance(entry, dict) and (now_ts - float(entry.get("ts") or 0.0)) < (STREAM_FOUND_TTL if entry.get("has") else STREAM_EMPTY_TTL):
        return bool(entry.get("has")), False
    ep_id = f"{clean_base}:{season_num}:{ep_num}"
    endpoints = ([(build_stream_url(cfg["manifest_url"], "series", ep_id), "pelis")] if (cfg.get("manifest_url") and clean_base.startswith(("tt", "tmdb:"))) else []) + ([(build_stream_url(cfg["reborn_manifest_url"], "series", ep_id), "reborn")] if cfg.get("reborn_manifest_url") else [])
    has_any = False
    for ep_url, s_key in endpoints:
        try:
            r, skipped_cd = http_get_with_provider_health(ep_url, s_key, timeout_sec)
            if not skipped_cd and r is not None and r.ok and len((r.json() or {}).get("streams") or []) > 0:
                has_any = True
                break
        except Exception:
            pass
    with _STREAMS_CACHE_LOCK:
        cache_store[cache_k] = {"has": has_any, "ts": now_ts}
    return has_any, True


def filter_episodes_with_streams_parallel(cfg, base_id, episodes, season_num, watched_ep_nums=None, max_workers=5):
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
        entry = cache_store.get(f"{clean_val(base_id)}:{season_num}:{en}")
        if isinstance(entry, dict) and (now_ts - float(entry.get("ts") or 0.0)) < (STREAM_FOUND_TTL if entry.get("has") else STREAM_EMPTY_TTL):
            results_by_num[en] = bool(entry.get("has"))
            continue
        if en not in pending_nums:
            pending_nums.append(en)
    if pending_nums:
        with ThreadPoolExecutor(max_workers=min(max_workers, len(pending_nums))) as pool:
            futs = {pool.submit(_episode_has_streams_with_cache, cfg, base_id, season_num, en, cache_store, now_ts, 2.0): en for en in pending_nums}
            for fut in as_completed(futs):
                try:
                    ok, chg = fut.result()
                    dirty = dirty or chg
                    results_by_num[futs[fut]] = ok
                except Exception:
                    results_by_num[futs[fut]] = False
    if dirty:
        save_streams_cache(cache_store)
    return [ep for ep in episodes if results_by_num.get(parse_int_safe(ep.get("episode"), 0), False)]


def fetch_streams_from_endpoint(endpoint_url, provider_label, provider_code="", source_key=""):
    s_key = (source_key or provider_label or "pelis").strip().lower()
    log(f"Consultando stream endpoint de {provider_label}: {endpoint_url}")
    try:
        resp, skipped_cd = http_get_with_provider_health(endpoint_url, s_key, TIMEOUT)
        if skipped_cd or resp is None or int(resp.status_code or 0) == 404:
            return []
        streams = (resp.json() or {}).get("streams") or []
        return [dict(s, **({"_provider": provider_code} if provider_code else {})) for s in streams if isinstance(s, dict)]
    except Exception as exc:
        log(f"Error consultando {provider_label} '{endpoint_url}': {exc}", xbmc.LOGWARNING)
        return []


def collect_raw_streams_for_target(cfg, media_type, media_id, direct_media_id="", season="", episode=""):
    endpoints = []
    if cfg.get("manifest_url"):
        endpoints.append((build_stream_url(cfg["manifest_url"], media_type, media_id), "PeLiS", "P", "pelis"))
    if cfg.get("reborn_manifest_url"):
        reborn_id = direct_media_id if str(direct_media_id).startswith("reborn:") else media_id
        if media_type == "series" and season and episode and reborn_id.count(":") < 2:
            reborn_id = f"{reborn_id}:{int(season)}:{int(episode)}"
        endpoints.append((build_stream_url(cfg["reborn_manifest_url"], media_type, reborn_id), "Reborn", "R", "reborn"))
    raw_streams = []
    if len(endpoints) == 1:
        raw_streams = fetch_streams_from_endpoint(*endpoints[0])
    elif len(endpoints) > 1:
        with ThreadPoolExecutor(max_workers=len(endpoints)) as pool:
            for fut in as_completed([pool.submit(fetch_streams_from_endpoint, *ep) for ep in endpoints]):
                try:
                    raw_streams.extend(fut.result() or [])
                except Exception:
                    pass
    return raw_streams


def follow_pelis_play_url(play_url):
    try:
        resp = get_http_session().get(play_url, allow_redirects=True, stream=True, timeout=TIMEOUT)
        final_url = resp.url
        resp.close()
        return final_url or play_url
    except Exception:
        return play_url


def ad_unrestrict(apikey, link):
    if not apikey or not link:
        return link
    try:
        data = get_http_session().get(
            "https://api.alldebrid.com/v4/link/unlock",
            params={"agent": "KodiPelisDirect", "apikey": apikey, "link": link},
            timeout=TIMEOUT,
        ).json()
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