import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import xbmc
from .storage import (
    ARTWORK_CACHE_PATH, ARTWORK_CACHE_TTL, TMDB_PUBLIC_API_KEY,
    atomic_write_json, diag, get_http_session, log,
)

try:
    from .id_graph import record_bridge as _record_id_bridge
    _HAS_ID_GRAPH = True
except Exception:
    _record_id_bridge = None
    _HAS_ID_GRAPH = False

ARTWORK_SCHEMA_VER = 2
_ARTWORK_CACHE_MEM = None
_ARTWORK_CACHE_MTIME = -1.0
_ARTWORK_CACHE_LOCK = threading.RLock()
_BRIDGED_IN_PROC = set()


def _get_artwork_mtime_safe():
    try:
        if ARTWORK_CACHE_PATH and os.path.exists(ARTWORK_CACHE_PATH):
            return os.path.getmtime(ARTWORK_CACHE_PATH)
    except Exception:
        pass
    return 0.0


def _safe_record_bridge(imdb_id="", tmdb_id="", title="", is_series=False):
    if not _HAS_ID_GRAPH or not callable(_record_id_bridge):
        return
    key = (str(imdb_id or "").strip(), str(tmdb_id or "").strip(), bool(is_series))
    if not key[0] or not key[1] or key in _BRIDGED_IN_PROC:
        return
    _BRIDGED_IN_PROC.add(key)
    try:
        _record_id_bridge(imdb_id=imdb_id, tmdb_id=tmdb_id, title=title, is_series=is_series)
    except Exception:
        pass


def load_artwork_cache(force_reload=False):
    global _ARTWORK_CACHE_MEM, _ARTWORK_CACHE_MTIME
    with _ARTWORK_CACHE_LOCK:
        mtime = _get_artwork_mtime_safe()
        if (
            not force_reload
            and isinstance(_ARTWORK_CACHE_MEM, dict)
            and mtime == _ARTWORK_CACHE_MTIME
        ):
            return _ARTWORK_CACHE_MEM
        try:
            with open(ARTWORK_CACHE_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                _ARTWORK_CACHE_MEM = data
                _ARTWORK_CACHE_MTIME = mtime
                return _ARTWORK_CACHE_MEM
        except Exception:
            pass
        _ARTWORK_CACHE_MEM = {}
        _ARTWORK_CACHE_MTIME = mtime
        return _ARTWORK_CACHE_MEM


def save_artwork_cache(cache_dict):
    global _ARTWORK_CACHE_MEM, _ARTWORK_CACHE_MTIME
    with _ARTWORK_CACHE_LOCK:
        _ARTWORK_CACHE_MEM = dict(cache_dict) if isinstance(cache_dict, dict) else {}
        atomic_write_json(ARTWORK_CACHE_PATH, _ARTWORK_CACHE_MEM)
        _ARTWORK_CACHE_MTIME = _get_artwork_mtime_safe()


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


def resolve_tmdb_id_from_imdb(imdb_id, is_series=False, pending_updates=None):
    clean_imdb = str(imdb_id or "").strip()
    if not clean_imdb.startswith("tt"):
        return ""
    now = time.time()
    cache_key = f"imdb2tmdb:{clean_imdb}"
    with _ARTWORK_CACHE_LOCK:
        cache = load_artwork_cache()
        cached = (pending_updates or {}).get(cache_key) or cache.get(cache_key)
        if isinstance(cached, dict) and (now - float(cached.get("ts") or 0)) < ARTWORK_CACHE_TTL:
            found_cached = str(cached.get("tmdb_id") or "").strip()
            if found_cached:
                _safe_record_bridge(clean_imdb, found_cached, "", bool(is_series))
            return found_cached
    found_id = ""
    try:
        resp = get_http_session().get(
            f"https://api.themoviedb.org/3/find/{clean_imdb}",
            params={"api_key": TMDB_PUBLIC_API_KEY, "external_source": "imdb_id"},
            timeout=3.5,
        )
        if resp.ok:
            data = resp.json()
            bucket = (data.get("tv_results" if is_series else "movie_results") or []) or (
                (data.get("movie_results") or []) + (data.get("tv_results") or [])
            )
            if bucket and isinstance(bucket[0], dict) and bucket[0].get("id"):
                found_id = str(bucket[0]["id"]).strip()
    except Exception:
        pass
    record = {"ts": now, "tmdb_id": found_id}
    if found_id:
        _safe_record_bridge(clean_imdb, found_id, "", bool(is_series))
    if isinstance(pending_updates, dict):
        pending_updates[cache_key] = record
    else:
        with _ARTWORK_CACHE_LOCK:
            cache = dict(load_artwork_cache())
            cache[cache_key] = record
            save_artwork_cache(cache)
    return found_id


def resolve_metadata_from_tmdb_id(tmdb_id, is_series=False):
    clean_tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    if not clean_tmdb:
        return "", "", ""
    ep_type = "tv" if is_series else "movie"
    now = time.time()
    cache_key = f"tmdb2imdb:{ep_type}:{clean_tmdb}"
    with _ARTWORK_CACHE_LOCK:
        cache = load_artwork_cache()
        cached = cache.get(cache_key)
        if isinstance(cached, dict) and (now - float(cached.get("ts") or 0)) < ARTWORK_CACHE_TTL:
            imdb_c = str(cached.get("imdb_id") or "").strip()
            title_c = str(cached.get("title") or "").strip()
            if imdb_c:
                _safe_record_bridge(imdb_c, clean_tmdb, title_c, bool(is_series))
            return imdb_c, title_c, ""
    try:
        resp = get_http_session().get(
            f"https://api.themoviedb.org/3/{ep_type}/{clean_tmdb}",
            params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES", "append_to_response": "external_ids"},
            timeout=10,
        )
        if resp.ok:
            data = resp.json()
            ext = data.get("external_ids") or {}
            imdb_id = str(ext.get("imdb_id") or data.get("imdb_id") or "").strip()
            title = str(data.get("title") or data.get("name") or "").strip()
            with _ARTWORK_CACHE_LOCK:
                cache = dict(load_artwork_cache())
                cache[cache_key] = {"ts": now, "imdb_id": imdb_id, "title": title}
                save_artwork_cache(cache)
            if imdb_id:
                _safe_record_bridge(imdb_id, clean_tmdb, title, bool(is_series))
            return imdb_id, title, ""
    except Exception:
        pass
    return "", "", ""


def _is_svg_logo_path(file_path):
    clean_fp = str(file_path or "").strip().lower().split("?", 1)[0]
    return clean_fp.endswith(".svg")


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
        country = str(lg.get("iso_3166_1") or "").strip().upper()
        vote = float(lg.get("vote_average") or 0.0) if str(lg.get("vote_average") or "").strip() else 0.0
        aspect = float(lg.get("aspect_ratio") or 0.0) if str(lg.get("aspect_ratio") or "").strip() else 0.0
        aspect_ok = 1 if 1.5 <= aspect <= 5.0 else 0
        is_raster = 0 if _is_svg_logo_path(fp) else 1
        valid.append((fp, lang, country, vote, aspect_ok, is_raster))
    if not valid:
        return ""

    def _rank_bucket(bucket):
        bucket.sort(key=lambda x: (x[5], x[4], x[3]), reverse=True)
        return bucket[0][0]

    es_spain = [x for x in valid if x[1] in ("es", "es-es") and x[2] == "ES"]
    if es_spain:
        return _rank_bucket(es_spain)

    es_other = [x for x in valid if x[1] in ("es", "es-es", "es-419", "es-mx")]
    if es_other:
        return _rank_bucket(es_other)

    en_logos = [x for x in valid if x[1] in ("en", "en-us", "en-gb")]
    if en_logos:
        return _rank_bucket(en_logos)

    return _rank_bucket(valid)


def _entry_is_v2_fresh(entry, now_ts):
    if not isinstance(entry, dict):
        return False
    if int(entry.get("schema_ver") or 0) < ARTWORK_SCHEMA_VER:
        return False
    if (now_ts - float(entry.get("ts") or 0)) >= ARTWORK_CACHE_TTL:
        return False
    return all(
        k in entry
        for k in ("title_es", "overview", "clearlogo", "poster", "background", "rating", "year", "runtime_sec", "genres", "status", "in_production")
    )


def fetch_tmdb_full_meta(tmdb_id, is_series=False, imdb_id="", sanitize_plot_fn=None, is_aired_fn=None, parse_int_fn=None, pending_updates=None, pending_lock=None):
    clean_id, resolved_from_imdb = re.sub(r"\D", "", str(tmdb_id or "")), False
    if not clean_id and imdb_id:
        clean_id = resolve_tmdb_id_from_imdb(imdb_id, is_series, pending_updates=pending_updates)
        resolved_from_imdb = bool(clean_id)
    if not clean_id:
        return {}, resolved_from_imdb
    ep_type = "tv" if is_series else "movie"
    cache_key = f"{ep_type}:{clean_id}"
    now = time.time()
    with _ARTWORK_CACHE_LOCK:
        cache = load_artwork_cache()
        entry = cache.get(cache_key) if isinstance(cache.get(cache_key), dict) else {}
        if _entry_is_v2_fresh(entry, now):
            title_cached = str(entry.get("title_es") or "").strip()
            if imdb_id:
                _safe_record_bridge(imdb_id, clean_id, title_cached, bool(is_series))
            return {
                "title_es": title_cached,
                "overview": str(entry.get("overview") or "").strip(),
                "clearlogo": str(entry.get("clearlogo") or "").strip(),
                "poster": str(entry.get("poster") or "").strip(),
                "background": str(entry.get("background") or "").strip(),
                "rating": float(entry.get("rating") or 0.0),
                "year": int(entry.get("year") or 0),
                "runtime_sec": int(entry.get("runtime_sec") or 0),
                "genres": entry.get("genres") if isinstance(entry.get("genres"), list) else [],
                "seasons_meta": entry.get("seasons_meta") if isinstance(entry.get("seasons_meta"), dict) else {},
                "status": str(entry.get("status") or "").strip(),
                "in_production": bool(entry.get("in_production", False)),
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
    status_str = str(entry.get("status") or "").strip()
    in_production = bool(entry.get("in_production", False))
    dirty = resolved_from_imdb

    try:
        resp_d = get_http_session().get(
            f"https://api.themoviedb.org/3/{ep_type}/{clean_id}",
            params={"api_key": TMDB_PUBLIC_API_KEY, "language": "es-ES", "append_to_response": "images", "include_image_language": "es-ES,es,en,null"},
            timeout=4.0,
        )
        if resp_d.ok:
            d_json = resp_d.json()
            title_es = str((d_json.get("name") if is_series else d_json.get("title")) or d_json.get("title") or d_json.get("name") or title_es).strip()
            status_str = str(d_json.get("status") or status_str).strip()
            in_production = bool(d_json.get("in_production", in_production))
            raw_ov = str(d_json.get("overview") or "").strip()
            if sanitize_plot_fn:
                raw_ov = sanitize_plot_fn(raw_ov)
            if raw_ov:
                overview_es = raw_ov
            if d_json.get("poster_path"):
                poster_url = f"https://image.tmdb.org/t/p/w500{d_json['poster_path']}"
            if d_json.get("backdrop_path"):
                bg_url = f"https://image.tmdb.org/t/p/w1280{d_json['backdrop_path']}"
            if float(d_json.get("vote_average") or 0.0) > 0.0:
                rating_val = round(float(d_json["vote_average"]), 1)
            m_yr = re.search(r"\b(19\d{2}|20\d{2})\b", str(d_json.get("release_date") or d_json.get("first_air_date") or ""))
            if m_yr:
                year_val = int(m_yr.group(1))
            parsed_genres = [str(g.get("name") or "").strip() for g in (d_json.get("genres") or []) if isinstance(g, dict) and str(g.get("name") or "").strip()]
            if parsed_genres:
                genres_list = parsed_genres
            if is_series and isinstance(d_json.get("seasons"), list) and parse_int_fn and is_aired_fn:
                parsed_seasons = {}
                for s_obj in d_json["seasons"]:
                    if isinstance(s_obj, dict):
                        sn = parse_int_fn(s_obj.get("season_number"), -1)
                        air_d = str(s_obj.get("air_date") or "").strip()
                        ep_cnt = parse_int_fn(s_obj.get("episode_count"), 0)
                        if sn >= 0 and air_d and is_aired_fn(air_d, True) and ep_cnt > 0:
                            parsed_seasons[str(sn)] = {
                                "air_date": air_d,
                                "episode_count": ep_cnt,
                                "rating": round(float(s_obj.get("vote_average") or 0.0), 1),
                                "poster": f"https://image.tmdb.org/t/p/w500{s_obj['poster_path']}" if s_obj.get("poster_path") else poster_url,
                            }
                if parsed_seasons:
                    seasons_meta = parsed_seasons
            mins = (d_json.get("episode_run_time") or [0])[0] if is_series and isinstance(d_json.get("episode_run_time"), list) else (d_json.get("runtime") or 0)
            if int(mins or 0) > 0:
                runtime_sec = int(mins) * 60
            picked_path = _pick_best_clearlogo_path(((d_json.get("images") or {}).get("logos")) or [])
            logo_url = f"https://image.tmdb.org/t/p/w500{picked_path}" if picked_path else ""
            dirty = True
    except Exception as exc:
        log(f"Error obteniendo datos TMDb ({cache_key}): {exc}", xbmc.LOGWARNING)

    result = {
        "title_es": title_es, "overview": overview_es, "clearlogo": logo_url,
        "poster": poster_url, "background": bg_url, "rating": rating_val,
        "year": year_val, "runtime_sec": runtime_sec, "genres": genres_list,
        "seasons_meta": seasons_meta, "status": status_str, "in_production": in_production,
    }
    if imdb_id:
        _safe_record_bridge(imdb_id, clean_id, title_es, bool(is_series))
    if dirty:
        updated = dict(entry)
        updated["ts"] = now
        updated["schema_ver"] = ARTWORK_SCHEMA_VER
        updated.update(result)
        if isinstance(pending_updates, dict):
            if pending_lock is not None:
                with pending_lock:
                    pending_updates[cache_key] = updated
            else:
                pending_updates[cache_key] = updated
        else:
            with _ARTWORK_CACHE_LOCK:
                cache = dict(load_artwork_cache())
                cache[cache_key] = updated
                save_artwork_cache(cache)
    return result, dirty


def _flush_pending_artwork_updates(pending_updates):
    if not pending_updates:
        return
    with _ARTWORK_CACHE_LOCK:
        cache = dict(load_artwork_cache())
        cache.update(pending_updates)
        save_artwork_cache(cache)


def enrich_metas_with_tmdb(metas, default_type="movie", max_workers=12, sanitize_plot_fn=None, is_aired_fn=None, parse_int_fn=None):
    if not isinstance(metas, list) or not metas:
        return {}
    t_load0 = time.perf_counter()
    enriched_by_idx, to_fetch, now, cache_hits = {}, [], time.time(), 0
    with _ARTWORK_CACHE_LOCK:
        cache = load_artwork_cache()
        load_ms = int((time.perf_counter() - t_load0) * 1000)
        for idx, meta in enumerate(metas):
            if not isinstance(meta, dict):
                continue
            is_series = str(meta.get("type") or default_type).strip().lower() in ("series", "tv", "show", "anime", "anime.series")
            tmdb_id, imdb_id = extract_tmdb_id(meta), extract_imdb_id(meta)
            if not tmdb_id and imdb_id:
                mc = cache.get(f"imdb2tmdb:{imdb_id}")
                if isinstance(mc, dict) and (now - float(mc.get("ts") or 0)) < ARTWORK_CACHE_TTL:
                    tmdb_id = str(mc.get("tmdb_id") or "").strip()
            if not tmdb_id and not imdb_id:
                continue
            if tmdb_id:
                entry = cache.get(f"{'tv' if is_series else 'movie'}:{tmdb_id}")
                if _entry_is_v2_fresh(entry, now):
                    title_cached = str(entry.get("title_es") or "").strip()
                    if imdb_id:
                        _safe_record_bridge(imdb_id, tmdb_id, title_cached, is_series)
                    enriched_by_idx[idx] = {
                        "title_es": title_cached,
                        "overview": str(entry.get("overview") or "").strip(),
                        "clearlogo": str(entry.get("clearlogo") or "").strip(),
                        "poster": str(entry.get("poster") or "").strip(),
                        "background": str(entry.get("background") or "").strip(),
                        "rating": float(entry.get("rating") or 0.0),
                        "year": int(entry.get("year") or 0),
                        "runtime_sec": int(entry.get("runtime_sec") or 0),
                        "genres": entry.get("genres") if isinstance(entry.get("genres"), list) else [],
                        "seasons_meta": entry.get("seasons_meta") if isinstance(entry.get("seasons_meta"), dict) else {},
                        "status": str(entry.get("status") or "").strip(),
                        "in_production": bool(entry.get("in_production", False)),
                    }
                    cache_hits += 1
                    continue
            to_fetch.append((idx, tmdb_id, is_series, imdb_id))

    if to_fetch:
        pending_updates, pending_lock = {}, threading.Lock()
        with ThreadPoolExecutor(max_workers=min(max_workers, len(to_fetch))) as pool:
            futs = {
                pool.submit(fetch_tmdb_full_meta, tid, ser, iid, sanitize_plot_fn, is_aired_fn, parse_int_fn, pending_updates, pending_lock): idx
                for idx, tid, ser, iid in to_fetch
            }
            for fut in as_completed(futs):
                try:
                    info, _ = fut.result()
                    if info:
                        enriched_by_idx[futs[fut]] = info
                except Exception:
                    pass
        _flush_pending_artwork_updates(pending_updates)
    diag(f"enrich_metas_with_tmdb: total={len(metas)} cache_hits={cache_hits} consultados={len(to_fetch)} load_ms={load_ms}")
    return enriched_by_idx


def fetch_tmdb_summaries_parallel(items_spec, max_workers=10, sanitize_plot_fn=None, is_aired_fn=None, parse_int_fn=None):
    unique_specs, seen = [], set()
    for tid, ser, iid in items_spec:
        clean_t = re.sub(r"\D", "", str(tid or ""))
        clean_i = str(iid or "").strip() if str(iid or "").strip().startswith("tt") else ""
        if clean_t or clean_i:
            key = (clean_t or clean_i, bool(ser), clean_t, clean_i)
            if key not in seen:
                seen.add(key)
                unique_specs.append(key)
    out = {}
    if not unique_specs:
        return out

    pending_updates, pending_lock = {}, threading.Lock()

    def _one(k):
        lookup_k, is_s, t_id, i_id = k
        info, _ = fetch_tmdb_full_meta(t_id, is_s, i_id, sanitize_plot_fn, is_aired_fn, parse_int_fn, pending_updates, pending_lock)
        if not info:
            return (lookup_k, is_s), {}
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
            "status": info.get("status") or "",
            "in_production": bool(info.get("in_production", False)),
        }

    with ThreadPoolExecutor(max_workers=min(max_workers, len(unique_specs))) as pool:
        for fut in as_completed([pool.submit(_one, k) for k in unique_specs]):
            try:
                out_k, summ = fut.result()
                if summ:
                    out[out_k] = summ
            except Exception:
                pass
    _flush_pending_artwork_updates(pending_updates)
    return out