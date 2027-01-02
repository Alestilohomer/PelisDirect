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

    pb_prefixes = []
    for k, rec in (pb_map or {}).items():
        if not isinstance(rec, dict):
            continue
        pct = float(rec.get("progress") or 0.0)
        if pct < TRAKT_PROGRESS_MIN_THRESHOLD:
            continue
        s_k = str(k or "")
        parts = s_k.rsplit(":", 2)
        if len(parts) == 3 and parts[1].isdigit() and parts[2].isdigit():
            pb_prefixes.append(parts[0] + ":")
    return ep_pairs_by_prefix, tuple(set(pb_prefixes))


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
            _set_cached_list(db_cache_key, db_obj, ttl=3.0) if False else None
        else:
            db_obj = _get_cached_list(db_cache_key, ttl=2.5) if is_widget else None
            if not isinstance(db_obj, dict):
                db_obj = load_trakt_db_disk(force_reload=False)
                if is_widget:
                    with _LIST_CACHE_LOCK:
                        _LIST_CACHE[db_cache_key] = (time.time(), db_obj)
    watched_sets = get_trakt_watched_sets(cfg, False) if has_trakt else {"movie_imdb": set(), "movie_tmdb": set(), "show_watched": {}, "season_watched": {}, "episodes": set()}
    pb_map = (db_obj.get("playback") or {}) if has_trakt else {}
    ep_pairs_by_prefix, pb_prefixes = _build_trakt_episode_index(watched_sets, pb_map) if has_trakt else ({}, ())
    trakt_read_ms = int((time.time() - t_trakt0) * 1000)

    t_loop0 = time.time()
    count = 0
    for idx, meta in enumerate(limited_metas):
        if not isinstance(meta, dict) or not str(meta.get("id") or "").strip():
            continue
        item_id, item_type = str(meta.get("id") or "").strip(), str(meta.get("type") or default_type).strip().lower()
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

        watched_flag, resume_info, show_watched_eps, show_total_eps, has_series_pb = False, None, 0, 0, False
        if is_series:
            seasons_m = t_info.get("seasons_meta") if isinstance(t_info.get("seasons_meta"), dict) else {}
            pos_seasons = [(parse_int_safe(k_s, -1), v) for k_s, v in seasons_m.items() if parse_int_safe(k_s, -1) > 0 and isinstance(v, dict)]
            show_total_eps = sum(parse_int_safe(v.get("episode_count"), 0) for _, v in pos_seasons) if pos_seasons else (parse_int_safe((seasons_m.get("0") or {}).get("episode_count"), 0) if isinstance(seasons_m.get("0"), dict) else 0)
            _, _, show_watched_eps, _ = _resolve_trakt_item_state(cfg, item_id, canonical_id, imdb_id, tmdb_id, orig_title, base_title, True, duration_sec, pb_map, has_trakt, watched_sets, db_obj)
            if ep_pairs_by_prefix:
                prefixes = ([f"{imdb_id}:"] if imdb_id else []) + ([f"tmdb:{tmdb_id}:"] if tmdb_id else []) + ([f"{canonical_id}:"] if canonical_id else []) + ([f"{item_id}:"] if item_id else [])
                matched_pairs = set()
                for p in prefixes:
                    if p in ep_pairs_by_prefix:
                        matched_pairs.update(ep_pairs_by_prefix[p])
                if matched_pairs:
                    show_watched_eps = max(show_watched_eps, len(matched_pairs))
            if has_trakt and pb_prefixes:
                prefixes = ([f"{imdb_id}:"] if imdb_id else []) + ([f"tmdb:{tmdb_id}:"] if tmdb_id else []) + ([f"{canonical_id}:"] if canonical_id else []) + ([f"{item_id}:"] if item_id else [])
                has_series_pb = any(p in pb_prefixes for p in prefixes)
            watched_flag = (show_watched_eps > 0 and show_total_eps > 0 and show_watched_eps >= show_total_eps)
        else:
            watched_flag, resume_info, _, _ = _resolve_trakt_item_state(cfg, item_id, canonical_id, imdb_id, tmdb_id, orig_title, base_title, False, duration_sec, pb_map, has_trakt, watched_sets, db_obj)

        li = xbmcgui.ListItem(label=base_title)
        apply_meta_artwork_and_info(li, meta, "tvshow" if is_series else "movie", clearlogo_url, watched_flag, resume_info, t_info)
        if is_series:
            apply_episode_counts_to_listitem(li, show_watched_eps, show_total_eps)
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
        count += 1
    li_loop_ms = int((time.time() - t_loop0) * 1000)
    total_ms = int((time.time() - t_r0) * 1000)
    diag(f"render_metas_directory source={source} from_progress={from_progress} rendered={count} next_ep_tasks=0 tmdb={tmdb_ms}ms trakt_read={trakt_read_ms}ms li_loop={li_loop_ms}ms total={total_ms}ms")
    return count