_TRAKT_PAGE_CACHE = {}
_TRAKT_PAGE_CACHE_LOCK = threading.Lock()
TRAKT_PAGE_CACHE_TTL = 180.0


def invalidate_trakt_db_mem():
    global _TRAKT_DB_MEM
    with _TRAKT_DB_LOCK:
        _TRAKT_DB_MEM = None
    with _TRAKT_PAGE_CACHE_LOCK:
        _TRAKT_PAGE_CACHE.clear()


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