_LIST_CACHE = {}
_LIST_CACHE_LOCK = threading.Lock()
LIST_CACHE_TTL = 300.0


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