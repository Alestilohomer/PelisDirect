import json
import os
import threading
import time
from .storage import DATA_DIR, STREAM_EMPTY_TTL, STREAM_FOUND_TTL, atomic_write_json

EPISODE_CACHE_PATH = os.path.join(DATA_DIR, "episode_streams_cache.json")

TTL_HAS_STREAMS_SEC = STREAM_FOUND_TTL
TTL_NO_STREAMS_RECENT_SEC = min(STREAM_EMPTY_TTL, 900)
TTL_NO_STREAMS_OLD_SEC = max(STREAM_EMPTY_TTL, 7200)
PROVIDER_COOLDOWN_SEC = 900

_LOCK = threading.RLock()
_MEM = None
_PROVIDER_COOLDOWN = {}


def _load_json_safe(path, default):
    if not path or not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, type(default)) else default
    except Exception:
        return default


def load_episode_cache(force_reload=False):
    global _MEM
    with _LOCK:
        if not force_reload and isinstance(_MEM, dict):
            return dict(_MEM)
        data = _load_json_safe(EPISODE_CACHE_PATH, {})
        _MEM = dict(data) if isinstance(data, dict) else {}
        return dict(_MEM)


def save_episode_cache(cache_obj):
    global _MEM
    with _LOCK:
        _MEM = dict(cache_obj or {})
        atomic_write_json(EPISODE_CACHE_PATH, _MEM)


def set_provider_cooldown(provider_key, seconds=PROVIDER_COOLDOWN_SEC):
    pk = str(provider_key or "").strip().lower()
    if not pk:
        return
    with _LOCK:
        _PROVIDER_COOLDOWN[pk] = time.time() + max(30.0, float(seconds or PROVIDER_COOLDOWN_SEC))


def is_provider_in_cooldown(provider_key):
    pk = str(provider_key or "").strip().lower()
    if not pk:
        return False
    with _LOCK:
        until = float(_PROVIDER_COOLDOWN.get(pk) or 0.0)
        if time.time() < until:
            return True
        _PROVIDER_COOLDOWN.pop(pk, None)
        return False


def _make_ep_key(canon_key, season, episode):
    ck = str(canon_key or "").strip()
    return f"{ck}:{int(season)}:{int(episode)}" if ck else ""


def is_episode_cache_fresh(canon_key, season, episode, is_recent_season=True, force_refresh=False):
    if force_refresh:
        return False, None
    key = _make_ep_key(canon_key, season, episode)
    if not key:
        return False, None
    cache = load_episode_cache()
    entry = cache.get(key)
    if not isinstance(entry, dict):
        return False, None
    now = time.time()
    ts = float(entry.get("ts") or 0.0)
    has_streams = bool(entry.get("has_streams"))
    ttl = TTL_HAS_STREAMS_SEC if has_streams else (TTL_NO_STREAMS_RECENT_SEC if is_recent_season else TTL_NO_STREAMS_OLD_SEC)
    if (now - ts) < ttl:
        return True, has_streams
    return False, has_streams


def record_episode_availability(canon_key, season, episode, has_streams, stream_count=0):
    key = _make_ep_key(canon_key, season, episode)
    if not key:
        return
    with _LOCK:
        cache = load_episode_cache()
        cache[key] = {
            "has_streams": bool(has_streams),
            "stream_count": int(stream_count or 0),
            "ts": time.time(),
        }
        save_episode_cache(cache)


def invalidate_season_missing_cache(canon_key, season):
    ck = str(canon_key or "").strip()
    if not ck:
        return
    prefix = f"{ck}:{int(season)}:"
    with _LOCK:
        cache = load_episode_cache(force_reload=True)
        changed = False
        for k in list(cache.keys()):
            if str(k).startswith(prefix) and isinstance(cache.get(k), dict) and not cache[k].get("has_streams"):
                cache.pop(k, None)
                changed = True
        if changed:
            save_episode_cache(cache)