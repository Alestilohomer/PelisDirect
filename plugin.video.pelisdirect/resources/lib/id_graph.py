import os
import re
import threading
import time
import urllib.parse
from .storage import DATA_DIR, atomic_write_json, load_json_safe

ID_GRAPH_PATH = os.path.join(DATA_DIR, "id_graph.json")
BRIDGE_TTL_SEC = 86400 * 14  # 14 días para puentes imdb <-> tmdb

_LOCK = threading.Lock()
_MEM = None


def _empty_graph():
    return {
        "alias_to_canon": {},      # "imdb:tt..." / "tmdb:tv:165314" / "trakt:123" / "title:slug|2021" -> canon_key
        "canon_info": {},          # canon_key -> {"media_type": "movie"|"series", "imdb": "", "tmdb": "", "trakt": "", "title": "", "year": 0}
        "bridges": {},             # "tmdb:tv:107113" -> {"imdb": "tt11691774", "tmdb": "107113", "title": "...", "ts": 0.0}
        "pending_queue": [],       # cola de operaciones Trakt fallidas para reconciliar
    }


def clean_val(val):
    s = urllib.parse.unquote(str(val or "")).strip()
    if not s or "{" in s or "}" in s or s.lower() in ("none", "null"):
        return ""
    return s


def normalize_title_key(raw_title):
    s = re.sub(r"\s*\(\d{4}\)\s*$", "", str(raw_title or "")).strip().lower()
    return re.sub(r"[^a-z0-9áéíóúüñ]+", "", s)


def parse_int_safe(val, default=0):
    if val is None or isinstance(val, bool):
        return default
    if isinstance(val, (int, float)):
        return int(val)
    m = re.match(r"^(-?\d+)(?:\.\d+)?$", str(val).strip())
    return int(m.group(1)) if m else default


def load_graph(force_reload=False):
    global _MEM
    with _LOCK:
        if not force_reload and isinstance(_MEM, dict):
            return _MEM
        data = load_json_safe(ID_GRAPH_PATH, {}) if os.path.exists(ID_GRAPH_PATH) else {}
        base = _empty_graph()
        if isinstance(data, dict):
            for k in base:
                if isinstance(data.get(k), type(base[k])):
                    base[k] = data[k]
        _MEM = base
        return _MEM


def save_graph(graph_obj):
    global _MEM
    with _LOCK:
        base = _empty_graph()
        if isinstance(graph_obj, dict):
            for k in base:
                if isinstance(graph_obj.get(k), type(base[k])):
                    base[k] = graph_obj[k]
        _MEM = base
        atomic_write_json(ID_GRAPH_PATH, base)


def invalidate_graph_mem():
    global _MEM
    with _LOCK:
        _MEM = None


def extract_ids(media_id="", imdb_id="", tmdb_id="", trakt_id="", title="", year=0, is_series=False):
    mid = clean_val(media_id)
    imdb = clean_val(imdb_id)
    tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    trakt = re.sub(r"\D", "", str(trakt_id or ""))
    kind = "tv" if is_series else "movie"

    parts = mid.split(":") if mid else []
    if parts:
        if parts[0] == "tmdb" and len(parts) >= 2:
            tmdb = tmdb or re.sub(r"\D", "", parts[1])
            kind = "tv" if (is_series or len(parts) >= 3) else "movie"
        elif parts[0] == "trakt" and len(parts) >= 2:
            trakt = trakt or re.sub(r"\D", "", parts[1])
            kind = "tv" if (is_series or len(parts) >= 3) else "movie"
        elif parts[0].startswith("tt"):
            imdb = imdb or parts[0]
            kind = "tv" if (is_series or len(parts) >= 2) else "movie"

    if imdb.startswith("tt"):
        imdb = imdb.split(":", 1)[0]
    else:
        imdb = ""

    t_norm = normalize_title_key(title)
    yr = parse_int_safe(year, 0)
    return {
        "kind": kind,
        "imdb": imdb,
        "tmdb": tmdb,
        "trakt": trakt,
        "title_key": f"title:{t_norm}|{yr}" if (t_norm and yr > 0) else (f"title:{t_norm}" if t_norm else ""),
    }


def make_canon_key(imdb="", tmdb="", trakt="", title_key="", kind="movie"):
    if imdb:
        return f"imdb:{imdb}"
    if tmdb:
        return f"tmdb:{kind}:{tmdb}"
    if trakt:
        return f"trakt:{kind}:{trakt}"
    if title_key:
        return f"{kind}:{title_key}"
    return ""


def collect_aliases(ids_dict):
    kind = ids_dict.get("kind") or "movie"
    aliases = []
    if ids_dict.get("imdb"):
        aliases.append(f"imdb:{ids_dict['imdb']}")
    if ids_dict.get("tmdb"):
        aliases.append(f"tmdb:{kind}:{ids_dict['tmdb']}")
        aliases.append(f"tmdb:{ids_dict['tmdb']}")
    if ids_dict.get("trakt"):
        aliases.append(f"trakt:{kind}:{ids_dict['trakt']}")
        aliases.append(f"trakt:{ids_dict['trakt']}")
    if ids_dict.get("title_key"):
        aliases.append(f"{kind}:{ids_dict['title_key']}")
    return aliases


def _merge_canon_records(graph, keep_canon, drop_canon):
    if not drop_canon or drop_canon == keep_canon:
        return
    alias_map = graph["alias_to_canon"]
    for al, ck in list(alias_map.items()):
        if ck == drop_canon:
            alias_map[al] = keep_canon
    info_map = graph["canon_info"]
    keep_info = dict(info_map.get(keep_canon) or {})
    drop_info = dict(info_map.pop(drop_canon, {}) or {})
    for field in ("imdb", "tmdb", "trakt", "title", "year", "media_type"):
        if not keep_info.get(field) and drop_info.get(field):
            keep_info[field] = drop_info[field]
    info_map[keep_canon] = keep_info


def link_and_resolve_canon(media_id="", imdb_id="", tmdb_id="", trakt_id="", title="", year=0, is_series=False, persist=True):
    info = extract_ids(media_id, imdb_id, tmdb_id, trakt_id, title, year, is_series)
    graph = load_graph()
    alias_map = graph["alias_to_canon"]
    aliases = collect_aliases(info)

    found_canons = []
    for al in aliases:
        ck = alias_map.get(al)
        if ck and ck not in found_canons:
            found_canons.append(ck)

    # Respaldo por puente cacheado imdb <-> tmdb
    bridges = graph["bridges"]
    if info["tmdb"] and not info["imdb"]:
        b = bridges.get(f"tmdb:{info['kind']}:{info['tmdb']}") or bridges.get(f"tmdb:{info['tmdb']}")
        if isinstance(b, dict) and (time.time() - float(b.get("ts") or 0.0)) < BRIDGE_TTL_SEC:
            if b.get("imdb"):
                info["imdb"] = str(b["imdb"]).strip()
                ck = alias_map.get(f"imdb:{info['imdb']}")
                if ck and ck not in found_canons:
                    found_canons.append(ck)
    elif info["imdb"] and not info["tmdb"]:
        b = bridges.get(f"imdb:{info['imdb']}")
        if isinstance(b, dict) and (time.time() - float(b.get("ts") or 0.0)) < BRIDGE_TTL_SEC:
            if b.get("tmdb"):
                info["tmdb"] = re.sub(r"\D", "", str(b["tmdb"]))
                ck = alias_map.get(f"tmdb:{info['kind']}:{info['tmdb']}")
                if ck and ck not in found_canons:
                    found_canons.append(ck)

    preferred_canon = make_canon_key(info["imdb"], info["tmdb"], info["trakt"], info["title_key"], info["kind"])
    if not preferred_canon:
        return "", info

    target_canon = found_canons[0] if found_canons else preferred_canon
    # Si aparece imdb y antes solo había tmdb, promover a imdb fusionando
    if info["imdb"] and target_canon != f"imdb:{info['imdb']}":
        imdb_canon = f"imdb:{info['imdb']}"
        _merge_canon_records(graph, imdb_canon, target_canon)
        target_canon = imdb_canon

    for other in found_canons:
        if other != target_canon:
            _merge_canon_records(graph, target_canon, other)

    changed = False
    for al in aliases:
        if alias_map.get(al) != target_canon:
            alias_map[al] = target_canon
            changed = True

    c_info = dict(graph["canon_info"].get(target_canon) or {})
    new_info = {
        "media_type": "series" if info["kind"] == "tv" else "movie",
        "imdb": info["imdb"] or c_info.get("imdb") or "",
        "tmdb": info["tmdb"] or c_info.get("tmdb") or "",
        "trakt": info["trakt"] or c_info.get("trakt") or "",
        "title": clean_val(title) or c_info.get("title") or "",
        "year": parse_int_safe(year, 0) or parse_int_safe(c_info.get("year"), 0),
    }
    if new_info != c_info:
        graph["canon_info"][target_canon] = new_info
        changed = True

    if info["imdb"] and info["tmdb"]:
        now = time.time()
        for bk, bv in (
            (f"imdb:{info['imdb']}", {"imdb": info["imdb"], "tmdb": info["tmdb"], "title": new_info["title"], "ts": now}),
            (f"tmdb:{info['kind']}:{info['tmdb']}", {"imdb": info["imdb"], "tmdb": info["tmdb"], "title": new_info["title"], "ts": now}),
        ):
            if bridges.get(bk) != bv:
                bridges[bk] = bv
                changed = True

    if persist and changed:
        save_graph(graph)
    return target_canon, info


def record_bridge(imdb_id="", tmdb_id="", title="", is_series=False):
    imdb = clean_val(imdb_id)
    tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    if not imdb or not tmdb:
        return
    kind = "tv" if is_series else "movie"
    link_and_resolve_canon(imdb_id=imdb, tmdb_id=tmdb, title=title, is_series=is_series, persist=True)
    graph = load_graph()
    now = time.time()
    graph["bridges"][f"imdb:{imdb}"] = {"imdb": imdb, "tmdb": tmdb, "title": clean_val(title), "ts": now}
    graph["bridges"][f"tmdb:{kind}:{tmdb}"] = {"imdb": imdb, "tmdb": tmdb, "title": clean_val(title), "ts": now}
    save_graph(graph)


def get_bridged_imdb_for_tmdb(tmdb_id, is_series=False):
    tmdb = re.sub(r"\D", "", str(tmdb_id or ""))
    if not tmdb:
        return ""
    kind = "tv" if is_series else "movie"
    graph = load_graph()
    b = graph["bridges"].get(f"tmdb:{kind}:{tmdb}") or graph["bridges"].get(f"tmdb:{tmdb}")
    if isinstance(b, dict) and (time.time() - float(b.get("ts") or 0.0)) < BRIDGE_TTL_SEC:
        return str(b.get("imdb") or "").strip()
    return ""


def enqueue_pending_trakt_op(op_dict):
    if not isinstance(op_dict, dict):
        return
    graph = load_graph(force_reload=True)
    queue = list(graph.get("pending_queue") or [])
    op = dict(op_dict)
    op["ts"] = time.time()
    queue.append(op)
    graph["pending_queue"] = queue[-200:]
    save_graph(graph)


def get_pending_trakt_ops():
    graph = load_graph()
    return list(graph.get("pending_queue") or [])


def set_pending_trakt_ops(ops):
    graph = load_graph(force_reload=True)
    graph["pending_queue"] = list(ops or [])[-200:]
    save_graph(graph)
