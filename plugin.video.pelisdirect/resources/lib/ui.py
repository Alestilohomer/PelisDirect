import urllib.parse


def extract_catalog_name_from_url(url):
    raw = str(url or "").strip()
    if not raw:
        return "Catálogo extra"
    parsed = urllib.parse.urlparse(raw)
    parts = [urllib.parse.unquote(p).strip() for p in (parsed.path or "").split("/") if p.strip()]
    if parts and parts[-1].lower().endswith(".json"):
        parts = parts[:-1]
    candidate = ""
    for seg in reversed(parts):
        if seg.lower() not in ("addon", "manifest", "stremio"):
            candidate = seg
            break
    if not candidate:
        candidate = (parsed.netloc or raw).split(":")[0]
    cleaned = re.sub(r"[-_]+", " ", candidate).strip()
    return cleaned.title() if cleaned else "Catálogo extra"


def _manifest_has_section_catalogs(manifest, section):
    for cat in (manifest.get("catalogs") or []):
        if not isinstance(cat, dict):
            continue
        if not str(cat.get("id") or "").strip():
            continue
        if normalize_section_type(cat.get("type")) == section:
            return True
    return False


def configure_dialog(prompt_if_missing=False):
    from .storage import load_config
    cfg, dialog = load_config(), xbmcgui.Dialog()
    if prompt_if_missing and cfg["manifest_url"]:
        return cfg

    new_pelis_url = dialog.input("URL del manifest.json de PeLiS", defaultt=cfg["manifest_url"], type=xbmcgui.INPUT_ALPHANUM)
    if new_pelis_url is False or (new_pelis_url == "" and not cfg["manifest_url"]):
        return None
    new_reborn_url = dialog.input("URL del manifest.json de Reborn (opcional)", defaultt=cfg["reborn_manifest_url"], type=xbmcgui.INPUT_ALPHANUM)
    cfg["manifest_url"] = str(new_pelis_url or cfg["manifest_url"]).strip()
    cfg["reborn_manifest_url"] = str(new_reborn_url if new_reborn_url is not False else cfg["reborn_manifest_url"]).strip()

    existing_extras = normalize_extra_catalog_urls(cfg.get("extra_catalog_urls") or [])
    if dialog.yesno("Catálogos extra", "¿Deseas añadir o revisar URLs extra de catálogos?"):
        reviewed_extras = []
        total_existing = len(existing_extras)
        for idx, old_url in enumerate(existing_extras, start=1):
            val = dialog.input(
                f"Revisar URL extra ({idx}/{total_existing}) · Vacío o cancelar = borrar",
                defaultt=old_url,
                type=xbmcgui.INPUT_ALPHANUM,
            )
            if val is False or str(val or "").strip() == "":
                continue
            clean_val_url = str(val).strip()
            if clean_val_url not in reviewed_extras:
                reviewed_extras.append(clean_val_url)

        while True:
            added = dialog.input(
                f"Nueva URL extra de catálogos (#{len(reviewed_extras) + 1}) · Vacío o cancelar = terminar",
                defaultt="",
                type=xbmcgui.INPUT_ALPHANUM,
            )
            if added is False or str(added or "").strip() == "":
                break
            clean_added = str(added).strip()
            if clean_added not in reviewed_extras:
                reviewed_extras.append(clean_added)

        cfg["extra_catalog_urls"] = reviewed_extras

    if save_config(cfg):
        clear_manifest_cache()
        notify(ADDON_NAME, "Configuración guardada en config.json", xbmcgui.NOTIFICATION_INFO)
        return cfg
    return None


def list_extra_catalogs(handle, addon_url, cfg, params):
    if handle < 0:
        return
    section = normalize_section_type(params.get("section"))
    extras = normalize_extra_catalog_urls(cfg.get("extra_catalog_urls") or [])
    extra_idx = parse_int_safe(params.get("extra_idx"), -1)
    if extra_idx < 0 or extra_idx >= len(extras):
        close_handle(handle, succeeded=False)
        return
    extra_url = extras[extra_idx]
    src_key = extra_catalog_source_key(extra_url)
    manifest, _ = fetch_manifest(extra_url, src_key)
    logo = str(manifest.get("logo") or "").strip()
    for cat in (manifest.get("catalogs") or []):
        if not isinstance(cat, dict):
            continue
        cat_id = str(cat.get("id") or "").strip()
        if not cat_id or normalize_section_type(cat.get("type")) != section:
            continue
        cat_type = str(cat.get("type") or section).strip()
        label = str(cat.get("name") or cat_id).strip()
        li = xbmcgui.ListItem(label=label)
        if logo:
            li.setArt({"icon": logo, "thumb": logo, "fanart": logo})
        xbmcplugin.addDirectoryItem(
            handle,
            build_plugin_url(addon_url, {
                "action": "catalog",
                "source": src_key,
                "manifest_url": extra_url,
                "type": cat_type,
                "id": cat_id,
            }),
            li,
            isFolder=True,
        )
    xbmcplugin.setContent(handle, "files")
    close_handle(handle, succeeded=True, cache_to_disc=True)