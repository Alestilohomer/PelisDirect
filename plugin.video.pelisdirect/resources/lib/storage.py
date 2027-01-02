def atomic_write_json(target_path, data):
    os.makedirs(DATA_DIR, exist_ok=True)
    lock_path = f"{target_path}.lock"
    tmp_path = f"{target_path}.{os.getpid()}.{threading.get_ident()}.tmp"
    lock_fd = None
    try:
        encoded = _serialize_json_safe(data)
        lock_fd = open(lock_path, "a+", encoding="utf-8")
        if fcntl is not None:
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX)
        with open(tmp_path, "w", encoding="utf-8") as f:
            f.write(encoded)
            f.flush()
            if target_path in (CONFIG_PATH, TRAKT_AUTH_PATH):
                try:
                    os.fsync(f.fileno())
                except Exception:
                    pass
        os.replace(tmp_path, target_path)
        return True
    except Exception as exc:
        log(f"Error escribiendo JSON atómico '{target_path}': {exc}", xbmc.LOGWARNING)
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except Exception:
            pass
        return False
    finally:
        if lock_fd is not None:
            try:
                if fcntl is not None:
                    fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
                lock_fd.close()
            except Exception:
                pass