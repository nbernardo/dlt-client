import os
import time
import threading
import requests
from os import getenv as env
from pathlib import Path
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

FLASK_CALLBACK_URL = env("APP_SRV_ADDR")
LOCK_PREFIX = "lock."

# Tracks lock paths currently executing an HTTP /hook call inside this live process
_actively_processing = set()
_active_lock = threading.Lock()


def _is_pid_alive(pid: int) -> bool:
    """Checks at the OS level if a process ID is still running."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)  # Signal 0 does not kill; checks if process exists
    except ProcessLookupError:
        return False     # Process is dead/corrupted
    except PermissionError:
        return True      # Process exists (owned by another user)
    return True


class ListenFolderHandler(FileSystemEventHandler):
    def __init__(self, namespace: str, endpoint_url: str, pipeline_name: str, allowed_extensions=None):
        self.namespace = namespace
        self.endpoint_url = endpoint_url
        self.pipeline_name = pipeline_name
        self.allowed_extensions = allowed_extensions or {'.json', '.xml'}
        self._in_progress = set()

    def _is_eligible_file(self, file_path: Path) -> bool:
        name = file_path.name
        if name.startswith(".") or name.startswith(LOCK_PREFIX) or name.startswith('completed.'):
            return False
        return file_path.suffix.lower() in self.allowed_extensions

    def _claim_file(self, file_path: Path) -> Path | None:
        """Atomically renames 'file.ext' -> 'lock.<pid>.file.ext'."""
        pid = os.getpid()
        # Strip any old 'lock.<old_pid>.' prefix if reclaiming an abandoned lock
        clean_name = file_path.name
        if clean_name.startswith(LOCK_PREFIX):
            parts = clean_name.split(".", 2)
            clean_name = parts[2] if len(parts) == 3 else clean_name.removeprefix(LOCK_PREFIX)

        locked_path = file_path.with_name(f"{LOCK_PREFIX}{pid}.{clean_name}")
        try:
            file_path.rename(locked_path)
            return locked_path
        except (FileNotFoundError, FileExistsError, PermissionError):
            return None

    def _schedule_check(self, path_str: str):
        file_path = Path(path_str)
        if not self._is_eligible_file(file_path):
            return
        if file_path in self._in_progress:
            return

        self._in_progress.add(file_path)
        self._wait_until_ready(file_path)

    def _wait_until_ready(self, file_path: Path):
        """Waits until upload finishes, locks atomically, and calls Flask."""
        try:
            last_size = -1
            while True:
                if not file_path.exists():
                    return
                current_size = file_path.stat().st_size
                if current_size > 0 and current_size == last_size:
                    break
                last_size = current_size
                time.sleep(1.0)

            locked_path = self._claim_file(file_path)
            if not locked_path:
                return

            print(f"[REALTIME LOCKED & READY] {locked_path} (namespace: {self.namespace})")
            self._notify_endpoint(locked_path)

        finally:
            self._in_progress.discard(file_path)

    def _notify_endpoint(self, locked_path: Path):
        with _active_lock:
            if locked_path in _actively_processing:
                return
            _actively_processing.add(locked_path)

        payload = {
            "namespace": self.namespace,
            "file_path": str(locked_path),
            "pipeline": self.pipeline_name,
        }
        try:
            url = f"{self.endpoint_url.replace('https://', 'http://')}/hook"
            response = requests.post(url, json=payload, timeout=300)
            response.raise_for_status()
        except requests.RequestException as e:
            print(f"[ERROR] Endpoint failed for {locked_path} (file kept for recovery): {e}")
        finally:
            with _active_lock:
                _actively_processing.discard(locked_path)

    def on_created(self, event):
        if not event.is_directory:
            self._schedule_check(event.src_path)

    def on_modified(self, event):
        if not event.is_directory:
            self._schedule_check(event.src_path)

    def on_moved(self, event):
        if not event.is_directory:
            self._schedule_check(event.dest_path)


# --- Single-Thread Real-Time Observer + Single-Thread 5-Min Resiliency Poller ---
_observer = None
_poller_thread = None


def _is_lock_still_running(locked_path: Path) -> bool:
    """Checks if a locked file is actively being processed in memory or by a live OS PID."""
    with _active_lock:
        if locked_path in _actively_processing:
            return True

    # Parse PID from 'lock.<pid>.filename.ext'
    parts = locked_path.name.split(".", 2)
    if len(parts) == 3 and parts[1].isdigit():
        lock_pid = int(parts[1])
        # If it belongs to a different PID that is still alive, do not touch it
        if lock_pid != os.getpid() and _is_pid_alive(lock_pid):
            return True

    return False


def _fallback_poller_loop(poll_interval_sec: int = 60, stale_threshold_sec: int = 120):
    """Runs every defined interval; picks up missed files or abandoned/corrupted locks >15 min old."""
    while _observer and _observer.is_alive():
        time.sleep(poll_interval_sec)
        now = time.time()

        for watch, handlers in list(_observer._handlers.items()):
            folder = Path(watch.path)
            if not folder.exists() or not handlers:
                continue

            handler: ListenFolderHandler = next(iter(handlers))

            for file_path in folder.iterdir():
                if not file_path.is_file():
                    continue

                try:
                    age_sec = now - file_path.stat().st_mtime
                except FileNotFoundError:
                    continue

                if age_sec < stale_threshold_sec:
                    continue

                # Case 1: Unlocked file sitting >15 min (e.g., arrived while server was down)
                if handler._is_eligible_file(file_path):
                    locked_path = handler._claim_file(file_path)
                    if locked_path:
                        print(f"[POLLER] Claimed missed file ({int(age_sec)}s old): {locked_path}")
                        handler._notify_endpoint(locked_path)

                # Case 2: Locked file >15 min old -> check if owner process is dead/corrupted
                elif file_path.name.startswith(LOCK_PREFIX):
                    if _is_lock_still_running(file_path):
                        print(f"[POLLER] Skipping {file_path.name}; process still actively running.")
                        continue

                    reclaimed_path = handler._claim_file(file_path)
                    if reclaimed_path:
                        print(f"[POLLER] Reclaimed corrupted/abandoned lock ({int(age_sec)}s old): {reclaimed_path}")
                        handler._notify_endpoint(reclaimed_path)


def start_watch_for_pipeline(
    folder_path: str,
    namespace: str,
    pipeline_name: str,
    endpoint_url: str = FLASK_CALLBACK_URL,
    poll_interval_sec: int = 60, #300,
    stale_threshold_sec: int = 120, #900,
    polling = False
):
    global _observer, _poller_thread
    path_str = str(Path(folder_path).resolve())
    Path(path_str).mkdir(parents=True, exist_ok=True)

    if _observer is None or not _observer.is_alive():
        _observer = Observer()
        _observer.start()

    if polling:
        if _poller_thread is None or not _poller_thread.is_alive():
            _poller_thread = threading.Thread(
                target=_fallback_poller_loop,
                args=(poll_interval_sec, stale_threshold_sec),
                daemon=True,
            )
            _poller_thread.start()

    already_watched = any(w.path == path_str for w in _observer._watches)
    if not already_watched:
        handler = ListenFolderHandler(
            namespace=namespace,
            endpoint_url=endpoint_url,
            pipeline_name=pipeline_name,
        )
        _observer.schedule(handler, path=path_str, recursive=False)
        print(f"Listening to {path_str} of {namespace} namespace (Active OS watches: {len(_observer._watches)})")
