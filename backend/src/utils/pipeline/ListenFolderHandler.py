import time
import requests
from pathlib import Path
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

class ListenFolderHandler(FileSystemEventHandler):

    def __init__(self, namespace: str, endpoint_url: str, pipeline_name: str, allowed_extensions=None):
        self.namespace = namespace
        self.endpoint_url = endpoint_url
        self.pipeline_name = pipeline_name
        self.allowed_extensions = allowed_extensions or {'.json', '.xml', '.csv'}
        self._in_progress = set()


    def _schedule_check(self, path_str: str):
        file_path = Path(path_str)

        # Ignore hidden/temp upload files (e.g., .filepart, .tmp, .DS_Store)
        if file_path.name.startswith(".") or file_path.suffix.lower() not in self.allowed_extensions:
            return

        if file_path in self._in_progress:
            return
        
        self._in_progress.add(file_path)
        self._wait_until_ready(file_path)


    def _wait_until_ready(self, file_path: Path):
        """Waits until FTP/SFTP or web upload finishes writing bytes, then notifies Flask."""
        try:
            last_size = -1
            while True:
                if not file_path.exists():
                    return  # File was deleted or renamed mid-transfer
                current_size = file_path.stat().st_size
                if current_size > 0 and current_size == last_size:
                    break  # File size stopped growing -> transfer complete
                last_size = current_size
                time.sleep(1.0)

            print(f"[READY FOR INGESTION] {file_path} (namespace: {self.namespace})")
            self._notify_endpoint(file_path)

        finally:
            self._in_progress.discard(file_path)


    def _notify_endpoint(self, file_path: Path):
        payload = { 'namespace': self.namespace, 'file_path' : str(file_path), 'pipeline': self.pipeline_name }
        try:
            response = requests.post(f'{self.endpoint_url.replace('https://','http://')}/hook', json=payload, timeout=60)
            response.raise_for_status()
        except requests.RequestException as e:
            print(f"[ERROR] Failed calling endpoint for {file_path}: {e}")


    def on_created(self, event):
        if not event.is_directory:
            self._schedule_check(event.src_path)


    def on_modified(self, event):
        if not event.is_directory:
            self._schedule_check(event.src_path)


    def on_moved(self, event):
        if not event.is_directory:
            self._schedule_check(event.dest_path)



_observer = None
from os import getenv as env
FLASK_CALLBACK_URL = env('APP_SRV_ADDR')

def start_watch_for_pipeline(folder_path: str, namespace: str, pipeline_name: str, endpoint_url: str = FLASK_CALLBACK_URL):
    global _observer
    path_str = str(Path(folder_path).resolve())
    Path(path_str).mkdir(parents=True, exist_ok=True)

    if _observer is None or not _observer.is_alive():
        _observer = Observer()
        _observer.start()

    already_watched = any(w.path == path_str for w in _observer._watches)
    if not already_watched:
        handler = ListenFolderHandler(namespace=namespace, endpoint_url=endpoint_url, pipeline_name=pipeline_name)
        _observer.schedule(handler, path=path_str, recursive=False)
        print(f"Listening to {path_str} of {namespace} namespace (Active OS watches: {len(_observer._watches)})")


def stop_watch(folder_path: str):
    if not _observer:
        return
    path_str = str(Path(folder_path).resolve())
    for watch in list(_observer._watches):
        if watch.path == path_str:
            _observer.unschedule(watch)
            break

