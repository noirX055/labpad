import json
import time
from pathlib import Path
from threading import Lock
from typing import Any, Dict, Optional

from shared.config import DATA_DIR, ServiceConfig


class IsolatedRedisClient:
    """
    Isolated Redis logical database client (Database-per-Service).
    In Docker/K8s: connects to real Redis container (`redis://redis:6379/{db_index}`).
    In local environment without Redis daemon: uses an isolated persistent JSON store (`data/redis_db{db_index}.json`)
    with full TTL support so all 12 microservices work out-of-the-box anywhere.
    """

    def __init__(self, env_key: str, db_index: int):
        self.db_index = db_index
        self.redis_url = ServiceConfig.get_redis_url(env_key, db_index)
        self._real_redis = None
        self._lock = Lock()
        self._fallback_file: Path = DATA_DIR / f"redis_db{db_index}.json"

        try:
            import redis  # type: ignore

            client = redis.Redis.from_url(self.redis_url, decode_responses=True, socket_connect_timeout=0.5)
            client.ping()
            self._real_redis = client
        except Exception:
            self._real_redis = None
            if not self._fallback_file.exists():
                self._save_local({})

    def _load_local(self) -> Dict[str, Any]:
        try:
            if not self._fallback_file.exists():
                return {}
            data = json.loads(self._fallback_file.read_text(encoding="utf-8"))
            now = time.time()
            expired = [
                k for k, v in data.items() if v.get("exp") is not None and v["exp"] < now
            ]
            if expired:
                for k in expired:
                    del data[k]
                self._save_local(data)
            return data
        except Exception:
            return {}

    def _save_local(self, data: Dict[str, Any]) -> None:
        self._fallback_file.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")

    def set(self, key: str, value: Any, ttl_seconds: Optional[int] = None) -> None:
        serialized = json.dumps(value, ensure_ascii=False) if not isinstance(value, str) else value
        if self._real_redis is not None:
            try:
                if ttl_seconds:
                    self._real_redis.setex(key, ttl_seconds, serialized)
                else:
                    self._real_redis.set(key, serialized)
                return
            except Exception:
                self._real_redis = None

        with self._lock:
            data = self._load_local()
            data[key] = {
                "val": serialized,
                "exp": (time.time() + ttl_seconds) if ttl_seconds else None,
            }
            self._save_local(data)

    def get(self, key: str) -> Optional[str]:
        if self._real_redis is not None:
            try:
                return self._real_redis.get(key)
            except Exception:
                self._real_redis = None

        with self._lock:
            data = self._load_local()
            entry = data.get(key)
            return entry["val"] if entry else None

    def get_json(self, key: str) -> Optional[Any]:
        raw = self.get(key)
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except Exception:
            return raw

    def delete(self, key: str) -> None:
        if self._real_redis is not None:
            try:
                self._real_redis.delete(key)
                return
            except Exception:
                self._real_redis = None

        with self._lock:
            data = self._load_local()
            if key in data:
                del data[key]
                self._save_local(data)

    def ping(self) -> bool:
        if self._real_redis is not None:
            try:
                return bool(self._real_redis.ping())
            except Exception:
                pass
        return True
