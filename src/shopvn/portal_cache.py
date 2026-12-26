"""Bounded, in-memory cache for portal response snapshots, not source freshness."""

from collections import OrderedDict
from concurrent.futures import Future
from dataclasses import dataclass
from threading import Lock
from time import monotonic, time


@dataclass(frozen=True)
class Entry:
    value: dict
    loaded: float
    loaded_unix: float


class PortalCache:
    def __init__(self, *, ttl=120, max_stale=300, capacity=128, inflight_limit=12, clock=monotonic):
        self.ttl, self.max_stale, self.capacity = ttl, max_stale, capacity
        self.inflight_limit, self.clock = inflight_limit, clock
        self.entries = OrderedDict()
        self.pending = {}
        self.lock = Lock()

    def get(self, key, load, *, refresh=False, enqueue=None, ttl=None):
        limit = self.ttl if ttl is None else ttl
        with self.lock:
            old = self.entries.get(key)
            age = self.clock() - old.loaded if old else float("inf")
            if old:
                self.entries.move_to_end(key)
            pending = self.pending.get(key)
            if old and ((not refresh and age < limit) or (pending and age <= self.max_stale)):
                return old, "hit" if age < limit else "stale"
            leader = pending is None
            if leader:
                if len(self.pending) >= self.inflight_limit:
                    raise RuntimeError("Too many pending portal queries")
                pending = self.pending[key] = Future()
        if not leader:
            return pending.result(timeout=12), "shared"
        if enqueue is not None and old and age <= self.max_stale:
            enqueue(self._fill, key, load, pending)
            return old, "stale"
        try:
            return self._fill(key, load, pending), "miss"
        except Exception:
            if old and self.clock() - old.loaded <= self.max_stale and not refresh:
                return old, "stale"
            raise

    def _fill(self, key, load, pending):
        try:
            entry = Entry(load(), self.clock(), time())
            with self.lock:
                self.entries[key] = entry
                self.entries.move_to_end(key)
                if len(self.entries) > self.capacity:
                    self.entries.popitem(last=False)
            pending.set_result(entry)
            return entry
        except Exception as exc:
            pending.set_exception(exc)
            raise
        finally:
            with self.lock:
                self.pending.pop(key, None)

    def age(self, key):
        with self.lock:
            entry = self.entries.get(key)
            return self.clock() - entry.loaded if entry else float("inf")
