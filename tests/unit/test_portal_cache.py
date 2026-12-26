from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from shopvn.portal_cache import PortalCache


def test_cache_revalidates_while_serving_expired_entry():
    now = [0]
    cache = PortalCache(ttl=10, max_stale=20, clock=lambda: now[0])
    work = []
    assert cache.get("key", lambda: {"v": 1})[1] == "miss"
    now[0] = 11
    entry, state = cache.get("key", lambda: {"v": 2}, enqueue=lambda *args: work.append(args))
    assert (entry.value["v"], state, len(work)) == (1, "stale", 1)
    assert cache.get("key", lambda: pytest.fail("already refreshing"))[1] == "stale"
    function, *args = work[0]
    function(*args)
    assert cache.get("key", lambda: pytest.fail("fresh"))[0].value["v"] == 2


def test_cache_accepts_shorter_ttl_for_live_views():
    now = [0]
    cache = PortalCache(ttl=120, max_stale=300, clock=lambda: now[0])
    cache.get("live", lambda: {"v": 1})
    now[0] = 6
    entry, state = cache.get("live", lambda: {"v": 2}, ttl=5)
    assert (entry.value["v"], state) == (2, "miss")
    assert cache.get("live", lambda: pytest.fail("within default ttl"))[1] == "hit"


def test_cache_error_cannot_extend_stale_lifetime():
    now = [0]
    cache = PortalCache(ttl=10, max_stale=20, clock=lambda: now[0])
    cache.get("key", dict)

    def failed():
        raise OSError("Trino unavailable")

    now[0] = 11
    assert cache.get("key", failed)[1] == "stale"
    now[0] = 21
    with pytest.raises(OSError):
        cache.get("key", failed)


def test_cache_has_one_loader_per_key_and_bounded_storage():
    cache = PortalCache(capacity=1)
    entered, finish = Event(), Event()

    def load():
        entered.set()
        assert finish.wait(3)
        return {"data": 1}

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(cache.get, "key", load)
        assert entered.wait(3)
        second = pool.submit(cache.get, "key", lambda: pytest.fail("duplicate load"))
        finish.set()
        assert first.result()[0] is second.result()[0]
    cache.get("another", dict)
    assert cache.age("key") == float("inf")
