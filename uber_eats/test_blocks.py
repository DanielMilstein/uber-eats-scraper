"""A block is never retried: one blocked call costs exactly one request to
Uber, and a block seen by a parallel call stops the other from retrying.
Offline: egress.new_session is replaced by a fake, no network.

    python -m pytest uber_eats/test_blocks.py -q
"""
import json
import os
import re
import sys
import threading
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config  # noqa: E402
import routes  # noqa: E402
from bottle import request, response  # noqa: E402
from uber_eats import fetch as F, schemas, shared, stores  # noqa: E402

STORE = "65686398-f585-439b-ae4c-dabe058a0a60"
# The app's block classifier (precio-listo src/lib/server/scraper-client.ts BLOCKED).
APP_BLOCKED = re.compile(r"HTTP 403|HTTP 429|returned HTML")
STORE_DATA = {"uuid": STORE, "slug": "lider", "title": "Lider", "currencyCode": "CLP",
              "location": {"latitude": -33.4, "longitude": -70.6}}


class Resp:
    def __init__(self, status, text):
        self.status_code, self.text, self.headers = status, text, {}

    def json(self):
        return json.loads(self.text)


class Session:
    """Answers each RPC from `plan` (rpc name -> list of answers: a status,
    "html", an exception, or a callable run first that returns one of those)
    and records every request in `seen`."""

    def __init__(self, plan, seen):
        self.plan, self.seen = plan, seen
        self.cookies = type("Jar", (), {"clear": lambda jar: None})()

    def post(self, url, json=None, headers=None, timeout=None):
        name = url.split("/_p/api/")[1].split("?")[0]
        self.seen.append(name)
        answer = self.plan[name].pop(0)
        if callable(answer):
            answer = answer()
        if isinstance(answer, Exception):
            raise answer
        if answer == "html":
            return Resp(200, "<html>challenge</html>")
        data = STORE_DATA if name == "getStoreV1" else {"catalogSectionsMap": {}}
        body = {"status": "success", "data": data} if answer == 200 else {"status": "failure"}
        return Resp(answer, globals()["json"].dumps(body))

    def close(self):
        pass


@pytest.fixture
def uber(monkeypatch):
    """(plan, seen) with three attempts per call and no backoff sleep."""
    plan, seen = {}, []
    F._drop_session()
    monkeypatch.setattr(F, "_last_block", (float("-inf"), ""))
    monkeypatch.setattr(F.egress, "new_session", lambda exit=None, impersonate=None: Session(plan, seen))
    monkeypatch.setattr(config, "MAX_RETRIES", 3)
    monkeypatch.setattr(config, "RETRY_BACKOFF", 0)
    with shared._lock:
        shared._memo.clear()
        shared._stores.clear()
    yield plan, seen
    F._drop_session()


def store_call():
    return F.rpc("getStoreV1", {"storeUuid": STORE}, label="store")


@pytest.mark.parametrize("answer,text", [(403, "HTTP 403 on store"), (429, "HTTP 429 on store"),
                                         ("html", "store returned HTML, not JSON")])
def test_a_blocked_call_makes_exactly_one_request(uber, answer, text):
    plan, seen = uber
    plan["getStoreV1"] = [answer, 200, 200]
    with pytest.raises(F.UberEatsBlocked) as caught:
        store_call()
    assert seen == ["getStoreV1"]
    assert str(caught.value) == text and APP_BLOCKED.search(str(caught.value))


def test_transient_errors_are_still_retried(uber):
    plan, seen = uber
    plan["getStoreV1"] = [RuntimeError("connection reset"), 502, 200]
    assert store_call()["uuid"] == STORE
    assert seen == ["getStoreV1"] * 3


def test_a_block_on_a_retry_ends_the_call(uber):
    plan, seen = uber
    plan["getStoreV1"] = [502, 403, 200]
    with pytest.raises(F.UberEatsBlocked):
        store_call()
    assert seen == ["getStoreV1"] * 2


def test_menu_search_with_a_blocked_store_lookup_sends_nothing_else(uber):
    # The app passes no location, so the store lookup runs first, alone.
    plan, seen = uber
    plan["getStoreV1"] = [403, 200, 200]
    plan["getInStoreSearchV1"] = [200]
    with pytest.raises(F.UberEatsBlocked):
        stores.menu_search(STORE, "leche")
    assert seen == ["getStoreV1"]


def test_a_block_in_a_parallel_sibling_stops_the_other_retrying(uber):
    # With a location both lookups leave at once; once the store lookup is
    # refused, the search's transient failure is not retried.
    plan, seen = uber
    search_sent = threading.Event()

    def blocked_after_search_sent():
        assert search_sent.wait(5)
        return 403

    def failing_after_the_block():
        search_sent.set()
        deadline = time.time() + 5
        while F._last_block[0] == float("-inf") and time.time() < deadline:
            time.sleep(0.005)
        return 502

    plan["getStoreV1"] = [blocked_after_search_sent, 200, 200]
    plan["getInStoreSearchV1"] = [failing_after_the_block, 200, 200]
    with pytest.raises(F.UberEatsBlocked) as caught:
        stores.menu_search(STORE, "leche", location={"latitude": -33.4, "longitude": -70.6})
    assert sorted(seen) == ["getInStoreSearchV1", "getStoreV1"]
    assert APP_BLOCKED.search(str(caught.value))


def test_the_route_error_matches_the_app_block_classifier(uber):
    plan, seen = uber
    plan["getStoreV1"] = [403, 200, 200]
    request.bind({"REQUEST_METHOD": "GET", "PATH_INFO": "/stores/menu/search",
                  "QUERY_STRING": f"store={STORE}&query=leche"})
    body = json.loads(routes.call("/stores/menu/search", schemas.MenuSearchSchema, stores.menu_search))
    assert response.status_code == 500 and seen == ["getStoreV1"]
    assert body == {"error": "uber-eats stores/menu/search failed: HTTP 403 on store"}
    assert APP_BLOCKED.search(body["error"])
