import os
import pathlib
import time

import pytest

# A listing that gave no answer is asked again a minute later; tests do not wait for it.
os.environ.setdefault("AGENT_TOOLS_ASK_AGAIN_GAP", "0")

# The daily run counts crawlers from the site's access logs. On the production host, where the release gate
# runs, those exist: every test that made a full run against an empty database read a month of them.
os.environ["AGENT_TOOLS_ACCESS_LOG"] = "/nonexistent/access.log"

# Live-copy scripts run at import time: under pytest an earlier module has already bound
# directory.db to the default (production) path, so they must never be collected.
collect_ignore = sorted(p.name for p in pathlib.Path(__file__).parent.glob("test_*.py")
                        if "live_copy_guard" in p.read_text(encoding="utf-8", errors="ignore"))


@pytest.fixture(autouse=True)
def _search_terms_stay_in_memory():
    """A search made by a test must not start the background flush of search terms.

    The flush (directory.search_terms) is due 30 seconds after the last one and writes search-terms.db next to
    the database, here the test's temporary directory, from its own thread. A test that ends meanwhile fails
    removing that directory ("Directory not empty"), or finds the file where it expects none. Three tests
    failed that way in December 2026, each only now and then and only in the full run. Every test starts
    with a fresh window and nothing pending; a test that wants a flush calls search_terms.flush() itself.
    """
    from directory import search_terms
    with search_terms._lock:
        search_terms._pending.clear()
        search_terms._pending_tags.clear()
        search_terms._last_flush = time.monotonic()
    yield
