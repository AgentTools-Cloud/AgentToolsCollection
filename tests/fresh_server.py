"""A new instance of server.py for tests that run the app's lifespan.

The lifespan runs the discovery MCP's StreamableHTTPSessionManager, which may
run only once per instance. FastMCP keeps that manager on the shared
directory.mcp_app.discover_mcp object, so a second `with TestClient(server.app)`
in the same pytest process fails with "can only be called once per instance".
Clearing it and loading server.py as a new module gives the app a new manager.
"""
import importlib.util
import itertools
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
_count = itertools.count()


def load():
    import types
    from directory.mcp_app import discover_mcp
    previous = discover_mcp._session_manager
    discover_mcp._session_manager = None
    spec = importlib.util.spec_from_file_location(
        "server_fresh_%d" % next(_count), _ROOT / "server.py")
    module = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(module)
        manager = discover_mcp._session_manager
    finally:
        # Leave the shared object as other tests' `import server` left it.
        discover_mcp._session_manager = previous
    # This module's lifespan runs the manager its own /mcp-discovery mount uses.
    module.discover_mcp = types.SimpleNamespace(session_manager=manager)
    return module
