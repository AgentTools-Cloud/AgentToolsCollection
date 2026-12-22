"""Templates as the process started with them.

Jinja reloads a template whose file changed. A release changes the files under processes that still run the
old code: the rolling restart leaves the second instance on it for about 25 seconds, and a new template that
uses a global, a filter or a context variable added by the same release fails there. On 2026-12-22 four pages
answered 500 that way ('mcp_auth' is undefined). A frozen environment compiles its templates once, at startup,
and does not look at the files again, so a process renders old pages with old code until it is restarted.
"""
from __future__ import annotations

import logging
import os

import jinja2

log = logging.getLogger(__name__)


def freeze(templates, names=None) -> int:
    """Compile the templates of this Jinja2Templates now and stop reloading them; returns how many compiled.

    Call it when every global, filter and test is registered: a template that names an unknown filter does
    not compile. Such a template is left out with a warning (the article pages when articles are off) and
    fails on use as it did before. `names` limits the set for an environment that renders only some of the
    directory. AGENT_TOOLS_TEMPLATE_RELOAD=1 leaves the environment alone, for editing templates locally.
    """
    if os.getenv("AGENT_TOOLS_TEMPLATE_RELOAD") == "1":
        return 0
    env = templates.env
    env.cache = {}      # no eviction: a template dropped from the cache would be read from the files again
    compiled = 0
    for name in sorted(names if names is not None else env.list_templates()):
        try:
            env.get_template(name)
        except jinja2.TemplateError as exc:
            log.warning("template %s does not compile in this process and is not frozen: %s", name, exc)
        else:
            compiled += 1
    env.auto_reload = False
    return compiled
