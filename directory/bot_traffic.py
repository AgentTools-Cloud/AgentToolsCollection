"""Daily counts of crawlers and automated clients reading agent-tools.cloud.

Reads the site's nginx access logs (current, rotated and gzipped) and stores
one row per UTC day and user agent family in `bot_traffic`. Only the family
name and the request count are kept: no IP address, path or full user agent.
A complete day is written once both its log files are available; today is
skipped until tomorrow.
"""
from __future__ import annotations

import glob
import gzip
import logging
import os
import re
import time
from collections import Counter
from datetime import datetime, timezone

log = logging.getLogger(__name__)

LOG_GLOB = os.environ.get("AGENT_TOOLS_ACCESS_LOG",
                          "/var/log/nginx/agent-tools.cloud.access.log")
BACKFILL_DAYS = 30

SCHEMA = """
CREATE TABLE IF NOT EXISTS bot_traffic (
    day TEXT NOT NULL,          -- UTC YYYY-MM-DD
    category TEXT NOT NULL,
    agent TEXT NOT NULL,
    requests INTEGER NOT NULL,
    PRIMARY KEY (day, category, agent)
) WITHOUT ROWID;
"""

# (regex on the user agent, category, family name); first match wins.
_RULES = [
    (r"ChatGPT-User", "AI assistant (user request)", "ChatGPT-User"),
    (r"OAI-SearchBot", "AI search crawler", "OAI-SearchBot"),
    (r"GPTBot", "AI training crawler", "GPTBot"),
    (r"Claude-User", "AI assistant (user request)", "Claude-User"),
    (r"Claude-SearchBot", "AI search crawler", "Claude-SearchBot"),
    (r"ClaudeBot|anthropic-ai", "AI training crawler", "ClaudeBot"),
    (r"Perplexity-User", "AI assistant (user request)", "Perplexity-User"),
    (r"PerplexityBot", "AI search crawler", "PerplexityBot"),
    (r"MistralAI-User", "AI assistant (user request)", "MistralAI-User"),
    (r"DuckAssistBot", "AI search crawler", "DuckAssistBot"),
    (r"YouBot", "AI search crawler", "YouBot"),
    (r"ExaSearchBot|Exabot", "AI search crawler", "Exa"),
    (r"Epochal-Search", "AI search crawler", "Epochal-Search"),
    (r"Google-Extended|GoogleOther", "AI training crawler", "GoogleOther"),
    (r"meta-externalagent|meta-externalfetcher|meta-webindexer|FacebookBot", "AI training crawler", "Meta"),
    (r"ElevenlabsCrawler", "AI training crawler", "ElevenLabs"),
    (r"Bytespider", "AI training crawler", "Bytespider"),
    (r"Amazonbot", "AI training crawler", "Amazonbot"),
    (r"Applebot-Extended", "AI training crawler", "Applebot-Extended"),
    (r"CCBot", "AI training crawler", "CCBot"),
    (r"cohere-ai|cohere-training", "AI training crawler", "Cohere"),
    (r"Diffbot", "AI training crawler", "Diffbot"),
    (r"Timpibot|ImagesiftBot|omgili", "AI training crawler", "Other AI crawler"),
    (r"Googlebot", "Search engine", "Googlebot"),
    (r"bingbot|BingPreview", "Search engine", "Bingbot"),
    (r"Applebot", "Search engine", "Applebot"),
    (r"YandexBot|YandexRenderResources", "Search engine", "YandexBot"),
    (r"Baiduspider", "Search engine", "Baiduspider"),
    (r"DuckDuckBot", "Search engine", "DuckDuckBot"),
    (r"PetalBot", "Search engine", "PetalBot"),
    (r"SeznamBot|Qwantbot|Sogou|Yeti/", "Search engine", "Other search engine"),
    (r"AhrefsBot", "SEO and monitoring", "AhrefsBot"),
    (r"SemrushBot", "SEO and monitoring", "SemrushBot"),
    (r"MJ12bot", "SEO and monitoring", "MJ12bot"),
    (r"DotBot|BLEXBot|DataForSeoBot|SeekportBot|serpstatbot", "SEO and monitoring", "Other SEO crawler"),
    (r"UptimeRobot|Pingdom|StatusCake|Better ?Stack|Site24x7", "SEO and monitoring", "Uptime monitor"),
    (r"Twitterbot|facebookexternalhit|LinkedInBot|Slackbot|Discordbot|TelegramBot|WhatsApp",
     "Link preview", "Link preview"),
    (r"agent-tools\.cloud-crawler", "Our own crawler", "agent-tools.cloud"),
    (r"BrickBlueBot|AgenstryBot|Agentalog|MCPCensus|x402scan|402index", "Directory or registry crawler", None),
    (r"mcp|MCP|modelcontextprotocol", "Agent or MCP client", "MCP client"),
    (r"a2a|A2A", "Agent or MCP client", "A2A client"),
    (r"python-httpx|python-requests|aiohttp|urllib", "Script or SDK", "Python HTTP library"),
    (r"^node$|node-fetch|undici|axios|got \(", "Script or SDK", "Node.js HTTP library"),
    (r"Go-http-client", "Script or SDK", "Go HTTP library"),
    (r"^curl/|Wget", "Script or SDK", "curl or wget"),
    (r"okhttp|Java/|Apache-HttpClient", "Script or SDK", "Java HTTP library"),
    (r"bot|crawler|spider|scrap", "Other crawler", None),
]
# For rules without a fixed family name: the crawler's own product token.
_BOT_TOKEN = re.compile(r"([A-Za-z][\w.-]*(?:bot|crawler|spider|scraper|Bot|Crawler|Spider))\b", re.I)
_COMPILED = [(re.compile(rx, 0 if rx.startswith("^node") else re.I), cat, name)
             for rx, cat, name in _RULES]
_LINE = re.compile(r'\[(?P<t>\d\d/\w{3}/\d{4}:\d\d:\d\d:\d\d [+-]\d{4})\] "[^"]*" \d{3} .*? ua="(?P<ua>[^"]*)"')


def classify(ua: str) -> tuple[str, str]:
    ua = (ua or "").strip()
    if not ua or ua == "-":
        return "Script or SDK", "No user agent"
    for rx, cat, name in _COMPILED:
        if rx.search(ua):
            if name is None:
                m = _BOT_TOKEN.search(ua)
                name = (m.group(1) if m else re.split(r"[/\s;(]", ua, 1)[0])[:40] or "Other"
            return cat, name
    if not ua.startswith(("Mozilla/", "Opera/")):
        # A named client that is not a browser: keep its product token only.
        token = re.split(r"[/\s;(]", ua, 1)[0][:40] or "Other"
        return "Other automated client", token
    return "Browser or unknown", "Browser or unknown"


def _utc_day(stamp: str) -> str | None:
    try:
        t = datetime.strptime(stamp, "%d/%b/%Y:%H:%M:%S %z")
    except ValueError:
        return None
    return t.astimezone(timezone.utc).strftime("%Y-%m-%d")


def _open(path):
    return gzip.open(path, "rt", errors="replace") if path.endswith(".gz") else \
        open(path, errors="replace")


def _files(base: str, days: int) -> list[str]:
    paths = [p for p in glob.glob(base + "*") if re.search(r"\.log(\.\d+(\.gz)?)?$", p)]
    def order(p):
        m = re.search(r"\.log\.(\d+)", p)
        return int(m.group(1)) if m else 0
    return sorted(paths, key=order)[: days + 2]


def scan(base: str = LOG_GLOB, days: int = 2) -> dict[str, Counter]:
    """{utc_day: Counter((category, agent) -> requests)} from the newest log files."""
    out: dict[str, Counter] = {}
    for path in _files(base, days):
        try:
            with _open(path) as fh:
                for line in fh:
                    m = _LINE.search(line)
                    if not m:
                        continue
                    day = _utc_day(m["t"])
                    if day is None:
                        continue
                    out.setdefault(day, Counter())[classify(m["ua"])] += 1
        except OSError as e:
            log.warning("bot traffic: cannot read %s: %r", path, e)
    return out


def cmd_bot_traffic(conn_factory, base: str = LOG_GLOB) -> dict:
    """Write complete UTC days (not today) to bot_traffic; backfill on first run."""
    with conn_factory() as c:
        c.executescript(SCHEMA)
        have = {r[0] for r in c.execute("SELECT DISTINCT day FROM bot_traffic")}
    days = BACKFILL_DAYS if not have else 3
    counts = scan(base, days)
    today = time.strftime("%Y-%m-%d", time.gmtime())
    oldest = min(counts) if counts else None
    written = {}
    with conn_factory() as c:
        for day, ctr in sorted(counts.items()):
            # today is partial, and so is the oldest UTC day in the files read
            # (a local-time log file starts mid-way through a UTC day)
            if day >= today or day == oldest:
                continue
            c.execute("DELETE FROM bot_traffic WHERE day=?", (day,))
            c.executemany("INSERT INTO bot_traffic(day, category, agent, requests) VALUES (?,?,?,?)",
                          [(day, cat, agent, n) for (cat, agent), n in ctr.items()])
            written[day] = sum(ctr.values())
    return written
