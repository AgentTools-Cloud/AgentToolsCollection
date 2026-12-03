"""No application startup, production DB, HTTP requests or mail side effects."""
import ast
from contextlib import closing
from pathlib import Path
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock
from urllib.parse import parse_qs, urlencode, urlsplit

from fastapi import APIRouter, FastAPI, Query, Request
from fastapi.responses import HTMLResponse
from fastapi.testclient import TestClient
from fastapi.templating import Jinja2Templates

ROOT = Path(__file__).resolve().parents[1]


class CategoryBrowseTests(unittest.TestCase):
    def setUp(self):
        # Execute actual category functions only: never import jobs/auth or
        # run startup migrations just to test a rendered page.
        tree = ast.parse((ROOT / 'directory/routes.py').read_text())
        selected = []
        for node in tree.body:
            if isinstance(node, ast.FunctionDef) and node.name in ('_category_rows', 'categories_page'):
                selected.append(node)
            elif isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id in (
                    '_CATEGORY_PAGE_SIZE', '_CATEGORY_CACHE_TTL', '_category_cache_lock', '_CATEGORY_KINDS'
                ) for t in node.targets):
                selected.append(node)
        self.conn = Mock()
        self.open = Mock(return_value=self.conn)
        self.rows = [{'category': f'tag-{i:04d}', 'count': 1} for i in range(151)]
        self.db = SimpleNamespace(**{n: Mock(return_value=self.rows) for n in
                                     ('list_categories', 'mcp_categories', 'a2a_categories')})
        self.db.get_meta = Mock(return_value='')
        templates = Jinja2Templates(directory=str(ROOT / 'directory/templates'))
        templates.env.globals.update(build_version='test', current_user=lambda r: None)
        ns = dict(closing=closing, threading=threading, time=time, urlencode=urlencode,
                  Query=Query, Request=Request, HTMLResponse=HTMLResponse,
                  _category_cache={}, _conn=self.open, db=self.db, router=APIRouter(), TEMPLATES=templates)
        exec(compile(ast.Module(body=selected, type_ignores=[]), str(ROOT / 'directory/routes.py'), 'exec'), ns)
        self.ns = ns
        app = FastAPI(); app.include_router(ns['router']); self.client = TestClient(app)

    def test_bounded_pages_and_all_long_tail_accessible(self):
        bodies = [self.client.get(f'/categories?kind=a2a&page={p}').text for p in (1, 2, 3)]
        self.assertEqual([x.count('data-category-link') for x in bodies], [60, 60, 31])
        for i in range(151):
            self.assertEqual(sum(f'data-search-q="tag-{i:04d}"' in x for x in bodies), 1)
        self.assertFalse(any('?q=tag-' in x for x in bodies))
        self.assertIn('/categories?kind=a2a&amp;page=2', bodies[0])
        self.assertNotIn('q=&amp;', bodies[0])
        self.db.a2a_categories.assert_called_once()
        self.assertEqual(self.conn.close.call_count, 3)

    def test_templates_have_no_crawlable_search_links(self):
        for path in (ROOT / 'directory/templates').glob('*.html'):
            text = path.read_text()
            self.assertNotRegex(text, r'href="[^"]*[?&]q=', path.name)
        self.assertIn('[data-search-path]', (ROOT / 'directory/templates/base.html').read_text())

    def test_x402_correct_destination_and_encoding(self):
        self.db.list_categories.return_value = [{'category': 'a&b /中文', 'count': 3}]
        text = self.client.get('/categories').text
        self.assertIn('/x402?category=a%26b+%2F', text)
        self.assertNotIn('href="/?category=', text)

    def test_filter_preserved_and_no_query_cache_growth(self):
        text = self.client.get('/categories?kind=a2a&q=TAG-00&page=2').text
        self.assertIn('q=TAG-00&amp;page=1', text)
        self.assertEqual(text.count('data-category-link'), 40)
        for q in ('empty', 'tag-0149', 'tag-0000'):
            self.client.get('/categories', params={'kind': 'a2a', 'q': q})
        self.assertEqual(len(self.ns['_category_cache']), 1)
        self.db.a2a_categories.assert_called_once()

    def test_validation_empty_and_clamped_page(self):
        for suffix in ('kind=no', 'page=0', 'page=-1', 'page=100001', 'q='+'x'*201):
            self.assertEqual(self.client.get('/categories?'+suffix).status_code, 422)
        self.assertIn('No matching topics', self.client.get('/categories?q=absent').text)
        self.assertIn('Page 3 of 3', self.client.get('/categories?page=999').text)

    def test_cache_expiry_and_failure_closes(self):
        self.client.get('/categories')
        self.ns['_category_cache']['x402'] = (-1000, self.rows)
        self.client.get('/categories')
        self.assertEqual(self.db.list_categories.call_count, 2)
        self.db.mcp_categories.side_effect = ValueError('fixture')
        with self.assertRaises(ValueError): self.client.get('/categories?kind=mcp')
        self.assertEqual(self.conn.close.call_count, 3)

    def test_html_escape(self):
        self.db.list_categories.return_value = [{'category': '<script>alert(1)</script>', 'count': 1}]
        text = self.client.get('/categories').text
        self.assertNotIn('<script>alert(1)</script>', text)
        self.assertIn('&lt;script&gt;', text)


class DirectoryNavigationTests(unittest.TestCase):
    def fixture_client(self):
        from test_ingestion_pipeline import TemporaryDatabaseTestCase
        from directory import routes

        fixture = TemporaryDatabaseTestCase()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        app = FastAPI()
        app.include_router(routes.router)
        return self.enterContext(TestClient(app))

    def test_remote_statistics_ignore_code_only_probe_fields(self):
        from directory import db
        client = self.fixture_client()
        with db.writer() as conn:
            conn.executemany("INSERT INTO mcp_servers(slug,name,source,endpoint_url,health,health_checked,"
                             "latency_p95_ms,created_at,updated_at) VALUES(?,?,'fixture',?,?,?,?,1,1)",
                             [('remote', 'Remote', 'https://remote.example/', 'ok', 10, 20),
                              ('code', 'Code', None, 'ok', 99, 900)])
            summary = db.mcp_stats(conn)
        self.assertEqual([summary[key] for key in ('total', 'remote_callable', 'healthy', 'code_only',
                                                  'last_probe_at', 'avg_p95_ms')], [1, 1, 1, 1, 10, 20])
        self.assertIn('1 indexed · 1 healthy at last check', client.get('/mcp').text)

    def test_submission_privacy_and_required_contacts_agree(self):
        from directory import routes
        app = FastAPI()
        app.include_router(routes.router)
        schema = app.openapi()
        with TestClient(app) as client:
            privacy = client.get('/privacy').text
            self.assertIn('A contact email is required to submit a listing.', privacy)
            self.assertNotIn('optional when you submit', privacy)
            form = client.get('/submit').text
            for kind, endpoint in [('x402', '/api/v1/submit'), ('mcp', '/api/v1/mcp/submit'), ('a2a', '/api/v1/a2a/submit')]:
                with self.subTest(kind=kind):
                    ref = schema['paths'][endpoint]['post']['requestBody']['content']['application/json']['schema']['$ref']
                    self.assertIn('contact', schema['components']['schemas'][ref.rsplit('/', 1)[1]]['required'])
                    self.assertIn(f'for="{kind}-contact"', form)
                    self.assertRegex(form, f'<input id="{kind}-contact"[^>]+required')

    def test_legacy_access_links_become_one_visible_filter(self):
        client = self.fixture_client()
        for path, fragment in (('/mcp', '/_partials/mcp'), ('/a2a', '/_partials/a2a')):
            for legacy, explicit, expected in [('1', None, 'x402'), ('true', None, 'x402'),
                                                ('false', None, ''), ('0', None, ''), ('', None, ''),
                                                ('1', 'open', 'open'), ('1', '', '')]:
                with self.subTest(path=path, legacy=legacy, explicit=explicit):
                    params = {'x402': legacy, 'sort': 'name'}
                    if explicit is not None:
                        params['access'] = explicit
                    full = client.get(path, params=params)
                    self.assertEqual(full.status_code, 200)
                    self.assertEqual(dict(full.url.params), {'sort': 'name', **({'access': expected} if expected else {})})
                    self.assertIn(f'<option value="{expected}" selected>', full.text)
                    self.assertNotIn('name="x402"', full.text)
                    partial = client.get(fragment, params=params, headers={'HX-Request': 'true'})
                    self.assertEqual(parse_qs(urlsplit(partial.headers['HX-Push-Url']).query),
                                     parse_qs(urlsplit(str(full.url)).query))

    def test_x402_bookmarked_category_stays_selected_until_cleared(self):
        from directory import db
        client = self.fixture_client()
        with db.writer() as conn:
            conn.execute("INSERT INTO services(slug,name,url,category,source,source_id,created_at,updated_at) "
                         "VALUES('sample','Sample','https://sample.example/','weather','fixture','sample',1,1)")
        for category, label, count, status in [('old & maps', 'old &amp; maps', 0, 'No results on this page'),
                                               ('weather', 'weather', 1, 'Showing 1–1')]:
            with self.subTest(category=category):
                params = {'category': category}
                full = client.get('/x402', params=params)
                expected_option = f'<option value="{label}" selected>{label} · {count}</option>'
                self.assertIn(expected_option, full.text)
                self.assertEqual(full.text.count(f'<option value="{label}"'), 1)
                params['sort'] = 'newest'
                fragment = client.get('/_partials/services', params=params, headers={'HX-Request': 'true'})
                self.assertIn(status, fragment.text)
                shared = fragment.headers['HX-Push-Url']
                self.assertEqual(parse_qs(urlsplit(shared).query), {key: [value] for key, value in params.items()})
                self.assertIn(expected_option, client.get(shared).text)
        clear = client.get('/x402')
        self.assertIn('<option value="" selected>All categories</option>', clear.text)
        self.assertNotIn('old &amp; maps', clear.text)
        self.assertIn('Showing 1–1', clear.text)

    def test_code_directory_can_sort_by_stars_with_a_query(self):
        from directory import db
        client = self.fixture_client()
        with db.writer() as conn:
            conn.executemany("INSERT INTO mcp_servers(slug,name,description,github_stars,source,kind,created_at,updated_at) "
                             "VALUES(?,?,?,?,'fixture','catalog',1,1)",
                             [('low', 'Compass', 'One tool', 1), ('high', 'Harbor', 'Uses a compass', 999)])
        for sort, first, second in [('default', 'low', 'high'), ('relevance', 'low', 'high'),
                                    ('stars', 'high', 'low'), ('quality', 'low', 'high')]:
            with self.subTest(sort=sort):
                page = client.get('/mcp/code', params={'q': 'compass', 'sort': sort})
                self.assertEqual(page.status_code, 200)
                selected = 'default' if sort == 'quality' else sort
                self.assertIn(f'<option value="{selected}" selected>', page.text)
                self.assertLess(page.text.index(f'href="/mcp/code/{first}"'), page.text.index(f'href="/mcp/code/{second}"'))
                if sort == 'quality':
                    self.assertEqual(dict(page.url.params), {'q': 'compass'})
                    fragment = client.get('/_partials/mcp-code', params={'q': 'compass', 'sort': sort},
                                          headers={'HX-Request': 'true'})
                    self.assertEqual(fragment.headers['HX-Push-Url'], '/mcp/code?q=compass')
                    self.assertLess(fragment.text.index('href="/mcp/code/low"'), fragment.text.index('href="/mcp/code/high"'))

    def test_code_quality_bookmark_redirect_preserves_page_query_and_source(self):
        client = self.fixture_client()
        params = {'sort': 'quality', 'q': 'old & new', 'ref': 'topic', 'page': 2}
        for path in ('/mcp/code', '/_partials/mcp-code'):
            response = client.get(path, params=params, follow_redirects=False)
            self.assertEqual(response.status_code, 302)
            address = urlsplit(response.headers['location'])
            self.assertEqual(address.path, '/mcp/code')
            self.assertEqual(parse_qs(address.query), {'q': ['old & new'], 'ref': ['topic'], 'page': ['2']})
        remote = client.get('/mcp', params={'sort': 'quality'}, follow_redirects=False)
        self.assertEqual(remote.status_code, 200)
        self.assertIn('<option value="quality" selected>', remote.text)

    def test_full_pages_and_fragments_keep_filters_and_pagination(self):
        from test_ingestion_pipeline import TemporaryDatabaseTestCase
        from directory import db, routes

        fixture = TemporaryDatabaseTestCase()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        app = FastAPI()
        app.include_router(routes.router)
        with db.writer() as conn:
            conn.executemany("INSERT INTO services(slug,name,url,source,source_id,health,created_at,updated_at) "
                             "VALUES(?,?,?,'fixture',?,'ok',1,1)",
                             [(f'item-{index}', f'Item {index:02}', f'https://item-{index}.example/', str(index))
                              for index in range(62)])
        with TestClient(app) as client:
            for kind, (path, partial, *_) in routes.DIRECTORY_VIEWS.items():
                with self.subTest(kind=kind):
                    filters = {'sort': 'name'} if kind == 'code' else {'sort': 'name', 'health': 'ok', 'view': 'table'}
                    full = client.get(path, params=filters)
                    self.assertEqual(full.status_code, 200)
                    self.assertIn('<h1', full.text)
                    self.assertIn(f'action="{path}" method="get"', full.text)
                    fragment = client.get(partial, params=filters, headers={'HX-Request': 'true'})
                    address = urlsplit(fragment.headers['HX-Push-Url'])
                    self.assertEqual(address.path, path)
                    self.assertEqual(parse_qs(address.query), {key: [value] for key, value in filters.items()})
                    self.assertNotIn('<main', fragment.text)
                    self.assertIn('<main', client.get(fragment.headers['HX-Push-Url']).text)
                    self.assertEqual(client.get(partial, params=filters, follow_redirects=False).headers['location'],
                                     fragment.headers['HX-Push-Url'])
                    self.assertEqual(client.get(path, params={'page': routes.DIRECTORY_MAX_PAGE + 1}).status_code, 422)
            self.assertIn('Showing 1–60', client.get('/x402?health=ok&sort=name').text)
            second = client.get('/x402?health=ok&sort=name&page=2')
            self.assertIn('Showing 61–62', second.text)
            self.assertIn('rel="prev"', second.text)
            self.assertNotIn('rel="next"', second.text)

    def test_x402_uses_one_match_set_across_pages(self):
        from directory import db
        client = self.fixture_client()
        with db.writer() as conn:
            conn.executemany("INSERT INTO services(slug,name,url,source,source_id,declared,created_at,updated_at) "
                             "VALUES(?,?,?,'fixture',?,?,1,1)",
                             [(f'svc-{index}', 'beacon harbor' if index < 60 else 'beacon',
                               f'https://svc-{index}.example/', str(index), '{"method": "GET"}' if index == 1 else None)
                              for index in range(125)])
            first = db.search(conn, q='beacon missingword', sort='name', limit=60)
            second = db.search(conn, q='beacon missingword', sort='name', limit=60, offset=60)
            self.assertEqual(len({row['id'] for row in first + second}), 120)
            declared = db.search(conn, q='beacon missingword', declared_method='GET')
            self.assertEqual([row['slug'] for row in declared], ['svc-1'])
        params = {'q': 'beacon harbor', 'sort': 'name'}
        first = client.get('/x402', params=params)
        self.assertIn('Showing 1–60', first.text)
        self.assertNotIn('rel="next"', first.text)
        for path, headers in [('/x402', {}), ('/_partials/services', {'HX-Request': 'true'})]:
            last = client.get(path, params={**params, 'page': 2}, headers=headers)
            self.assertEqual(last.status_code, 200)
            self.assertIn('No results on this page', last.text)
            self.assertIn('rel="prev"', last.text)
            self.assertNotIn('rel="next"', last.text)


if __name__ == '__main__': unittest.main()