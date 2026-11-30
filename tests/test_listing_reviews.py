"""Review queue: listing ids and reasons stay on this host; Notice only gets counts (offline only)."""

from contextlib import closing
import json
import tempfile
from pathlib import Path

from directory import db, jobs, notices
from test_ingestion_pipeline import TemporaryDatabaseTestCase, _row


class ListingReviewTests(TemporaryDatabaseTestCase):
    def review_feed(self):
        with closing(db.connect(read_only=True)) as conn:
            conn.execute('PRAGMA query_only=ON')
            feed = notices.export_feed(conn)
        return {n['title']: n for n in feed['notices'] if n['category'] == 'review'}

    def queue(self, lid, action, **kw):
        with db.writer() as conn:
            return notices.queue_review(conn, 'a2a', lid, action, **kw)

    def test_counts_per_kind_and_action_without_ids_or_reasons(self):
        ids = [self.seed('a2a', _row('a2a', f'agent-{i}')) for i in range(3)]
        self.queue(ids[0], 'manual', verdict='mcp_only', reason='secret-reason-0')
        self.queue(ids[1], 'manual', verdict='not_a2a', reason='secret-reason-1')
        self.queue(ids[2], 'owner', verdict='not_a2a', reason='secret-reason-2')
        feed = self.review_feed()
        self.assertEqual(feed['a2a · 协议核验待人工确认']['data'], {'listings': 2})
        self.assertEqual(feed['a2a · 协议核验需联系所有者']['occurrences'], 1)
        self.assertTrue(all(n['status'] == 'active' and n['severity'] == 'warning' for n in feed.values()))
        raw = json.dumps(feed, ensure_ascii=False)
        self.assertNotIn('secret-reason', raw)
        for lid in ids:
            self.assertNotIn(f'#{lid}', raw)

    def test_resolving_and_requeueing(self):
        lid = self.seed('a2a', _row('a2a', 'agent-r'))
        self.queue(lid, 'recheck', verdict='unverifiable')
        self.assertEqual(self.review_feed()['a2a · 协议核验暂无法确认']['severity'], 'info')
        with db.writer() as conn:
            self.assertEqual(notices.resolve_review(conn, 'a2a', lid, 'checked by hand'), 1)
            self.assertEqual(notices.resolve_review(conn, 'a2a', lid, 'again'), 0)
        self.assertEqual(self.review_feed(), {})
        self.queue(lid, 'manual')
        self.assertEqual(self.review_feed()['a2a · 协议核验待人工确认']['data'], {'listings': 1})

    def test_deleted_listing_takes_its_review_with_it(self):
        row = _row('a2a', 'agent-gone')
        lid = self.seed('a2a', row)
        self.queue(lid, 'manual')
        with db.writer() as conn:
            db.retire_listing(conn, 'a2a', row['slug'], 'Not an A2A agent.', 'test',
                              reason_code='not_a_service')
        self.assertEqual(self.query('SELECT * FROM listing_reviews'), [])
        self.assertEqual(self.review_feed(), {})
        self.assertFalse(self.queue(lid, 'manual'))

    def test_rejects_unknown_action_or_kind(self):
        lid = self.seed('a2a', _row('a2a', 'agent-x'))
        with self.assertRaises(ValueError):
            self.queue(lid, 'delete')
        with db.writer() as conn, self.assertRaises(ValueError):
            notices.queue_review(conn, 'other', lid, 'manual')

    def test_cli_load_and_resolve(self):
        ids = [self.seed('a2a', _row('a2a', f'agent-c{i}')) for i in range(2)]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'reviews.jsonl'
            path.write_text('\n'.join(json.dumps({'kind': 'a2a', 'listing_id': i, 'action': 'manual',
                                                  'verdict': 'not_a2a', 'confidence': 'low'})
                                      for i in ids + [999999]) + '\n', encoding='utf-8')
            self.assertEqual(jobs.cmd_review_load(str(path)), 0)
        self.assertEqual(len(self.query('SELECT * FROM listing_reviews')), 2)
        self.assertEqual(jobs.cmd_review_resolve('a2a', ids[0], 'kept'), 0)
        self.assertEqual(jobs.cmd_review_resolve('a2a', ids[0], 'kept'), 1)
        self.assertEqual(self.review_feed()['a2a · 协议核验待人工确认']['data'], {'listings': 1})
