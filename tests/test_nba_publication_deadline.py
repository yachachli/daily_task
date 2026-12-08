import os
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import urlparse

for key in ('DB_NAME','DB_USER','DB_PASS','DB_HOST','API_KEY','NBA_ANALYSIS_API_URL','NBA_ALT_ANALYSIS_API_URL','NFL_ANALYSIS_API_URL','MLB_ANALYSIS_API_URL','WNBA_ANALYSIS_API_URL'):
    os.environ.setdefault(key,'test-only')

from neverraise import Err, Ok, ResultAsync
from daily_bets.nba_publication import NbaPublication, PregameDeadlinePassed, pregame
from daily_bets.utils import batch_calls_result_async


class DeadlineTests(unittest.IsolatedAsyncioTestCase):
    def publisher(self):
        conn=SimpleNamespace()
        acquire=AsyncMock();acquire.__aenter__.return_value=conn
        pool=SimpleNamespace(acquire=lambda:acquire)
        upsert=AsyncMock(return_value=1)
        return NbaPublication(pool,'public.v2_nba_daily_bets',upsert),upsert

    async def test_batch_is_committed_before_next_scoring_batch_starts(self):
        publication,upsert=self.publisher()
        seen=[]
        async def score(n):
            if n==1:
                self.assertEqual(upsert.await_count,1)
                self.assertEqual(seen,['acknowledged'])
            return SimpleNamespace(analysis='{}',price=1.9,
                game_time=datetime.now(timezone.utc)+timedelta(hours=1),game_tag='DAL@BOS')
        def scoring(n):
            return ResultAsync.from_coro(score(n),lambda e:e)
        async def confirm(*a,**kw):seen.append('acknowledged')
        with patch('daily_bets.nba_publication.record_publication',side_effect=confirm):
            await batch_calls_result_async([(0,),(1,)],scoring,batch_size=1,on_batch=publication.publish)
        self.assertEqual(publication.inserted,2)

    async def test_tipoff_while_scoring_cannot_publish_response(self):
        publication,upsert=self.publisher()
        row=SimpleNamespace(game_time=datetime.now(timezone.utc)-timedelta(seconds=1))
        await publication.publish([Ok(row),Err(PregameDeadlinePassed())])
        upsert.assert_not_awaited()
        self.assertEqual(publication.deadline_skipped,2)
        self.assertEqual(publication.failed,0)

    async def test_each_route_rejects_started_opportunities_before_http(self):
        from daily_bets.analysis import nba,nba_alt
        event=SimpleNamespace(commence_time='2020-01-01T00:00:00Z')
        client=SimpleNamespace(post=AsyncMock())
        for module in (nba,nba_alt):
            result=await module.do_analysis(None,client,event,None,'points')
            self.assertIsInstance(result,Err)
        client.post.assert_not_awaited()

    async def test_sql_deadline_rejection_does_not_append_receipt(self):
        publication,upsert=self.publisher();upsert.return_value=0
        row=SimpleNamespace(analysis='{}',price=1.9,game_time=datetime.now(timezone.utc),game_tag='DAL@BOS')
        with patch('daily_bets.nba_publication.pregame',side_effect=[True,False]),patch('daily_bets.nba_publication.record_publication',AsyncMock()) as ack:
            await publication.publish([Ok(row)])
        ack.assert_not_awaited()
        self.assertEqual(publication.deadline_skipped,1)

    def test_unknown_and_exact_boundary_are_not_pregame(self):
        at=datetime(2030,1,1,tzinfo=timezone.utc)
        for start in (None,'2030-01-01T00:00:00',at):
            self.assertFalse(pregame(start,now=at))
        self.assertTrue(pregame(at+timedelta(microseconds=1),now=at))


class PostgreSQLDeadlineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        import asyncpg
        dsn=os.environ.get('PUBLICATION_TEST_DSN')
        if not dsn:self.skipTest('Disposable local publication_tests database required')
        target=urlparse(dsn)
        if target.hostname not in {'localhost','127.0.0.1','::1'} or target.path!='/publication_tests':
            raise RuntimeError('Refusing any database except disposable local publication_tests')
        self.conn=await asyncpg.connect(dsn)
        for table in ('v2_nba_daily_bets','v2_nba_alt_daily_bets'):
            await self.conn.execute(f'''CREATE TABLE IF NOT EXISTS public.{table}
                (id bigserial PRIMARY KEY,analysis json,price double precision,game_time timestamptz,game_tag text)''')
            await self.conn.execute(f'TRUNCATE public.{table}')

    async def asyncTearDown(self):
        if hasattr(self,'conn'):await self.conn.close()

    async def test_both_upserts_use_wall_clock_and_keep_future_retry_idempotent(self):
        from daily_bets.db import nba_db,nba_alt_db
        analysis='{"input":{"player_id":7,"stat":"points","line":20.5}}'
        for upsert in (nba_db.nba_upsert_analysis,nba_alt_db.nba_alt_upsert_analysis):
            async with self.conn.transaction():
                start=await self.conn.fetchval('SELECT transaction_timestamp()')
                await self.conn.execute('SELECT pg_sleep(0.01)')
                self.assertEqual(await upsert(self.conn,analysis_json=analysis,price=1.9,
                    game_time=start+timedelta(milliseconds=1),game_tag='DAL@BOS'),0)
            future=datetime.now(timezone.utc)+timedelta(hours=1)
            args=dict(analysis_json=analysis,price=1.9,game_time=future,game_tag='DAL@BOS')
            self.assertEqual(await upsert(self.conn,**args),1)
            self.assertEqual(await upsert(self.conn,**args),0)

    async def test_selected_side_price_and_ack_commit_once_without_retry_repricing(self):
        import json
        from contextlib import asynccontextmanager
        from daily_bets.db import nba_db, nba_alt_db
        from daily_bets.nba_quotes import QuoteIndex, attach_selected_receipt
        from daily_bets.publication_contract import quote_snapshot
        await self.conn.execute('CREATE SCHEMA IF NOT EXISTS propgpt_evidence')
        await self.conn.execute('''CREATE TABLE IF NOT EXISTS propgpt_evidence.publication_receipts
            (source_table text, source_row text, receipt_id text, acknowledged_at timestamptz,
             payload jsonb, UNIQUE(source_table,source_row,receipt_id))''')
        await self.conn.execute('TRUNCATE propgpt_evidence.publication_receipts')
        now = datetime.now(timezone.utc)
        future = now + timedelta(hours=1)
        request = dict(player_id=7, team_code='BOS', opponent_abv='DAL', stat='points', line=20.5)
        raw = json.dumps(dict(input=request, over_under='under', grade=90,
            forecast_generated_at=now.isoformat(), model_version='test-only'))
        quotes = [quote_snapshot(provider='the-odds-api', event_id='test-only',
            bookmaker='test-only', subject_name='Player', market='player_points',
            line=20.5, side=side, price=price, provider_updated_at=now, observed_at=now)
            for side, price in [('over',1.8),('under',2.1)]]

        @asynccontextmanager
        async def acquire():
            yield self.conn

        for table, upsert in [('public.v2_nba_daily_bets', nba_db.nba_upsert_analysis),
                              ('public.v2_nba_alt_daily_bets', nba_alt_db.nba_alt_upsert_analysis)]:
            analysis, price = attach_selected_receipt(raw, request_json=json.dumps(request),
                quote_index=QuoteIndex(quotes, {'player_points':'points'}), quote_evidence=quotes[0],
                event_id='test-only', event_start=future, game_tag='DAL@BOS', subject_name='Player',
                trigger_side='Over', trigger_price=1.8, endpoint_alias='test-only', publisher_job='nba')
            publication = NbaPublication(SimpleNamespace(acquire=acquire), table, upsert)
            row = SimpleNamespace(analysis=analysis, price=price, game_time=future, game_tag='DAL@BOS')
            await publication.publish([Ok(row)])
            row.price = 99
            await publication.publish([Ok(row)])
            saved = await self.conn.fetchrow(f'''SELECT price,
                analysis#>>'{{_publication_receipt,quote_evidence,side}}' AS side,
                analysis#>>'{{_publication_receipt,response_text}}' AS response FROM {table}''')
            self.assertEqual(saved['price'], 2.1)
            self.assertEqual(saved['side'], 'under')
            self.assertEqual(saved['response'], raw)
            self.assertEqual(publication.inserted, 1)
            self.assertEqual(await self.conn.fetchval('''SELECT count(*) FROM
                propgpt_evidence.publication_receipts WHERE source_table=$1''', table), 1)
