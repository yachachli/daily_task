import json
import os
import unittest
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

for name in ('DB_NAME', 'DB_USER', 'DB_PASS', 'DB_HOST', 'API_KEY',
             'NBA_ANALYSIS_API_URL', 'NBA_ALT_ANALYSIS_API_URL', 'NFL_ANALYSIS_API_URL',
             'MLB_ANALYSIS_API_URL', 'WNBA_ANALYSIS_API_URL'):
    os.environ.setdefault(name, 'test-only')

import httpx
from neverraise import Err, Ok
from daily_bets.analysis import nba, nba_alt
from daily_bets.nba_publication import NbaPublication
from daily_bets.nba_quotes import (QuoteIndex, SelectedSideQuoteUnavailable,
    attach_selected_receipt, opportunity_key)
from daily_bets.odds_api import Bookmaker, Game, Market, Outcome, SportEvent
from daily_bets.publication_contract import quote_snapshot, sha, valid_receipt

START = '2030-01-01T20:00:00+00:00'
REQUEST = dict(player_id=7, team_code='BOS', opponent_abv='DAL', stat='points', line=20.5)
KEY = opportunity_key(START, 'DAL@BOS', REQUEST)


def quote(side='over', price=1.8, **changes):
    q = quote_snapshot(provider='the-odds-api', event_id='one', bookmaker='book',
        subject_name='Player', market='player_points', side=side, line=20.5, price=price,
        provider_updated_at='2029-12-31T19:59:00Z', observed_at='2029-12-31T20:00:00Z')
    q.update(changes)
    q['quote_fingerprint'] = sha({k: v for k, v in q.items() if k != 'quote_fingerprint'})
    return q


def response(side='under', **changes):
    payload = dict(input=dict(REQUEST, player_name='Player', player_pic='display-only'),
        over_under=side, grade=90, model_version='fixture-v1',
        forecast_generated_at='2029-12-31T20:01:00Z', short_answer='Original forecast')
    payload.update(changes)
    return json.dumps(payload)


def select(quotes, trigger=None, text=None, **changes):
    args = dict(response_text=text or response(), request=REQUEST, event_id='one',
        event_start=START, subject_name='Player', trigger_side='Over', trigger_price=1.8, key=KEY)
    args.update(changes)
    return QuoteIndex(quotes, nba.MARKET_TO_STAT).select(quote() if trigger is None else trigger, **args)


class QuoteSelectionTests(unittest.TestCase):
    def test_opposite_side_uses_exact_quote_and_keeps_original_response(self):
        trigger, chosen = quote(), quote('under', 2.1)
        text = response()
        analysis, price = attach_selected_receipt(text, request_json=json.dumps(REQUEST),
            quote_index=QuoteIndex([trigger, chosen], nba.MARKET_TO_STAT), quote_evidence=trigger,
            event_id='one', event_start=START, game_tag='DAL@BOS', subject_name='Player',
            trigger_side='Over', trigger_price=1.8, endpoint_alias='NBA_ANALYSIS_API_URL', publisher_job='nba')
        saved = json.loads(analysis)
        self.assertEqual(price, 2.1)
        self.assertEqual(saved['_publication_receipt']['quote_evidence'], chosen)
        self.assertEqual(saved['_publication_receipt']['response_text'], text)
        self.assertEqual({k: v for k, v in saved.items() if k != '_publication_receipt'}, json.loads(text))
        self.assertTrue(valid_receipt(saved, START))

    def test_same_side_and_identical_duplicate_quote_are_allowed(self):
        q = quote()
        self.assertEqual(select([q, dict(q)], text=response('over')), q)

    def test_equal_prices_still_attach_the_selected_side(self):
        chosen = quote('under', 1.8)
        self.assertEqual(select([quote(), chosen]), chosen)

    def test_missing_counterpart_is_explicit(self):
        with self.assertRaises(SelectedSideQuoteUnavailable) as caught:
            select([quote()])
        self.assertEqual(caught.exception.reason, 'missing_selected_side_quote')
        self.assertEqual(caught.exception.opportunity_key, KEY)

    def test_other_contexts_cannot_supply_a_counterpart(self):
        changes = [dict(bookmaker='other'), dict(event_id='other'), dict(provider='other'),
            dict(subject_id='other'), dict(subject_name='Other Player'),
            dict(market='player_points_alternate'), dict(line=21.5),
            dict(observed_at='2029-12-31T20:00:01+00:00'),
            dict(provider_updated_at='2029-12-31T19:58:00+00:00'),
            dict(provider_updated_at_raw='2029-12-31T19:59:00+00:00'),
            dict(price_format='american')]
        for change in changes:
            with self.subTest(change=change), self.assertRaises(SelectedSideQuoteUnavailable) as caught:
                select([quote(), quote('under', 2.1, **change)])
            self.assertEqual(caught.exception.reason, 'missing_selected_side_quote')

    def test_conflicting_same_snapshot_prices_are_not_arbitrarily_selected(self):
        for side in ('over', 'under'):
            with self.subTest(side=side), self.assertRaises(SelectedSideQuoteUnavailable) as caught:
                select([quote(), quote(side, 2.1), quote(side, 2.2)], text=response(side))
            self.assertEqual(caught.exception.reason, 'ambiguous_selected_side_quote')

    def test_unusable_decimal_price_is_a_coverage_gap(self):
        for price in (0, -1, 1):
            with self.subTest(price=price), self.assertRaises(SelectedSideQuoteUnavailable) as caught:
                select([quote(), quote('under', price)])
            self.assertEqual(caught.exception.reason, 'unusable_selected_side_price')

    def test_non_decimal_price_is_never_treated_as_a_multiplier(self):
        trigger = quote(price_format='american')
        with self.assertRaises(SelectedSideQuoteUnavailable) as caught:
            select([trigger, quote('under', 110, price_format='american')], trigger=trigger)
        self.assertEqual(caught.exception.reason, 'unusable_selected_side_price')

    def test_tampered_fingerprint_is_an_error(self):
        q = quote(); q['price'] = 99
        with self.assertRaisesRegex(ValueError, 'fingerprint'):
            QuoteIndex([q], nba.MARKET_TO_STAT)

    def test_trigger_must_belong_to_the_original_snapshot(self):
        with self.assertRaisesRegex(ValueError, 'outside'):
            select([quote('under', 2.1)])

    def test_response_must_match_every_requested_field(self):
        for field, value in [('player_id', 8), ('team_code', 'DAL'), ('opponent_abv', 'NYK'),
                             ('stat', 'assists'), ('line', 21.5), ('player_id', True)]:
            with self.subTest(field=field, value=value), self.assertRaisesRegex(ValueError, 'input mismatch'):
                select([quote()], text=response(input=dict(REQUEST, **{field: value})))

    def test_quote_must_match_the_scoring_opportunity(self):
        for change in [dict(event_id='other'), dict(subject_name='Other'),
                       dict(request=dict(REQUEST, line=21.5)), dict(trigger_side='Under'),
                       dict(trigger_price=1.9)]:
            # Keep response/request aligned so the quote binding is the failed gate.
            if 'request' in change:
                change['response_text'] = response(input=change['request'])
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'scoring opportunity'):
                select([quote()], **change)

    def test_unknown_side_is_explicit_but_malformed_side_is_an_error(self):
        with self.assertRaises(SelectedSideQuoteUnavailable) as caught:
            select([quote()], text=response(None))
        self.assertEqual(caught.exception.reason, 'no_model_side')
        with self.assertRaisesRegex(ValueError, 'model-selected side'):
            select([quote()], text=response('invalid'))

    def test_late_quote_is_not_pregame_evidence(self):
        q = quote(observed_at=START)
        with self.assertRaises(SelectedSideQuoteUnavailable) as caught:
            select([q], trigger=q, text=response('over'))
        self.assertEqual(caught.exception.reason, 'quote_not_pregame')


class PublisherQuoteTests(unittest.IsolatedAsyncioTestCase):
    async def run_publisher(self, module, *, reject_insert=False, only_missing=False, existing=False):
        start = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        event = SportEvent('one', 'basketball_nba', 'NBA', start, 'Boston Celtics', 'Dallas Mavericks')
        outcomes = [Outcome('Over', 'Missing Player', 1.7, 20.5)]
        if not only_missing:
            outcomes += [Outcome('Over', 'Player', 1.8, 20.5), Outcome('Under', 'Player', 2.1, 20.5)]
        game = Game(event.id, event.sport_key, event.sport_title, start, event.home_team,
            event.away_team, [Bookmaker('book', 'Book', [Market('player_points',
                datetime.now(timezone.utc).isoformat(), outcomes)])])
        map_class = module.NbaAltMap if module is nba_alt else module.NbaMap
        mapping = map_class({('player', 'BOS'): SimpleNamespace(player_id=7),
            ('missing player', 'BOS'): SimpleNamespace(player_id=8)},
            {'boston celtics': 'BOS', 'dallas mavericks': 'DAL'})
        stored = []; requests = []; acknowledgements = []
        if existing:
            stored.append(SimpleNamespace(game_time=datetime.fromisoformat(start), game_tag='DAL@BOS',
                                          player_id=7, stat='points', line=20.5))
        conn = SimpleNamespace(executemany=AsyncMock())
        acquire = AsyncMock(); acquire.__aenter__.return_value = conn
        pool = SimpleNamespace(acquire=lambda: acquire)

        def scoring(request):
            self.assertEqual(request.url.host, 'scorer.test')
            payload = json.loads(request.content)
            requests.append(payload)
            return httpx.Response(200, text=response(input=dict(payload, player_name='display-only'),
                forecast_generated_at=datetime.now(timezone.utc).isoformat()))

        async def upsert(connection, **row):
            if reject_insert:
                return 0
            a = json.loads(row['analysis_json']); inputs = a['input']
            self.assertEqual(row['price'], 2.1)
            self.assertEqual(a['_publication_receipt']['quote_evidence']['side'], 'under')
            self.assertEqual(a['_publication_receipt']['quote_evidence']['price'], row['price'])
            stored.append(SimpleNamespace(game_time=row['game_time'], game_tag=row['game_tag'],
                player_id=inputs['player_id'], stat=inputs['stat'], line=inputs['line']))
            return 1

        async def acknowledge(connection, **row):
            acknowledgements.append(row)

        prefix = 'nba' if module is nba_alt else 'nba_alt'
        client = httpx.AsyncClient(transport=httpx.MockTransport(scoring))
        with ExitStack() as stack:
            stack.enter_context(patch.object(module.httpx, 'AsyncClient', return_value=client))
            stack.enter_context(patch.object(map_class, 'from_db', AsyncMock(return_value=mapping)))
            fetch = stack.enter_context(patch.object(module, 'fetch_game', AsyncMock(return_value=Ok(game))))
            stack.enter_context(patch.object(module, 'fetch_tomorrow_events', AsyncMock(return_value=Ok([event]))))
            stack.enter_context(patch.object(module, 'recover_publications', AsyncMock(return_value=0)))
            stack.enter_context(patch.object(module.db, prefix + '_recent_analysis_keys', AsyncMock(side_effect=lambda *a, **k: list(stored))))
            stack.enter_context(patch.object(module.db, prefix + '_dedupe_recent_analysis', AsyncMock(return_value=0)))
            stack.enter_context(patch.object(module.db, prefix + '_upsert_analysis', AsyncMock(side_effect=upsert)))
            backup = module.nba_backup if module is nba_alt else module.nba_alt_backup
            stack.enter_context(patch.object(backup, 'run_backup_maintenance', AsyncMock(return_value=0)))
            stack.enter_context(patch.object(nba_alt, 'require_verified_stats', AsyncMock()))
            stack.enter_context(patch.object(module.Env, 'TRANSLATE_ES_URL', ''))
            stack.enter_context(patch.object(module.Env,
                'NBA_ALT_ANALYSIS_API_URL' if module is nba_alt else 'NBA_ANALYSIS_API_URL', 'https://scorer.test/score'))
            stack.enter_context(patch('daily_bets.nba_publication.record_publication', side_effect=acknowledge))
            result = await module.run(pool)
        self.assertEqual(fetch.await_count, 1)
        retained = conn.executemany.await_args.args[1]
        self.assertEqual(len(retained), len(outcomes))
        return result, requests, acknowledgements

    async def test_both_normal_jobs_keep_counterparts_before_dedupe(self):
        for module in (nba, nba_alt):
            with self.subTest(module=module.__name__):
                result, requests, acks = await self.run_publisher(module)
                self.assertEqual(result['status'], 'published_with_quote_gaps')
                self.assertEqual(result['inserted'], 1)
                self.assertEqual(result['quote_skipped'], 1)
                self.assertEqual(result['quote_skip_reasons'], {'missing_selected_side_quote': 1})
                self.assertEqual(sorted(r['player_id'] for r in requests), [7, 8])
                self.assertTrue(all(set(r) == set(REQUEST) for r in requests))
                self.assertEqual(len(acks), 1)
                self.assertEqual(acks[0]['source_table'], result['source_table'])

    async def test_quote_gap_does_not_hide_an_accepted_insert_failure(self):
        for module in (nba, nba_alt):
            with self.subTest(module=module.__name__), self.assertRaisesRegex(RuntimeError, 'publication incomplete: 1'):
                await self.run_publisher(module, reject_insert=True)

    async def test_all_missing_quotes_report_coverage_without_insert_or_ack(self):
        for module in (nba, nba_alt):
            with self.subTest(module=module.__name__):
                result, requests, acks = await self.run_publisher(module, only_missing=True)
                self.assertEqual(result['status'], 'no_selected_side_quotes')
                self.assertEqual(result['inserted'], 0)
                self.assertEqual(result['quote_skipped'], 1)
                self.assertEqual(len(requests), 1)
                self.assertEqual(acks, [])

    async def test_existing_opportunities_are_not_rescored_or_repriced(self):
        for module in (nba, nba_alt):
            with self.subTest(module=module.__name__):
                result, requests, acks = await self.run_publisher(module, existing=True)
                self.assertEqual(result['inserted'], 0)
                self.assertEqual([r['player_id'] for r in requests], [8])
                self.assertEqual(acks, [])

    async def test_unkeyed_quote_error_cannot_weaken_storage_verification(self):
        conn = SimpleNamespace()
        acquire = AsyncMock(); acquire.__aenter__.return_value = conn
        upsert = AsyncMock()
        publication = NbaPublication(SimpleNamespace(acquire=lambda: acquire),
                                     'public.v2_nba_daily_bets', upsert)
        await publication.publish([Err(SelectedSideQuoteUnavailable('missing_selected_side_quote'))])
        self.assertEqual(publication.failed, 1)
        self.assertEqual(publication.quote_skipped, 0)
        upsert.assert_not_awaited()
