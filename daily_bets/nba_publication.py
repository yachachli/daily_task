"""Publish completed NBA batches before starting more scoring work."""
from datetime import datetime, timezone
from collections import Counter
import json

import httpx
from neverraise import Err, Ok

from daily_bets.logger import logger
from daily_bets.publication_contract import utc
from daily_bets.publication_receipt import record_publication
from daily_bets.nba_quotes import SelectedSideQuoteUnavailable


class PregameDeadlinePassed(Exception):
    """The queued opportunity has reached its recorded event start."""


def pregame(event_start, *, now=None):
    start = utc(event_start)
    return bool(start and start > utc(now or datetime.now(timezone.utc)))


class NbaPublication:
    def __init__(self, pool, source_table, upsert, translate_url=''):
        if source_table not in {'public.v2_nba_daily_bets', 'public.v2_nba_alt_daily_bets'}:
            raise ValueError('Unsupported NBA publication table')
        self.pool, self.source_table, self.upsert = pool, source_table, upsert
        self.translate_url = translate_url
        self.inserted = self.failed = self.deadline_skipped = self.scored = 0
        self.quote_skipped = 0
        self.quote_skip_reasons = Counter()
        self.quote_skipped_keys = set()
        self.translation_rows = []

    @property
    def status(self):
        if self.quote_skipped:
            return 'published_with_quote_gaps' if self.inserted else 'no_selected_side_quotes'
        return 'published' if self.inserted else 'no_new_resolvable_markets'

    async def publish(self, results):
        # The upsert includes a second deadline predicate evaluated by PostgreSQL.
        # Receipt confirmation remains a separate append after that statement commits.
        async with self.pool.acquire() as conn:
            for result in results:
                match result:
                    case Err(PregameDeadlinePassed()):
                        self.deadline_skipped += 1
                    case Err(SelectedSideQuoteUnavailable() as error) if error.opportunity_key is not None:
                        self.quote_skipped += 1
                        self.quote_skip_reasons[error.reason] += 1
                        self.quote_skipped_keys.add(error.opportunity_key)
                        logger.warning('NBA quote coverage gap (%s)', error.reason)
                    case Err(error):
                        self.failed += 1
                        logger.error('NBA scoring failed (%s)', type(error).__name__)
                    case Ok(row):
                        self.scored += 1
                        if not pregame(row.game_time):
                            self.deadline_skipped += 1
                            continue
                        inserted = await self.upsert(conn, analysis_json=row.analysis,
                            price=row.price, game_time=row.game_time, game_tag=row.game_tag) or 0
                        self.inserted += inserted
                        if inserted:
                            await record_publication(conn, analysis_text=row.analysis,
                                source_table=self.source_table, event_start=row.game_time)
                            if self.translate_url:
                                self.translation_rows.append(row)
                        elif not pregame(row.game_time):
                            self.deadline_skipped += 1

    async def translate(self):
        # Translation cannot hold up scoring/publication for the remaining games.
        # Preserve the existing requests and app fields; only their ordering changes.
        if not self.translate_url:
            return
        async with httpx.AsyncClient() as client:
            for row in self.translation_rows:
                try:
                    response = await client.post(self.translate_url, json={'analysis':row.analysis}, timeout=30)
                    if response.is_success:
                        translated = response.json()['analysis_es']
                        async with self.pool.acquire() as conn:
                            await conn.execute(f'''UPDATE {self.source_table} SET analysis_es=$1
                                WHERE game_time=$2 AND game_tag=$3 AND analysis->>'short_answer'=$4''',
                                translated,row.game_time,row.game_tag,json.loads(row.analysis)['short_answer'])
                    else:
                        logger.warning('NBA translation HTTP %s',response.status_code)
                except Exception as error:
                    logger.warning('NBA translation failed (%s)',type(error).__name__)
