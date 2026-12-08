"""Select an NBA recommendation's exact quote from its already-fetched snapshot."""
import json
import math
from datetime import datetime

from daily_bets.analysis.existing_bets import make_existing_bet_key
from daily_bets.publication_contract import sha, utc
from daily_bets.publication_receipt import attach_receipt


PRICE_POLICY = 'nba-selected-side-price-v1'
REQUEST_FIELDS = {'player_id', 'team_code', 'opponent_abv', 'stat', 'line'}
CONTEXT_FIELDS = (
    'schema', 'provider', 'event_id', 'bookmaker', 'subject_id', 'subject_name',
    'market', 'line', 'price_format', 'observed_at',
    'provider_updated_at', 'provider_updated_at_raw',
)


class SelectedSideQuoteUnavailable(Exception):
    """Expected quote coverage gap; never substitute a different line or snapshot."""
    def __init__(self, reason, opportunity_key=None):
        super().__init__(reason)
        self.reason = reason
        self.opportunity_key = opportunity_key


def opportunity_key(event_start, game_tag, request):
    start = utc(event_start)
    if start is None:
        raise ValueError('Explicit event timezone required')
    return make_existing_bet_key(datetime.fromisoformat(start), game_tag,
                                 request['player_id'], request['stat'], request['line'])


def exclude_quote_gaps(params, skipped_keys, resolve_context):
    """Exclude only explicitly unpriced opportunities from the storage check."""
    if not skipped_keys:
        return params
    accepted = []
    for param in params:
        event, outcome, stat = param[:3]
        resolved = resolve_context(event, outcome.description)
        if resolved is not None:
            player_id, _, _, game_tag = resolved
            key = opportunity_key(event.commence_time, game_tag,
                                  dict(player_id=player_id, stat=stat, line=outcome.point))
            if key in skipped_keys:
                continue
        accepted.append(param)
    return accepted


def attach_selected_receipt(response_text, *, request_json, quote_index, quote_evidence,
                            event_id, event_start, game_tag, subject_name,
                            trigger_side, trigger_price, endpoint_alias, publisher_job):
    request = json.loads(request_json)
    selected = quote_index.select(quote_evidence, response_text=response_text,
        request=request, event_id=event_id, event_start=event_start,
        subject_name=subject_name, trigger_side=trigger_side, trigger_price=trigger_price,
        key=opportunity_key(event_start, game_tag, request))
    analysis = attach_receipt(response_text, request_json=request_json,
        endpoint_alias=endpoint_alias, event_id=event_id, event_start=event_start,
        publisher_job=publisher_job, quote_evidence=selected, game_tag=game_tag)
    return analysis, selected['price']


class QuoteIndex:
    def __init__(self, quotes, market_to_stat):
        self.market_to_stat = dict(market_to_stat)
        self.quotes = {}
        self.by_context = {}
        for original in quotes:
            q = dict(original)
            self._validate(q)
            fingerprint = q['quote_fingerprint']
            self.quotes[fingerprint] = q
            key = (self._context(q), q['side'])
            self.by_context.setdefault(key, {})[fingerprint] = q

    @staticmethod
    def _context(q):
        return tuple(q.get(field) for field in CONTEXT_FIELDS)

    @staticmethod
    def _validate(q):
        if q.get('schema') != 'decision-quote-v1':
            raise ValueError('Unsupported quote schema')
        if q.get('quote_fingerprint') != sha({k: v for k, v in q.items() if k != 'quote_fingerprint'}):
            raise ValueError('Quote fingerprint mismatch')
        for field in ('provider', 'event_id', 'bookmaker', 'market', 'subject_name'):
            if not isinstance(q.get(field), str) or not q[field].strip():
                raise ValueError('Missing quote identity')
        if q.get('side') not in {'over', 'under'} or utc(q.get('observed_at')) is None:
            raise ValueError('Invalid quote side or observation time')
        for field in ('line', 'price'):
            value = q.get(field)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError('Finite numeric quote required')
        if q['line'] < 0:
            raise ValueError('Negative NBA prop line')

    def select(self, trigger, *, response_text, request, event_id, event_start,
               subject_name, trigger_side, trigger_price, key):
        response = json.loads(response_text)
        inputs = response.get('input') if isinstance(response, dict) else None
        if set(request) != REQUEST_FIELDS or not isinstance(inputs, dict):
            raise ValueError('Invalid scoring input contract')
        # Display-only response fields may be present. All five requested fields
        # must still identify the exact scored player, matchup, stat and line.
        for field, value in request.items():
            actual = inputs.get(field)
            if isinstance(actual, bool) or actual != value:
                raise ValueError('Scoring response input mismatch')
        side = response.get('over_under')
        if side is None:
            raise SelectedSideQuoteUnavailable('no_model_side', key)
        if side not in {'over', 'under'}:
            raise ValueError('Invalid model-selected side')
        if trigger is None:
            raise SelectedSideQuoteUnavailable('missing_trigger_quote', key)
        self._validate(trigger)
        if self.quotes.get(trigger['quote_fingerprint']) != trigger:
            raise ValueError('Trigger quote is outside the fetched snapshot')
        if (trigger['provider'] != 'the-odds-api'
                or trigger['event_id'] != str(event_id)
                or trigger['subject_name'] != subject_name
                or trigger['line'] != request['line']
                or self.market_to_stat.get(trigger['market']) != request['stat']
                or trigger['side'] != trigger_side.lower()
                or trigger['price'] != trigger_price):
            raise ValueError('Trigger quote does not match the scoring opportunity')
        if not utc(event_start) or utc(trigger['observed_at']) >= utc(event_start):
            raise SelectedSideQuoteUnavailable('quote_not_pregame', key)
        candidates = self.by_context.get((self._context(trigger), side), {})
        if not candidates:
            raise SelectedSideQuoteUnavailable('missing_selected_side_quote', key)
        if len(candidates) != 1:
            raise SelectedSideQuoteUnavailable('ambiguous_selected_side_quote', key)
        selected = next(iter(candidates.values()))
        if selected.get('price_format') != 'decimal' or selected['price'] <= 1:
            raise SelectedSideQuoteUnavailable('unusable_selected_side_price', key)
        return dict(selected)
