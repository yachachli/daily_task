import asyncio
import typing as t
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import httpx
import msgspec.json
from dateutil.parser import parse as parse_datetime
from msgspec import DecodeError
from neverraise import Err, ErrAsync, Ok, ResultAsync

from daily_bets.publication_receipt import freeze_quote, QuoteBatch, record_quotes, recover_publications
from daily_bets.nba_publication import NbaPublication, PregameDeadlinePassed, pregame
from daily_bets.nba_quotes import (
    PRICE_POLICY, QuoteIndex, SelectedSideQuoteUnavailable,
    attach_selected_receipt, exclude_quote_gaps,
)
from daily_bets.analysis.existing_bets import make_existing_bet_key
from daily_bets.db import nba_db as db
from daily_bets.db_pool import DBPool
from daily_bets.env import Env
from daily_bets.errors import NoPlayerFoundError, NoTeamFoundError
from daily_bets.logger import logger
from daily_bets.models import (
    BetAnalysisInput,
)
from daily_bets.db import nba_backup
from daily_bets.db.nba_stats_readiness import require_verified_stats
from daily_bets.odds_api import (
    HttpError,
    Outcome,
    SportEvent,
    fetch_game,
    fetch_tomorrow_events,
)
from daily_bets.utils import batch_calls_result_async, normalize_name

MARKET_TO_STAT = {
    "player_assists": "assists",
    "player_assists_alternate": "assists",
    "player_points": "points",
    "player_points_alternate": "points",
    "player_points_assists": "points + assists",
    "player_points_assists_alternate": "points + assists",
    "player_rebounds": "rebounds",
    "player_rebounds_alternate": "rebounds",
    "player_points_rebounds": "points + rebounds",
    "player_points_rebounds_alternate": "points + rebounds",
    "player_points_rebounds_assists": "points + rebounds + assists",
    "player_points_rebounds_assists_alternate": "points + rebounds + assists",
    "player_rebounds_assists": "rebounds + assists",
    "player_rebounds_assists_alternate": "rebounds + assists",
    "player_threes": "threes",
    "player_threes_alternate": "threes",
    "player_blocks": "blocks",
    "player_blocks_alternate": "blocks",
    "player_steals_alternate": "steals",
    "player_steals": "steals",
    "player_turnovers": "turnovers",
    "player_turnovers_alternate": "turnovers",
}

SPORT_KEY = "basketball_nba"
REGION = "us_dfs"
INCLUDE_ALTERNATE_MARKETS = False


class NbaAltMap:
    _player_name_team_abv_to_player: dict[tuple[str, str], db.NbaPlayersWithTeamRow]
    """('harry giles iii', 'CHA') -> NbaPlayersWithTeamRow"""
    _team_name_to_abv: dict[str, str]
    """'charlotte hornets' -> 'CHA'"""

    def __init__(
        self,
        players: dict[tuple[str, str], db.NbaPlayersWithTeamRow],
        teams: dict[str, str],
    ):
        self._player_name_team_abv_to_player = players
        self._team_name_to_abv = teams

    def team_full_name_to_abv(self, name: str) -> str | None:
        return self._team_name_to_abv.get(normalize_name(name))

    def player_name_to_player_id(
        self, name: str, team_abv: str
    ) -> db.NbaPlayersWithTeamRow | None:
        return self._player_name_team_abv_to_player.get(
            (normalize_name(name), team_abv)
        )

    @classmethod
    async def from_db(cls, pool: DBPool) -> t.Self:
        [players, teams] = await asyncio.gather(
            NbaAltMap._load_nba_alt_players_from_db(pool),
            NbaAltMap._load_nba_alt_teams_from_db(pool),
        )
        return cls(players, teams)

    @staticmethod
    async def _load_nba_alt_players_from_db(pool: DBPool):
        async with pool.acquire() as conn:
            players = await db.nba_players_with_team(conn)

        player_dict: dict[tuple[str, str], db.NbaPlayersWithTeamRow] = {}
        for player in players:
            name = normalize_name(player.name)
            abv = player.team_abv
            player_dict[(name, abv)] = player

        return player_dict

    @staticmethod
    async def _load_nba_alt_teams_from_db(pool: DBPool) -> dict[str, str]:
        async with pool.acquire() as conn:
            teams = await db.nba_teams(conn)

        team_name_to_abv = {
            normalize_name(f"{t.team_city} {t.name}"): t.team_abv for t in teams
        }

        return team_name_to_abv


def resolve_player_context(
    nba_alt_map: NbaAltMap,
    event: SportEvent,
    player_name: str,
) -> tuple[int, str, str, str] | None:
    team_abv_home = nba_alt_map.team_full_name_to_abv(event.home_team)
    team_abv_away = nba_alt_map.team_full_name_to_abv(event.away_team)

    if not team_abv_home or not team_abv_away:
        return None

    game_tag = f"{team_abv_away}@{team_abv_home}"

    player = nba_alt_map.player_name_to_player_id(player_name, team_abv_home)
    if player:
        return (player.player_id, team_abv_home, team_abv_away, game_tag)

    player = nba_alt_map.player_name_to_player_id(player_name, team_abv_away)
    if player:
        return (player.player_id, team_abv_away, team_abv_home, game_tag)

    return None


def do_analysis(
    nba_alt_map: NbaAltMap,
    client: httpx.AsyncClient,
    event: SportEvent,
    outcome: Outcome,
    stat: str,
    quote_evidence=None,
    quote_index=None,
) -> ResultAsync[
    db.NbaCopyAnalysisParams,
    NoTeamFoundError | NoPlayerFoundError | HttpError | DecodeError | PregameDeadlinePassed | SelectedSideQuoteUnavailable,
]:
    if not pregame(event.commence_time):
        return ErrAsync(PregameDeadlinePassed())

    team_abv_player: str | None
    team_abv_opponent: str | None

    team_abv_home = nba_alt_map.team_full_name_to_abv(event.home_team)
    team_abv_away = nba_alt_map.team_full_name_to_abv(event.away_team)

    if not team_abv_home or not team_abv_away:
        return ErrAsync(
            NoTeamFoundError(
                f"Not able to find team {event.home_team!r} {team_abv_home!r} or {event.away_team!r} {team_abv_away!r}"
            )
        )

    game_tag = f"{team_abv_away}@{team_abv_home}"

    logger.info(
        f"    Handling outcome: {outcome.description} {stat} {outcome.point} {game_tag}"
    )

    # figure out which team the player is on
    player = nba_alt_map.player_name_to_player_id(
        outcome.description,
        team_abv_home,
    )
    if player:
        team_abv_player = team_abv_home
        team_abv_opponent = team_abv_away
    else:
        player = nba_alt_map.player_name_to_player_id(
            outcome.description,
            team_abv_away,
        )
        if not player:
            return ErrAsync(
                NoPlayerFoundError(
                    f"No player found for {outcome.description} on team {team_abv_home} or {team_abv_away}"
                )
            )

        team_abv_player = team_abv_away
        team_abv_opponent = team_abv_home

    payload = BetAnalysisInput(
        player_id=player.player_id,
        team_code=team_abv_player,
        opponent_abv=team_abv_opponent,
        stat=stat,
        line=outcome.point,
    )
    if quote_index is None:
        quote_index = QuoteIndex([quote_evidence] if quote_evidence else [], MARKET_TO_STAT)

    return (
        ResultAsync.from_coro(
            client.post(
                Env.NBA_ALT_ANALYSIS_API_URL,
                content=msgspec.json.encode(payload),
                headers={"Content-Type": "application/json"},
            ),
            lambda e: HttpError(e),
        )
        .try_catch(
            lambda res: res.raise_for_status(),
            lambda e: HttpError(e),
        )
        .try_catch(
            lambda res: attach_selected_receipt(
                res.text, request_json=msgspec.json.encode(payload),
                endpoint_alias="NBA_ALT_ANALYSIS_API_URL",
                event_id=event.id, event_start=event.commence_time,
                publisher_job="nba_alt", quote_evidence=quote_evidence, game_tag=game_tag,
                quote_index=quote_index, subject_name=outcome.description,
                trigger_side=outcome.name, trigger_price=outcome.price,
            ),
            lambda e: e if isinstance(e, SelectedSideQuoteUnavailable) else DecodeError(e),
        )
        .map(
            lambda priced: db.NbaCopyAnalysisParams(
                analysis=priced[0],
                price=priced[1],
                game_time=parse_datetime(event.commence_time),
                game_tag=game_tag,
            )
        )
    )


async def filter_existing_analysis_params(
    pool: DBPool,
    nba_alt_map: NbaAltMap,
    params: list[tuple[SportEvent, Outcome, str]],
) -> list[tuple[SportEvent, Outcome, str]]:
    filtered: list[tuple[SportEvent, Outcome, str]] = []
    params = [param for param in params if pregame(param[0].commence_time)]
    skipped_count = 0
    unresolved_count = 0
    async with pool.acquire() as conn:
        existing_keys = {
            make_existing_bet_key(
                row.game_time,
                row.game_tag,
                row.player_id,
                row.stat,
                row.line,
            )
            for row in await db.nba_recent_analysis_keys(conn, days=1)
            if row.stat is not None
        }
        for param in params:
            event, outcome, stat = param[:3]
            resolved = resolve_player_context(nba_alt_map, event, outcome.description)
            if not resolved:
                unresolved_count += 1
                continue

            player_id, _, _, game_tag = resolved
            key = make_existing_bet_key(
                parse_datetime(event.commence_time),
                game_tag,
                player_id,
                stat,
                outcome.point,
            )
            if key in existing_keys:
                skipped_count += 1
                logger.info(
                    f"    Skipping existing NBA bet: {outcome.description} {stat} {outcome.point} {game_tag}"
                )
                continue
            existing_keys.add(key)
            filtered.append(param)

    if skipped_count:
        logger.info(f"Skipped {skipped_count} existing NBA bets before analysis")
    if unresolved_count:
        logger.info(f"Skipped {unresolved_count} unresolved NBA bets before analysis")
    return filtered


async def get_analysis_params(
    client: httpx.AsyncClient, end_date: date
) -> list[tuple[SportEvent, Outcome, str]]:
    params: set[tuple[SportEvent, Outcome, str]] = set()
    quotes = {}
    all_quotes = []

    match await fetch_tomorrow_events(client, SPORT_KEY):
        case Ok(events):
            ...
        case Err() as e:
            logger.error(f"Error fetching tomorrow's NBA events: {e!r}")
            raise RuntimeError("NBA event fetch failed")

    for event in events:
        if not pregame(event.commence_time):
            continue
        logger.info(f"Processing event: {event.home_team} vs {event.away_team}")
        game_dt = datetime.fromisoformat(
            event.commence_time.replace("Z", "+00:00")
        ).date()
        if parse_datetime(event.commence_time) <= datetime.now(timezone.utc):
            continue
        if game_dt > end_date:
            continue

        # fmt: off
        markets_to_fetch = (
            list(MARKET_TO_STAT.keys())
            if INCLUDE_ALTERNATE_MARKETS
            else [k for k in MARKET_TO_STAT.keys() if not k.endswith("_alternate")]
        )
        match await fetch_game(client, SPORT_KEY, event.id, REGION, markets_to_fetch): 
            case Ok(game): logger.info( f"  Fetched game: {game.home_team} vs {game.away_team} bookmakers {len(game.bookmakers)}")  # noqa: E701
            case Err() as e:
                logger.error(f"Error fetching game: {e!r}")
                raise RuntimeError(f"NBA market fetch failed for event {event.id}")
        # fmt: on

        quote_observed_at = datetime.now(timezone.utc)
        for bookmaker in game.bookmakers:
            logger.info(
                f"    Bookmaker: {bookmaker.title} markets {len(bookmaker.markets)}"
            )
            for market in bookmaker.markets:
                logger.info(f"      Market: {market.key}")
                # Optionally skip alternate markets at processing time too
                if not INCLUDE_ALTERNATE_MARKETS and market.key.endswith("_alternate"):
                    continue
                stat = MARKET_TO_STAT.get(market.key)
                if not stat:
                    continue
                for outcome in market.outcomes:
                    params.add((event, outcome, stat))
                    frozen = freeze_quote(game, bookmaker, market, outcome, quote_observed_at)
                    all_quotes.append(frozen)
                    quotes.setdefault((event, outcome, stat), frozen)

    logger.info(f"Fetched {len(params)} NBA market outcomes (zero can mean no posted markets)")
    return QuoteBatch([(*param, quotes[param]) for param in params], all_quotes)


async def run(pool: DBPool):
    end_date = (datetime.now(timezone.utc) + timedelta(days=3)).date()
    logger.info(f"Fetching tomorrow's NBA events: {end_date}")

    logger.info("Fetching NBA alt map from db")
    nba_alt_map = await NbaAltMap.from_db(pool)

    async with httpx.AsyncClient(timeout=30.0) as client:
        analysis_params = await get_analysis_params(client, end_date)
        quote_index = QuoteIndex(getattr(analysis_params, 'quote_observations', []), MARKET_TO_STAT)
        await record_quotes(pool, analysis_params)
        market_count = len(analysis_params)
        if analysis_params:
            through = datetime.now(ZoneInfo("America/Los_Angeles")).date() - timedelta(days=1)
            await require_verified_stats(pool, through)
        if analysis_params and not any(
            resolve_player_context(nba_alt_map, event, outcome.description)
            for event, outcome, *_rest in analysis_params
        ):
            raise RuntimeError("NBA markets are available but no player identities resolve")
        analysis_params = await filter_existing_analysis_params(
            pool, nba_alt_map, analysis_params
        )
        logger.info(f"Processing {len(analysis_params)} analysis params")
        async with pool.acquire() as conn:
            dedupe_count = await db.nba_dedupe_recent_analysis(conn, days=1)
            if dedupe_count:
                logger.info("Deleted %s recent duplicate NBA bets", dedupe_count)
            await recover_publications(conn, "public.v2_nba_daily_bets")
        publication = NbaPublication(pool, "public.v2_nba_daily_bets", db.nba_upsert_analysis, getattr(Env, "TRANSLATE_ES_URL", "") or "")
        await batch_calls_result_async(
            [
                (
                    nba_alt_map,
                    client,
                    event,
                    outcome,
                    stat,
                    _quote[0] if _quote else None,
                    quote_index,
                )
                for event, outcome, stat, *_quote in analysis_params
            ],
            do_analysis,
            batch_size=10,
            on_batch=publication.publish,
        )
    async with pool.acquire() as conn:
        try:
            backup_inserted = await nba_backup.run_backup_maintenance(conn, days=14)
        except Exception as error:
            logger.error("Backup maintenance failed (%s)", type(error).__name__)
            backup_inserted = 0
    await publication.translate()
    print(f"Inserted {publication.inserted} records; backup sync inserted {backup_inserted}", flush=True)
    print(f"NBA price policy {PRICE_POLICY}; quote gaps {publication.quote_skipped}: {dict(publication.quote_skip_reasons)}", flush=True)
    failures = publication.failed
    if failures:
        raise RuntimeError(f"NBA scoring incomplete: {failures}/{len(analysis_params)} requests failed; successful rows retained for retry")
    # Prove successful analyses reached the app-facing table. A retry must not
    # report success merely because the request loop completed.
    if publication.scored:
        accepted_params = exclude_quote_gaps(analysis_params, publication.quote_skipped_keys,
            lambda event, name: resolve_player_context(nba_alt_map, event, name))
        remaining = await filter_existing_analysis_params(pool, nba_alt_map, accepted_params)
        if remaining:
            raise RuntimeError(f"NBA publication incomplete: {len(remaining)} analyzed props missing from storage")
    return {"market_outcomes": market_count, "analyzed": len(analysis_params),
            "inserted": publication.inserted, "deadline_skipped": publication.deadline_skipped,
            "quote_skipped": publication.quote_skipped,
            "quote_skip_reasons": dict(publication.quote_skip_reasons), "price_policy": PRICE_POLICY,
            "source_table": publication.source_table,
            "status": publication.status}
