## Quickstart

Install [`uv`](https://docs.astral.sh/uv/getting-started/installation/)

```bash
uv sync
source .venv/bin/activate

python3 -m daily_bets
```

## Developoment

Install [`sqlc`](https://docs.sqlc.dev/en/stable/overview/install.html)

Install `pg_dump`

```bash
# MacOS
brew install postgresql

# Ubuntu
sudo apt install postgresql-client
```

Run the `dump_schema.sh` script.

```bash
./dump_schema.sh
```

Run

## Adding a New Sport

- https://the-odds-api.com/sports-odds-data/betting-markets.html

## Daily Game Prediction Sync

NBA game predictions are synced with:

```bash
python3 daily_bets/scripts/sync_daily_nba_games.py
```

College basketball game predictions are synced with:

```bash
python3 daily_bets/scripts/sync_daily_cbb_games.py
```

Required env vars for the CBB sync:

- `CBB_GAME_PREDICTOR_URL`
- `CBB_GAME_PREDICTOR_BEARER_TOKEN` if the endpoint is protected
- database env vars, or `NEON_DATABASE_URL`

## NBA selected-side prices

Both NBA jobs use `nba-selected-side-price-v1`: after the scorer chooses over or
under, publication uses that side's quote from the same fetched provider, event,
book, player, market, exact line, observation snapshot and provider update.
All fetched quotes are retained before candidate deduplication. This adds no
provider request and does not change scoring inputs, grades or model responses.

Missing, conflicting or unusable selected-side quotes withhold that opportunity
and report `quote_skipped` and `quote_skip_reasons`. A partially published batch
reports `published_with_quote_gaps`; a wholly unpriced batch reports
`no_selected_side_quotes`. These are expected coverage gaps. Malformed scoring
responses and missing accepted inserts still fail the job. Pregame application
and PostgreSQL wall-clock guards, commit acknowledgements and retry idempotency
remain in force for both jobs.

Receipts retain the publisher commit, which identifies this publication-policy
boundary. Compare future coverage and performance within that commit/policy;
do not pool it into frozen older experiment cohorts. This change does not reprice
historical rows or amend immutable receipts. Historical opposite-side prices
remain ineligible for exact-price evaluation. A matched quote alone does not
verify executable prices, DFS payout rules, user exposure or ROI eligibility.
