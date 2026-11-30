# Prospective NFL/NBA publication evidence

NFL and both NBA publisher paths retain version 2 receipts for exact scoring
responses, with generation time and artifact metadata supplied by the backend.
Quote fingerprints retain provider event, book, player, market, side, threshold,
price, provider update time and after-response observation time.

Fetched quote observations are appended before recommendation deduplication,
without another provider request. Original candidate keys, scoring, selection
and prices remain in force. A forecast INSERT must finish its transaction before
the separate acknowledgement append. The acknowledgement bounds publication;
it is not first publication, independent observation or user exposure.

Retries preserve the first acknowledgement. An upcoming committed row missing
its receipt can receive an explicitly later recovery confirmation without being
inserted again. Apply the additive migration in
`BestBetV1/bestbet_backend/migrations/20261124_publication_receipts.sql` and confirm
writer access before activation. Missing schema/access fails before new forecasts
are written. Deploy backend generation metadata before enabling these publishers.

The dashboard independently observes exact receipts and quotes. Later closing
benchmarks never replace decision-time inputs. MLB/WNBA retain the legacy receipt
implementation. This change introduces no schedule, selection-cap or historical
timestamp change. Revert publisher code for recovery; retain collected evidence.

## NBA publication before recorded tipoff

NBA scoring publishes each completed batch before starting the next one. Both
paths skip opportunities whose recorded start has passed before scoring, check
the deadline again before insertion, and use PostgreSQL `clock_timestamp()` in
the insert statement. An expired opportunity is counted as `deadline_skipped`;
it cannot create a new app row or publication receipt. Translation follows the
critical scoring/publication phase. Acknowledgement still follows source commit.

Producer names are intentionally preserved: job `nba_alt` calls
`NBA_ALT_ANALYSIS_API_URL` and writes `v2_nba_daily_bets`; job `nba` calls
`NBA_ANALYSIS_API_URL` and writes `v2_nba_alt_daily_bets`. Inspect serving metadata
in exact receipts rather than inferring the model from a job or table label.
No existing late rows are deleted, rewritten, or made eligible by this guard.

`schema.sql` is absent from this checkout. The two changed upsert constants were
regenerated using sqlc 1.31.1 and the pinned v0.4.5 Python plugin against isolated
query/table fixtures. Existing generated models, types and other functions were
preserved. CI runs the actual generated upserts against disposable local
`publication_tests`, including tipoff crossing an open transaction and an
idempotent future retry. Tests refuse external or differently named databases.
