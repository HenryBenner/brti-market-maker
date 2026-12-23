# BRTI Market Maker

Clean Node.js 22+ TypeScript research implementation for Kalshi event contracts and Polymarket US. The legacy ladder bot is not imported. No Polygon, Global CLOB, wallet libraries, taker pair-locks, or live order loop.

## Status

Local research build, **not production-ready**. The four implementation phases have separate unit tests. Exchange credentials, SDK installation and real WS connectivity have not been tested in the development sandbox. The 48-hour soak gate was deferred at the owner's direction. No live orders were placed. The CLI intentionally exposes read-only recording and paper replay only. Do not enable real money execution until the adapters, exact market rules, fee reports, positions, cancel acknowledgments and recovery paths have been independently verified.

## Install

Requires Node 22.16+ (native WebSocket handshake options, node:sqlite).

    npm install
    npm run check
    npm start

Copy .env.example to .env. Use separate demo/read-only keys; never copy old Global secrets or commit credentials. The recorder connects to authenticated market streams, private account bootstrap, separate BRTI external feed and constituent price books; it does not submit orders. Kalshi defaults to demo. BRTI external feeds may require separate production entitlement: set BRTI_KEY_ID and BRTI_ED25519_SEED or BRTI_PRIVATE_KEY_PEM. Do not print private frames, keys or secrets.

## Commands

    npm run record
    npm run soak
    npm run replay -- data/capture-YYYY-MM-DD.jsonl data/manifest.json
    npm start -- match data/manifest.json

Set comma-separated KALSHI_MARKET_TICKERS and POLYMARKET_MARKET_SLUGS. Record captures normalized L2 snapshots, trade prints, BRTI observations and constituent books with raw public payloads, rotating at 128 MiB with bounded archives. Soak defaults to 48 hours; SOAK_HOURS can shorten the run but cannot report a 48-hour pass. A reconnect or feed outage is reported. Recording uses fixed configured subscriptions; refresh tickers/slugs explicitly when markets expire. A production rolling discovery system and subscription rollover are still required for unattended 48h market coverage.

The manifest is an array of objects: each element includes venue ("kalshi" or "polymarket-us"), market (the venue's actual metadata JSON), windowSeconds (Kalshi; 900/3600/86400), and attestation with oracle "CF_BRTI_60S", tieToYes true, kind "UP_DOWN", "ABOVE_BELOW" or "RANGE", source (reviewed rule reference), plus rangeUpperExclusive true for a range. Review each exact rule and strike before creating an attestation. Unknown/missing terms fail closed. Kalshi close_time and PolyUS assetPriceTerms.windowEnd drive cutoffs, never expiry backstops/endDate. For UP_DOWN, exact matching is required on both venues.

Set PROFILE to 15m-canary, 1h-ladders or 1h-ranges. Paper replay expects chronological JSONL (concatenate archives oldest to newest). It uses observed public prints to consume displayed FIFO quantity ahead, never assumes touch fills and simulates 75 ms cancellation / 50 ms placement latency. SQLite ledgers have WAL, exact microdollar P&L, order/fill deduplication and markouts. The 500 USD cap is split into 250 per venue in simulation; no portfolio or balance data are assumed from the real user.

## Architecture

- core: exact integer quote money, typed events, validated order types and logging
- venues: Ed25519 signatures, V2 Kalshi single-YES-book payloads, post-only/GTD PolyUS async batch payloads, read-only clients, book parsers, private bootstrap, integer estimated fees
- pricing: BRTI 1/5 Hz parser, constituent L2 ingestion, aligned 60-second TWAP Gaussian-variance collapse, Student-t CDF
- risk: direct cancellation callback guard, bounded binary reservation skew, capital reservations and collateral lock tracking
- markets/strategy: settlement-attested canonical contracts, exact cross-venue matching, common strategy interface, monotone ladder/range probabilities
- oms/accounting: single order state registry and event-based SQLite bookkeeping
- sim/app: capture and conservative FIFO replay orchestrator

## Operational limits and verification backlog

- Official Polymarket US SDK is pinned at 2.1.0 for REST position snapshots. The sandbox lacks network access to install it; live SDK compatibility is not verified. Local tests use dependency-injected mocks and Node APIs.
- Kalshi V2 uses current 'count' and 'price' fixed-point strings. Polymarket US V1 requires numeric quantity at the adapter boundary and canonical YES price even when buying NO.
- Kalshi's generic avg_60s_data is trailing, not aligned final-window settlement. The pricer accumulates timestamped 1 Hz observations and fails closed on gaps. Verify tick timestamps and actual settlement rules per venue; no oracle hedge is guaranteed.
- Spot feed OFI uses L2 imbalance/depletion observations. Validate constituent transport, sequence integrity and aggressor-flow calibration before enabling capital. This is a conservative prototype, not a calibrated high-frequency pricer.
- Real order placement/cancel adapters are deliberately gated off by default. Private execution-report parsers require exact reported fees/rebates, but authoritative position/funding and fill reconciliation need live fixtures and runtime wiring before enabling writes. The recorder never saves private messages.
- Range strategy assumes verified finite, lower-inclusive/upper-exclusive disjoint buckets; it does not auto-assume an exhaustive partition.
- Replay is an estimate, not an exchange matching engine. Queue cancellation ahead is conservatively not credited; no synthetic settlement or unverified profitability claims. Paper fee is zero under the specified maker assumption. Markouts are diagnostics, not additive realized P&L.
- Validate dynamic series fees, order-group triggering, market lifecycle and maintenance handling in demo; measure real cancel latency, reconnect recovery and settlement reconciliation. Require rolling metrics and human approval before any micro-live deployment.

## API references

Kalshi: https://docs.kalshi.com/api-reference/orders/create-order-v2 and https://docs.kalshi.com/websockets/cfbenchmarks-value
Polymarket US: https://docs.polymarket.us/api-reference/orders/overview and https://docs.polymarket.us/api-reference/websocket/private

Legacy utilities inherited from HenryBenner/polymarket-arbitrage-bot: structured logger and JSONL append/rotation helpers. Legacy trading logic intentionally excluded.

