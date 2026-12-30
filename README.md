# BRTI Market Maker

Node.js 22+ TypeScript market-making research system for Kalshi event contracts and Polymarket US, based on utilities from HenryBenner/polymarket-arbitrage-bot. No Polygon, Global CLOB, wallet libraries, or taker pair-lock strategy.

## Status

The implementation includes a streaming paper runtime, gated live execution runtime, authenticated account and order adapters, automatically rolling market discovery, BRTI pricing, risk controls, and persistent accounting. The offline tests exercise these paths with simulated exchange responses. Real exchange credentials, live WebSocket messages, order placement, and cancellation have not yet been verified. A separate LIVE_VENUE_SCHEMA_VERIFIED=1 acknowledgement is required before live starts. The owner deferred the 48-hour soak duration; no timed soak or real trade was performed. Nothing runs live by default.

## Install and configure

Requires Node 22.16+ and npm.

    npm install
    npm run check
    npm start

Copy .env.example to .env. Keep the bot's managed markets dedicated and flat before live operation and read-only credentials for testing where available. Never put API secrets in GitHub or chat. A Kalshi RSA or Ed25519 PEM can be loaded via KALSHI_PRIVATE_KEY_FILE (keep the file outside the repository). Alternatively use KALSHI_PRIVATE_KEY_PEM or KALSHI_ED25519_SEED. Set KALSHI_KEY_ID, POLYMARKET_KEY_ID, and POLYMARKET_SECRET_KEY. KALSHI_ENV defaults to demo; the Polymarket US API is independent and is not a Kalshi demo environment. The BRTI feed may require a separate entitlement: use BRTI_KEY_ID and BRTI_PRIVATE_KEY_FILE, BRTI_PRIVATE_KEY_PEM or BRTI_ED25519_SEED.

    npm run doctor

Doctor is read-only. It checks REST balances, open-order and position calls, and the official Polymarket US SDK position bootstrap. It prints counts, not API keys or positions. It does not verify actual order writes or live WebSocket health and explicitly reports orderWritesVerified=false. The Kalshi event-order V2 endpoint documents decimal-string count and price (not legacy count_fp or yes_price_dollars). Kalshi demo order-write testing is still required.

## Pricing and US connectivity

Coinbase and Kraken L2 are required; both Binance L2 and mandatory Binance aggressor readiness have been removed. Set AGGRESSOR_SOURCES to a comma-separated subset of coinbase,kraken,binance (default coinbase,kraken). An individual aggressor stream can reconnect without stopping healthy feeds; at least one selected source must have printed within 10 seconds. The BRTI oracle and contract attestations are BTC-only; feed builders accept other asset symbols but do not enable ETH/SOL settlement or trading. Spread settings KALSHI_K_VOL_INT, POLY_K_VOL_INT, KALSHI_TOX_BUFFER_INT, and POLY_TOX_BUFFER_INT are in 0.0001-dollar price units. The toxicity buffers default to 0; set to 100 or 200 to add 1c or 2c to the half-spread before inventory skew and tick rounding. Dynamic clips stay inside the profile bounds and depend on free capital, variance and inventory direction. Subpenny PolyUS prices are limited to discovered tick grids, not a fixed 1c-99c range. The one-hour surface fits a bounded two-piece Student-t scale/skew to fresh mids, with an oracle prior when data is insufficient; range quoting requires a fresh same-venue cross-strike discrepancy of at least 2c by default. These are research heuristics, not measured profitability.

## Market discovery

    npm run scan

Scan shows public BTC market candidates and settlement metadata without placing orders. Copy config/discovery.example.json to config/discovery.local.json. Replace every placeholder with actual reviewed settlement details and set DISCOVERY_RULES in .env. The example is deliberately rejected until reviewed. Add an exact rule substring and a source for each audited market family, venue, timeframe and contract kind. Do not assume an exchange uses the same final-minute BRTI rule, strike or tie convention based on its market title.

Supported profiles:

- 15m-canary: 900-second UP_DOWN, exact canonical matches on both venues.
- 1h-ladders: 3600-second ABOVE_BELOW, separately reviewed ladder markets.
- 1h-ranges: 3600-second RANGE, review lower-inclusive/upper-exclusive rules and add rangeUpperExclusive: true. Add reviewed ABOVE_BELOW reference markets for both endpoints of each range in the same venue and settlement window. Reference strikes are subscribed but not quoted by this profile.

The discovery adapter uses paginated Kalshi series and PolyUS market listings. Final eligibility uses the exact settlement window, strike, asset, index, reviewed rule text, tick grid, and active state, not the display title or expiration backstop. The PolyUS list request uses a 24-hour endDate search bound to limit broad pagination; adjust it if actual market fixtures have a longer backstop. POLY_DISCOVERY_CATEGORY optionally narrows the list using the exchange's documented category. No unreviewed or mismatched UP_DOWN contracts are quoted. Unknown/malformed metadata is rejected. PolyUS markets without event IDs are conservatively grouped by verified BTC kind and settlement window.

## Streaming paper and replay

    npm run paper
    npm run record
    npm run soak
    npm run replay -- data/capture-YYYY-MM-DD.jsonl data/manifest.json
    npm start -- match data/manifest.json

Streaming paper uses the same OMS, capital reservations, pricing planner, and risk gating as live. It discovers markets and renews subscriptions every 15 seconds, consumes public order books and trades, and simulates FIFO placement and cancellation. It has no exchange-write transport. It starts with $250 in simulated capital per venue, estimates Kalshi maker fees from each series, and waits for authoritative settlement results. PolyUS estimated maker fees are zero before rebates. No touch fills are assumed. By default trade-throughs consume at most the reported print quantity across simulated orders, while same-price prints consume FIFO. Real data still requires credentials and applicable market/feed access.

Paper simulator controls (live ignores these): `PAPER_FILL_MODEL=conservative|legacy` defaults to conservative; legacy restores uncapped trade-throughs. `PAPER_PLACE_LATENCY_MS=50` and `PAPER_CANCEL_LATENCY_MS=75` set simulated latencies. `PAPER_TRACK_BANKROLL=true` compounds each venue's independent starting bankroll by settlement payout minus cost and fees, flooring usable capital at zero; false preserves the fixed allocation. Historical replay has no authoritative settlement events, so it cannot compound bankrolls. `PAPER_HARD_EXPIRY_CUTOFF=false` preserves cancel-delay exposure; true simulates expiry at the normal cutoff (15 seconds before close). Exchanges only auto-expire when an expiry instruction is actually used. `QUOTE_CANCEL_LEAD_MS=0` optionally starts cancellations earlier. `GAMMA_PROTECT_WINGS=false` uses the configured expiry band; true retains the stronger final-minute all-probability shield. Effective settings are recorded in `run_config`.

The negative spread-plus-30s-markout circuit breaker waits for at least 30 distinct fills with recorded 30s markouts in the rolling one-hour window. For streaming paper only, set PAPER_BREAKER_MODE=observe to keep quoting through this negative-edge condition while saving observations. The default is halt. Both paper modes hard-halt on any nonzero cumulative unexplained P&L, checked before each quote cycle. Live and replay ignore the environment flag and keep their existing hard circuit breakers; no live permissions are changed. The other feed, inventory, toxicity, and execution safety gates remain in force.

Paper evaluates edge observations every five seconds. Combined and venue scopes use the rolling one-hour window; each 15-minute market and the aggregate settlement window use their full lifetime, including later markouts. Below 30 mature fills, negative-edge transitions are recorded with would_halt=0; once the threshold is reached, would_halt=1. The default paper halt acts only on the combined breaker, just as before. Entered-negative, recovered-to-nonnegative, breaker-armed/disarmed, and integrity transitions are saved once on a state change; worsening reports require at least $1 of further negative edge and 30 seconds between reports per scope.

SQLite diagnostics:

- run_config: one row per DB, with mode, profile, effective volatility/toxicity coefficients and paper_breaker_mode.
- breaker_events: an incident history with scope (combined, venue, window, market_window), venue and market_id where applicable, window_start_ms, window_end_ms, seconds_to_expiry, fill_count, mature_fill_count, P&L components, edge_pnl, transition, would_halt, breaker_mode and reason. Aggregate scopes leave market_id null; timestamps for the active window are included only when unambiguous. Money columns are decimal strings of integer microdollars.
- pnl: added venue, market, fill_id (the venue-prefixed fills.id). Aggregate reconciliation rows have null attribution; legacy rows are backfilled only when the exact fill ID is known.
- fills: added order_id, window_start_ms, window_end_ms, seconds_to_expiry, fair_at_ms, fair_age_ms, book_at_ms, book_age_ms, book_bid, book_ask, book_mid, quote_created_at_ms, quote_age_ms. Prices/midpoints use 0.0001-dollar units. Age fields are signed milliseconds relative to fill time; null indicates unavailable context (a negative age indicates a later observation).

Existing DBs are migrated additively when opened; older fills without captured context retain null fields. No old records are fabricated.

Streaming status includes blockedBy, the runtime gate state, BRTI source/receive ages, individual L2 and aggressor ages, subscribed active-book ages, and fair-value errors. A null age means that feed or book has not been observed. Quote paused reports a readiness transition; the periodic status continues reporting while paused. An accounting halt is latched, so it will not resume when prices recover. The paper accounting breaker logs its exact rolling P&L and mature sample count at the halt. Review the results before restarting a paper run; do not automatically reset a live halt.

To diagnose the PolyUS public stream with the production parsers, without placing orders:

    npm run build
    npm run poly-check -- <active-15m-market-slug>

Alternatively set POLYMARKET_MARKET_SLUGS to a comma-separated list and run npm run poly-check without arguments. The command uses only PolyUS credentials, listens for 15 seconds after opening the socket, and prints book and trade counts per subscribed market. Zero valid trades is inconclusive. Out-of-scope and malformed prints are ignored with rate-limited logs; malformed subscribed books and real socket/subscription errors still fail closed and report their cause.

Public PolyUS trades can report maker.intent=ORDER_INTENT_UNDEFINED with a valid maker.side, as verified in a read-only 15-minute BTC trade capture. For undefined, unspecified, invalid or missing intents, the trade parser uses ORDER_SIDE_BUY or ORDER_SIDE_SELL as the resting YES-book direction. Unknown or ambiguous directions remain rejected.

Record and soak are read-only. They use explicit comma-separated KALSHI_MARKET_TICKERS and POLYMARKET_MARKET_SLUGS and rotate public capture JSONL at 128 MiB with bounded archives. The capture includes books, trades, BRTI observations, spot L2 and Coinbase/Kraken signed aggressor trades (Binance is optional). Soak defaults to 48 hours. SOAK_HOURS can shorten the run but cannot report a 48-hour pass. The fixed-subscription recorder does not roll contracts; use streaming paper for rolling discovery. Private payloads and secrets are never captured.

The replay manifest is an array containing venue, market (actual exchange metadata), windowSeconds (Kalshi), and attestation (oracle CF_BRTI_60S, tieToYes true, kind, reviewed source, rangeUpperExclusive true for ranges). Replay expects chronological JSONL. Older captures use L2 OFI as a fallback, while new captures contain signed trade flows.

## Live execution

Do not use live until doctor, actual market rule review, streaming paper, and exchange-specific test execution have succeeded. For the 15m-canary profile, live startup requires flat positions and no open orders on all Kalshi KXBTC15M- and Polymarket US cpc-btc-updown-15m- markets, including expired or undiscovered markets. Do not manually trade these prefixes or share them with another bot. Unrelated markets are ignored at startup (counts are logged) and left untouched by reconciliation and shutdown. Other live profiles still require fully flat dedicated accounts. Use a small, explicitly bounded capital cap and confirm order-group limits. To opt in locally:

    LIVE_TRADING_ENABLED=I_ACCEPT_REAL_ORDER_RISK
    LIVE_DEDICATED_ACCOUNT=1
    LIVE_VENUE_SCHEMA_VERIFIED=1
    LIVE_MAX_CAPITAL_USD=25
    LIVE_GROUP_LIMIT_CONTRACTS=10

The values above illustrate configuration, not a trading recommendation. Set the desired venue environments and immediately check them before enabling execution.

    npm run live

The code creates a dedicated Kalshi order group, uses post-only GTD limit orders, no taker fallback, and a 15-second pre-close expiry. PolyUS uses asynchronous V1 batches, whose response IDs follow request order. Kalshi batch responses are correlated by client_order_id. Placements use batches of at most four; cancellations use batches of at most twenty. Private terminal updates release reservations, with REST fallback on request ambiguity and periodic reconciliation. Same-price Kalshi size reductions preserve queue priority and free only authoritatively removed quantity. Price changes and size increases use cancel/recreate. PolyUS V1 quantity is a documented numeric wire field, checked for fixed-point round-trip; money remains integer internally. It requires private-stream bootstrap/acknowledgments before quotes, reserves capital before sending, reconciles fills with actual fee reports, never retries ambiguous placements, and holds reservations while cancellation is pending. It polls authoritative order, balance and position information. The cap is split evenly between the venues to bound collateral usage.

Live-only `ENABLE_KALSHI=true` and `ENABLE_POLY=true` select venues. Set `ENABLE_POLY=false` for Kalshi-only operation: no PolyUS client, credentials, account calls, sockets, maintenance gate, orders or emergency cleanup. The enabled venue still requires reviewed discovery rules, fresh books/private state, flat startup and full account reconciliation; the per-venue capital cap is unchanged. Both disabled is invalid. A PolyUS-only run still needs BRTI feed credentials (or the existing Kalshi credential fallback). Paper, doctor and scan retain their original two-venue behavior. Stop the existing live session and verify its orders/positions before disabling a venue; a disabled venue is deliberately not cleaned up.

The runtime pauses when pricing/books/market discovery or account snapshots are stale, during maintenance, during gamma risk, or when toxicity blocks a side. Unexpected executions, unconfirmed state, and accounting integrity failures retain their existing safety handling. Both venues' public/private WS transport failures (including rotation code 1001 and abnormal close 1006) pull managed orders and pause quoting until subscriptions, fresh discovery and clean REST reconciliation succeed. Recovery retries indefinitely with `WS_RECONNECT_BASE_MS=1000` and `WS_RECONNECT_MAX_MS=30000`, and optional `KALSHI_` or `POLYUS_` prefixed overrides. Legacy `*_MAX_ATTEMPTS` values are accepted but no longer halt transient recovery. Each silent bootstrap still times out after 10 s. Auth, schema and risk integrity failures remain fail-closed. It cancels known orders, triggers the dedicated Kalshi group, and attempts to cancel managed PolyUS orders. An unconfirmed cancel is not proof that an order is gone. Check the exchange manually after a halt or crash.

Use Ctrl+C or SIGTERM for controlled shutdown. The runtime cancels and checks live orders before closing; a nonzero exit warns that exchange state may be unresolved. Do not use automatic live service restart after a halt without reconciling the actual account. A restart refuses any pre-existing nonzero positions or open orders within the managed scope (the full account for other profiles). It never adopts unrelated orders or automatically recovers a non-flat managed portfolio.

## Architecture

After building, run `npm run trends -- data/stream-paper-123.db data/stream-paper-456.db` for read-only venue and fair/midpoint discrepancy statistics (or omit paths to scan paper DBs under DATA_DIR). Spread and settled cash are cents per contract; Brier compares the model and midpoint on the same settled, midpoint-available fills, weighted by contracts. Missing historical data stays unavailable. The five nullable pricing columns capture the model inputs associated with the recorded fair mark, not an interpolated price at the execution instant. `POLY_QUOTE_CANCEL_LEAD_MS` optionally overrides the paper/replay cancel lead for PolyUS only.

- core: fixed-point order prices and quantities, exact microdollar accounting, typed events
- venues: Ed25519 and Kalshi RSA-PSS signatures, canonical YES-book adapters, asynchronous post-only order routing, REST account snapshots and private order/fill feeds
- pricing: BRTI 1/5 Hz, aligned 60-second TWAP variance collapse, Student-t fair values, constituent L2 and signed taker flows
- risk: callback-driven fair-value and L2 OFI cancellation with side cooldown, maker-only quote cutoffs, inventory skew, split capital caps, conservative gross fill capital
- markets/strategy: reviewed settlement convention matching, rollover, monotone ladder/range fair values
- oms/accounting: single order registry, fill deduplication, uncertain-state halt, SQLite WAL, spread/fees/inventory P&L and 5s/30s markouts, final settlement and flat-account equity reconciliation
- sim/app: FIFO replay, streaming paper using the live OMS, read-only credential doctor, gated live runtime

## Validation required before real funds

- Install the pinned official SDK and check actual authenticated responses; this development environment could not reach package registries or the exchanges. Mock fixtures are not a substitute for real exchange messages.
- Validate BRTI feed entitlements, 1 Hz alignment and 5 Hz timestamps, accurate exchange-specific rule text, market window mapping, and PolyUS settlement-price units. The system rejects unknown outcomes and does not synthesize live settlements.
- Confirm fees/rebates, PolyUS private execution schema and position decimal fields, order-group behavior and cancellation latency in an appropriate test environment. Actual fills are the accounting source; delayed rebates, transfers, and funding require independent cash reconciliation. Flat-account equity discrepancies halt rather than silently attributing funding. For the scoped BTC 15m profile, if unrelated orders or positions are observed on a venue, its account-wide equity change cannot be attributed to the bot, so that venue's aggregate equity comparison is skipped for the rest of the session and the limitation is logged. The other clean venue's equity check, all managed order/position checks, actual free buying power, ledger integrity, and session loss cap remain active. Independently reconcile shared-account cash and equity.
- Validate discovery pagination and category/backstop filters on actual listings. Exact cross-venue pairs may not exist. Market eligibility is not assumed.
- The cap and dynamic clip sizing are conservative, uncalibrated defaults. Calibrate half-spread, trading-flow sensitivity, inventory and volatility before capital use. No profitability claim is made.
- Recovery is deliberately fail-closed for a non-flat account. Full automatic journal recovery/adoption and backfilling missing private executions are not provided; the operator must resolve uncertain orders and positions before restart.
- The legacy replay simulator makes conservative assumptions about FIFO and cancellation latency; it is not an exchange matching engine.

## API references

Kalshi: https://docs.kalshi.com/api-reference/orders/create-order-v2 and https://docs.kalshi.com/websockets/cfbenchmarks-value
Polymarket US: https://docs.polymarket.us/api-reference/orders/overview and https://docs.polymarket.us/api-reference/websocket/private

Legacy utilities inherited from HenryBenner/polymarket-arbitrage-bot: structured logger and JSONL append/rotation helpers. Legacy trading logic intentionally excluded.

## REST execution latency

Live REST clients share a persistent connection pool, with a rate-limited warmup before each window. Cancel triggers dispatch before fair-value or replacement quote computation when the reserved rate-limit budget allows. Kalshi size decreases use the dedicated decrease endpoint. PolyUS modify remains disabled in the active OMS because it is a cancel-replace operation.

Streaming runs keep current accounting state in memory and batch durable audit writes in a worker every 750 ms (SQLite WAL, NORMAL synchronization). Graceful shutdown drains the queue. Abrupt termination may lose the unflushed tail; exchange state remains authoritative.

Run `npm run audit` to view REST action latency by venue, action and source. The `events` table stores `kind='rest_action_latency'` records with order references and batch size, `t_ws_recv`, `t_send`, `t_ack`, `internal_lag_ms`, `network_lag_ms` and HTTP status. Times are epoch milliseconds with submillisecond precision. Timer-only actions have no fabricated WS receipt time. A quote_tick source uses the latest input, not a direct causal WS trigger. HTTP acknowledgment measures response headers, not private execution confirmation. The p50/p95 values are request-weighted; timeouts without headers are counted separately.

## Kalshi routing and PolyUS integrity

Kalshi production GETs, including private account reads, use `external-api-read.kalshi.com`; writes use `external-api.kalshi.com`. Demo uses the matching dedicated demo hosts. Both origins share the persistent dispatcher, with distinct per-origin pools. Warmup uses GET on the read host and a best-effort non-mutating HEAD on the trading host. No order is submitted for warmup. RSA-PSS and Ed25519 signing use the parsed private key type, signing timestamp, uppercase method and path without query.

Live Kalshi orders still require the configured shard-specific group, with `cancel_order_on_pause: true`. `KALSHI_ORDER_GROUP_CONTRACT_LIMIT` is a gross matched-contract rolling cap (default 100), separate from the net-position limit. The exchange's production rolling window is 15 seconds, except shard 4 (3 seconds); demo is 3 seconds. Group creation failure still blocks quoting.

The published PolyUS V1 retail WS examples do not specify epoch/seq. If sequencing is provided, envelope counters are tracked per subscription and nested counters per market. Duplicate/older updates do not refresh book age. A gap or publisher change invalidates market books, cancels open quotes and forces fresh subscriptions plus clean live account reconciliation before resuming. A private sequence gap or malformed metadata is fail-closed. Legacy frames without metadata retain the existing freshness checks.

The exact PolyUS processing-delay reject labels (current and legacy) are not rate limits. A bare, explicit HTTP 400/429 rejection for a single new order can be skipped; the next normal quote cycle recomputes prices. A batch-wide error, contradictory order evidence, unidentified private activity, network timeout or 5xx remains ambiguous and halts. No blind create retry is performed. A cancel reporting that label skips 429 backoff and is still subject to authoritative cancellation verification. True HTTP 429s keep the existing bounded backoff.

Phase 0 operational safeguards: fill diagnostics keep the legacy exchange-clock `at_ms` and separately store `venue_fill_ts_ms` and local WebSocket receipt `local_recv_ts_ms`. Fair, book, and quote age use the local receipt clock and clamp negative values to zero with `age_clock_anomaly=1`; migrated historical rows do not invent receipt timestamps. Discovery pages, account snapshots, and reconciliation order-status reads have a 5-second deadline including rate-limit waits. An independent refresh watchdog warns at 60 seconds for discovery and 15 seconds for live account sync, halts and pulls managed orders on stalled refreshes, and preserves bounded maintenance, private recovery and settlement retries. Pending, resting, reducing and cancel-pending order quantities reserve the configured net-position capacity across matched venues, with no credit for an unconfirmed cancellation or an opposite-side resting order.

Phase 1 adverse-selection controls: `CROSS_VENUE_FILL_PULL_MS=750` pulls only managed same-side orders on the opposite venue after a live fill, including pending creates when acknowledged. The venue/side cooldown and `cross_venue_fill_pull` audit event use local time. `SOFT_QUOTE_TTL_MS` inherits `MAX_QUOTE_AGE_MS` when omitted; age-only cancels occur at the smaller positive TTL. For a 2500 ms calm-market trial, set `SOFT_QUOTE_TTL_MS=2500` and `MAX_QUOTE_AGE_MS` to at least 2500. Actual midpoint, spot, microprice, flow, stale-data and safety triggers still pull immediately. `POST_MOVE_COOLDOWN_MS=200`, `POST_MOVE_BPS=2.0` and `POST_MOVE_WINDOW_MS=1000` block fresh creates after a same-source move in a short window, without delaying cancels. `EXPIRY_PAUSE_SECONDS=45`, `EXPIRY_PAUSE_MIN_PROB=0.25`, `EXPIRY_PAUSE_MAX_PROB=0.75` pull both sides for fair probabilities strictly inside the band. Other quote gates and the 15-second hard cutoff still apply. Explicit `GAMMA_PROTECT_WINGS=true` retains the stronger 60-second all-probability shield. A zero fill-pull duration disables the live-only pull; a zero soft TTL retains the hard TTL; zero in any post-move or expiry control disables that new policy (expiry reverts to the old gamma guard). Effective controls are recorded in the `strategy_config` event.

Live create dispatch ceilings: `KALSHI_MAX_CREATE_DISPATCH_LAG_MS` and `POLY_MAX_CREATE_DISPATCH_LAG_MS` default to 0 (disabled). A positive value skips stale quote-tick creates before HTTP dispatch, including after rate-limit waits. Known-unsent orders release their reservations and count in the corresponding create-guard diagnostics; cancels are exempt. REST create latency breakdowns are recorded for both venues.

Phase 2 pricing: the exact discrete TWAP variance is `(tau - 60) + 60*61*121/(6*3600)` before the final minute, and `n*(n+1)*(2*n+1)/(6*3600)` with `n=60-printed` during it. Conditional mean uses BRTI spot and realized aligned prints, without substituting the constituent nowcast. `MODEL_DF=5` (must exceed 2) variance-matches the Student-t scale. `FAIR_MID_BLEND_ALPHA=0` still anchors at the midpoint; intermediate weights pool log odds, and inventory skew uses clip-normalized inventory in log odds with the existing horizon-integrated binary variance (no second horizon multiplier). Raw fair, book mid, tau and df remain available in fills. Even at alpha zero, the updated model feeds existing gamma/variance risk controls and markouts, and the inventory skew formula changes. `audit` reports both log-odds and legacy linear Brier sweeps. Optional `MIN_HALF_SPREAD_TICKS`, `KALSHI_MIN_HALF_SPREAD_TICKS`, and `POLYUS_MIN_HALF_SPREAD_TICKS` convert the minimum half-spread using the venue grid at the anchor; absent tick settings retain the old profile price-unit floor. `KALSHI_SPOT_CANCEL_MOVE_BPS` and `POLYUS_SPOT_CANCEL_MOVE_BPS` inherit the global spot cancel threshold when unset. Coinbase maker side is inverted to taker side; Kraken already supplies taker side. USD imbalance sums price times signed size over `AGGRESSOR_OFI_WINDOW_MS=1000` (500-2000 ms), excludes Binance USDT and legacy price-less prints, and is exposed in pricing diagnostics. `AGGRESSOR_OFI_PULL_USD=0` and `AGGRESSOR_OFI_WIDEN_USD=0` independently disable both defenses by default. When enabled, a positive sweep pulls or widens ASK, a negative sweep BID (both for ranges); `AGGRESSOR_OFI_WIDEN_TICKS=1` adds outward ticks only. The signal cannot change fair or increase order size. Pull events are recorded as `usd_ofi_pull` in SQLite and use the existing one-second toxicity cooldown. Live and streaming paper share the same controls, and replay uses its simulated event clock.
