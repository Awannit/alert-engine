# Alert engine

A market alert engine in Go on Twelve Data. Traders create rules over REST; the engine watches the
live price stream and saves exactly one alert each time a rule's condition becomes true.

- **Public URL:** https://alert-engine-production-725dba05.up.railway.app (no authentication)
- **API description:** [`/openapi.json`](https://alert-engine-production-725dba05.up.railway.app/openapi.json),
  health `/healthz`, counters `/metrics`

## Levels completed

| Level | Status | How it was checked, 12 Dec |
|---|---|---|
| 1 Daily data | done | public evals on the deployed service: backtests 13/13, validation 8/8, CRUD 5/5 |
| 2 Stream | done | public evals: stream 9/9, detection latency at most 1 ms |
| 3 Restart | done | public evals after a restart 3/3; `kill -9` under load checked locally |
| 4 Stream indicators | done | all six indicators on 1min, 5min and 1h against the API's own values: all within 0.08 % |
| 5 Stream at scale | done | load tests [below](#measured) |
| 6 Fundamentals | done | public evals 3/3 |
| 7 Daily rules at scale | **not claimed** | the credit limiter and `429` handling are built, but nothing was tested at this scale |
| 8 News, 9 UI | **not done** | daily rules are evaluated by `backtest` only: no scheduled daily alerts, news or UI |

## Run it

Needs Go 1.27.

```bash
export TWELVEDATA_API_KEY=your-key
export FEED_ENABLED=true   # open the live WebSocket
go run . serve             # http://localhost:8080
```

Without `FEED_ENABLED` the engine serves the REST API, backtests and `POST /eval/ticks`, and opens no
WebSocket. Configuration is read from the environment only (no `.env` file is loaded).

| Variable | Default | |
|---|---|---|
| `TWELVEDATA_API_KEY` | | required for live data and backtests |
| `FEED_ENABLED` | `false` | connect to the price WebSocket |
| `ADDR` / `PORT` | `:8080` | listen address |
| `DB_PATH` | `data/alerts.db` | SQLite file; keep it on persistent disk |
| `CREDITS_PER_MIN` | `600` | REST budget per clock minute |
| `MAX_LIVE_SYMBOLS` | `500` | WebSocket subscription limit |
| `WORKERS` | `16` | live tick workers |
| `STALL_TIMEOUT` | `20s` | rebuild the feed after this long without data |
| `SQLITE_SYNC_FULL` | `true` | fsync on every commit |
| `LOG_LEVEL` | `info` | |

Deployment: [`Dockerfile`](Dockerfile) and [`railway.json`](railway.json); a volume is mounted at `/data`.

## How it works

```
Twelve Data WebSocket -> per-symbol queue -> worker --+
                                                      +--> engine: candles -> indicators -> rules
POST /eval/ticks -------------------------------------+        |
                                                               v
                                        one SQLite transaction: alerts + pair state
```

Live ticks and eval ticks go through the same function (`Engine.apply`), so candles, indicators, rule
checks and alerts cannot differ between them.

### How rules are found for a tick

All active rules sit in an in-memory index keyed by symbol ([`app/rule/index.go`](app/rule/index.go)).
A tick reads only the slice of its own symbol, so its cost depends on the rules for that symbol, not on
how many rules exist. The slices are replaced, never edited, so readers hold no lock while evaluating.
The index is loaded from SQLite at start and updated when a rule is created or deleted.

### How duplicate alerts are prevented

- Each (rule, symbol) pair has a saved state: never true, false or true. An alert is written only when
  the state changes to true.
- The alert, the new state and the firing number are committed in **one transaction**, before a tick
  is acknowledged. A crash leaves both or neither.
- `UNIQUE (rule_id, symbol, fire_no)` backs this up in the database.
- A symbol's ticks are processed one at a time and in order; different symbols run in parallel.
- Unknown (data not loaded yet) never changes a state, so a restart or reconnect cannot re-arm a rule.
- After a gap (reconnect, dropped tick) no crossing is judged across the missing ticks. A level rule
  that was saved false and is now true fires once, late.

### How credits are spent

One REST call is one credit. A limiter allows 600 per clock minute (the plan has 610); callers wait for
the next minute instead of failing, and a `429` marks the minute as used up.

| Use | Cost |
|---|---|
| Live prices | none (WebSocket) |
| `POST /eval/ticks` | none |
| Indicator warm-up | 1 per symbol and interval when first needed, and again after a gap |
| Backtest, per symbol | 1 for daily candles, 1 per daily indicator, 1 per fundamentals endpoint |

Answers are cached (daily data 10 minutes, fundamentals 6 hours, errors 1 minute) and identical
requests in flight share one call.

### Behaviour we had to decide

| Topic | Behaviour |
|---|---|
| Stream intervals mixed with `1day` indicators or `field` | rejected with `400` and a reason |
| Live `triggered_at` | arrival time of the price: the feed's timestamp is only the start of the market minute. Source, arrival and detection times are all stored |
| `EVAL:` `triggered_at` | the tick's own timestamp |
| A live event of an earlier minute | corrects that closed candle's close and recalculates indicators. It is not treated as a price, creates no candle and fires nothing by itself. Later checks use the corrected values |
| A minute with no ticks | no candle |
| Indicator crossing | true only on the tick that closes its candle. A crossing that involves `price` is judged on each tick |
| Too few candles | every comparison with the indicator is false |
| Live symbol whose history is still loading | indicator rules are **pending** (not evaluated); price rules run at once |
| Indicator output not given | the first line the API lists |

**Warm-up.** The stream is subscribed first, and history is fetched once the subscription is confirmed,
so no tick can fall between the two. A symbol whose rules all need indicators has its ticks held for up
to 5 seconds and checked with the history in. The API's newest candle is continued by the ticks, never
built twice. A symbol with both price and indicator rules is not held, so its indicator rules may skip
the first ticks while history downloads.

### When things go wrong

- The WebSocket reader never blocks. A symbol with 256 ticks waiting drops further ones; they are
  counted (`queue_dropped` in `/metrics`) and treated as a gap.
- A silent or failed connection is rebuilt with backoff, and subscriptions are restored.
- A failed commit discards the in-memory state of that symbol, which is reloaded from the database.
- `/eval/ticks` is all or nothing, and answers only after its alerts are saved.

## Testing guide

**1. Tests and lint**

```bash
go test -race ./...
golangci-lint run
```

No test connects to Twelve Data; the feed tests run against a local fake WebSocket.

**2. Public evals** (from the spec repository's `evals/` folder)

```bash
python3 run_evals.py --url https://alert-engine-production-725dba05.up.railway.app --save-state state.json
# restart the engine, then:
python3 run_evals.py --url https://alert-engine-production-725dba05.up.railway.app --after-restart state.json
```

**3. By hand**

```bash
U=https://alert-engine-production-725dba05.up.railway.app
curl -X POST $U/users/me/rules -d '{"name":"demo","symbols":["EVAL:DEMO"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":100}}}'
curl -X POST $U/eval/ticks -d '{"ticks":[{"symbol":"EVAL:DEMO","price":99,"timestamp":"2026-12-12T15:00:00Z"},{"symbol":"EVAL:DEMO","price":101,"timestamp":"2026-12-12T15:00:01Z"}]}'
curl $U/users/me/alerts
```

Ticks of a symbol must not go back in time, so a second run needs a new symbol or later timestamps.
To watch the live stream, create a rule such as `price gt 0` on `BTC/USD` and skip the ticks call.

**4. Load tests** (against a local test engine only: they create thousands of rules)

```bash
# REST API and eval ticks, with many users at once
DB_PATH=/tmp/load.db ADDR=127.0.0.1:18090 go run . serve &
go run . loadtest --users 1000 --ramp 8s

# Live path, with a synthetic Twelve Data feed
DB_PATH=/tmp/feed.db ADDR=127.0.0.1:18091 FEED_ENABLED=true TWELVEDATA_API_KEY=fake \
  TWELVEDATA_WS_URL=ws://127.0.0.1:18095 TWELVEDATA_REST_URL=http://127.0.0.1:18095 go run . serve &
go run . feedload --rate 5000 --burst 10
```

Both check the result, not only the speed: every expected alert exactly once. `feedload` also checks
that ticks sent = applied + dropped.

**5. After a crash:** `deploy/check-db.sh data/alerts.db` checks that every saved firing has exactly one
alert.

## Measured

On a 10-core Mac (not the hosted service), with 5,000 rules on 500 symbols. One price per symbol per
second would be about 500 ticks/s.

Live path (`feedload`):

| Load | Ticks dropped | Send to detection, p99 |
|---|---|---|
| 5,000 ticks/s | 0 | 3 ms |
| 25,000 ticks/s | 0 | 108 ms |
| 5,000 ticks/s with 10x bursts | 0 | 837 ms |
| 100,000 ticks/s (deliberate overload) | 11.5 %, all counted | over 1 s |

API (`loadtest`, 30 s, users creating, listing, polling and deleting while eval ticks arrive):

| Users | Eval ticks/s | `/eval/ticks` p99 | Errors | Peak memory |
|---|---|---|---|---|
| 1,000 | 26,600 | 198 ms | 0 | 122 MB |
| 3,000 | 20,800 | 379 ms | 0 | 215 MB |
| 5,000 | 18,400 | 341 ms | 0 | 279 MB |

In every run above, including the overload, no alert was repeated or invented.

## Code layout

| Path | |
|---|---|
| `app/rule` | rule model, validation, three-valued evaluation, per-symbol index, rules API |
| `app/engine` | candles, incremental indicators, state and alerts; `/eval/ticks` |
| `app/feed` | WebSocket supervisor, subscriptions, per-symbol queues, warm-up |
| `app/backtest` | daily backtest |
| `app/marketdata` | REST client: credit limiter, cache, request merging |
| `app/alert`, `app/store`, `app/server`, `app/httpx` | alerts API, SQLite, router, helpers |
| `cmd` | `serve`, `loadtest`, `feedload` |

A new operand is added in `app/rule` (parse and validate) and one `case` in each value source (live and
backtest). A new stream indicator is a calculator in `app/engine/indicators.go` and its entry in
`StreamIndicators` (`app/rule/condition.go`).

## Limits

- At most 500 live symbols at once (the WebSocket plan). Rules on further symbols wait; subscriptions no
  rule needs any more are dropped to make room, longest idle first.
- One instance with one SQLite file. Writes are serialised and committed in groups.
- `detected_at` is stamped when the alert's transaction starts, a few milliseconds before the commit ends.
- A live event for a minute that has no candle is ignored.
- For daily indicators other than the six above, an unknown `output` is reported when backtesting, not
  when the rule is created.
- Hosted on a trial plan: a 0.5 GB disk, and at most 10 automatic restarts after crashes.
