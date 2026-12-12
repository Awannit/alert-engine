# Alert engine

A market alert engine in Go on Twelve Data. Traders create rules over REST; the engine watches the
live price stream, the daily closes and company press releases, and saves exactly one alert each time a
rule's condition becomes true.

- **Dashboard:** https://alert-engine-production-725dba05.up.railway.app (no authentication)
- **API explorer:** [`/docs`](https://alert-engine-production-725dba05.up.railway.app/docs) (Swagger UI), OpenAPI 3.1 at
  [`/openapi.json`](https://alert-engine-production-725dba05.up.railway.app/openapi.json)
- **In this file:** [levels](#levels-completed), [running it](#run-it), [design](#how-it-works),
  [testing](#testing-guide), [measurements](#measured), [API reference](#api-reference), [limitations and future work](#limitations-and-future-work)

## Levels completed

| Level | Status | How it was checked, 12 Dec |
|---|---|---|
| 1 Daily data | done | public evals on the deployed service: backtests 13/13, validation 8/8, CRUD 5/5 |
| 2 Stream | done | public evals: stream 9/9, detection latency at most 1 ms |
| 3 Restart | done | public evals after a restart 3/3; `kill -9` under load checked locally |
| 4 Stream indicators | done | all six indicators on 1min, 5min and 1h against the API's own values: all within 0.08 % |
| 5 Stream at scale | done | load tests [below](#measured) |
| 6 Fundamentals | done | public evals 3/3 |
| 7 Daily rules at scale | done | 300 users on 3,000 symbols against a [stand-in API](#measured) that enforces 610 credits a minute: no `429`, no call made twice. Not run at this scale on the real API |
| 8 News and earnings alerts | done | news alerts from real `/press_releases` items; `earnings` fields in backtests (public evals) and in daily alerts |
| 9 UI | done | [dashboard](#dashboard), used in a browser against the deployed service |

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
                                                      +--> engine: candles -> indicators -> rules --+
POST /eval/ticks -------------------------------------+                                             |
                                                                                                    v
Twelve Data REST ---> cache ---> daily worker: daily rules and news rules ---> one SQLite transaction:
                                                                               alerts + pair state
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
- Daily rules use the same saved state, so judging the same candle again changes nothing.
- A news alert saves the release's id for that rule and symbol in the same transaction.

### How credits are spent

One REST call is one credit. A limiter allows 600 per clock minute (the plan has 610); callers wait for
the next minute instead of failing, and a `429` marks the minute as used up. Background work (the daily
worker) may take only three quarters of a minute's credits, so a user's backtest or a new symbol's
warm-up does not wait behind it.

| Use | Cost |
|---|---|
| Live prices | none (WebSocket) |
| `POST /eval/ticks` | none |
| Indicator warm-up | 1 per symbol and interval when first needed, and again after a gap |
| Daily rules and backtests, per symbol | 1 for daily candles, 1 per daily indicator, 1 per fundamentals endpoint, **shared by every rule and user** |
| News rules, per symbol | 1 every 5 minutes, shared the same way |

What keeps this small is the cache, keyed by the request, with identical requests in flight merged:

| Data | Kept |
|---|---|
| Daily candles and indicators | until the symbol's next candle can close (16:20 New York, or local midnight), at most 6 hours; 10 minutes in the hour after a close, in case the new candle is late |
| Fundamentals | 12 hours |
| Press releases | 5 minutes, without the article text |
| "No such symbol or data" | 15 minutes; other API errors 1 minute |

So the cost of daily rules depends on how many **different** symbols and series they read, not on how many
users or rules there are.

### Daily and news rules

Ticks do not run them; [`app/daily`](app/daily/worker.go) does. Every 15 seconds it judges each daily rule
on the last closed candle of each symbol, using the same code as `backtest`, and each news rule on the
symbol's latest press releases. With the data cached a pass costs nothing (72 ms for 3,000 symbols). A new
rule is judged at once, not on the next pass.

- A daily rule alerts when the last closed candle makes it true, and again only after a candle on which it
  was false. A new rule that is already true alerts immediately. `triggered_at` is the candle's date.
- A news rule alerts once for every release published after the rule was created, or in the 24 hours
  before. `triggered_at` is the publication time.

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

**3. By hand:** the [dashboard](#dashboard), the explorer at `/docs`, or the
[cURL walkthrough](#curl-walkthrough).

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

Daily rules, with a local stand-in for Twelve Data that answers `429` above its limit (300 users, each with
a rule on 10 symbols of their own, a third of them also reading fundamentals):

| Limit | Result |
|---|---|
| 610 a minute | 450 background calls in each minute, at most 540 with backtests on top, **0 answers `429`**; backtests answered in milliseconds while the warm-up ran |
| none | all 3,000 symbols took 7,000 calls, none made twice; later passes 72 ms; 61 MB memory |

At the real limit a cold start over 3,000 symbols therefore takes about 16 minutes.

## Dashboard

Open the service's root URL. It is plain HTML and JavaScript served by the engine, and it only calls the
API below: nothing is evaluated or mocked in the browser.

- **Rules and alerts:** build a rule as a sentence (nested all/any groups, any operand), start from a
  template (including company news), or edit the request JSON; list, delete and backtest rules; watch alerts arrive with their
  values, timestamps and firing number. The firing number is the alert's place among the alerts of its
  rule and symbol.
- **Test with your own ticks:** send prices to an `EVAL:` symbol through `/eval/ticks`.
- **Engine:** health, live feed, latency and credit counters, and the errors of the page's API requests.

The **trader id** at the top is the `{user_id}` of the API. There are no accounts.

## API reference

Base URL: `https://alert-engine-production-725dba05.up.railway.app`. Bodies are JSON. The same
description, with schemas and examples, is at [`/openapi.json`](app/server/openapi.json); tests
([`openapi_test.go`](app/server/openapi_test.go)) fail if a route is missing from it, or if an example or
response stops matching.

**There is no authentication.** No key, token or special header. Anyone who knows a `user_id` can read
and change that user's rules.

| Request | Does | Success | Errors |
|---|---|---|---|
| `POST /users/{user_id}/rules` | create a rule | `201 {"rule_id":"1"}` | 400, 500 |
| `GET /users/{user_id}/rules` | list rules, oldest first | `200 {"rules":[...]}` | |
| `DELETE /users/{user_id}/rules/{rule_id}` | delete; no alert after the reply, past alerts stay | `204` | 404, 500 |
| `GET /users/{user_id}/rules/{rule_id}/backtest?days=30` | what would have fired | `200 {"alerts":[...]}` | 400, 404, 502 |
| `GET /users/{user_id}/alerts?since=` | alerts, oldest first | `200 {"alerts":[...]}` | 400, 500 |
| `POST /eval/ticks` | feed your own ticks | `200 {"accepted":2}` | 400, 500 |
| `GET /healthz` | liveness | `200 {"status":"ok","uptime_s":42}` | |
| `GET /metrics` | counters and latency | `200` | |
| `GET /openapi.json`, `/docs`, `/` | description, explorer, dashboard | `200` | |

`user_id` is any string without a slash.

### Errors

Every error is `{"error": "<what to fix>"}`, for example
`{"error":"condition.op: unknown operator \"above\": use gt, gte, lt, lte, crosses_above or crosses_below"}`.

| Status | Meaning |
|---|---|
| 400 | invalid body or parameter; more than 500 live symbols; a rule that cannot be backtested; the market data API refused the request |
| 404 | unknown rule (or another user's), unknown route |
| 405 | wrong method |
| 500 | storage error; for `/eval/ticks`, nothing was applied |
| 502 | backtest only: market data unavailable, for example out of credits |

### Rules

```json
{
  "name": "Breakout or momentum turn",
  "symbols": ["BTC/USD", "ETH/USD"],
  "condition": {"any": [
    {"all": [
      {"left": {"price": {}}, "op": "crosses_above",
       "right": {"indicator": {"name": "ema", "interval": "5min", "time_period": 20}}},
      {"left": {"indicator": {"name": "rsi", "interval": "1h"}}, "op": "lt", "right": {"value": 70}}
    ]},
    {"left": {"indicator": {"name": "macd", "interval": "1min", "output": "macd_hist"}},
     "op": "crosses_above", "right": {"value": 0}}
  ]}
}
```

| Field | Rules |
|---|---|
| `name` | required, not empty |
| `symbols` | 1 to 1000; one symbol per item, upper-cased, no commas or spaces, at most 64 characters. `EVAL:` symbols are fed only by `/eval/ticks` |
| `condition` | `{"all":[...]}` (AND), `{"any":[...]}` (OR), a comparison `{"left","op","right"}`, or `{"news":{}}`; groups nest to any depth up to 64, at most 2000 conditions |

The body is at most 1 MiB. Each rule watches each of its symbols separately.

**Operands**

| Operand | Meaning |
|---|---|
| `{"value": 1.085}` | constant |
| `{"price": {}}` | stream rules: latest tick; backtests: the day's close |
| `{"indicator": {...}}` | `name`, `interval`, then the indicator's settings; `output` picks a line |
| `{"field": "statistics.valuations_metrics.trailing_pe"}` | fundamentals: endpoint, then the path in its response. A number is an array index, `0` the latest report. A path the symbol lacks makes every comparison false |

**Operators:** `gt`, `gte`, `lt`, `lte` compare current values. `crosses_above` is true when before
`left <= right` and now `left > right`; `crosses_below` is the reverse.

**Intervals:** `1min`, `5min` and `1h` are candles built from the live stream; `1day` is daily data.
Anything else is a 400.

**Stream indicators**

| `name` | Settings (default) | `output` |
|---|---|---|
| `sma`, `ema` | `time_period` (9) | |
| `rsi` | `time_period` (14) | |
| `roc` | `time_period` (9) | |
| `macd` | `fast_period` (12), `slow_period` (26), `signal_period` (9) | `macd` (default), `macd_signal`, `macd_hist` |
| `bbands` | `time_period` (20), `sd` (2), SMA only | `upper_band` (default), `middle_band`, `lower_band` |

Periods are whole numbers from 1 to 1000, on the close price. On `1day`, any Twelve Data indicator works,
with its parameters passed through.

**Stream or daily.** A rule with a `1day` indicator or a `field` is a daily rule: it alerts after daily
closes (see [daily and news rules](#daily-and-news-rules)) and can be backtested. Every other rule is checked
on each tick. Mixing stream intervals with `1day` or `field` is a 400.

**News rules.** The whole condition is `{"news": {}}`, or `{"news": {"contains": "dividend"}}` to count only
titles with that text. News cannot be combined with other conditions, and cannot be backtested.

```json
{"name": "Dividend news", "symbols": ["AAPL", "MSFT"], "condition": {"news": {"contains": "dividend"}}}
```

### Alerts

A rule fires for a symbol when its condition **becomes** true, and again only after it has been false; one
firing is one alert, also across restarts. A condition already true on the first tick fires then.
Indicators use closed candles, so an indicator crossing is true only on the tick that closes its candle
(see [behaviour we had to decide](#behaviour-we-had-to-decide)).

```json
{"alerts": [{"alert_id": "1", "rule_id": "1", "symbol": "EVAL:DEMO",
  "triggered_at": "2026-12-12T15:00:01.000Z", "detected_at": "2026-12-12T15:00:01.204Z",
  "values": {"price": 101}}]}
```

- `triggered_at`: the tick's timestamp for `EVAL:` symbols; the arrival time of the price for live symbols;
  the candle's date for daily rules; the publication time for news.
- `detected_at`: when the engine decided. `?since=` filters on it, inclusive.
- `values`: the operands when it fired, keyed like `price` or `rsi(5min,14)`; for news `news_id`, `title`
  and `published_at`.
- Times are RFC 3339 in UTC. Inputs may also be a date or a time without a zone, read as UTC.

### Synthetic ticks

`POST /eval/ticks` takes `{"ticks":[{"symbol","price","timestamp"}]}` and runs the same code as the live
stream.

- Only `EVAL:` symbols. They have no history download; candles come from the ticks' own timestamps.
- `timestamp` is RFC 3339, or Unix seconds or milliseconds. A symbol's ticks must not go back in time,
  across requests and restarts; equal times are applied in order.
- All or nothing, and the reply comes only after the alerts are saved.
- At most 10 MiB and 5000 symbols per request.

### Backtest

`GET .../backtest?days=30` (1 to 5000) evaluates the rule on the last N closed daily candles of each
symbol and answers `{"alerts":[{"symbol","triggered_at":"2026-11-11","values":{...}}]}`. The day before
the window sets the starting state. A `field` has its current value on every day. Rules that use stream
intervals get a 400. It costs REST credits ([how credits are spent](#how-credits-are-spent)).

### Health and metrics

`GET /metrics` returns `uptime_s`, `goroutines`, `heap_mb`, `sys_mb` and `engine`: counters (`rules`,
`ticks_applied`, `ticks_failed`, `alerts_fired`, `late_corrections`, `late_ignored`, `commit_failures`,
`rest_requests`, `rest_429`, ...), latency summaries `{count,p50_ms,p95_ms,p99_ms,max_ms}`
(`detect_latency`, `tick_batch_latency`, `db_commit`, `db_write_wait`) and, with the live feed on, `feed`
(`connected`, `subscribed`, `refused`, `queue_depth`, `queue_dropped`, `seconds_since_data`, ...).

### cURL walkthrough

Run the blocks in order in one shell.

```bash
U=https://alert-engine-production-725dba05.up.railway.app
S=EVAL:DEMO-$(date +%s)
curl -s $U/healthz
```

Create a rule and keep its id:

```bash
RULE=$(curl -s -X POST $U/users/demo/rules -d "{\"name\":\"Above 100\",\"symbols\":[\"$S\"],\"condition\":{\"left\":{\"price\":{}},\"op\":\"crosses_above\",\"right\":{\"value\":100}}}" | sed 's/[^0-9]//g'); echo "rule $RULE"
```

Send two ticks that cross the level, then read rules and alerts:

```bash
curl -s -X POST $U/eval/ticks -d "{\"ticks\":[{\"symbol\":\"$S\",\"price\":99,\"timestamp\":\"2026-12-12T15:00:00.000Z\"},{\"symbol\":\"$S\",\"price\":101,\"timestamp\":\"2026-12-12T15:00:01.000Z\"}]}"
```

```bash
curl -s $U/users/demo/rules
```

```bash
curl -s "$U/users/demo/alerts?since=2026-12-12T00:00:00Z"
```

Backtest a daily rule (uses Twelve Data credits):

```bash
DAILY=$(curl -s -X POST $U/users/demo/rules -d '{"name":"AAPL above SMA","symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}}' | sed 's/[^0-9]//g')
curl -s "$U/users/demo/rules/$DAILY/backtest?days=60"
```

See an error, then clean up:

```bash
curl -s -X POST $U/users/demo/rules -d '{"name":"x","symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"above","right":{"value":1}}}'
```

```bash
curl -s -o /dev/null -w "%{http_code}\n" -X DELETE $U/users/demo/rules/$RULE
curl -s -o /dev/null -w "%{http_code}\n" -X DELETE $U/users/demo/rules/$DAILY
curl -s $U/metrics
```

## Code layout

| Path | |
|---|---|
| `app/rule` | rule model, validation, three-valued evaluation, per-symbol index, rules API |
| `app/engine` | candles, incremental indicators, state and alerts; `/eval/ticks` |
| `app/feed` | WebSocket supervisor, subscriptions, per-symbol queues, warm-up |
| `app/backtest` | daily backtest, and judging a rule on the latest candle |
| `app/daily` | worker for daily and news rules |
| `app/marketdata` | REST client: credit limiter, cache, request merging; daily data, fundamentals, press releases |
| `app/alert`, `app/store`, `app/server`, `app/httpx` | alerts API, SQLite, router and OpenAPI description, helpers |
| `app/web` | dashboard and API explorer: static files that call the public API |
| `cmd` | `serve`, `loadtest`, `feedload` |

A new operand is added in `app/rule` (parse and validate) and one `case` in each value source (live and
backtest). A new stream indicator is a calculator in `app/engine/indicators.go` and its entry in
`StreamIndicators` (`app/rule/condition.go`).

## Limitations and future work

This was built solo in one hackathon day, about seven hours. That is enough for an engine that passes the
public checks for levels 1 to 6 and to build levels 7 to 9, not for a production product. This is what it
does not do.

### Missing

- **No delivery.** Alerts are saved and listed through the API and the dashboard. There is no webhook,
  email or chat notification.
- **No accounts.** The hackathon contract requires a public API, so there is no authentication and no
  per-user rate limit. Do not put anything private in a rule.
- **No rule editing or pausing**, only create and delete. Alerts are never expired or paginated.

### Edges in behaviour

- At most 500 live symbols (the WebSocket plan). Rules needing more are refused; subscriptions no rule
  needs any more are dropped to make room, longest idle first.
- Under overload, ticks are dropped and counted, not recovered.
- A live event for a minute that has no candle is ignored, and a correction never fires a rule by itself.
- Daily rules are judged on the latest closed candle only: a crossing on a day the engine was down is not
  reported later.
- News means press releases (`/press_releases`), the 10 newest per symbol, asked every 5 minutes; with a few
  thousand news symbols the credit budget stretches that interval. News cannot be combined with conditions.
- The REST cache is in memory, so a restart downloads the daily data again (alerts are not repeated: their
  state is in the database).
- A rule with both price and indicator conditions may skip the indicator part on the first ticks of a new
  symbol, while its history downloads.
- "Closed" daily candles use a simple clock rule: 16:20 New York for US listings, local midnight
  elsewhere. There is no exchange calendar.
- `detected_at` is stamped when the alert's transaction starts, a few milliseconds before the commit ends.
- For daily indicators other than the six above, an unknown `output` is reported when backtesting, not
  when the rule is created.

### Operations

- One instance and one SQLite file: no replica, backup or failover.
- Hosted on a trial plan: a 0.5 GB disk (roughly half a million alerts) and at most 10 automatic restarts
  after crashes.
- Load tests ran on a 10-core laptop, not on the hosted instance, and there was no multi-day soak.
- `/metrics` and logs are the only monitoring; nothing pages anyone.
- The dashboard polls every few seconds, loads a user's whole alert history when opened, and has no
  automated browser tests. The explorer loads Swagger UI from a CDN.

### Where to take it next

1. **Daily data:** keep the downloaded series on disk, so restarts cost nothing; report crossings missed
   while down; let news be combined with price conditions.
2. **Delivery:** an outbox table written in the same transaction as the alert, and a worker that sends
   webhooks or messages with `alert_id` as the idempotency key.
3. **Safety for real users:** authentication, quotas and rate limits, alert retention and cursor
   pagination.
4. **Scale and durability:** backups and a standby, or Postgres; then several engines, each owning a set
   of symbols, which per-symbol state already makes natural.
5. **Market correctness:** exchange calendars and holidays, and reconciling live candles with the API
   after gaps.
6. **Product:** push updates instead of polling, price charts with the rule's levels, rule editing,
   templates shared between traders.
7. **Engineering:** CI for tests, race detector and lint; browser tests; load and soak tests on the real
   host; metrics export with alerting.
