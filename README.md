# P2P Helper

A tool for recon ads on P2P platforms, specifically: Binance.

It reads every ad in one Binance P2P market (default: selling USDT for UAH), has a local model
read each ad's free-text description into fixed fields, and lets plain Python rules sort the ad
into **pass / review / business / reject**, with the reason and the quoted sentence behind it.
The description is where the terms hide (split payments, cash envelopes, third-party payers,
bait rates), and Binance has no filter for it. Nothing here trades or decides: it does the
reading, a person makes the call.

## Results

Scored on `bench/gold.json`, 46 real ad texts with a hand-checked expected group (no identities):

| model | prompt | right on 46 | LEAK | LOST | s/ad |
|---|---|---|---|---|---|
| **gemma4:e4b** | **v13 (current)** | **45** | **0** | **0** | 3.2 |
| gemma4:e2b | v8 | 37 | 0 | 3 | 2.0 |
| qwen3:8b | v7 | 39 | 0 | 3 | 5.2 |
| qwen3:4b | v7 | 29 | 0 | 8 | 4.3 |

The other models were scored on the prompt of their day and not re-run on later prompts.

**LEAK** = a bad ad marked pass (hides it behind a clean label); **LOST** = a good ad rejected
(never seen). Both must stay at zero; any other miss is still visible to the user. The one
miss, g36, lands in review instead of pass. How the model was picked, and what the score does
and does not prove: [docs/evaluation.md](docs/evaluation.md).

## How it works

- **The model reads, the rules decide.** The model only fills a fixed schema (payments,
  destination, third-party payers, receipts, demands, fee, stated rate), each with a quote.
  Python rules map those fields to a group, so new wording never needs a new rule.
- **A verifier re-asks.** Every answer that would let an ad through is asked again as a narrow
  yes/no, and is only ever made less favourable ("unclear", or e.g. "several" to "many"). A few
  harsh answers (an envelope destination, an uncounted split, a demand on you) are re-asked too,
  because a wrong one hides a good ad; unconfirmed, they fall back to "unclear" or are dropped.
- **Doubt goes to review.** A wrong review costs a look; a wrong reject hides a good ad.

The rules, one by one: [docs/rules.md](docs/rules.md).

## Quickstart

```bash
cp .env.example .env              # set P2P_OLLAMA to your ollama (>= 0.40) with gemma4:e4b
docker compose up -d --build      # UI on http://127.0.0.1:8091/
```

The service runs as the `p2p-watch` container and starts disarmed; press ARM. All state lives in
one SQLite file in the `p2p-data` docker volume.

## Features

- Live feed of the whole market over a websocket, best price first, with reasons and evidence.
- Filters: price, order size and payment methods hide an ad; the values the model read never
  hide, they grade: an ad that misses some is REVIEW with a score ("filters 4/5").
- Sellers and teams: near-identical texts across nicks are grouped; mute, promote, block, notes.
- Bait-rate detection: a text naming another rate than the listed price is rejected and flagged.
- Disguised text (Latin letters or digits inside Cyrillic words) goes to review; workaround
  emoji (✉️ envelope, 🫙 jar) are spelled out for the model.
- History tab of every seller and team you worked on.
- Buy side (`/buy`): ads where you buy the asset, cheapest first, filtered by the amount you want
  to pay; no model, the conditions are highlighted for reading by hand.
- Webhook integrations (e.g. Telegram) from a JSON template, once per ad; secrets never shown.
- One shared request rate for every Binance call: a 429 backs off, a 418 disarms.

Details: [docs/service.md](docs/service.md), [docs/integrations.md](docs/integrations.md).

## Layout

```
p2p_uah.py  p2p_filter.py  p2p_stats.py   CLI: fetch, sort, record (p2p_filter holds prompt + rules)
service/                                  live poller, SQLite store, FastAPI + websocket UI
tests/                                    offline tests: rules, engine (fake Binance, fake model)
bench/                                    gold set, model scoring, timing
tools/                                    rate-limit probe, template grouping
docs/                                     rules, evaluation, service, integrations, rate limits
```

```bash
python3 tests/test_rules.py && python3 tests/test_service.py   # no model, no network
python3 bench/eval_models.py gemma4:e4b                          # score a model on the gold set
```

## Limitations

- It uses the public endpoints the p2p.binance.com page itself calls: undocumented, unofficial,
  and they may change without notice. Measured limits and how they are respected:
  [docs/rate-limits.md](docs/rate-limits.md).
- The gold set is small (46 cases) and was used to tune the prompt: it is a regression test,
  not a precision claim.
- Advertisers write the text the model reads; what an ad promises is not what an advertiser does.
- The prompt's examples are Ukrainian (the market is configurable, the examples are not).

## License

MIT, see [LICENSE](LICENSE).
