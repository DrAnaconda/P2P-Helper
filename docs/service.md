# Service and CLI

## Config

Everything that is not code goes in `.env` (git-ignored): copy `.env.example` and fill it in.
docker compose reads it for the service, and the CLI scripts read it through `envfile.py`; a
variable already set in the environment wins over the file.

- `P2P_OLLAMA`, `P2P_MODEL`: the model host and model.
- `P2P_ASSET`, `P2P_FIAT`, `P2P_FIAT_NAME`: the market. The side is fixed: you sell the asset for
  fiat, so the ads read are advertisers who buy it. The prompt takes the asset and fiat from these;
  its examples (конверт, банка, ФОП) stay Ukrainian. The default market keeps the existing model
  cache, and any other market is cached under its own keys.
- `P2P_BIND`, `P2P_PORT`, `P2P_TOKEN`: where the UI listens (default 127.0.0.1:8091), and an
  optional token (`http://<host>:8091/?token=...`).
- `P2P_SECRET_<NAME>`: integration keys.

## Service: live poller + review UI

```bash
docker compose up -d --build
```

Starts **disarmed**; the ARM button starts everything and the state survives restarts. One
container, all state in one SQLite file in the `p2p-data` volume (`/data/p2p.sqlite`). It needs to
reach Binance and the ollama in `P2P_OLLAMA`.

- **Scan:** search pages → price/limits. An ad missing from a full scan is gone.
- **Texts and seller stats:** one profile call per seller (`profile-and-ads-list`) returns every
  ad's description and the seller's 30-day stats. Texts are re-read every N minutes.
- **Model input:** the description plus the auto-reply, which only the profile call returns. It
  is left out when it copies the description.
- **Model:** one text at a time, cached by text. Promoted sellers go first, then best price.
  Muted sellers cost no model calls.
- **Feed:** one infinite column, live over a websocket. Promoted sellers come first, then best
  price; sellers or teams with a "contradiction" note go last.
- **Filters:** two separate sets, one for everyone and one for promoted sellers (a baseline you can
  still filter without demoting). Each set has:
  - groups (pass / review / business / reject / pending);
  - your order size (the ad's limits must overlap it);
  - a price range;
  - payment methods;
  - wanted values of what the model read (payments, third party, destination, receipts,
    seller account, extra fee). These GRADE, they never hide: PASS = the rules found nothing and
    every ticked value matches; an ad missing some is REVIEW with a score ("filters 4/5") and
    the misses on its card. Reject and business are not graded.

  Price, order size and payment methods come from the search list and are checked FIRST: an ad
  outside them costs no profile call and no model read, and the scan stops paging once a page
  ends below the minimum price. Changing a filter queues whatever it newly lets in.
- **Teams:** every description is remembered per seller and grouped by text: identical texts and
  light edits go together (5-char shingles, Jaccard >= 0.7). A card shows the other nicks using its
  text, and a team can be muted as a whole.
- **Notes:** on a seller or on a team, of two kinds: note and contradiction. They never reach the
  model or the rules.
- **Actions:**
  - Skip: hides the ad until its text changes.
  - Mute seller: 1h to 1y.
  - Promote: 1h to 1y. The seller's profile is polled directly every N s, and their ads come first
    in both the model queue and the feed.
  - Demote: ends a promotion.
  - Block: every ad of the seller becomes reject, with an optional reason. Unblock from the
    sidebar's Blocked box, the card or History.
- **Seller marks:** "flagged" (set automatically by a bait-rate case; tracking only, never changes a
  bucket) and "blocked" (by hand), stored in SQLite. A `/data/sellers.json` from the CLI is
  imported once on first start and not read after that.
- **History tab:** every seller and team you worked on: notes, mutes, promotions, skips, blocks, and
  bait cases. Newest activity first, with state (muted / promoted / blocked / flagged), live ads,
  links, a timeline, and Note / Unmute / Demote / Block buttons. Search and a kind filter on top.
- **Sidebar boxes** fold with the ▲ / ▼ on their title; the browser remembers which are folded.
- **Integrations:** see [integrations.md](integrations.md).
- **Rate:** see [rate-limits.md](rate-limits.md).
- **Extraction cache:** to seed it from the CLI's cache, mount `cache/extract.json` and set
  `P2P_SEED_CACHE` (used only while the table is empty).

## Buy side (`/buy`)

Ads where you BUY the asset (the advertiser sells it). A different market: about 400 ads against
1,100, mostly merchants, a 15-minute payment window, and you are the payer, so the conditions are
an expense to read rather than income to protect. There is no model and no rule here: the page
lists every ad that fits, cheapest first, and you judge the text.

- **ON / OFF** on the page, independent of ARM on the feed. Both sides share one Binance client,
  so one request rate and one 429 cooldown; a 418 on either side stops both.
- **What you want:** the amount you will pay (the ad must accept it: min ≤ amount ≤ its max, and
  the max is capped by the asset the seller still has, `available × price`), a max price, and
  payment methods. The scan stops paging at the first page that ends above the max price.
- **Texts:** one detail call per ad that fits, cheapest first, at most 25 per round; re-read after
  `text_refresh_min`. Ads outside the filters cost no text call.
- **Highlights:** red for where the money goes or what you are told to write (trusted persons, new
  card per order, payment purpose, % kept back, overpayments, FOP), yellow for what you must do
  (receipt, name match, fee, rounding).
- **Hide ad** until its price drops below the price it was hidden at; **hide seller** for a day or
  a week. The Hidden tab lists both.
- **Sell-side knowledge rides along:** a seller you blocked, muted or noted on the feed shows it on
  the buy card too (same Binance account).
- State: `buy_ads` and `buy_hidden` in the same SQLite file, settings under the `buy` key. Nothing
  here touches the classified `ads`.

## CLI pipeline

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env                    # then set P2P_OLLAMA

# 1. fetch ads + descriptions (one detail call per ad; the list never carries the text)
.venv/bin/python p2p_uah.py --side sell --out data/ads

# 2. sort them: pass / review / business / reject, with reasons and quoted evidence
.venv/bin/python p2p_filter.py data/ads.json            # --cached-only = never call the model

# 3. record ads, changes, per-seller counts; seller stats only for passed ads
.venv/bin/python p2p_stats.py data/ads_filtered.json
```

## Files

| File | What |
|---|---|
| `p2p_uah.py` | fetcher (search list + per-ad detail) |
| `p2p_filter.py` | the prompt, the verifier and the rules; the service imports it as is |
| `p2p_stats.py` | recorder: ad versions, change log, per-seller summary, seller stats snapshots |
| `envfile.py`, `.env.example` | reads `.env`; lists every setting |
| `service/` | `binance.py` client, `engine.py` threads, `store.py` SQLite, `integrations.py` webhooks, `clusters.py` teams, `buyside.py` buy-side watcher, `app.py` FastAPI, `static/` pages (`index.html` feed, `buy.html` buy side) |
| `tests/` | `test_rules.py` rules + verifier; `test_service.py` engine with fake Binance and fake model |
| `bench/` | `gold.json` yardstick, `eval_models.py` scoring, `gold_build.py` adds a case, `bench_llm.py` timing |
| `tools/` | `ratetest.py` rate-limit probe, `templates.py` groups descriptions by meaning (bge-m3) |
| `integrations.seed.example.json` | shape of `integrations.seed.json`, the targets created on first start |

Local only, git-ignored: `.env`; `integrations.seed.json`; `labels.json` (hand verdicts per
seller, which `p2p_filter.py` reports agreement with); `sellers.json` (the CLI's per-seller marks);
`data/` (market snapshots); `cache/` (model extractions, embeddings); `records/` (recorder's
files); `eval/` (scoring results).
