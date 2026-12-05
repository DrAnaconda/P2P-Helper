# Model pick and evaluation

The model is the one part that can be wrong in ways nobody sees, so it is measured, not trusted.

## The yardstick

`bench/gold.json`: 46 real ad texts from the market, each with the group the rules should give it
and why: 24 reject, 11 review, 7 pass, 4 business. It holds no nicks and no ids; cases are
g01..g46. `bench/eval_models.py` runs the whole pipeline on every case: fresh extraction, verifier
and rules. It never touches the cache, so timings are real and no model gets credit for another
model's answers.

## Errors are not equal

- **LEAK:** a bad ad got **pass**. The worst kind, because it hides a bad ad behind a clean
  label. The target is zero.
- **LOST:** a good ad got **reject**, so the user never sees it. The target is zero too.
- **other:** the wrong group but still visible, for example review instead of pass. It costs a
  second look.

## How the model was picked

The model had to run locally, free per call, at a few seconds per ad.

- qwen3 came first. The 8b got 39/46 and the 4b 29/46, both losing good ads.
- gemma4:e2b got 37/46.
- gemma4:e4b got 44/46 on the same prompt. It was the clear pick.
- After that, the work was the prompt and the verifier, not the model. v8 made the verifier
  check the destination both ways, after the model read an idiom («на рахунок співпраці») as one.
  v11 added the extra-fee field. v12 stopped asking for an exact payment count and asks only
  "at most 10" or "over 10". v13 judges that by the largest number stated and drops the separate
  "is it split?" question for "several".

| model (prompt) | right on 46 | LEAK | LOST | s/ad |
|---|---|---|---|---|
| **gemma4:e4b (v13, current)** | **45** | **0** | **0** | 3.2 |
| gemma4:e4b (v12) | 45 | 0 | 0 | 3.2 |
| gemma4:e4b (v11) | 45 | 0 | 0 | 3.2 |
| gemma4:e4b (v10) | 45 | 1 (g42: a fee, no field for it yet) | 0 | 2.8 |
| gemma4:e4b (v9) | 45 | 1 | 0 | 2.6 |
| gemma4:e4b (v8) | 44 | 1 | 1 | 2.4 |
| gemma4:e2b (v8) | 37 | 0 | 3 | 2.0 |
| qwen3:8b (v7) | 39 | 0 | 3 | 5.2 |
| qwen3:4b (v7) | 29 | 0 | 8 | 4.3 |

## Where it stands

**45 of 46 right, 0 LEAK, 0 LOST.** The one miss, g36, should pass but lands in review: one
payment, maybe from a trusted person, a receipt on request. It is the safe direction: the ad is
shown, just not marked clean.

## Live misses the gold set did not catch

- **v13:** an ad saying «2-3 перекази, але іноді ... не більше 6-7 переказів» was rejected. The
  first read was right ("several"), but the verifier's count question answered "no" (it read the
  usual count and the maximum as two different claims), and a follow-up "split with no number?"
  answered "yes" while quoting that very sentence. Re-run on the 62 stored market texts that
  the model had read as "several", the v13 check changes exactly two ads (this one and «Возможно будет два платежа»), both from reject to
  review, and leaves the other 60 as they were. Neither text is in the gold set, which is why
  45/46 did not move.

## What the score does not prove

- **It is not a held-out score.** The prompt went through versions aimed at specific gold cases
  (g24, g25, g42), so 45/46 is closer to training accuracy than to accuracy on new ads.
- **Zero is a small zero.** 0 LEAK out of 39 cases that must not pass still allows a true leak
  rate of up to ~7% (95% upper bound); 0 LOST out of 7 pass cases says even less.
- **What it is:** a regression test. Every mistake seen live becomes a gold case, and a prompt,
  model or rule change ships only if LEAK and LOST stay at zero. A held-out set and per-field
  accuracy are the next step, once more labelled ads exist.

## Commands

```bash
python3 bench/eval_models.py gemma4:e4b                  # right / LEAK / LOST / s per ad
python3 bench/eval_models.py gemma4:e4b --only g42,g40   # rerun some cases
python3 bench/gold_build.py data/ads.json --adv <ad number> --expected reject --why "..."   # add a case
python3 bench/bench_llm.py data/ads.json --n 30          # time model calls on real texts
```

Results go to `eval/<model>.json` (git-ignored). In the service a text is read once and cached by
its content, so the 3.2 s per ad is paid only for new or edited descriptions. The model runs on
the ollama in `P2P_OLLAMA`, which needs ollama >= 0.40.
