#!/usr/bin/env python3
"""Time the filter's model work per ad: every call (extraction + each verifier question),
tokens in/out, and model load, on a sample of real descriptions.

  python3 bench/bench_llm.py data/all_sell.json --n 30            # sequential
  python3 bench/bench_llm.py data/all_sell.json --n 20 --workers 2 --skip 30   # concurrency test

Uses p2p_filter.extract() unchanged, only wrapping ask() to read ollama's own counters
(prompt_eval_count/duration, eval_count/duration, load_duration), so the numbers are what a
real filter run costs. Results are stored in the filter's cache by default (same key the filter
uses), so benchmarked texts are not paid for twice; --no-cache-write to keep the cache as is.

The sample is distinct texts stratified by length (short/medium/long thirds), deterministic.
If the model host runs other work, note its load when comparing runs.
"""
import argparse
import json
import os
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # repo root: p2p_filter, service
import p2p_filter  # noqa: E402

CALL_NAMES = [
    ("payments - how many separate transfers", "extract"),
    (p2p_filter.Q_SINGLE[:40], "v:single"), (p2p_filter.Q_USUALLY[:40], "v:usually"), ("at most", "v:bounded"),
    (p2p_filter.Q_WORKAROUND[:40], "v:workaround"), (p2p_filter.Q_THIRD[:40], "v:third_party"), (p2p_filter.Q_RECEIPT[:40], "v:receipt"),
]
calls = []  # one dict per model call


def call_name(prompt):
    for key, name in CALL_NAMES:
        if key in prompt:
            return name
    return "other"


def timed_ask(prompt, schema):
    body = {"model": p2p_filter.MODEL, "think": p2p_filter.THINK, "stream": False, "format": schema,
            "options": {"temperature": 0}, "messages": [{"role": "user", "content": prompt}]}
    started_at = time.time()
    response = requests.post(f"{p2p_filter.OLLAMA}/api/chat", json=body, timeout=600)
    response.raise_for_status()
    reply = response.json()
    calls.append({
        "name": call_name(prompt), "wall": time.time() - started_at,
        "load": reply.get("load_duration", 0) / 1e9,
        "in_tok": reply.get("prompt_eval_count", 0), "in_s": reply.get("prompt_eval_duration", 0) / 1e9,
        "out_tok": reply.get("eval_count", 0), "out_s": reply.get("eval_duration", 0) / 1e9,
    })
    return json.loads(reply["message"]["content"])


def sample(ads, count, skip):
    texts = sorted({p2p_filter.model_text(ad.get("description")) for ad in ads} - {""}, key=len)
    thirds = [texts[: len(texts) // 3], texts[len(texts) // 3: 2 * len(texts) // 3], texts[2 * len(texts) // 3:]]
    out = []
    for number in range(skip + count):  # round-robin short/medium/long, evenly spaced inside each third
        third = thirds[number % 3]
        out.append(third[(number // 3 * 37) % len(third)])
    return list(dict.fromkeys(out[skip:]))[:count], len(texts)


def pct(values, share):
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * share))]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("ads")
    parser.add_argument("--n", type=int, default=30)
    parser.add_argument("--skip", type=int, default=0, help="skip the first N sampled texts (fresh texts for a 2nd run)")
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--no-cache-write", action="store_true")
    args = parser.parse_args()

    p2p_filter.ask = timed_ask
    ads = json.load(open(args.ads, encoding="utf-8"))
    texts, n_unique = sample(ads, args.n, args.skip)
    cache = p2p_filter.load_json(p2p_filter.CACHE_PATH, {})

    # warm-up: tells model load (cold start) apart from steady-state per-call cost
    warmup_started_at = time.time()
    p2p_filter.ask("Answer yes.", p2p_filter.VERIFY_SCHEMA)
    warm = calls.pop()
    print(f"warm-up call: {time.time() - warmup_started_at:.1f}s (model load {warm['load']:.1f}s)", flush=True)

    per_ad = []

    def one(text):
        start = len(calls)
        ad_start = time.time()
        fields = p2p_filter.extract(text)
        return text, fields, time.time() - ad_start, start

    run_started_at = time.time()
    with ThreadPoolExecutor(args.workers) as pool:
        for number, (text, fields, wall, _) in enumerate(pool.map(one, texts), 1):
            per_ad.append({"chars": len(text), "wall": wall, "verifier_notes": len(fields.get("verifier", []))})
            cache[p2p_filter.text_key(text)] = fields
            print(f"  [{number}/{len(texts)}] {len(text):4} chars  {wall:5.1f}s", flush=True)
    total = time.time() - run_started_at
    if not args.no_cache_write:
        p2p_filter.save_json(p2p_filter.CACHE_PATH, cache)

    print(f"\n=== {len(texts)} ads, workers={args.workers}, model={p2p_filter.MODEL}, think={p2p_filter.THINK}")
    walls = [ad_stat["wall"] for ad_stat in per_ad]
    print(f"per ad: median {statistics.median(walls):.1f}s  p90 {pct(walls, .9):.1f}s  max {max(walls):.1f}s   "
          f"calls/ad {len(calls) / len(texts):.1f}")
    print(f"throughput: {len(texts) / total * 60:.1f} ads/min ({total:.0f}s wall)")
    for low, high in ((0, 150), (150, 400), (400, 10 ** 6)):
        group = [ad_stat["wall"] for ad_stat in per_ad if low <= ad_stat["chars"] < high]
        if group:
            print(f"  {low:>4}-{high if high < 10 ** 6 else '...':<4} chars: {len(group):2} ads, median {statistics.median(group):.1f}s")
    print("\nper call type:        n   wall med   in tok  out tok   gen tok/s  prompt tok/s")
    for name in dict.fromkeys(call["name"] for call in calls):
        group = [call for call in calls if call["name"] == name]
        gen = [call["out_tok"] / call["out_s"] for call in group if call["out_s"]]
        pre = [call["in_tok"] / call["in_s"] for call in group if call["in_s"]]
        print(f"  {name:16} {len(group):4}   {statistics.median(call['wall'] for call in group):6.2f}s  {statistics.median(call['in_tok'] for call in group):7.0f}"
              f"  {statistics.median(call['out_tok'] for call in group):7.0f}   {statistics.median(gen) if gen else 0:8.1f}  {statistics.median(pre) if pre else 0:10.0f}")
    share = {name: sum(call["wall"] for call in calls if call["name"] == name) for name in dict.fromkeys(call["name"] for call in calls)}
    tot = sum(share.values())
    print("time share: " + ", ".join(f"{name} {seconds / tot:.0%}" for name, seconds in sorted(share.items(), key=lambda item: -item[1])))
    per = total / len(texts)
    print(f"\nestimate for all {n_unique} distinct texts in {args.ads}: {n_unique * per / 60:.0f} min at this rate")


if __name__ == "__main__":
    main()
