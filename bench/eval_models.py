#!/usr/bin/env python3
"""Score models on gold.json: right bucket, dangerous errors, and time per ad.

  python3 bench/eval_models.py gemma4:e4b
  python3 bench/eval_models.py gemma4:e4b --only g42,g40      # rerun a few cases

Every gold ad is extracted FRESH (the filter cache is neither read nor written), so timings are
real and a model is never credited with another model's answers. Same prompt, verifier and
rules as p2p_filter; only P2P_MODEL changes.

Error classes, worst first:
  LEAK  -- should not pass, got pass. The only error that hides a bad ad from the user.
  LOST  -- should be pass/review/business, got reject. A good ad the user never sees.
  other -- wrong bucket, still visible (e.g. review vs pass, business vs review).
Results per model go to eval/<model>.json for later comparison.
"""
import argparse
import json
import os
import statistics
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # repo root: p2p_filter, service
import p2p_filter  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(os.path.dirname(HERE), "eval")  # git-ignored, next to cache/ and data/
VERDICT_ORDER = ["LEAK", "LOST", "other", "ok"]


def classify(expected, got):
    if got == expected:
        return "ok"
    if got == "pass":
        return "LEAK"
    if got == "reject":
        return "LOST"
    return "other"


def run(model, gold):
    p2p_filter.MODEL = model
    load_start = time.time()
    p2p_filter.ask("Answer yes.", p2p_filter.VERIFY_SCHEMA)  # warm-up / model load, not counted
    load_seconds = time.time() - load_start
    rows = []
    for number, case in enumerate(gold, 1):
        case_start = time.time()
        try:
            text = p2p_filter.model_text(case["text"])  # what the service feeds the model (emoji spelled out)
            fields = p2p_filter.extract(text)
            bucket, reasons = p2p_filter.apply_rules(fields, case["price"], text)
        except Exception as error:  # noqa: BLE001 - a model that breaks the JSON schema is a result too
            fields, bucket, reasons = {}, "error", [str(error)[:200]]
        seconds = time.time() - case_start
        rows.append({"id": case["id"], "expected": case["expected"], "why": case["why"], "got": bucket,
                     "verdict": classify(case["expected"], bucket), "reasons": reasons, "wall": seconds,
                     "fields": fields})
        print(f"  [{model} {number}/{len(gold)}] {seconds:4.1f}s {case['id']:5} want {case['expected']:8} got {bucket}",
              flush=True)
    return {"model": model, "load_s": load_seconds, "rows": rows}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("models", nargs="+")
    parser.add_argument("--gold", default=os.path.join(HERE, "gold.json"))
    parser.add_argument("--only", default="", help="comma-separated case ids, e.g. g07,g42")
    args = parser.parse_args()
    with open(args.gold, encoding="utf-8") as gold_file:
        gold = json.load(gold_file)
    if args.only:
        wanted = set(args.only.split(","))
        gold = [case for case in gold if case["id"] in wanted]

    results = []
    for model in args.models:
        result = run(model, gold)
        os.makedirs(RESULTS, exist_ok=True)
        out_path = os.path.join(RESULTS, model.replace(":", "_").replace("/", "_") + ".json")
        with open(out_path, "w", encoding="utf-8") as out_file:
            json.dump(result, out_file, ensure_ascii=False, indent=1)
        results.append(result)

    print(f"\n{'model':16} {'right':>7} {'LEAK':>5} {'LOST':>5} {'other':>6} {'err':>4}   s/ad med  p90   load")
    for result in results:
        verdicts = [row["verdict"] for row in result["rows"]]
        seconds = sorted(row["wall"] for row in result["rows"])
        errors = sum(1 for row in result["rows"] if row["got"] == "error")
        print(f"{result['model']:16} {verdicts.count('ok'):>3}/{len(verdicts):<3} {verdicts.count('LEAK'):>5} "
              f"{verdicts.count('LOST'):>5} {verdicts.count('other'):>6} {errors:>4}   "
              f"{statistics.median(seconds):6.1f} {seconds[int(len(seconds) * .9)]:5.1f} {result['load_s']:6.1f}")
    for result in results:
        mistakes = [row for row in result["rows"] if row["verdict"] != "ok"]
        if mistakes:
            print(f"\n--- {result['model']} mistakes")
            for row in sorted(mistakes, key=lambda row: VERDICT_ORDER.index(row["verdict"])):
                print(f"  {row['verdict']:5} {row['id']:5} want {row['expected']:8} got {row['got']:8} | "
                      f"{'; '.join(row['reasons'])[:150]}")


if __name__ == "__main__":
    main()
