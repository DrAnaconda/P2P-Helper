#!/usr/bin/env python3
"""Add a case to gold.json: one real ad text with the bucket the rules SHOULD give it.

gold.json is the yardstick for every model or prompt change (eval_models.py). It holds no
identities: no nick, no user id, no ad number. A case is
its text, its price (the bait-rate check compares a rate in the text with it), the expected
bucket and why. Cases are named g01, g02, ... in the order they were added.

  python3 bench/gold_build.py data/ads.json --adv <ad number> --expected reject --why "QR top-up"

The ad number is only used to find the ad in your local snapshot; it is not stored. Expected
buckets come from a hand-checked verdict, applying the rules in p2p_filter.
"""
import argparse
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
GOLD_PATH = os.path.join(HERE, "gold.json")
BUCKETS = ("pass", "review", "business", "reject")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("snapshot", help="ads JSON from p2p_uah.py")
    parser.add_argument("--adv", required=True, help="ad number to take from the snapshot")
    parser.add_argument("--expected", required=True, choices=BUCKETS)
    parser.add_argument("--why", required=True)
    parser.add_argument("--gold", default=GOLD_PATH)
    args = parser.parse_args()

    with open(args.snapshot, encoding="utf-8") as snapshot_file:
        ads = json.load(snapshot_file)
    ad = next((ad for ad in ads if ad["adv_no"] == args.adv), None)
    if ad is None or not (ad.get("description") or "").strip():
        raise SystemExit(f"ad {args.adv} not in {args.snapshot}, or it has no description")
    with open(args.gold, encoding="utf-8") as gold_file:
        gold = json.load(gold_file)
    text = ad["description"].strip()
    if any(case["text"] == text for case in gold):
        raise SystemExit("this text is already a gold case")
    case_id = f"g{len(gold) + 1:02d}"
    gold.append({"id": case_id, "price": ad["price"], "text": text, "expected": args.expected, "why": args.why})
    with open(args.gold, "w", encoding="utf-8") as gold_file:
        json.dump(gold, gold_file, ensure_ascii=False, indent=1)
    print(f"{case_id}: {args.expected}, {text[:90]!r}")


if __name__ == "__main__":
    main()
