#!/usr/bin/env python3
"""Group P2P ad descriptions into templates by meaning, then list the rare ones.

Embeds each unique description with a local multilingual model (bge-m3 on 127.0.0.1:11434,
handles uk/ru), then greedy leader clustering: texts in order of how many ads use them, each
joins the first cluster whose centroid is >= THRESHOLD cosine, else starts a new one. Leader
clustering instead of single-link on purpose: single-link chains near-duplicates into one
giant blob ("trusted persons" ads differ by one clause each).

Usage: .venv/bin/python tools/templates.py all_sell.json [--threshold 0.86] [--rare 3]
"""
import argparse
import json
import os
import hashlib

import numpy as np
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
EMB_CACHE = os.path.join(os.path.dirname(HERE), "cache", "emb_bge-m3.json")  # the repo's git-ignored cache/
OLLAMA_LOCAL = "http://127.0.0.1:11434"


def embed(texts):
    cache = {}
    if os.path.exists(EMB_CACHE):
        cache = json.load(open(EMB_CACHE))
    todo = [text for text in texts if hashlib.sha256(text.encode()).hexdigest() not in cache]
    for start in range(0, len(todo), 32):
        batch = todo[start:start + 32]
        response = requests.post(f"{OLLAMA_LOCAL}/api/embed", json={"model": "bge-m3", "input": batch}, timeout=300)
        response.raise_for_status()
        for text, vector in zip(batch, response.json()["embeddings"]):
            cache[hashlib.sha256(text.encode()).hexdigest()] = vector
    os.makedirs(os.path.dirname(EMB_CACHE), exist_ok=True)
    json.dump(cache, open(EMB_CACHE, "w"))
    matrix = np.array([cache[hashlib.sha256(text.encode()).hexdigest()] for text in texts], dtype=np.float32)
    return matrix / np.linalg.norm(matrix, axis=1, keepdims=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("ads")
    parser.add_argument("--threshold", type=float, default=0.86)
    parser.add_argument("--rare", type=int, default=2, help="clusters with <= this many advertisers are 'rare'")
    parser.add_argument("--out", default=None)
    args = parser.parse_args()

    ads = json.load(open(args.ads))
    by_text = {}
    for ad in ads:
        text = (ad.get("description") or "").strip()
        by_text.setdefault(text, []).append(ad)
    texts = sorted((text for text in by_text if text), key=lambda text: -len(by_text[text]))
    embeddings = embed(texts)

    clusters = []  # [sum_vec, [text idx]]
    for index, vector in enumerate(embeddings):
        best, best_sim = None, -1
        for cluster in clusters:
            centroid = cluster[0] / np.linalg.norm(cluster[0])
            similarity = float(centroid @ vector)
            if similarity > best_sim:
                best, best_sim = cluster, similarity
        if best is not None and best_sim >= args.threshold:
            best[0] += vector
            best[1].append(index)
        else:
            clusters.append([vector.copy(), [index]])

    out = []
    for cluster in clusters:
        members = [texts[index] for index in cluster[1]]
        ads_in = [ad for text in members for ad in by_text[text]]
        out.append({
            "ads": len(ads_in),
            "advertisers": len({ad["advertiser_id"] for ad in ads_in}),
            "texts": len(members),
            "best_price": max(float(ad["price"]) for ad in ads_in),
            "who": sorted({ad["advertiser"] for ad in ads_in})[:12],
            "example": members[0],
        })
    out.sort(key=lambda cluster: -cluster["ads"])
    no_desc = len(by_text.get("", []))

    print(f"{len(ads)} ads, {len(texts)} unique descriptions, {no_desc} without description, "
          f"{len(out)} templates at cosine >= {args.threshold}")
    big = [cluster for cluster in out if cluster["advertisers"] > args.rare]
    rare = [cluster for cluster in out if cluster["advertisers"] <= args.rare]
    print(f"\n######## COMMON TEMPLATES ({len(big)}, used by > {args.rare} advertisers)")
    for number, cluster in enumerate(big, 1):
        print(f"\n[{number}] {cluster['ads']} ads / {cluster['advertisers']} advertisers / {cluster['texts']} text variants, best {cluster['best_price']}"
              f"\n    e.g. {', '.join(cluster['who'][:6])}\n    " + cluster["example"][:350].replace("\n", " ⏎ "))
    print(f"\n######## RARE ({len(rare)} templates, <= {args.rare} advertisers) -- {sum(cluster['ads'] for cluster in rare)} ads")
    for cluster in sorted(rare, key=lambda cluster: -cluster["best_price"]):
        print(f"\n- {cluster['best_price']} | {', '.join(cluster['who'])} | {cluster['ads']} ads\n    " + cluster["example"][:500].replace("\n", " ⏎ "))
    if args.out:
        json.dump(out, open(args.out, "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
