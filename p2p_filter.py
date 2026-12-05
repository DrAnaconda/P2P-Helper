#!/usr/bin/env python3
"""Filter Binance P2P ads (output of p2p_uah.py) by what their DESCRIPTION promises.

This SORTS, it does not decide: every ad lands in pass / review / business / reject with the
reason and the quoted sentence behind it, and a person makes the call. Two layers, kept apart on
purpose so wording changes cannot break the rules:

  1. a model reads the text into a FIXED set of fields (EXTRACT_SCHEMA) -- this is the only
     place language is understood, so new phrasing costs nothing here;
  2. plain Python rules (apply_rules) run on those fields, never on words.

The rules are the spec (docs/rules.md explains each one; tests/test_rules.py pins them):
  - payments: single passes; a stated count <= MAX_PAYMENTS is fine; more than MAX_PAYMENTS ->
    reject. A split with no stated count ("many") is review on its own, and reject together
    with third-party payers, or with demands on the seller and nothing given (an unbounded count
    can be anything). The model only says "at most 10" (several) or "over 10" (over_10), never
    the exact number (v12).
  - destination: own card / IBAN is fine; envelope, QR top-up and the like -> reject.
  - third-party payers pass only together with a stated count <= MAX_PAYMENTS.
  - demands on the seller (e.g. card in your own name) + no receipts + no promise of one or few
    payments -> reject. When the count is simply NOT STATED this is review, not reject
    (UNSTATED_COUNT_IS_NOTHING flips it; gold g23).
  - anything unknown -> review: a wrong review costs a look, a wrong reject hides a good ad.
  - business account required (ФОП / ТОВ / legal entity) -> its own bucket "business". Other
    rules are still evaluated and shown as notes, not applied.
  - "usually one payment, sometimes more" (payments=probably_single) -> review, never reject.
  - third-party payers + receipts given (always or on request) -> review, not reject, even with
    no payment count. A small stated count + receipts passes (gold g33).
  - own card + receipt with "usually 1 payment" -> review.
  - bait price: the text names an execution rate different from the listed price (gold g22:
    listed 48.80, text "курс ордера 46") -> that ad is rejected, and the seller gets a flag
    (status "flagged"). The flag is tracking only: the seller's OTHER ads still go through the
    normal rules, the flag rides along in ad["seller_flag"], and it never changes a bucket.
  - an extra fee asked from the seller (commission, "податок", a percentage kept back) -> review,
    never pass. A model field (v11).
  - disguised text (see disguise_reasons): Latin letters / digits inside Cyrillic words -> review
    on their own; boxed letters and letter.by.letter only in combination.
  - advertiser stats (avg pay time, completion rate, deposit) are NOT used: they can be gamed.

sellers.json -- per-SELLER memory for the CLI, keyed by Binance userNo (nicknames change; userNo
does not; the service keeps the same marks in SQLite):
  {userNo: {"status": "flagged" | "blocked", "nicks": [...], "cases": [{date, adv_no, price, reason, evidence}]}}
  "flagged" = tracking only (set automatically). "blocked" = reject every ad of the seller; only
  ever set BY HAND, never downgraded by the script. Kept apart from p2p_stats.py's
  records/advertisers.json on purpose: that file is DERIVED and rebuilt every run, so anything
  written into it would be lost. Only blocked sellers' ads skip the model.

Model: gemma4:e4b (see MODEL); docs/evaluation.md has the comparison. Score any change on
gold.json with bench/eval_models.py. Failure modes that shaped the prompt: inventing "single" for
an ad that never mentions a count, and reading 1000 UAH / 180 minutes as payment counts.

Cache: keyed by sha256(model | PROMPT_VERSION | description). Many ads share one template, and
re-runs only send new or edited texts. Bump PROMPT_VERSION whenever the prompt or schema
changes, or stale extractions are reused silently.
"""
import argparse
import csv
import hashlib
import itertools
import json
import os
import re
import sys
import time

import requests

from envfile import load_env

HERE = os.path.dirname(os.path.abspath(__file__))
load_env()  # .env (git-ignored) first; the real environment wins over it
CACHE_PATH = os.path.join(HERE, "cache", "extract.json")
LABELS_PATH = os.path.join(HERE, "labels.json")
OLLAMA = os.environ.get("P2P_OLLAMA", "http://127.0.0.1:11434")  # set the real host in .env
# Picked on the gold set (docs/evaluation.md). v8 prompt: e4b 44/46 at 2.4 s/ad; e2b 37/46;
# qwen3:8b 39/46 at 5.2 s (v7). Needs ollama >= 0.40 (0.21 refused it).
MODEL = os.environ.get("P2P_MODEL", "gemma4:e4b")
PROMPT_VERSION = "v13"  # v13 "several" checked by its largest count, no split question; v12 no exact payment count, only <=10 / over 10; v11 fee question; v10 demands verified one by one; v7 business/usually/rate; v8 fixed value sets + short 3rd-party question, "other" verified; v9 "many" verified
THINK = os.environ.get("P2P_THINK", "0") == "1"  # off: 5x slower and no more accurate when measured

# Market. The side is fixed: the user SELLS the asset for fiat, so the ads read are advertisers
# who BUY it and pay fiat (search tradeType SELL). The rules are about how that fiat reaches the
# seller, so they hold for any fiat; the prompt's examples (конверт, банка, ФОП) stay Ukrainian.
ASSET = os.environ.get("P2P_ASSET", "USDT")
FIAT = os.environ.get("P2P_FIAT", "UAH")
FIAT_NAME = os.environ.get("P2P_FIAT_NAME", "hryvnia")  # how the prompt names the fiat
DEFAULT_MARKET = ("USDT", "UAH", "hryvnia")


def with_market(template):
    """Fill {ASSET} / {FIAT} / {FIAT_NAME} in a prompt template, leaving {text}, {q}, {n}, {d}
    for .format at call time. With the default market the result is byte-identical to the
    prompts before these placeholders existed, so the model cache stays valid."""
    return template.replace("{ASSET}", ASSET).replace("{FIAT_NAME}", FIAT_NAME).replace("{FIAT}", FIAT)

MAX_PAYMENTS = 10
UNSTATED_COUNT_IS_NOTHING = False
BAIT_RATE_BUCKET = "reject"  # and the seller is flagged in sellers.json (tracking only)
BAIT_PREFIX = "BAIT"  # CONTRACT: p2p_stats.py counts bait_ads_seen off reasons starting "BAIT:"; keep it
SELLERS_PATH = os.path.join(HERE, "sellers.json")
RECEIPTS_GIVEN = ("yes", "on_request")
BUCKETS = ("pass", "review", "business", "reject")

# Property ORDER matters: the model generates in this order, so each quote comes BEFORE its
# label. Label-first let qwen3:8b pick "single" and then quote an unrelated sentence for it
# (a QR top-up ad, gold g23).
EXTRACT_SCHEMA = {
    "type": "object",
    "properties": {
        "payments_evidence": {"type": "string"},
        "payments": {"type": "string", "enum": ["single", "probably_single", "several", "over_10", "many", "unclear"]},
        "third_party_evidence": {"type": "string"},
        "third_party_payers": {"type": "string", "enum": ["yes", "no", "not_specified"]},
        "destination_evidence": {"type": "string"},
        "destination": {"type": "string", "enum": ["unspecified", "card", "iban", "other"]},
        "receipts_evidence": {"type": "string"},
        "receipts": {"type": "string", "enum": ["yes", "on_request", "no", "unknown"]},
        "demands_evidence": {"type": "string"},
        "demands_on_seller": {"type": "array", "items": {"type": "string"}},
        "seller_account_evidence": {"type": "string"},
        "seller_account": {"type": "string", "enum": ["personal", "business_required", "unknown"]},
        "stated_rate_evidence": {"type": "string"},
        "stated_rate": {"type": ["number", "null"]},
        "fee_evidence": {"type": "string"},
        "fee": {"type": "string", "enum": ["yes", "no", "unclear"]},
    },
    "required": ["payments_evidence", "payments", "third_party_evidence",
                 "third_party_payers", "destination_evidence", "destination", "receipts_evidence",
                 "receipts", "demands_evidence", "demands_on_seller", "seller_account_evidence",
                 "seller_account", "stated_rate_evidence", "stated_rate", "fee_evidence", "fee"],
}

# Concepts, not keywords: the model must recognise the idea however it is phrased.
# v8: fixed value sets, "prefer unclear if unsure", and the
# long third-party paragraph cut to one question. The long version tried to pre-empt the
# "лише на перших осіб" confusion; the verifier's own question (Q_THIRD) still carries that.
PROMPT = with_market("""You read one Binance P2P ad description, usually Ukrainian or Russian.
The ADVERTISER buys {ASSET} and PAYS {FIAT_NAME} to the SELLER (the reader of the ad).
Fill every field ONLY from what the text says. When you are not sure, prefer the
"unclear" / "not_specified" / "unspecified" / null answer over a guess.

payments - how many separate transfers will the seller receive?
  single          = one transfer, clearly stated.
  probably_single = usually / normally one transfer, more are possible sometimes.
  several         = a stated number or range of transfers of AT MOST 10 (e.g. "2-3", "up to 5",
                    "no more than 10"). Do not work out the exact number: only whether it is 10 or fewer.
  over_10         = a stated number or range that can go ABOVE 10 (e.g. "up to 20", "10-15").
  many            = split into transfers with no stated number (several / many / in parts /
                    depends on the amount / only a minimum payment size).
  unclear         = not said, or you are not sure. Prefer unclear if unsure.
  Money amounts (грн, {FIAT}) and times (minutes, hours) are never transfer counts.

third_party_payers - does the advertiser pay from their own account, or do other people send
  the money (trusted persons, relatives, other senders)?
  yes = other people may send it; no = only the advertiser's own account;
  not_specified = not said. Prefer not_specified if not sure.

destination - how does the money reach the seller?
  card = transfer to the seller's card; iban = transfer by IBAN / account number;
  other = anything else (envelope / конверт, jar / банка, QR-code top-up, card top-up,
  terminal, voucher, mobile top-up, ...); unspecified = not said. Prefer unspecified if not sure.

receipts - does the advertiser give the seller payment receipts?
  yes = always / after payment; on_request = only if the seller asks; no = refuses; unknown.

seller_account - what kind of account must the SELLER receive the money on?
  business_required = only a business / legal-entity account (ФОП, ТОВ, ЮР особа, "фіз не
  турбувати", etc.); personal = an ordinary personal card/account is fine or explicitly asked
  for; unknown = not said.

stated_rate - if the text names the exchange rate ({FIAT} per 1 {ASSET}) the order will actually be
  executed at, that number; otherwise null. Not amounts, not limits, not times.

demands_on_seller - short list of requirements the advertiser puts on the seller (card must be
  in the seller's own name, minimum number of trades, account age, stay online, report each
  amount, send screenshots, pay incoming fees, ...). Empty list if none.

fee - is the ad poster asking for an additional fee from the seller: a commission, "tax"
  (податок), percentage or fixed sum kept back or charged on top (numbers may be written as
  words, e.g. "чотири відсотка")? yes = asks for one; no = no such fee, or the advertiser pays
  the fees themselves, or fees are not mentioned; unclear = a fee is mentioned but it is not
  clear who pays it.

For each field FIRST write *_evidence = the exact quote from the text that decides it, or "" if the
text has none -- and an empty quote means the unclear / not_specified / unspecified answer.

Description:
---
{text}
---""")


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as json_file:
            return json.load(json_file)
    except FileNotFoundError:
        return default


def save_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as json_file:
        json.dump(obj, json_file, ensure_ascii=False, indent=1)
    os.replace(tmp, path)  # atomic: a killed run must not leave a half-written cache


COPY_CONTAINMENT = 0.8  # share of the auto-reply's 5-char shingles already in the description


def norm_text(t):
    """Lowercase, numbers -> #, punctuation/emoji dropped. Shared with service/clusters.py."""
    t = (t or "").lower()
    t = re.sub(r"\d+([.,]\d+)?", "#", t)
    t = re.sub(r"[^\w#]+", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def shingles(t, k=5):
    n = norm_text(t)
    return {n[i:i + k] for i in range(max(1, len(n) - k + 1))} if n else set()


def containment(part, whole):
    part_shingles = shingles(part)
    return len(part_shingles & shingles(whole)) / len(part_shingles) if part_shingles else 1.0


AUTO_REPLY_HEADER = ("--- Auto-reply (the advertiser's first chat message once an order is opened; "
                     "it is part of the same terms):")


# Emoji used instead of the word, so keyword filters (and the model) miss the workaround:
# «✅️ ✉️ Privat24 / ✅️ 🫙 Monobank» = Privat24 envelope / Monobank jar. Spelled out next to the emoji
# so the model sees the word. In the stored texts read by hand, ✉ 💌 🫙 stood for a payment
# workaround wherever they appeared. 📩 did not: it is often a contact bullet («📩 Для зв'язку»,
# «📩 напишіть у чат»), and spelled out it turned those into envelope destinations, so it counts
# only inside a word («к📩нв»). 📨 was seen only as a contact bullet and is left alone.
EMOJI_WORDS = {"✉": "конверт", "💌": "конверт", "🫙": "банка"}
EMOJI_IN_WORD = {"📩": "конверт"}
_EMOJI = re.compile(f"([{''.join(EMOJI_WORDS)}])\ufe0f?")
# letters on BOTH sides: «к📩нв» is a disguised word, «Контакт📩:» is still a contact bullet
_EMOJI_GLUED = re.compile(f"(?<=[^\\W\\d_])([{''.join(EMOJI_IN_WORD)}])\ufe0f?(?=[^\\W\\d_])")


def spell_out_emoji(text):
    """«✉️» -> «✉️(конверт)»; see EMOJI_WORDS. Text without those emoji comes back unchanged, so its
    cache key does not move."""
    text = _EMOJI.sub(lambda match: f"{match.group(0)}({EMOJI_WORDS[match.group(1)]})", text)
    return _EMOJI_GLUED.sub(lambda match: f"{match.group(0)}({EMOJI_IN_WORD[match.group(1)]})", text)


def model_text(description, auto_reply=None):
    """What the model reads: the description, plus the auto-reply when there is one, with
    workaround emoji spelled out (spell_out_emoji).
    The auto-reply exists only in the profile endpoint (detail and search return it null, 0 of 1109
    when measured), and it often carries terms the description leaves out. An ad WITHOUT an
    auto-reply gives exactly the description, so cached extractions of those stay valid; the
    PROMPT itself did not change for it."""
    desc, reply = spell_out_emoji((description or "").strip()), spell_out_emoji((auto_reply or "").strip())
    if not reply or (desc and containment(reply, desc) >= COPY_CONTAINMENT):
        return desc  # no auto-reply, or a copy of the description (a second copy only costs tokens)
    return f"{desc}\n\n{AUTO_REPLY_HEADER}\n{reply}" if desc else f"{AUTO_REPLY_HEADER}\n{reply}"


def text_key(text):
    # another market gets its own keys; the default keeps the key it always had (the cache stays valid)
    market = "" if (ASSET, FIAT, FIAT_NAME) == DEFAULT_MARKET else f"|{ASSET}|{FIAT}|{FIAT_NAME}"
    return hashlib.sha256(f"{MODEL}|{PROMPT_VERSION}|think={THINK}{market}|{text}".encode()).hexdigest()


def ask(prompt, schema):
    body = {
        "model": MODEL, "think": THINK, "stream": False, "format": schema,
        "options": {"temperature": 0},
        "messages": [{"role": "user", "content": prompt}],
    }
    for attempt in range(3):
        try:
            response = requests.post(f"{OLLAMA}/api/chat", json=body, timeout=300)
            if response.status_code == 400 and "think" in response.text.lower() and "think" in body:
                # models without a thinking mode reject the switch outright; drop it and retry
                body.pop("think")
                response = requests.post(f"{OLLAMA}/api/chat", json=body, timeout=300)
            response.raise_for_status()
            return json.loads(response.json()["message"]["content"])
        except Exception as error:  # noqa: BLE001
            if attempt == 2:
                raise
            print(f"  model retry: {error}", file=sys.stderr)
            time.sleep(3)


# Second pass: narrow yes/no questions, asked ONLY about the labels that would let an ad
# through. One big extraction is not reliable on an 8B model (measured: QR top-up read as
# "card" with and without think mode; "single" invented for an ad that never gave a count).
# A narrow question is much easier for it. Favourable labels are only ever made worse; a few
# harsh ones (destination "other", payments many / over_10, each demand) are re-checked too and fall
# back to the neutral value when unconfirmed, because a wrong one hides a good ad (see verify).
VERIFY_SCHEMA = {
    "type": "object",
    "properties": {"quote": {"type": "string"}, "answer": {"type": "string", "enum": ["yes", "no"]}},
    "required": ["quote", "answer"],
}
VERIFY_PROMPT = with_market("""Binance P2P ad, usually Ukrainian or Russian. The ADVERTISER pays {FIAT_NAME} to the SELLER.
Question: {q}
First copy the exact sentence from the text that answers it ("" if there is none), then answer
yes or no. If the text does not clearly say it, the answer is no.
---
{text}
---""")
Q_SINGLE = ("Does the text explicitly promise that the seller receives the whole sum as ONE single "
            "transfer, with no splitting?")
# v12: the exact count never changes a bucket, only whether it stays within MAX_PAYMENTS. The model
# only says whether the stated count stays within MAX_PAYMENTS; max_payments is gone from the schema.
# v13: judged by the LARGEST stated number. The v12 wording answered "no" for «2-3 Перекази, але
# іноді ... не більше 6-7 переказів» (a usual count plus a bounded maximum), and the ad was rejected.
Q_BOUNDED = with_market("Does the text explicitly state a number or range of separate transfers to the seller, where the "
             "LARGEST number stated is at most {n} (for example \"2-3\", \"up to 5\", \"no more than 10\", "
             "\"2-3, sometimes up to 6-7\", \"two\")? It is still yes when the text gives a usual number and a larger "
             "maximum, as long as that maximum is at most {n}. Words like 'several' or 'декілька' with no number are no. "
             "Third parties ('від 3 лиць', 'третіх осіб'), amounts of money ({FIAT}, грн) and times (minutes, hours) "
             "are not counts of transfers.")
Q_OVER = with_market("Does the text explicitly state that the payment may be split into MORE than {n} separate transfers "
          "(for example \"up to 20\", \"10-15 payments\")? "
          "Amounts of money ({FIAT}, грн) and times (minutes, hours) are not counts of transfers.")
# Misses that shaped these two questions: "на БАНКУ в Монобанк" (a Monobank jar,
# written like the word "bank") read as a card; "Надсилаємо від довірених лиць" read as
# third_party=no because the same ad also says "Від третього лиця не приймаю" (about the seller).
Q_WORKAROUND = ("Is the money delivered through any special mechanism instead of a plain transfer to "
                "the seller's card or IBAN - for example a QR code, a card top-up ('поповнення'), an "
                "envelope ('конверт') or savings pocket, a Monobank jar ('банка', often written in "
                "capitals as БАНКА / на БАНКУ), a terminal or cash desk, a voucher, a mobile top-up, "
                "or anything similar?")
Q_THIRD = ("Will the ADVERTISER's payment be sent by people other than the advertiser personally "
           "(trusted persons, relatives, other senders - e.g. 'надсилаємо від довірених осіб/лиць')? "
           "Rules about whom the advertiser accepts money FROM, or whose card the seller must use, "
           "do not count.")
# v9, same as destination: "many" is unfavourable, so it went unchecked;
# gemma4:e4b claimed it for gold g25, whose text never mentions splitting.
Q_MANY = ("Does the text say the payment may be split into several separate transfers, without "
          "stating how many?")
Q_USUALLY = ("Does the text say that the whole sum NORMALLY or USUALLY arrives as one single transfer "
             "(even if more transfers are possible sometimes)?")
# receipts yes/on_request is favourable since v7: it moves third-party ads from reject to review.
# v8: worded without the old double negative ("NOT given is no" + "not clearly -> no"); with it
# gemma4:e4b quoted «Квитанцію надаю за запитом у чаті» and still answered "no".
Q_DEMAND = ("Does the text REQUIRE the SELLER (the person who receives the money) to do or to have this: "
            "«{d}»? Statements the advertiser makes about THEMSELVES (that they are always online, pay fast, "
            "pay to any bank) are not requirements on the seller.")
# v11: an ad saying «Податок чотири відсотка» passed, because no field covered a fee.
# Asked whenever the extraction did not say "yes": a missed fee is what lets an ad through.
Q_FEE = ("Does the advertiser ask the seller for an additional fee - a commission, a 'tax' (податок), a "
         "percentage or a fixed sum kept back from the payment or charged on top? Fees the advertiser "
         "pays themselves do not count.")
Q_RECEIPT = ("Can the seller get a payment receipt from the advertiser, either always or when the "
             "seller asks for it?")


def _numbers(text):
    return {float(m.replace(",", ".")) for m in re.findall(r"\d+(?:[.,]\d+)?", text)}


# Payments: what each claimed value is confirmed with, and what to try, in order, when it is not.
# A failed "single" is often really "probably single". gemma4:e4b answers "several" for «кількома
# платежами» whether or not a number follows (gold g13 «від 5 до 20», gold g17 «через ліміти НБУ»,
# v12 run), so a failed "several" asks "over 10?" then "many?" before giving up. Every value that
# is not confirmed and has no confirmed alternative becomes "unclear" (-> review, never pass).
PAYMENT_CHECKS = {
    "single": (Q_SINGLE, [(Q_USUALLY, "probably_single")]),
    "probably_single": (Q_USUALLY, []),
    # More than one transfer IS a split, so "several" needs only the count: neither bound
    # confirmed means no usable count, i.e. "many" (PAYMENT_FALLBACK). v12 asked Q_MANY here, and
    # it answered "split, no number" while quoting a sentence that gave the number.
    "several": (Q_BOUNDED.format(n=MAX_PAYMENTS), [(Q_OVER.format(n=MAX_PAYMENTS), "over_10")]),
    "over_10": (Q_OVER.format(n=MAX_PAYMENTS), []),  # it rejects, so it must be confirmed like "many"
    "many": (Q_MANY, []),
}
# What an unconfirmed answer becomes when no alternative is confirmed either; "unclear" otherwise.
PAYMENT_FALLBACK = {"several": "many"}
MAX_DEMANDS_CHECKED = 4  # one question each; more than this is rare and costs a call per item


def verify(text, fields):
    """Every answer that would let the ad through is asked again as a narrow yes/no, and on
    disagreement it is only made worse: to the "unclear" value, or to a less favourable one the
    model confirms (e.g. several -> over_10, or PAYMENT_FALLBACK). That direction can reject an ad.
    A few harsh answers are re-checked the other way, because a wrong one hides a good ad:
    destination "other", payments many / over_10, and each demand. Unconfirmed, they fall back to
    the neutral value or are dropped, which can lift an ad from reject. Nothing here ever creates a
    favourable answer the extraction did not give.
    Since v8 the destination is checked in BOTH directions:
    an unverified "other" was where gemma4:e4b lost good ads (gold g24: «на рахунок співпраці»,
    an idiom, read as a destination). Since v9 the same for payments="many" (gold g25).
    -> a copy of `fields` with the corrections and a `verifier` list saying what changed and why."""
    checked = dict(fields, verifier=[])
    checked.setdefault("max_payments", None)  # gone from the schema in v12; p2p_stats and printouts still read it

    def confirmed(question):
        """-> (the model says yes, the sentence it quoted)"""
        answer = ask(VERIFY_PROMPT.format(q=question, text=text), VERIFY_SCHEMA)
        return answer["answer"] == "yes", answer["quote"]

    _verify_payments(checked, confirmed)
    _verify_destination(checked, confirmed)
    _verify_third_party(checked, confirmed)
    _verify_demands(checked, confirmed)
    _verify_receipts(checked, confirmed)
    _verify_fee(checked, confirmed)
    _verify_stated_rate(checked, text)
    return checked


def _change(checked, field, value, evidence, note):
    checked["verifier"].append(note)
    checked[field] = value
    checked[{"third_party_payers": "third_party", "demands_on_seller": "demands"}.get(field, field) + "_evidence"] = evidence


def _verify_payments(checked, confirmed):
    claimed = checked["payments"]
    if claimed not in PAYMENT_CHECKS:  # "unclear" needs no check
        return
    question, alternatives = PAYMENT_CHECKS[claimed]
    ok, quote = confirmed(question)
    if ok:
        return
    for alt_question, alt_value in alternatives:
        alt_ok, alt_quote = confirmed(alt_question)
        if alt_ok:
            _change(checked, "payments", alt_value, alt_quote,
                    f"'{claimed}' not confirmed -> {alt_value} (quote: «{alt_quote}»)")
            return
    # An empty quote is the extraction saying nothing about payments: that is unclear, not a split.
    fallback = PAYMENT_FALLBACK.get(claimed, "unclear") if checked.get("payments_evidence") else "unclear"
    evidence = checked["payments_evidence"] if fallback != "unclear" else ""
    _change(checked, "payments", fallback, evidence,
            f"'{claimed}' not confirmed (was «{checked['payments_evidence']}», quote: «{quote}») -> {fallback}")


def _verify_destination(checked, confirmed):
    workaround, quote = confirmed(Q_WORKAROUND)
    if workaround and checked["destination"] != "other":
        _change(checked, "destination", "other", quote, f"destination {checked['destination']} -> other")
    elif not workaround and checked["destination"] == "other":
        _change(checked, "destination", "unspecified", "",
                f"destination 'other' not confirmed (was «{checked['destination_evidence']}») -> unspecified")


def _verify_third_party(checked, confirmed):
    if checked["third_party_payers"] == "yes":
        return
    others_pay, quote = confirmed(Q_THIRD)
    if others_pay:
        _change(checked, "third_party_payers", "yes", quote, f"third_party {checked['third_party_payers']} -> yes")


def _verify_demands(checked, confirmed):
    # v10: each demand asked alone. gemma4:e4b listed the advertiser's own «Завжди онлайн» ("always
    # online") as a demand on the seller, which with "gives nothing" rejects.
    demands = checked["demands_on_seller"] or []
    kept = []
    for demand in demands[:MAX_DEMANDS_CHECKED]:
        if confirmed(Q_DEMAND.format(d=demand))[0]:
            kept.append(demand)
        else:
            checked["verifier"].append(f"demand «{demand}» not confirmed as a requirement on the seller -> dropped")
    checked["demands_on_seller"] = kept + demands[MAX_DEMANDS_CHECKED:]
    if not checked["demands_on_seller"]:
        checked["demands_evidence"] = ""


def _verify_receipts(checked, confirmed):
    if checked["receipts"] not in RECEIPTS_GIVEN:
        return
    ok, quote = confirmed(Q_RECEIPT)
    if not ok:
        _change(checked, "receipts", "unknown", "",
                f"receipts {checked['receipts']} not confirmed (quote: «{quote}») -> unknown")


def _verify_fee(checked, confirmed):
    if checked.get("fee") == "yes":
        return
    asks_fee, quote = confirmed(Q_FEE)
    if asks_fee:
        _change(checked, "fee", "yes", quote, f"fee {checked.get('fee')} -> yes")


def _verify_stated_rate(checked, text):
    # No model question, a plain check that the number really is in the text: guards against an
    # invented rate; it does not judge wording.
    rate = checked.get("stated_rate")
    if rate is not None and not any(abs(number - rate) < 0.005 for number in _numbers(text)):
        _change(checked, "stated_rate", None, "", f"stated_rate {rate} not found in text -> null")


def extract(text):
    return verify(text, ask(PROMPT.format(text=text), EXTRACT_SCHEMA))


# Disguised text: words spelled so keyword filters miss them («🅺0МlClЯ 6aнкy», «ч.и.с.т.е.н.ь.к.і»).
# Pure Python on the raw text, never asked of the model. The disguise itself is the evidence:
# mixed alphabets / digits-for-letters alone pull the ad down to REVIEW (not reject; muting is a
# manual step); boxed letters and letter.by.letter also appear in honest ads, so each is one
# point and only a combination (>= DISGUISE_POINTS) moves the ad.
DISGUISE_POINTS = 2
_WORD = re.compile(r"[^\W_]+")
_SPACED = re.compile(r"(?<![^\W\d_])(?:[^\W\d_][.\-_*·•]){3,}[^\W\d_](?![^\W\d_])")
_FANCY = ((0x1F130, 0x1F189), (0x24B6, 0x24E9), (0x1D400, 0x1D7FF), (0xFF21, 0xFF5A))  # boxed/circled/math/fullwidth


def _script(char):
    if "\u0400" <= char <= "\u04ff":
        return "C"
    if char.isascii() and char.isalpha():
        return "L"
    return "D" if char.isdigit() else "?"


def disguise_reasons(text):
    """-> review reasons (possibly empty). False alarms this avoids, all common in real ads:
    a word fully in one alphabet («Monobank», «USDT»); digits at a word's end or with no letter
    after them («Приват24», «1000грн», «5хв»); digits between Latin letters («P2P»); a long
    same-script run each side («monoбанк» is a brand mash, not a disguise: runs of 4 and 4).
    Regional-indicator flags (🇺🇦) and ordinary emoji are not counted."""
    if not text:
        return []
    hard = []
    for word in _WORD.findall(text):
        scripts = [_script(char) for char in word]
        runs = [(script, len(list(group))) for script, group in itertools.groupby(scripts)]
        letters = {script for script, _ in runs} & {"C", "L"}
        # mixed alphabets: a short (<= 2) run of one script inside a word of the other
        mixed = letters == {"C", "L"} and min(length for script, length in runs if script in "CL") <= 2
        # digit-for-letter: 0/3/6 standing between letters with a Cyrillic neighbour, or a lone 0/6
        # opening a word of >= 3 letters («0плата», «6анк»); 3 is not opened on («3платежі»)
        digit_swap = False
        for position, char in enumerate(word):
            if char in "036":
                left, right = (scripts[position - 1] if position else ""), (scripts[position + 1] if position + 1 < len(word) else "")
                if left in ("C", "L") and right in ("C", "L") and "C" in (left, right):
                    digit_swap = True
                elif position == 0 and char in "06" and sum(neighbour in "CL" for neighbour in scripts[1:4]) == 3 and "C" in scripts:
                    digit_swap = True
        if mixed and word.upper().replace("Р", "P") == "P2P":  # «Р2P» with a Cyrillic Р: a typo, not a disguise
            mixed = False
        if mixed or digit_swap:
            hard.append(word)
    out = []
    if hard:
        out.append(f"disguised text: Latin letters / digits inside Cyrillic words ({', '.join(hard[:5])}"
                   f"{', ...' if len(hard) > 5 else ''})")
    soft = []
    if any(low <= ord(char) <= high for char in text for low, high in _FANCY) or "\u20e3" in text:
        soft.append("boxed / keycap / styled letters")
    spaced = _SPACED.search(text)
    if spaced:
        soft.append(f"letter.by.letter «{spaced.group(0)}»")
    if len(soft) >= DISGUISE_POINTS:
        out.append("disguised text: " + " + ".join(soft))
    return out


def apply_rules(fields, price=None, text=None):
    """-> (bucket, [reasons]). Order: business split-off, hard rejects, then review.
    `text` = what the model read (model_text); only the disguised-text check looks at it."""
    rejects, reviews = [], []
    reviews += disguise_reasons(text)
    pay, max_count = fields["payments"], fields.get("max_payments")
    if pay == "several" and max_count is not None and max_count > MAX_PAYMENTS:
        pay = "over_10"  # extractions before v12 carried the number itself
    few = pay in ("single", "several")
    receipts_given = fields["receipts"] in RECEIPTS_GIVEN
    # "gives something": a payment promise (incl. "probably one") or receipts. Used by the
    # third-party and the wants-something-gives-nothing rules.
    gives = few or pay == "probably_single" or receipts_given

    if fields["destination"] == "other":
        rejects.append("other destination (envelope / jar / QR / top-up)")
    if pay == "many":
        # «декілька платежів» on an otherwise clean ad (own account, card/IBAN) is worth a look,
        # not a reject. Alone it is review; with third-party payers or with
        # demands and nothing given it is still reject (all 12 gold "many" rejects have one).
        reviews.append("splits payments with no stated count")
    if pay == "over_10":
        rejects.append(f"more than {MAX_PAYMENTS} payments" + (f" (up to {max_count})" if max_count else ""))
    if pay == "probably_single":
        reviews.append("probably one payment, sometimes more")

    if fields["third_party_payers"] == "yes" and not few:
        if pay == "unclear":
            if receipts_given:
                reviews.append(f"third-party payers, no count, but receipts {fields['receipts']}")
            else:
                rejects.append("third-party payers, no payment count stated")
        elif pay == "many":
            rejects.append("third-party payers, split into an unstated number of payments")
        # >MAX already rejected above; probably_single already in review
    elif fields["third_party_payers"] == "not_specified":
        reviews.append("third-party payers not stated")

    if fields["demands_on_seller"] and not gives:
        what = "; ".join(fields["demands_on_seller"])
        if pay == "unclear" and not UNSTATED_COUNT_IS_NOTHING:
            reviews.append(f"wants [{what}], no receipts, payment count not stated")
        elif pay != "unclear":
            rejects.append(f"wants [{what}], gives nothing (no receipts, no single/few payments)")
        else:
            rejects.append(f"wants [{what}], gives nothing (no receipts, count not stated)")

    if pay == "unclear":
        reviews.append("payment count not stated")
    # destination unspecified is fine: the ad's listed pay methods (card/IBAN) are the default.

    # a fee is review, never pass. fields.get: extractions before v11 have no fee.
    if fields.get("fee") == "yes":
        reviews.append(f"asks an additional fee: «{fields.get('fee_evidence') or '?'}»")
    elif fields.get("fee") == "unclear":
        reviews.append(f"fee mentioned, unclear who pays: «{fields.get('fee_evidence') or '?'}»")

    rate = fields.get("stated_rate")
    if rate is None and fields.get("stated_rate_evidence") and price is not None:
        # gemma4:e4b quoted «Курс ордера 46 ... по курсу 46» and still left stated_rate null
        # (gold g22). Take the number from the model's OWN quote when exactly one
        # value in it is within 20% of the listed price; no word matching on the ad itself.
        near = {number for number in _numbers(fields["stated_rate_evidence"]) if abs(number - float(price)) <= 0.2 * float(price)}
        if len(near) == 1:
            rate = near.pop()
    if rate is not None and price is not None and abs(rate - float(price)) >= 0.01:
        message = f"{BAIT_PREFIX}: text rate {rate} vs listed {price}"
        (rejects if BAIT_RATE_BUCKET == "reject" else reviews).append(message)

    if fields.get("seller_account") == "business_required":
        other = rejects or reviews
        return "business", ["business account required"] + (
            [f"other rules would say: {'; '.join(other)}"] if other else [])
    if rejects:
        return "reject", rejects
    if reviews:
        return "review", reviews
    return "pass", []


def seller_flag(ad, sellers):
    """-> heavy-flag string if the ad's seller has recorded cases (status flagged/blocked), else None.
    A flag never changes the bucket: it is tracking only."""
    seller = sellers.get(ad.get("advertiser_id") or "")
    if not seller or seller.get("status") not in ("flagged", "blocked"):
        return None
    cases = seller.get("cases") or []
    first = cases[0] if cases else {}
    return f"HEAVY FLAG: {len(cases)} case(s), first {first.get('date', '?')}: {first.get('reason', '?')}"


def blocked_reason(ad, sellers):
    """-> reason string if the ad's seller is BLOCKED in sellers.json, else None.
    Only status "blocked" rejects every ad; nothing sets it automatically any more (bait sellers
    get "flagged"). It stays as a hand-set option."""
    seller = sellers.get(ad.get("advertiser_id") or "")
    if not seller or seller.get("status") != "blocked":
        return None
    first = (seller.get("cases") or [{}])[0]
    # CONTRACT: p2p_stats.py keys its ad type off this "blocked seller"
    # prefix to tell blocked ads from no-description / not-extracted ones. Keep the prefix.
    return f"blocked seller ({first.get('date', '?')}: {first.get('reason', 'no reason recorded')})"


def remember_case(sellers, ad, reason, evidence="", status="flagged"):
    """Record one case against the ad's seller; idempotent per (adv_no, reason). -> True if new.
    Never downgrades a hand-set "blocked" to "flagged"."""
    uid = ad.get("advertiser_id")
    if not uid:
        return False
    seller = sellers.setdefault(uid, {"status": status, "nicks": [], "cases": []})
    if seller.get("status") != "blocked":
        seller["status"] = status
    if ad.get("advertiser") and ad["advertiser"] not in seller["nicks"]:
        seller["nicks"].append(ad["advertiser"])
    if any(case["adv_no"] == ad.get("adv_no") and case["reason"] == reason for case in seller["cases"]):
        return False
    seller["cases"].append({"date": time.strftime("%Y-%m-%d"), "adv_no": ad.get("adv_no"), "price": ad.get("price"),
                       "reason": reason, "evidence": evidence})
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("ads", help="JSON written by p2p_uah.py")
    parser.add_argument("--out", default=None, help="basename for filtered .json/.csv (default <ads>_filtered)")
    parser.add_argument("--show", choices=["kept", "all", "none"], default="kept",
                    help="kept = pass+review with descriptions; rejects always listed one line each")
    parser.add_argument("--cached-only", action="store_true",
                    help="never call the model; texts with no cached extraction go to review as 'not extracted'")
    args = parser.parse_args()

    ads = load_json(args.ads, [])
    cache = load_json(CACHE_PATH, {})
    labels = load_json(LABELS_PATH, {})
    sellers = load_json(SELLERS_PATH, {})
    new = newly_flagged = 0
    for number, ad in enumerate(ads, 1):
        text = model_text(ad.get("description"), ad.get("auto_reply"))  # same input as the service
        ad["seller_flag"] = seller_flag(ad, sellers)  # set before any `continue`; None when clean
        why_blocked = blocked_reason(ad, sellers)
        if why_blocked:  # checked before the model: a blocked seller costs no extraction
            ad["filter"], ad["bucket"], ad["reasons"] = None, "reject", [why_blocked]
            continue
        if not text:
            ad["filter"], ad["bucket"], ad["reasons"] = None, "review", ["no description"]
            continue
        key = text_key(text)
        if key not in cache and args.cached_only:
            ad["filter"], ad["bucket"], ad["reasons"] = None, "review", ["not extracted yet (--cached-only)"]
            continue
        if key not in cache:
            start = time.time()
            cache[key] = extract(text)
            new += 1
            save_json(CACHE_PATH, cache)
            print(f"  [{number}/{len(ads)}] {ad['advertiser']}: extracted in {time.time() - start:.1f}s", file=sys.stderr)
        ad["filter"] = cache[key]
        ad["bucket"], ad["reasons"] = apply_rules(cache[key], ad.get("price"), text)
        for reason in ad["reasons"]:
            if reason.startswith(BAIT_PREFIX):
                newly_flagged += remember_case(sellers, ad, reason, cache[key].get("stated_rate_evidence", ""))
                ad["seller_flag"] = seller_flag(ad, sellers)
    if newly_flagged:
        save_json(SELLERS_PATH, sellers)
        print(f"sellers.json: {newly_flagged} new bait case(s) recorded, sellers flagged", file=sys.stderr)
    print(f"model calls: {new} new, {sum(1 for ad in ads if ad.get('filter')) - new} from cache", file=sys.stderr)

    out = args.out or os.path.splitext(args.ads)[0] + "_filtered"
    save_json(os.path.abspath(out + ".json"), ads)
    with open(out + ".csv", "w", encoding="utf-8-sig", newline="") as csv_file:
        cols = ["bucket", "reasons", "price", "min_fiat", "max_fiat", "advertiser", "pay_methods",
                "payments", "max_payments", "third_party_payers", "destination", "receipts",
                "seller_account", "stated_rate", "demands_on_seller", "evidence", "description",
                "seller_flag", "adv_no", "url"]
        writer = csv.DictWriter(csv_file, fieldnames=cols)
        writer.writeheader()
        for ad in ads:
            fields = ad["filter"] or {}
            writer.writerow({
                **{column: ad.get(column) for column in cols},
                "reasons": "; ".join(ad["reasons"]),
                "pay_methods": "; ".join(ad["pay_methods"]),
                **{column: fields.get(column) for column in ("payments", "max_payments", "third_party_payers", "destination",
                                         "receipts", "seller_account", "stated_rate")},
                "demands_on_seller": "; ".join(fields.get("demands_on_seller") or []),
                "evidence": " | ".join(f"{key[:-9]}: {value}" for key, value in fields.items() if key.endswith("_evidence") and value),
            })

    agree = disagree = 0
    for bucket in BUCKETS:
        group = [ad for ad in ads if ad["bucket"] == bucket]
        print(f"\n##### {bucket.upper()} ({len(group)})")
        for ad in group:
            label = labels.get(ad["advertiser"])
            mark = ""
            if label:
                ok = (label["verdict"] == "reject") == (bucket == "reject")
                agree += ok
                disagree += not ok
                mark = f"  [your label: {label['verdict']}{'' if ok else ' -- DISAGREES'}]"
            flag = f"  [!!! {ad['seller_flag']}]" if ad.get("seller_flag") else ""
            head = f"{ad['price']} | {ad['min_fiat']}-{ad['max_fiat']} | {ad['advertiser']} | {', '.join(ad['pay_methods'])}{mark}{flag}"
            if bucket == "reject" and args.show != "all":
                notes = (ad["filter"] or {}).get("verifier") or []
                print(f"- {head}\n    why: {'; '.join(ad['reasons'])}" + (f"\n    verifier: {'; '.join(notes)}" if notes else ""))
                continue
            if args.show == "none":
                print(f"- {head}  {'; '.join(ad['reasons'])}")
                continue
            fields = ad["filter"] or {}
            print(f"\n=== {head}")
            if ad["reasons"]:
                print(f"why: {'; '.join(ad['reasons'])}")
            print(f"fields: payments={fields.get('payments')} max={fields.get('max_payments')} third_party={fields.get('third_party_payers')} "
                  f"dest={fields.get('destination')} receipts={fields.get('receipts')} account={fields.get('seller_account')} "
                  f"rate={fields.get('stated_rate')} demands={fields.get('demands_on_seller')}")
            for note in fields.get("verifier") or []:
                print(f"  verifier: {note}")
            for key, value in fields.items():
                if key.endswith("_evidence") and value:
                    print(f"  {key[:-9]}: «{value}»")
            print("--- description:\n" + (ad.get("description") or "(none)"))
    if agree + disagree:
        print(f"\nlabels: {agree} agree, {disagree} disagree (labels.json)")
    print(f"\nwritten: {out}.json / {out}.csv", file=sys.stderr)


if __name__ == "__main__":
    main()
