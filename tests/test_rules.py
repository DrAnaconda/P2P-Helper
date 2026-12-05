#!/usr/bin/env python3
"""Offline tests for p2p_filter: rules on hand-filled fields + verifier with a scripted fake
model. Never calls a real model (P2P_OLLAMA is pointed at a dead port before import).
Each case is a hand-checked verdict; a failing case means a rule drifted from the spec in
p2p_filter's docstring."""
import os
import sys

os.environ["P2P_OLLAMA"] = "http://127.0.0.1:9"
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # repo root: p2p_filter, service
import p2p_filter  # noqa: E402

BASE = dict(payments="unclear", max_payments=None, third_party_payers="not_specified", destination="unspecified",
            receipts="unknown", demands_on_seller=[], seller_account="unknown", stated_rate=None)


def make_fields(**overrides):
    return {**BASE, **overrides}


CASES = [  # (name, fields, price, expected bucket, why)
    ("gold g33", make_fields(payments="several", max_payments=3, third_party_payers="yes", destination="card",
                          receipts="on_request"), "47.65", "pass", "small stated count + receipts"),
    ("gold g24", make_fields(payments="probably_single", third_party_payers="yes", destination="card",
                   receipts="on_request"), "47.41", "review", "usually one payment: worth a look"),
    ("gold g25", make_fields(third_party_payers="yes", destination="card", receipts="yes"), "46.71", "review",
     "third party + receipts: to be analyzed"),
    ("gold g26", make_fields(third_party_payers="no", destination="card", receipts="yes"), "46.50", "review",
     "own card + receipt: to be analyzed"),
    ("gold g27", make_fields(payments="probably_single", third_party_payers="yes", destination="iban"), "46.41", "review",
     "'Зазвичай це 1 платіж': to be analyzed"),
    ("gold g43", make_fields(third_party_payers="yes", seller_account="business_required", destination="iban"), "48.00",
     "business", "business account: separate group"),
    ("gold g44", make_fields(payments="many", seller_account="business_required", destination="iban"), "47.77",
     "business", "business account: separate group"),
    ("BaitSeller", make_fields(payments="several", max_payments=3, third_party_payers="yes", destination="card",
                      receipts="no", stated_rate=46.0), "48.80", "reject", "bait price"),
    ("BaitSeller (rate only in quote)", make_fields(payments="unclear", third_party_payers="yes", receipts="yes",
                      stated_rate_evidence="Курс ордера 46. Увага курс ордера 46"), "48.80", "reject",
     "bait rate found in the model's own quote"),
    ("quote with no rate-like number", make_fields(payments="single", third_party_payers="no",
                                          stated_rate_evidence="оплата до 15 хвилин, від 2500 грн"), "47.0", "pass",
     "minutes / amounts in the quote are not a rate"),
    ("many, no count", make_fields(payments="many", third_party_payers="yes", receipts="no",
                    demands_on_seller=["report each amount"]), "49.15", "reject", "split with no count + third party"),
    ("QR top-up", make_fields(payments="many", third_party_payers="yes", destination="other"), "49.16", "reject",
     "QR top-up: filter out"),
    ("gold g05", make_fields(payments="many", third_party_payers="yes", destination="other", receipts="no"), "49.14",
     "reject", "envelope destination"),
    ("gold g23", make_fields(destination="card", receipts="no", demands_on_seller=["first person only"]), "49.13",
     "review", "not enough stated"),
    ("gold g06", make_fields(payments="many", third_party_payers="yes", receipts="no"), "49.11", "reject",
     "several payments, no number"),
    ("bounded 20", make_fields(payments="several", max_payments=20, third_party_payers="yes", destination="card"), "48.6",
     "reject", "up to 10 only"),
    ("v12: several, no number given", make_fields(payments="several", third_party_payers="yes", destination="card",
                                        receipts="on_request"), "48.6", "pass", "v12: the model says only <=10"),
    ("v12: over_10", make_fields(payments="over_10", third_party_payers="no", destination="card"), "48.6", "reject",
     "v12: a stated count above 10"),
    ("third party, no count, no receipts", make_fields(third_party_payers="yes", destination="card", receipts="no"), "49.0",
     "reject", "3rd party only with a stated count"),
    ("single, own card", make_fields(payments="single", third_party_payers="no", destination="card"), "47.0", "pass",
     "single = perfect"),
    ("rate equals price", make_fields(payments="single", third_party_payers="no", stated_rate=47.0), "47.00", "pass",
     "a stated rate equal to the listed one is not bait"),
]


def test_rules():
    bad = 0
    for name, fields, price, want, why in CASES:
        got, reasons = p2p_filter.apply_rules(fields, price)
        ok = got == want
        bad += not ok
        print(f"{'ok  ' if ok else 'FAIL'} {name:34} -> {got:8} (want {want:8}) {why} | {'; '.join(reasons)}")
    return bad


def test_verifier():
    """Scripted fake model: answers per question text, records which questions were asked."""
    asked = []

    def fake(script):
        def ask(prompt, schema):
            for key, ans in script.items():
                if key in prompt:
                    asked.append(key)
                    return {"quote": "q", "answer": ans}
            if "additional fee" in prompt:  # v11 question, asked of every ad; default: no fee
                asked.append("additional fee")
                return {"quote": "", "answer": "no"}
            raise AssertionError("unexpected question: " + prompt[:120])
        return ask

    bad = 0

    def check(label, cond):
        nonlocal bad
        bad += not cond
        print(f"{'ok  ' if cond else 'FAIL'} verifier: {label}")

    # 'single' rejected by verifier but 'usually' confirmed -> usually_single
    p2p_filter.ask = fake({"ONE single": "no", "NORMALLY": "yes", "special mechanism": "no", "people other": "no"})
    fields = p2p_filter.verify("text 1", make_fields(payments="single", destination="card", third_party_payers="no"))
    check("single not confirmed -> probably_single", fields["payments"] == "probably_single")
    check("fee asked when the extraction said no", "additional fee" in asked and fields.get("fee") != "yes")
    p2p_filter.ask = fake({"ONE single": "yes", "special mechanism": "no", "people other": "no", "additional fee": "yes"})
    fields = p2p_filter.verify("Податок чотири відсотка", make_fields(payments="single", destination="card", third_party_payers="no", fee="no"))
    check("missed fee caught by the verifier -> yes", fields["fee"] == "yes" and p2p_filter.apply_rules(fields, "48")[0] == "review")
    # receipts claimed but not confirmed -> unknown, so third party + no count is rejected again
    p2p_filter.ask = fake({"special mechanism": "no", "payment receipt": "no"})
    fields = p2p_filter.verify("text", make_fields(third_party_payers="yes", receipts="yes"))
    check("unconfirmed receipts -> unknown", fields["receipts"] == "unknown")
    check("  ...and then rejected", p2p_filter.apply_rules(fields, "49")[0] == "reject")
    # v8: destination is checked both ways
    p2p_filter.ask = fake({"special mechanism": "no", "people other": "no"})
    fields = p2p_filter.verify("text", make_fields(destination="other", destination_evidence="на рахунок співпраці", third_party_payers="no"))
    check("unconfirmed 'other' destination -> unspecified", fields["destination"] == "unspecified")
    p2p_filter.ask = fake({"special mechanism": "yes", "people other": "no"})
    fields = p2p_filter.verify("text", make_fields(destination="other", third_party_payers="no"))
    check("confirmed 'other' stays other", fields["destination"] == "other")
    fields = p2p_filter.verify("text", make_fields(destination="card", third_party_payers="no"))
    check("card that the verifier calls a workaround -> other", fields["destination"] == "other")
    # v9: "many" is checked too
    p2p_filter.ask = fake({"split into several": "no", "special mechanism": "no", "people other": "no"})
    fields = p2p_filter.verify("text", make_fields(payments="many", payments_evidence="q", third_party_payers="no"))
    check("unconfirmed 'many' -> unclear", fields["payments"] == "unclear")
    p2p_filter.ask = fake({"split into several": "yes", "special mechanism": "no", "people other": "no"})
    fields = p2p_filter.verify("text", make_fields(payments="many", third_party_payers="no"))
    check("confirmed 'many' stays many", fields["payments"] == "many")
    # v12: "several" = at most 10, no exact number. v13: a failed bound asks only "over 10?";
    # with neither, more than one transfer and no usable count is "many", without a split question.
    base = {"special mechanism": "no", "people other": "no"}
    p2p_filter.ask = fake(dict(base, **{"at most 10": "yes"}))
    fields = p2p_filter.verify("2-3 платежі", make_fields(payments="several", third_party_payers="no"))
    check("confirmed 'at most 10' stays several", fields["payments"] == "several")
    p2p_filter.ask = fake(dict(base, **{"at most 10": "no", "MORE than 10": "yes"}))
    fields = p2p_filter.verify("від 5 до 20", make_fields(payments="several", third_party_payers="no"))
    check("«від 5 до 20» -> over_10 -> reject", fields["payments"] == "over_10" and p2p_filter.apply_rules(fields, "48")[0] == "reject")
    p2p_filter.ask = fake(dict(base, **{"LARGEST number stated is at most 10": "no", "MORE than 10": "no"}))
    asked.clear()
    fields = p2p_filter.verify("кількома платежами через ліміти", make_fields(payments="several", payments_evidence="кількома платежами", third_party_payers="no"))
    check("«кількома» with no number -> many", fields["payments"] == "many")
    check("  ...without asking the split question", "split into several" not in asked)
    fields = p2p_filter.verify("text", make_fields(payments="several", payments_evidence="", third_party_payers="no"))
    check("unconfirmed 'several' with no quote -> unclear, not many", fields["payments"] == "unclear")
    p2p_filter.ask = fake(dict(base, **{"MORE than 10": "no"}))
    fields = p2p_filter.verify("text", make_fields(payments="over_10", payments_evidence="q", third_party_payers="no"))
    check("unconfirmed over_10 -> unclear", fields["payments"] == "unclear")
    # v10: each demand is asked alone; the advertiser's own «always online» is dropped
    p2p_filter.ask = fake({"Завжди онлайн": "no", "власник": "yes", "special mechanism": "no", "people other": "no"})
    fields = p2p_filter.verify("text", make_fields(payments="unclear", demands_on_seller=["Завжди онлайн", "власник картки = власник акаунта"],
                            demands_evidence="q"))
    check("self-statement dropped, real demand kept", fields["demands_on_seller"] == ["власник картки = власник акаунта"])
    # stated_rate not present in the text -> dropped
    p2p_filter.ask = fake({"special mechanism": "no", "people other": "no"})
    fields = p2p_filter.verify("курс 46,5 грн", make_fields(third_party_payers="no", stated_rate=47.0))
    check("invented rate dropped", fields["stated_rate"] is None)
    fields = p2p_filter.verify("Курс ордера 46,5 грн", make_fields(third_party_payers="no", stated_rate=46.5))
    check("real rate (comma decimal) kept", fields["stated_rate"] == 46.5)
    return bad


def test_sellers():
    bad = 0

    def check(label, cond):
        nonlocal bad
        bad += not cond
        print(f"{'ok  ' if cond else 'FAIL'} sellers: {label}")

    sellers = {}
    ad = {"advertiser_id": "uid1", "advertiser": "BaitSeller", "adv_no": "A1", "price": "48.80"}
    check("unknown seller: no flag", p2p_filter.seller_flag(ad, sellers) is None)
    check("first case recorded", p2p_filter.remember_case(sellers, ad, "BAIT: x", "q") is True)
    check("same case twice is not duplicated", p2p_filter.remember_case(sellers, ad, "BAIT: x", "q") is False)
    check("auto status is 'flagged'", sellers["uid1"]["status"] == "flagged")
    other_ad = {"advertiser_id": "uid1", "advertiser": "BaitSeller-NEW", "adv_no": "A2", "price": "47"}
    check("other ad of flagged seller carries the flag", (p2p_filter.seller_flag(other_ad, sellers) or "").startswith("HEAVY FLAG"))
    check("...but is NOT rejected (tracking only)", p2p_filter.blocked_reason(other_ad, sellers) is None)
    p2p_filter.remember_case(sellers, other_ad, "BAIT: y")
    check("nick change tracked", sellers["uid1"]["nicks"] == ["BaitSeller", "BaitSeller-NEW"])
    sellers["uid1"]["status"] = "blocked"  # only ever set by hand
    check("hand-set 'blocked' rejects every ad", (p2p_filter.blocked_reason(other_ad, sellers) or "").startswith("blocked seller"))
    p2p_filter.remember_case(sellers, other_ad, "BAIT: z")
    check("a new case never downgrades 'blocked'", sellers["uid1"]["status"] == "blocked")
    # v10 (several, own account): "many" alone is review; with third-party payers it is reject
    base = {"payments": "many", "max_payments": None, "third_party_payers": "no", "destination": "card",
            "receipts": "unknown", "demands_on_seller": [], "seller_account": "personal", "stated_rate": None}
    check("many alone -> review", p2p_filter.apply_rules(base, "47.2")[0] == "review")
    check("many + third party -> reject", p2p_filter.apply_rules(dict(base, third_party_payers="yes"), "47.2")[0] == "reject")
    check("many + demands, nothing given -> reject",
          p2p_filter.apply_rules(dict(base, demands_on_seller=["card owner = account owner"]), "47.2")[0] == "reject")
    # auto-reply: appended unless it copies the description
    check("copied auto-reply not appended", p2p_filter.model_text("Оплата одним платежем на карту", "Оплата одним платежем на карту!") ==
          "Оплата одним платежем на карту")
    check("own auto-reply appended", p2p_filter.AUTO_REPLY_HEADER in p2p_filter.model_text("Оплата одним платежем", "Чекаю квитанцію в чаті"))
    return bad


def test_disguise_fee():
    """Disguised text and an extra fee are review, not pass (or reject)."""
    bad = 0

    def check(label, cond):
        nonlocal bad
        bad += not cond
        print(f"{'ok  ' if cond else 'FAIL'} disguise/fee: {label}")

    disguise = p2p_filter.disguise_reasons
    cheat = ("Привіт!\nУважнo читaйтe yмoви!!!\n🅺0МlClЯ 6aнкy 5️⃣ 🅑lДС0TKlB!\n"
             "Кошти ч.и.с.т.е.н.ь.к.і\nКвитанцію надаю!")
    reasons = disguise(cheat)
    check("real disguised ad: hard + soft both reported", len(reasons) == 2 and "Уважнo" in reasons[0] and "letter.by.letter" in reasons[1])
    check("homoglyph alone -> a reason", len(disguise("Уважнo читайте")) == 1)
    check("digit-for-letter alone («6анк») -> a reason", len(disguise("на будь який 6анк")) == 1)
    check("one soft trick alone -> nothing (small tax)", disguise("Кошти ч.и.с.т.і, швидко") == [])
    check("keycap numbering alone -> nothing", disguise("1️⃣ Оплата одним платежем 2️⃣ Квитанція") == [])
    check("boxed + letter.by.letter -> a reason", len(disguise("🅑 Кошти ч.и.с.т.і")) == 1)
    legit = ("Оплата на Monobank, ПриватБанк, Приват24, А-Банк. P2P USDT. 1000грн мінімум, 5хв, 2-3 платежі, "
             "3платежі максимум, ФОП не турбувати, monoбанк, 24/7 🇺🇦 ✅ 💎 Т.О.В")
    check("ordinary ad text -> nothing: " + repr(disguise(legit)), disguise(legit) == [])
    check("«Р2P» with a Cyrillic Р -> nothing", disguise("Р2P торгівля") == [])
    check("live disguises: к0нверт, банkу, konvеrt, Qар", all(disguise(sample) for sample in ("к0нверт", "на банkу", "konvеrt", "Qар код")))
    check("empty text -> nothing", disguise(None) == [] and disguise("") == [])
    base = {"payments": "single", "max_payments": None, "third_party_payers": "yes", "destination": "card",
            "receipts": "unknown", "demands_on_seller": [], "seller_account": "personal", "stated_rate": None}
    check("fields read before v11 (no fee) -> pass", p2p_filter.apply_rules(base, "48.31")[0] == "pass")
    bucket, why = p2p_filter.apply_rules(dict(base, fee="yes", fee_evidence="Податок чотири відсотка"), "48.31")
    check("fee yes -> review with the quote", bucket == "review" and "чотири" in why[0])
    check("fee unclear -> review", p2p_filter.apply_rules(dict(base, fee="unclear"), "48.31")[0] == "review")
    check("fee no -> pass", p2p_filter.apply_rules(dict(base, fee="no"), "48.31")[0] == "pass")
    check("disguised text pulls a pass down to review", p2p_filter.apply_rules(base, "48.31", "Уважнo читaйтe")[0] == "review")
    check("...but never lifts a reject", p2p_filter.apply_rules(dict(base, destination="other"), "48.31", "Уважнo")[0] == "reject")
    check("fee is a model field and a filter", "fee" in p2p_filter.EXTRACT_SCHEMA["required"])
    check("v12: no exact count asked", "max_payments" not in p2p_filter.EXTRACT_SCHEMA["properties"]
          and "over_10" in p2p_filter.EXTRACT_SCHEMA["properties"]["payments"]["enum"])
    return bad



def test_emoji():
    """Workaround emoji are spelled out for the model; contact emoji and plain text are untouched."""
    bad = 0

    def check(label, cond):
        nonlocal bad
        bad += not cond
        print(f"{'ok  ' if cond else 'FAIL'} emoji: {label}")

    text = p2p_filter.model_text
    check("envelope + jar instead of words", text("✅️ ✉️ Privat24\n✅️ 🫙 Monobank") == "✅️ ✉️(конверт) Privat24\n✅️ 🫙(банка) Monobank")
    check("💌 next to the word is spelled out too", "💌(конверт)" in text("на конверт💌 або картку"))
    check("📩 inside a word counts", text("к📩нв") == "к📩(конверт)нв")
    check("📩 as a contact bullet does not", text("📩 Для зв’язку") == "📩 Для зв’язку" and text("Контакт — nick 📩") == "Контакт — nick 📩"
          and text("Контакт📩: nick") == "Контакт📩: nick")
    check("📨 is left alone", text("Контакти в чаті 📨") == "Контакти в чаті 📨")
    check("text without them is unchanged (cache keys stay)", text("одним платежем 💳") == "одним платежем 💳")
    check("auto-reply is spelled out as well", "🫙(банка)" in text("опис", "оплата на 🫙"))
    return bad


if __name__ == "__main__":
    failed = test_rules() + test_verifier() + test_sellers() + test_disguise_fee() + test_emoji()
    print("\nALL OK" if failed == 0 else f"\n{failed} FAILED")
    sys.exit(1 if failed else 0)
