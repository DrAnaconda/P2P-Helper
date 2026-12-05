# Rules

The model fills a fixed schema (`EXTRACT_SCHEMA` in `p2p_filter.py`), each field with the
sentence it came from. These rules run on the fields only, never on words, in
`p2p_filter.apply_rules`. `tests/test_rules.py` pins every one of them.

The guiding choice: **doubt goes to review.** A wrong review costs a look; a wrong reject hides a
good ad; a wrong pass hides a bad one. So anything the model could not establish becomes review.

## Order

1. Collect every reject reason and every review reason.
2. Business account required → **business**, whatever else fired (the other reasons are shown
   as notes).
3. Any reject reason → **reject**.
4. Any review reason → **review**.
5. Nothing → **pass**.

## Reject

| Rule | Fields |
|---|---|
| Money arrives through an envelope, QR code, top-up, jar or similar | `destination = other` |
| More than `MAX_PAYMENTS` (10) payments | `payments = over_10` |
| Third-party payers, and no payment count stated, and no receipts | `third_party_payers = yes`, `payments = unclear` |
| Third-party payers, split into an unstated number of payments | `third_party_payers = yes`, `payments = many` |
| Demands on the seller, and nothing given back (no receipts, no promise of one or few payments) | `demands_on_seller`, count stated |
| Bait rate: the text names an execution rate different from the listed price | `stated_rate` vs price |

A bait-rate ad also flags its seller. The flag is tracking only: it is shown on the seller's
other ads and never changes their group.

## Review

| Rule | Fields |
|---|---|
| Split payments, count not stated (own account, card or IBAN) | `payments = many` |
| "Usually one payment, sometimes more" | `payments = probably_single` |
| Payment count not stated | `payments = unclear` |
| Third-party payers with no count, but receipts given | `third_party_payers = yes`, `receipts` |
| Third-party payers not stated either way | `third_party_payers = not_specified` |
| Demands on the seller, nothing given, count not stated | `UNSTATED_COUNT_IS_NOTHING = False` |
| The seller is asked for an extra fee, or a fee is mentioned and it is unclear who pays | `fee` |
| Disguised text (see below) | raw text |

## Pass

One payment, or a stated count of at most 10, to the seller's own card or IBAN (or no
destination named), with no rule above firing. Who pays must be stated either way; third-party
payers pass only together with such a stated count.

## The verifier

Before the rules run, the model is asked narrow yes/no questions about its own answers
(`verify`). They work in two directions:

- **Favourable answers are only made worse.** One payment, a count of at most 10, receipts given,
  no third party, no fee: each is asked again, and an unconfirmed one becomes "unclear" or a less
  favourable answer the model does confirm. For example, "several" whose count cannot be
  confirmed as at most 10 becomes "over 10" if a larger count is stated, and "many" if none is
  (more than one transfer with no usable count). This direction can reject an ad.
- **Some harsh answers are re-checked too**, because a wrong one hides a good ad: destination
  "other" (envelope, jar, QR), payments "many" or "over 10", and each demand on the seller. An
  unconfirmed one falls back to "unspecified" / "unclear", or the demand is dropped. This
  direction can lift an ad from reject to review, or to pass when nothing else fires.

The verifier never produces a favourable answer the extraction did not give; the most it does in
the second direction is return to the neutral "not stated".

## Disguised text

Plain Python on the raw text, never asked of the model (`disguise_reasons`). Latin letters or
digits inside Cyrillic words (`банkу`) move the ad to review on their own. Boxed or keycap
letters and `l.e.t.t.e.r` spacing also appear in honest ads, so each counts one point and only
two together move the ad.

## Workaround emoji

Some ads write the workaround as an emoji only («✅️ ✉️ Privat24», «✅️ 🫙 Monobank»), so neither a
keyword filter nor the model sees the word. Before the model reads a text, `spell_out_emoji` adds
the word next to the emoji: ✉️ 💌 → конверт, 🫙 → банка. 📩 is spelled out only inside a word
(«к📩нв»): on its own it is often a contact bullet («📩 Для зв'язку»), and spelled out there it
made the model see an envelope that was not one. Text without these emoji is passed unchanged,
so only those ads are read again.

## Not used

Advertiser stats (completion rate, average pay time, deposit) never change a group: they can be
gamed and say little about what a given ad asks for.
