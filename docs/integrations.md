# Integrations

`/integrations`, linked from the page header. Every new PASS / REVIEW card that passes your
filters is posted to each enabled target. A target is plain config:

- URL and method;
- headers;
- a JSON body template, where `{{path|filter}}` fills in card values. A string that is a lone
  placeholder keeps its type (a number stays a number). The page lists every variable and
  previews the body on the top card.
- Filters: `upper lower trunc:N join:SEP json default:X fixed:N date`.

Sends happen once per ad, text and group, and only while armed. A price change alone sends
nothing. Turning a target on marks the cards already showing as baseline instead of flooding
them; Test sends one on demand. A 5xx or a network error is retried with backoff; a 4xx other
than 429 is not.

## Secrets

Keys go in `{{secret.NAME}}`, resolved in this order: env `P2P_SECRET_<NAME>`, then
`/data/secrets/<name>`, then a value set on the page. A secret is never returned by the API,
previews show it masked, and every secret value used in a send is masked out of the error text
before it is stored (a requests exception quotes the URL, so a token in the path would leak).

## Seeding

Targets can be created on the first start from `integrations.seed.json` (git-ignored: it holds a
real URL). `integrations.seed.example.json` shows the shape: one Telegram target, off until its key
is set.
