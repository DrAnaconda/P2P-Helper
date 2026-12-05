# Rate limits

Binance sends no rate-limit headers on these endpoints (CloudFront, no `x-mbx-used-weight`), so
the limits were measured with `tools/ratetest.py`, which stops at the first throttle. Measured
2026-11-20 from one home IP:

- search: ~11 req/s sustained is fine; ~20 req/s → HTTP 429 code `000003` after ~26 requests,
  lifted again in < 30 s.
- detail: no throttle seen up to ~127 req/s (not pushed further).
- profile (one seller's ads with their texts; the service's main call for texts): never
  measured. It runs under the same shared rate as the rest, which keeps it well below the
  search limit.

Binance escalates repeated 429s to 418, an IP ban of minutes to days. So:

- **Service:** every Binance call shares one rate (a target you set, capped at 8 req/s). A 429
  pauses everything for 60 s, then runs at half speed for 10 min. A 418 disarms the service.
- **CLI:** defaults stay far below the limits (2 workers, 0.25 s pause). A 429 waits 60 s before
  the retry; a 403 or 418 stops the run.
