"""Binance P2P client for the service: one shared rate limiter for every call, 429/418 aware.

Endpoints (public, no key; measured limits in docs/rate-limits.md):
  search   POST /bapi/c2c/v2/friendly/c2c/adv/search            20 rows/page, remarks ALWAYS null
  profile  GET  /bapi/c2c/v2/friendly/c2c/user/profile-and-ads-list?userNo=
           -> userDetailVo (stats) + buyList/sellList WITH remarks (checked 2026-11-21).
  detail   GET  /bapi/c2c/v2/public/c2c/adv/detail?advNo=         fallback only

Why profile instead of detail for the text: one profile call returns every ad of that seller with
its description AND the seller's stats the card shows (1109 ads / 849 sellers on 2026-11-20), and
it is the same call that polls a promoted seller directly.

Side: the user sells the asset (P2P_ASSET, USDT) for fiat (P2P_FIAT, UAH). Search tradeType SELL (taker view) returns ads whose own
tradeType is BUY (advertiser buys), which in a profile are the `buyList`.
"""
import threading
import time

import requests

BASE = "https://p2p.binance.com"
SEARCH = BASE + "/bapi/c2c/v2/friendly/c2c/adv/search"
DETAIL = BASE + "/bapi/c2c/v2/public/c2c/adv/detail"
PROFILE = BASE + "/bapi/c2c/v2/friendly/c2c/user/profile-and-ads-list"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130 Safari/537.36",
    "Content-Type": "application/json",
    "Accept": "application/json",
}
PAGE_ROWS = 20
MAX_RPS = 8.0  # hard cap below the measured ~11 req/s search ceiling, whatever the UI asks for


class Banned(Exception):
    """HTTP 418 = IP ban. The engine disarms; never retry through it."""


class Throttled(Exception):
    pass


class Client:
    def __init__(self, rps=2.0):
        self.s = requests.Session()
        self.lock = threading.Lock()
        self.next_at = 0.0
        self.rps = rps
        self.cooldown_until = 0.0  # after a 429 every caller waits, not just the one that hit it
        self.slow_until = 0.0      # ... and then runs at half speed for a while
        self.n_requests = 0
        self.n_429 = 0
        self.recent = []           # request timestamps, for the measured rate in the status bar

    def effective_rps(self):
        rate = min(max(self.rps, 0.05), MAX_RPS)
        return rate / 2 if time.time() < self.slow_until else rate

    def _slot(self):
        with self.lock:
            now = time.time()
            start = max(now, self.next_at, self.cooldown_until)
            self.next_at = start + 1.0 / self.effective_rps()
        if start > now:
            time.sleep(start - now)

    def measured_rps(self, window=30.0):
        now = time.time()
        with self.lock:
            self.recent = [stamp for stamp in self.recent if now - stamp < window]
            return len(self.recent) / window

    def _call(self, method, url, **request_args):
        self._slot()
        with self.lock:
            self.n_requests += 1
            self.recent.append(time.time())
        response = self.s.request(method, url, headers=HEADERS, timeout=20, **request_args)
        if response.status_code == 418:
            raise Banned("HTTP 418 from Binance (IP ban)")
        if response.status_code == 429:
            with self.lock:
                self.n_429 += 1
                self.cooldown_until = time.time() + 60
                self.slow_until = time.time() + 600
            raise Throttled("HTTP 429, all Binance calls paused 60 s, then half speed for 10 min")
        response.raise_for_status()
        body = response.json()
        if body.get("code") != "000000":
            raise RuntimeError(f"API code={body.get('code')} msg={body.get('message')}")
        return body

    def search_page(self, page, fiat, asset, side="SELL"):
        body = self._call("POST", SEARCH, json={
            "asset": asset, "fiat": fiat, "tradeType": side, "page": page, "rows": PAGE_ROWS,
            "payTypes": [], "publisherType": None})
        return body.get("data") or [], body.get("total") or 0

    def profile(self, user_no):
        return self._call("GET", PROFILE, params={"userNo": user_no}).get("data") or {}

    def detail(self, adv_no):
        return self._call("GET", DETAIL, params={"advNo": adv_no}).get("data") or {}


def ms_iso(millis):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(millis / 1000)) if millis else None


def flatten(adv, user, text_src=None):
    """One ad as the card and the filter see it. `adv` = search row's adv or a profile list item,
    `user` = search row's advertiser or profile userDetailVo; `text_src` = the ad dict that
    carries remarks (profile list item or detail), None while the text is not fetched yet."""
    text_fields = text_src or {}
    uid = user.get("userNo")
    return {
        "adv_no": adv["advNo"],
        "asset": adv.get("asset"),
        "fiat": adv.get("fiatUnit"),
        "price": adv.get("price"),
        "available": adv.get("tradableQuantity") or adv.get("surplusAmount"),
        "min_fiat": adv.get("minSingleTransAmount"),
        "max_fiat": adv.get("dynamicMaxSingleTransAmount") or adv.get("maxSingleTransAmount"),
        "pay_methods": [method.get("tradeMethodName") or method.get("identifier") for method in adv.get("tradeMethods") or []],
        "pay_time_limit_min": adv.get("payTimeLimit"),
        "is_safe_payment": adv.get("isSafePayment"),
        "taker_additional_kyc": adv.get("takerAdditionalKycRequired"),
        "advertiser": user.get("nickName"),
        "advertiser_id": uid,
        "user_type": user.get("userType"),
        "user_grade": user.get("userGrade"),
        "month_orders": user.get("monthOrderCount"),
        "month_finish_rate": user.get("monthFinishRate"),
        "positive_rate": user.get("positiveRate"),
        "url": f"{BASE}/en/advertiserDetail?advertiserNo={uid}",
        # text part: only when fetched
        "description": (text_fields.get("remarks") or "").strip() if text_src is not None else None,
        "auto_reply": text_fields.get("autoReplyMsg"),
        "buyer_reg_days_min": text_fields.get("buyerRegDaysLimit"),
        "buyer_kyc_required": text_fields.get("buyerKycLimit"),
        "tags": [tag.get("tagNameContent") for tag in (text_fields.get("adTradeInstructionTagInfoRets") or [])],
        "created": ms_iso(text_fields.get("createTime")),
        "updated": ms_iso(text_fields.get("advUpdateTime")),
    }


def seller_stats(profile):
    """The card's seller block, from a profile response. Times from Binance are in seconds."""
    user = profile.get("userDetailVo") or {}
    stats = user.get("userStatsRet") or {}
    return {
        "nick": user.get("nickName"),
        "user_grade": user.get("userGrade"),
        "kyc_status": user.get("kycStatus"),
        "kyc_type": user.get("kycType"),
        "email_verified": user.get("emailVerified"),
        "mobile_bound": user.get("bindMobile"),
        "register_days": stats.get("registerDays"),
        "first_order_days": stats.get("firstOrderDays"),
        "orders_30d": stats.get("completedOrderNumOfLatest30day"),
        "buy_orders_30d": stats.get("completedBuyOrderNumOfLatest30day"),
        "sell_orders_30d": stats.get("completedSellOrderNumOfLatest30day"),
        "finish_rate_30d": stats.get("finishRateLatest30day"),
        "avg_release_s_30d": stats.get("avgReleaseTimeOfLatest30day"),
        "avg_pay_s_30d": stats.get("avgPayTimeOfLatest30day"),
        "orders_total": stats.get("completedOrderNum"),
        "buy_orders_total": stats.get("completedBuyOrderNum"),
        "sell_orders_total": stats.get("completedSellOrderNum"),
        "counterparties": stats.get("counterpartyCount"),
        "last_active": ms_iso(user.get("lastActiveTime")),
        "merchant_group": user.get("merchantGroupMember"),
        "company_account": user.get("isCompanyAccount"),
        "company_name": user.get("companyAccountName"),
        "other_ads": len(profile.get("buyList") or []) + len(profile.get("sellList") or []),
    }
