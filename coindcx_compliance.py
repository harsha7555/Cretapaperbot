"""
coindcx_compliance.py - CoinDCX Options Fee, Refund & Compliance Validator (INR)
Matches the exact function signature imported by CRETA_bot.py v6.

Key CoinDCX Options Rules (as published on coindcx.com/fees & support docs):
  - Maker / Taker fee: 0.01% of notional value (Qty x Index Price), + 18% GST
  - Fee cap (incl. GST): 4% of premium traded value
  - Daily fee refund: Up to ₹15,000/day while cumulative notional volume < $1,000,000 USDT
  - Delivery fee: BTC/ETH 0.0127%, SOL 0.0169% (capped at 12.5% of premium incl. GST);
                  Daily expiry options incur no delivery fee
"""

MAKER_TAKER_FEE_RATE = 0.0001       # 0.01% of notional value
GST_RATE = 0.18                     # 18% GST on trading fees
PREMIUM_FEE_CAP_PCT = 0.04          # 4% max of premium traded value (incl. GST)
REFUND_VOLUME_LIMIT_USDT = 1_000_000.0
DAILY_REFUND_CAP_INR = 15_000.0


def validate_coindcx_trade(
    asset: str,
    direction: str,
    alloc_inr: float,
    qty: float,
    index_price_inr: float,
    est_premium_inr: float,
    remaining_capital_inr: float,
    usd_inr_rate: float = 92.37,
    is_daily_expiry: bool = True,
    lifetime_notional_usdt: float = 0.0,
    daily_refunded_inr: float = 0.0,
    kyc_bav_verified: bool = True,
    is_live_api: bool = False,
    ip_bound_confirmed: bool = False,
) -> tuple[bool, str, dict]:
    """
    Validates capital, live API IP-binding guardrails, CoinDCX options fees + 18% GST,
    4% premium cap, and daily refund eligibility (up to 1M USDT volume / ₹15,000 daily).
    """
    if alloc_inr <= 0 or qty <= 0:
        return False, "Invalid allocation or quantity.", {}

    if alloc_inr > remaining_capital_inr:
        return False, f"Allocation ₹{alloc_inr:,.2f} exceeds remaining capital ₹{remaining_capital_inr:,.2f}.", {}

    if is_live_api:
        if not kyc_bav_verified:
            return False, "Blocked: KYC & BAV verification required for live CoinDCX trading.", {}
        if not ip_bound_confirmed:
            return False, "Blocked: Confirm static IP binding (IP_BOUND_CONFIRMED=true) for live API.", {}

    notional_inr = qty * index_price_inr
    notional_usdt = notional_inr / max(usd_inr_rate, 1.0)
    premium_value_inr = qty * est_premium_inr

    raw_fee_with_gst = notional_inr * MAKER_TAKER_FEE_RATE * (1.0 + GST_RATE)
    cap_fee_inr = premium_value_inr * PREMIUM_FEE_CAP_PCT if premium_value_inr > 0 else raw_fee_with_gst
    upfront_fee_inr = round(min(raw_fee_with_gst, cap_fee_inr), 2)

    if lifetime_notional_usdt < REFUND_VOLUME_LIMIT_USDT:
        remaining_daily_refund = max(0.0, DAILY_REFUND_CAP_INR - daily_refunded_inr)
        expected_refund_inr = round(min(upfront_fee_inr, remaining_daily_refund), 2)
    else:
        expected_refund_inr = 0.0

    net_fee_inr = round(upfront_fee_inr - expected_refund_inr, 2)
    delivery_note = "No delivery fee (Daily Expiry)" if is_daily_expiry else "Delivery fee applies if ITM at expiry"

    fee_info = {
        "notional_inr": round(notional_inr, 2),
        "notional_usdt": round(notional_usdt, 2),
        "upfront_fee_inr": upfront_fee_inr,
        "expected_refund_inr": expected_refund_inr,
        "net_fee_inr": net_fee_inr,
        "delivery_note": delivery_note,
    }
    return True, "OK", fee_info
