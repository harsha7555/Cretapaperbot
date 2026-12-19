name: CRETA Bot v6 Paper Trade (INR - BTC/ETH/SOL)

on:
  schedule:
    - cron: "0 */6 * * *"   # 24/7 operation: chains ~6-hour bursts (350 min) every 6 hours
  workflow_dispatch:
    inputs:
      trade_start_date_ist:
        description: "Trade window START DATE in IST (YYYY-MM-DD, e.g. 2026-12-19; blank = all dates)"
        default: ""
        required: false
      trade_end_date_ist:
        description: "Trade window END DATE in IST (YYYY-MM-DD, e.g. 2026-12-25; blank = all dates)"
        default: ""
        required: false
      trade_start_ist:
        description: "Trade window START TIME in IST (HH:MM, e.g. 09:30; blank = 24/7)"
        default: ""
        required: false
      trade_end_ist:
        description: "Trade window END TIME in IST (HH:MM, e.g. 23:30; blank = 24/7)"
        default: ""
        required: false
      capital_inr:
        description: "Paper trading capital in INR"
        default: "100000"
        required: false
      min_hours_to_expiry:
        description: "Minimum hours left to option expiry (paper testing)"
        default: "4.0"
        required: false
      adx_min_trend:
        description: "Minimum ADX trend threshold (paper testing)"
        default: "15.0"
        required: false
      volume_spike_mult:
        description: "Minimum volume spike multiplier (paper testing)"
        default: "0.05"
        required: false
      max_spread_pct:
        description: "Max option bid-ask spread % (paper testing)"
        default: "1.5"
        required: false
      min_option_delta:
        description: "Minimum |Delta| for option selection (paper testing)"
        default: "0.35"
        required: false
      market_details_endpoint:
        description: "CoinDCX market details endpoint (/exchange/v1/markets_details or /exchange/v1/market_details)"
        default: "/exchange/v1/markets_details"
        required: false
      options_order_endpoint:
        description: "CoinDCX order create endpoint"
        default: "/exchange/v1/orders/create"
        required: false

permissions:
  contents: write

jobs:
  paper_trade:
    runs-on: ubuntu-latest
    timeout-minutes: 358
    steps:
      - name: Checkout code (main)
        uses: actions/checkout@v4

      - name: Restore state from dedicated state branch
        run: |
          git fetch origin state 2>/dev/null || true
          if git rev-parse --verify origin/state >/dev/null 2>&1; then
            git show origin/state:creta_state.json > creta_state.json 2>/dev/null || true
            git show origin/state:creta_auto_trades.csv > creta_auto_trades.csv 2>/dev/null || true
          fi

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Install dependencies
        run: |
          sudo apt-get update -qq && sudo apt-get install -y -qq fonts-dejavu-core
          pip install requests feedparser pandas numpy pillow

      - name: Run CRETA v6 Paper Trade (BTC/ETH/SOL, 350-min burst, 3m/5m/15m/1h)
        env:
          DRY_RUN: "true"
          IP_BOUND_CONFIRMED: "false"
          TELEGRAM_BOT_TOKEN: ${{ secrets.TELEGRAM_BOT_TOKEN }}
          TELEGRAM_CHAT_ID: ${{ secrets.TELEGRAM_CHAT_ID }}
          TELEGRAM_GROUP_ID: ${{ secrets.TELEGRAM_GROUP_ID }}
          TRADE_START_DATE_IST: ${{ github.event.inputs.trade_start_date_ist || vars.TRADE_START_DATE_IST || '' }}
          TRADE_END_DATE_IST: ${{ github.event.inputs.trade_end_date_ist || vars.TRADE_END_DATE_IST || '' }}
          TRADE_START_IST: ${{ github.event.inputs.trade_start_ist || vars.TRADE_START_IST || '' }}
          TRADE_END_IST: ${{ github.event.inputs.trade_end_ist || vars.TRADE_END_IST || '' }}
          CRETA_CAPITAL_INR: ${{ github.event.inputs.capital_inr || '100000' }}
          MIN_HOURS_TO_EXPIRY: ${{ github.event.inputs.min_hours_to_expiry || vars.MIN_HOURS_TO_EXPIRY || '4.0' }}
          ADX_MIN_TREND: ${{ github.event.inputs.adx_min_trend || vars.ADX_MIN_TREND || '15.0' }}
          VOLUME_SPIKE_MULT: ${{ github.event.inputs.volume_spike_mult || vars.VOLUME_SPIKE_MULT || '0.05' }}
          MAX_SPREAD_PCT: ${{ github.event.inputs.max_spread_pct || vars.MAX_SPREAD_PCT || '1.5' }}
          MIN_OPTION_DELTA: ${{ github.event.inputs.min_option_delta || vars.MIN_OPTION_DELTA || '0.35' }}
          MARKET_DETAILS_ENDPOINT: ${{ github.event.inputs.market_details_endpoint || vars.MARKET_DETAILS_ENDPOINT || '/exchange/v1/markets_details' }}
          OPTIONS_ORDER_ENDPOINT: ${{ github.event.inputs.options_order_endpoint || vars.OPTIONS_ORDER_ENDPOINT || '/exchange/v1/orders/create' }}
          REJECTION_PNG_COOLDOWN_MIN: "30"
        run: python CRETA_bot.py --burst-minutes 350

      - name: Save state to dedicated state branch (keeps main clean)
        run: |
          mkdir -p /tmp/creta_state
          cp -f creta_state.json creta_auto_trades.csv /tmp/creta_state/ 2>/dev/null || true
          git config user.name "CRETA-Bot"
          git config user.email "bot@users.noreply.github.com"
          git checkout --orphan state_tmp
          git rm -rf . >/dev/null 2>&1 || true
          cp -f /tmp/creta_state/* . 2>/dev/null || true
          if [ -f creta_state.json ] || [ -f creta_auto_trades.csv ]; then
            git add creta_state.json creta_auto_trades.csv 2>/dev/null || true
            git diff --cached --quiet || (git commit -m "Update CRETA v6 paper state [skip ci]" && git push -f origin state_tmp:state)
          fi
