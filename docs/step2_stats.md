# Step 2: statistics of new Uniswap v4 pools on Base (2026-10-12..2026-11-10)

READ-ONLY analysis; numbers come from `data/step1` parquet files via `scripts/step2_stats.py`. Raw check log: `data/step2/checks.txt`. All columns: `data/step2/summary_by_group.csv`; per pool: `data/step2/per_pool_stats.csv`.

## Definitions / caveats

- Excluded: 13 combo pools (both sides are quote assets: ETH/USDC 10, WETH/USDC 2, ETH/WETH 1); kept in per_pool_stats.csv with `is_combo=True` and no metrics. 4 pools with a null token-decimals side stay in volume / lifeless / sellability / fee stats (token decimals are not needed there) but are excluded from price stats.
- P0 = post-swap price of the first swap with ts >= T_init+60s (Zora hook-internal swaps included for the price path). Horizons counted from that reference swap timestamp. Pools whose reference swap + H is beyond the observation end (2026-11-12 07:26 UTC) are censored for that horizon and excluded from it (`n_cens`). Pools without such a swap: `no P0`.
- Lifeless = fewer than 10 swaps (Zora hook-internal swaps excluded) over the whole observation; zero-swap pools are in the denominator.
- Volume: quote-leg |amount|; USD = ETH/WETH x hourly eth_usd (hour of swap), USDC as is; Zora hook swaps excluded; hours counted from init timestamp; first 24 h. Per-pool shares only for pools with first-24h volume > 0.
- Sellability: >= 5 distinct tx_from with a sell (swapper pays token, receives quote) in hour 0 after init, Zora hook swaps excluded. Denominator = all analysed pools incl. lifeless.
- LP fee / liquidity (APPROXIMATION): fee = sum over swaps in [T_init, T_init+6h) of input notional x lpFee/1e6; input notional = quote leg for buys, quote leg/(1 - swapFee) for sells. lpFee = Initialize fee for static pools; for dynamic pools derived from Swap.fee and the direction-specific protocolFee (zeroForOne = low 12 bits, oneForZero = high 12 bits, verified against v4-core ProtocolFeeLibrary; swapFee = pf + lp - floor(pf*lp/1e6)). Zora hook-internal swaps excluded from the numerator (`lp_fee_usd_6h_incl_hook` keeps them). Hook-delta fees (clanker 20%) are not in Swap.fee and are ignored. Liquidity value = 2 x virtual quote-side reserve of in-range L: quote=currency1: 2*L*sqrtP/10^qdec; quote=currency0: 2*L/sqrtP/10^qdec (sqrtP = sqrtPriceX96/2^96); time-weighted over the 6 h window starting at init (L=0 until the first in-range mint; ModifyLiquidity counted when tickLower <= current tick < tickUpper; Swap.liquidity overrides), USD per hour. This is a virtual-reserves proxy, not the dollar value of tokens actually held. Pools with zero average liquidity in the window are not in the ratio (`n no liq`).

## Counts

| group | half | pools | combo excl. | analysed | zero swaps | lifeless (<10) | share lifeless | null-dec (no price) | no P0 | sell-pass | share sell-pass |
|---|---|---|---|---|---|---|---|---|---|---|---|
| clanker_v41 | train | 3065 | 0 | 3065 | 434 | 2834 | 92.5% | 0 | 2463 | 37 | 1.2% |
| clanker_v41 | test | 3810 | 0 | 3810 | 901 | 3584 | 94.1% | 0 | 3108 | 64 | 1.7% |
| clanker_v41 | all | 6875 | 0 | 6875 | 1335 | 6418 | 93.4% | 0 | 5571 | 101 | 1.5% |
| doppler_bdf9 | train | 6867 | 0 | 6867 | 3870 | 4598 | 67.0% | 0 | 4054 | 681 | 9.9% |
| doppler_bdf9 | test | 4667 | 0 | 4667 | 3603 | 4137 | 88.6% | 0 | 3738 | 229 | 4.9% |
| doppler_bdf9 | all | 11534 | 0 | 11534 | 7473 | 8735 | 75.7% | 0 | 7792 | 910 | 7.9% |
| no_hook | train | 7422 | 9 | 7413 | 3321 | 6756 | 91.1% | 3 | 5834 | 307 | 4.1% |
| no_hook | test | 5684 | 4 | 5680 | 1587 | 4872 | 85.8% | 1 | 3590 | 553 | 9.7% |
| no_hook | all | 13106 | 13 | 13093 | 4908 | 11628 | 88.8% | 4 | 9424 | 860 | 6.6% |
| zora_0469 | train | 1325 | 0 | 1325 | 59 | 303 | 22.9% | 0 | 93 | 9 | 0.7% |
| zora_0469 | test | 1813 | 0 | 1813 | 82 | 329 | 18.1% | 0 | 123 | 43 | 2.4% |
| zora_0469 | all | 3138 | 0 | 3138 | 141 | 632 | 20.1% | 0 | 216 | 52 | 1.7% |
| ALL | train | 18679 | 9 | 18670 | 7684 | 14491 | 77.6% | 3 | 12444 | 1034 | 5.5% |
| ALL | test | 15974 | 4 | 15970 | 6173 | 12922 | 80.9% | 1 | 10559 | 889 | 5.6% |
| ALL | all | 34653 | 13 | 34640 | 13857 | 27413 | 79.1% | 4 | 23003 | 1923 | 5.6% |

## Max price multiple of P0 within window, shares (all pools with P0)

**1h** (n_eval excludes censored)

| group | half | n_eval | n_cens | <1.5 | [1.5,2) | [2,5) | [5,11) | >=11 |
|---|---|---|---|---|---|---|---|---|
| clanker_v41 | train | 602 | 0 | 96.2% | 0.7% | 1.3% | 1.2% | 0.7% |
| clanker_v41 | test | 702 | 0 | 97.2% | 1.0% | 1.0% | 0.1% | 0.7% |
| clanker_v41 | all | 1304 | 0 | 96.7% | 0.8% | 1.2% | 0.6% | 0.7% |
| doppler_bdf9 | train | 2813 | 0 | 94.3% | 2.1% | 2.0% | 0.4% | 1.2% |
| doppler_bdf9 | test | 929 | 0 | 95.7% | 0.9% | 1.8% | 0.6% | 1.0% |
| doppler_bdf9 | all | 3742 | 0 | 94.7% | 1.8% | 1.9% | 0.5% | 1.2% |
| no_hook | train | 1575 | 1 | 84.6% | 5.0% | 3.2% | 2.2% | 5.0% |
| no_hook | test | 2089 | 0 | 84.2% | 4.1% | 4.2% | 3.1% | 4.5% |
| no_hook | all | 3664 | 1 | 84.3% | 4.5% | 3.8% | 2.7% | 4.7% |
| zora_0469 | train | 1232 | 0 | 98.2% | 0.1% | 0.6% | 0.2% | 0.8% |
| zora_0469 | test | 1690 | 0 | 99.0% | 0.3% | 0.2% | 0.3% | 0.2% |
| zora_0469 | all | 2922 | 0 | 98.7% | 0.2% | 0.4% | 0.3% | 0.5% |
| ALL | train | 6222 | 1 | 92.8% | 2.3% | 2.0% | 0.9% | 2.0% |
| ALL | test | 5410 | 0 | 92.5% | 2.0% | 2.1% | 1.4% | 2.1% |
| ALL | all | 11632 | 1 | 92.6% | 2.1% | 2.0% | 1.1% | 2.1% |

**6h** (n_eval excludes censored)

| group | half | n_eval | n_cens | <1.5 | [1.5,2) | [2,5) | [5,11) | >=11 |
|---|---|---|---|---|---|---|---|---|
| clanker_v41 | train | 602 | 0 | 95.8% | 0.8% | 1.5% | 1.2% | 0.7% |
| clanker_v41 | test | 689 | 13 | 97.0% | 1.0% | 1.0% | 0.3% | 0.7% |
| clanker_v41 | all | 1291 | 13 | 96.4% | 0.9% | 1.2% | 0.7% | 0.7% |
| doppler_bdf9 | train | 2812 | 1 | 92.9% | 2.4% | 3.0% | 0.5% | 1.3% |
| doppler_bdf9 | test | 929 | 0 | 95.4% | 1.1% | 1.8% | 0.8% | 1.0% |
| doppler_bdf9 | all | 3741 | 1 | 93.5% | 2.1% | 2.7% | 0.5% | 1.2% |
| no_hook | train | 1574 | 2 | 83.1% | 5.3% | 3.4% | 2.0% | 6.2% |
| no_hook | test | 2088 | 1 | 83.1% | 4.4% | 4.4% | 2.0% | 6.2% |
| no_hook | all | 3662 | 3 | 83.1% | 4.8% | 3.9% | 2.0% | 6.2% |
| zora_0469 | train | 1232 | 0 | 97.9% | 0.2% | 0.8% | 0.2% | 0.9% |
| zora_0469 | test | 1690 | 0 | 98.6% | 0.5% | 0.3% | 0.3% | 0.4% |
| zora_0469 | all | 2922 | 0 | 98.3% | 0.3% | 0.5% | 0.3% | 0.6% |
| ALL | train | 6220 | 3 | 91.7% | 2.5% | 2.5% | 0.9% | 2.4% |
| ALL | test | 5396 | 14 | 91.8% | 2.2% | 2.2% | 1.0% | 2.8% |
| ALL | all | 11616 | 17 | 91.8% | 2.4% | 2.4% | 0.9% | 2.6% |

**24h** (n_eval excludes censored)

| group | half | n_eval | n_cens | <1.5 | [1.5,2) | [2,5) | [5,11) | >=11 |
|---|---|---|---|---|---|---|---|---|
| clanker_v41 | train | 600 | 2 | 95.7% | 0.8% | 1.5% | 1.2% | 0.8% |
| clanker_v41 | test | 683 | 19 | 96.8% | 0.9% | 1.3% | 0.3% | 0.7% |
| clanker_v41 | all | 1283 | 21 | 96.3% | 0.9% | 1.4% | 0.7% | 0.8% |
| doppler_bdf9 | train | 2812 | 1 | 91.0% | 3.2% | 3.8% | 0.5% | 1.5% |
| doppler_bdf9 | test | 926 | 3 | 95.2% | 1.1% | 1.7% | 1.0% | 1.0% |
| doppler_bdf9 | all | 3738 | 4 | 92.1% | 2.7% | 3.3% | 0.6% | 1.4% |
| no_hook | train | 1570 | 6 | 81.8% | 5.9% | 3.6% | 2.2% | 6.5% |
| no_hook | test | 2076 | 13 | 81.8% | 4.9% | 4.8% | 2.2% | 6.4% |
| no_hook | all | 3646 | 19 | 81.8% | 5.3% | 4.3% | 2.2% | 6.4% |
| zora_0469 | train | 1232 | 0 | 96.8% | 1.0% | 1.0% | 0.3% | 0.9% |
| zora_0469 | test | 1690 | 0 | 98.3% | 0.7% | 0.4% | 0.3% | 0.4% |
| zora_0469 | all | 2922 | 0 | 97.7% | 0.8% | 0.7% | 0.3% | 0.6% |
| ALL | train | 6214 | 9 | 90.3% | 3.2% | 3.0% | 1.0% | 2.6% |
| ALL | test | 5375 | 35 | 91.2% | 2.4% | 2.4% | 1.2% | 2.8% |
| ALL | all | 11589 | 44 | 90.7% | 2.8% | 2.7% | 1.1% | 2.7% |

## Price relative to P0 at +1h/+6h/+24h: Q1 / median / Q3; share <0.1x (all pools with P0)

| group | half | +1h | +6h | +24h | share <0.1 at +24h |
|---|---|---|---|---|---|
| clanker_v41 | train | 1.000 / 1.000 / 1.000 | 0.999 / 1.000 / 1.000 | 0.997 / 1.000 / 1.000 | 4.0% |
| clanker_v41 | test | 0.997 / 1.000 / 1.000 | 0.997 / 1.000 / 1.000 | 0.995 / 1.000 / 1.000 | 2.5% |
| clanker_v41 | all | 0.997 / 1.000 / 1.000 | 0.997 / 1.000 / 1.000 | 0.995 / 1.000 / 1.000 | 3.2% |
| doppler_bdf9 | train | 0.698 / 1.000 / 1.001 | 0.000 / 0.921 / 1.000 | 0.000 / 0.000 / 0.999 | 64.5% |
| doppler_bdf9 | test | 1.000 / 1.000 / 1.000 | 0.963 / 1.000 / 1.000 | 0.084 / 1.000 / 1.000 | 25.2% |
| doppler_bdf9 | all | 0.975 / 1.000 / 1.000 | 0.000 / 0.999 / 1.000 | 0.000 / 0.000 / 1.000 | 54.8% |
| no_hook | train | 1.000 / 1.000 / 1.000 | 1.000 / 1.000 / 1.001 | 1.000 / 1.000 / 1.003 | 3.4% |
| no_hook | test | 1.000 / 1.000 / 1.001 | 1.000 / 1.000 / 1.002 | 1.000 / 1.000 / 1.001 | 1.9% |
| no_hook | all | 1.000 / 1.000 / 1.000 | 1.000 / 1.000 / 1.001 | 1.000 / 1.000 / 1.001 | 2.6% |
| zora_0469 | train | 1.000 / 1.003 / 1.017 | 1.000 / 1.005 / 1.024 | 1.000 / 1.006 / 1.030 | 1.1% |
| zora_0469 | test | 1.000 / 1.001 / 1.021 | 1.000 / 1.003 / 1.024 | 1.000 / 1.004 / 1.033 | 2.2% |
| zora_0469 | all | 1.000 / 1.002 / 1.020 | 1.000 / 1.004 / 1.024 | 1.000 / 1.005 / 1.032 | 1.7% |
| ALL | train | 1.000 / 1.000 / 1.003 | 0.784 / 1.000 / 1.003 | 0.000 / 1.000 / 1.001 | 30.7% |
| ALL | test | 1.000 / 1.000 / 1.004 | 1.000 / 1.000 / 1.005 | 0.999 / 1.000 / 1.006 | 6.1% |
| ALL | all | 1.000 / 1.000 / 1.003 | 0.996 / 1.000 / 1.004 | 0.901 / 1.000 / 1.002 | 19.3% |

## Max price multiple of P0 within window, shares (sell-pass pools only)

**1h** (n_eval excludes censored)

| group | half | n_eval | n_cens | <1.5 | [1.5,2) | [2,5) | [5,11) | >=11 |
|---|---|---|---|---|---|---|---|---|
| clanker_v41 | train | 36 | 0 | 83.3% | 5.6% | 5.6% | 5.6% | 0.0% |
| clanker_v41 | test | 64 | 0 | 76.6% | 9.4% | 9.4% | 1.6% | 3.1% |
| clanker_v41 | all | 100 | 0 | 79.0% | 8.0% | 8.0% | 3.0% | 2.0% |
| doppler_bdf9 | train | 680 | 0 | 89.4% | 5.0% | 3.8% | 0.9% | 0.9% |
| doppler_bdf9 | test | 229 | 0 | 87.8% | 2.2% | 6.1% | 0.9% | 3.1% |
| doppler_bdf9 | all | 909 | 0 | 89.0% | 4.3% | 4.4% | 0.9% | 1.4% |
| no_hook | train | 297 | 0 | 58.6% | 6.4% | 8.8% | 9.4% | 16.8% |
| no_hook | test | 544 | 0 | 57.4% | 4.2% | 11.8% | 11.6% | 15.1% |
| no_hook | all | 841 | 0 | 57.8% | 5.0% | 10.7% | 10.8% | 15.7% |
| zora_0469 | train | 9 | 0 | 88.9% | 0.0% | 0.0% | 0.0% | 11.1% |
| zora_0469 | test | 43 | 0 | 95.3% | 0.0% | 0.0% | 2.3% | 2.3% |
| zora_0469 | all | 52 | 0 | 94.2% | 0.0% | 0.0% | 1.9% | 3.8% |
| ALL | train | 1022 | 0 | 80.2% | 5.4% | 5.3% | 3.5% | 5.6% |
| ALL | test | 880 | 0 | 68.5% | 3.9% | 9.5% | 7.6% | 10.5% |
| ALL | all | 1902 | 0 | 74.8% | 4.7% | 7.3% | 5.4% | 7.8% |

**6h** (n_eval excludes censored)

| group | half | n_eval | n_cens | <1.5 | [1.5,2) | [2,5) | [5,11) | >=11 |
|---|---|---|---|---|---|---|---|---|
| clanker_v41 | train | 36 | 0 | 80.6% | 5.6% | 8.3% | 5.6% | 0.0% |
| clanker_v41 | test | 64 | 0 | 75.0% | 9.4% | 9.4% | 3.1% | 3.1% |
| clanker_v41 | all | 100 | 0 | 77.0% | 8.0% | 9.0% | 4.0% | 2.0% |
| doppler_bdf9 | train | 680 | 0 | 86.3% | 6.0% | 5.7% | 1.0% | 0.9% |
| doppler_bdf9 | test | 229 | 0 | 86.5% | 3.1% | 6.1% | 1.3% | 3.1% |
| doppler_bdf9 | all | 909 | 0 | 86.4% | 5.3% | 5.8% | 1.1% | 1.4% |
| no_hook | train | 297 | 0 | 55.9% | 5.7% | 9.1% | 8.1% | 21.2% |
| no_hook | test | 544 | 0 | 55.9% | 4.6% | 11.4% | 7.4% | 20.8% |
| no_hook | all | 841 | 0 | 55.9% | 5.0% | 10.6% | 7.6% | 20.9% |
| zora_0469 | train | 9 | 0 | 88.9% | 0.0% | 0.0% | 0.0% | 11.1% |
| zora_0469 | test | 43 | 0 | 95.3% | 0.0% | 0.0% | 2.3% | 2.3% |
| zora_0469 | all | 52 | 0 | 94.2% | 0.0% | 0.0% | 1.9% | 3.8% |
| ALL | train | 1022 | 0 | 77.3% | 5.9% | 6.8% | 3.2% | 6.8% |
| ALL | test | 880 | 0 | 67.2% | 4.3% | 9.3% | 5.2% | 14.0% |
| ALL | all | 1902 | 0 | 72.6% | 5.2% | 7.9% | 4.2% | 10.1% |

**24h** (n_eval excludes censored)

| group | half | n_eval | n_cens | <1.5 | [1.5,2) | [2,5) | [5,11) | >=11 |
|---|---|---|---|---|---|---|---|---|
| clanker_v41 | train | 36 | 0 | 80.6% | 5.6% | 8.3% | 5.6% | 0.0% |
| clanker_v41 | test | 64 | 0 | 75.0% | 7.8% | 10.9% | 3.1% | 3.1% |
| clanker_v41 | all | 100 | 0 | 77.0% | 7.0% | 10.0% | 4.0% | 2.0% |
| doppler_bdf9 | train | 680 | 0 | 84.0% | 7.2% | 6.5% | 1.2% | 1.2% |
| doppler_bdf9 | test | 229 | 0 | 86.0% | 3.1% | 5.7% | 2.2% | 3.1% |
| doppler_bdf9 | all | 909 | 0 | 84.5% | 6.2% | 6.3% | 1.4% | 1.7% |
| no_hook | train | 297 | 0 | 53.9% | 7.4% | 8.4% | 9.1% | 21.2% |
| no_hook | test | 544 | 0 | 53.3% | 5.9% | 12.5% | 7.4% | 21.0% |
| no_hook | all | 841 | 0 | 53.5% | 6.4% | 11.1% | 8.0% | 21.0% |
| zora_0469 | train | 9 | 0 | 88.9% | 0.0% | 0.0% | 0.0% | 11.1% |
| zora_0469 | test | 43 | 0 | 95.3% | 0.0% | 0.0% | 2.3% | 2.3% |
| zora_0469 | all | 52 | 0 | 94.2% | 0.0% | 0.0% | 1.9% | 3.8% |
| ALL | train | 1022 | 0 | 75.1% | 7.1% | 7.0% | 3.6% | 7.0% |
| ALL | test | 880 | 0 | 65.5% | 5.0% | 10.0% | 5.5% | 14.1% |
| ALL | all | 1902 | 0 | 70.7% | 6.2% | 8.4% | 4.5% | 10.3% |

## Price relative to P0 at +1h/+6h/+24h: Q1 / median / Q3; share <0.1x (sell-pass pools only)

| group | half | +1h | +6h | +24h | share <0.1 at +24h |
|---|---|---|---|---|---|
| clanker_v41 | train | 0.968 / 1.000 / 1.000 | 0.937 / 1.000 / 1.000 | 0.933 / 1.000 / 1.000 | 0.0% |
| clanker_v41 | test | 0.544 / 0.948 / 1.016 | 0.358 / 0.830 / 1.000 | 0.358 / 0.813 / 0.997 | 9.4% |
| clanker_v41 | all | 0.740 / 0.982 / 1.000 | 0.556 / 0.963 / 1.000 | 0.543 / 0.947 / 1.000 | 6.0% |
| doppler_bdf9 | train | 0.000 / 1.000 / 1.007 | 0.000 / 0.691 / 1.002 | 0.000 / 0.000 / 0.582 | 69.6% |
| doppler_bdf9 | test | 0.615 / 1.000 / 1.000 | 0.000 / 0.628 / 1.000 | 0.000 / 0.082 / 1.000 | 50.7% |
| doppler_bdf9 | all | 0.196 / 1.000 / 1.005 | 0.000 / 0.659 / 1.001 | 0.000 / 0.000 / 0.864 | 64.8% |
| no_hook | train | 0.941 / 1.008 / 2.213 | 0.809 / 1.003 / 2.225 | 0.835 / 1.002 / 2.196 | 6.4% |
| no_hook | test | 0.996 / 1.004 / 3.515 | 0.993 / 1.002 / 3.515 | 0.990 / 1.001 / 3.026 | 3.1% |
| no_hook | all | 0.990 / 1.006 / 3.177 | 0.978 / 1.002 / 3.275 | 0.952 / 1.002 / 2.631 | 4.3% |
| zora_0469 | train | 1.000 / 1.005 / 1.075 | 1.000 / 1.005 / 1.075 | 1.000 / 1.003 / 1.075 | 11.1% |
| zora_0469 | test | 0.999 / 1.001 / 1.003 | 0.999 / 1.001 / 1.003 | 0.999 / 1.001 / 1.002 | 4.7% |
| zora_0469 | all | 0.999 / 1.001 / 1.005 | 0.999 / 1.001 / 1.005 | 0.999 / 1.001 / 1.003 | 5.8% |
| ALL | train | 0.624 / 1.000 / 1.034 | 0.000 / 0.996 / 1.023 | 0.000 / 0.262 / 1.001 | 48.2% |
| ALL | test | 0.990 / 1.000 / 1.363 | 0.817 / 1.000 / 1.387 | 0.598 / 1.000 / 1.146 | 16.0% |
| ALL | all | 0.900 / 1.000 / 1.088 | 0.273 / 1.000 / 1.066 | 0.000 / 0.945 / 1.006 | 33.3% |

## Volume timing (first 24 h of pool life)

| group | half | pools with vol | sum vol24 USD | agg share h0 | agg share h0-5 | median per-pool h0 | median per-pool h0-5 |
|---|---|---|---|---|---|---|---|
| clanker_v41 | train | 2627 | 979,399 | 77.2% | 97.7% | 100.0% | 100.0% |
| clanker_v41 | test | 2907 | 6,260,873 | 46.7% | 85.8% | 100.0% | 100.0% |
| clanker_v41 | all | 5534 | 7,240,272 | 50.8% | 87.4% | 100.0% | 100.0% |
| doppler_bdf9 | train | 2970 | 420,262,686 | 77.6% | 89.0% | 78.0% | 100.0% |
| doppler_bdf9 | test | 1054 | 127,384,588 | 74.2% | 92.2% | 100.0% | 100.0% |
| doppler_bdf9 | all | 4024 | 547,647,274 | 76.8% | 89.8% | 86.1% | 100.0% |
| no_hook | train | 3850 | 103,751,648 | 37.0% | 82.3% | 100.0% | 100.0% |
| no_hook | test | 3970 | 176,703,682 | 43.5% | 79.6% | 100.0% | 100.0% |
| no_hook | all | 7820 | 280,455,330 | 41.1% | 80.6% | 100.0% | 100.0% |
| zora_0469 | train | 1245 | 98,291 | 42.2% | 58.2% | 73.5% | 95.5% |
| zora_0469 | test | 1721 | 190,552 | 46.0% | 60.7% | 71.4% | 92.9% |
| zora_0469 | all | 2966 | 288,843 | 44.7% | 59.8% | 72.4% | 93.5% |
| ALL | train | 10692 | 525,092,024 | 69.6% | 87.7% | 100.0% | 100.0% |
| ALL | test | 9652 | 310,539,696 | 56.2% | 84.9% | 100.0% | 100.0% |
| ALL | all | 20344 | 835,631,719 | 64.6% | 86.7% | 100.0% | 100.0% |

## LP fee (6 h) / average liquidity value (6 h)  [approximation]

| group | half | n defined | n no liq | Q1 / median / Q3 | >1% | >10% | n active (fee>0) | active Q1 / med / Q3 | active >1% | active >10% |
|---|---|---|---|---|---|---|---|---|---|---|
| clanker_v41 | train | 2708 | 357 | 0.00000 / 0.00000 / 0.00000 | 1.8% | 1.3% | 2552 | 0.00000 / 0.00000 / 0.00000 | 2.0% | 1.3% |
| clanker_v41 | test | 3049 | 761 | 0.00000 / 0.00000 / 0.00000 | 1.5% | 1.0% | 2756 | 0.00000 / 0.00000 / 0.00000 | 1.7% | 1.1% |
| clanker_v41 | all | 5757 | 1118 | 0.00000 / 0.00000 / 0.00000 | 1.7% | 1.1% | 5308 | 0.00000 / 0.00000 / 0.00000 | 1.8% | 1.2% |
| doppler_bdf9 | train | 4023 | 2844 | 0.00000 / 0.00002 / 0.00088 | 8.0% | 2.5% | 2783 | 0.00002 / 0.00023 / 0.00286 | 11.6% | 3.6% |
| doppler_bdf9 | test | 1975 | 2692 | 0.00000 / 0.00000 / 0.00002 | 2.8% | 0.3% | 943 | 0.00000 / 0.00002 / 0.00024 | 5.9% | 0.5% |
| doppler_bdf9 | all | 5998 | 5536 | 0.00000 / 0.00001 / 0.00037 | 6.3% | 1.7% | 3726 | 0.00001 / 0.00009 / 0.00202 | 10.1% | 2.8% |
| no_hook | train | 4963 | 2450 | 0.00000 / 0.00000 / 0.00165 | 10.4% | 6.4% | 3747 | 0.00000 / 0.00002 / 0.00168 | 13.7% | 8.4% |
| no_hook | test | 5060 | 620 | 0.00000 / 0.00163 / 0.00167 | 7.8% | 4.6% | 3891 | 0.00047 / 0.00165 / 0.00168 | 10.1% | 6.0% |
| no_hook | all | 10023 | 3070 | 0.00000 / 0.00003 / 0.00166 | 9.1% | 5.5% | 7638 | 0.00000 / 0.00164 / 0.00168 | 11.9% | 7.2% |
| zora_0469 | train | 1247 | 78 | 0.00002 / 0.00006 / 0.00016 | 1.6% | 0.2% | 1241 | 0.00002 / 0.00006 / 0.00016 | 1.6% | 0.2% |
| zora_0469 | test | 1708 | 105 | 0.00001 / 0.00005 / 0.00013 | 1.9% | 1.2% | 1690 | 0.00001 / 0.00005 / 0.00013 | 2.0% | 1.2% |
| zora_0469 | all | 2955 | 183 | 0.00001 / 0.00006 / 0.00015 | 1.8% | 0.8% | 2931 | 0.00001 / 0.00006 / 0.00015 | 1.8% | 0.8% |
| ALL | train | 12941 | 5729 | 0.00000 / 0.00000 / 0.00038 | 7.0% | 3.5% | 10323 | 0.00000 / 0.00002 / 0.00138 | 8.8% | 4.4% |
| ALL | test | 11792 | 4178 | 0.00000 / 0.00000 / 0.00162 | 4.5% | 2.5% | 9280 | 0.00000 / 0.00004 / 0.00165 | 5.7% | 3.1% |
| ALL | all | 24733 | 9907 | 0.00000 / 0.00000 / 0.00069 | 5.8% | 3.0% | 19603 | 0.00000 / 0.00003 / 0.00164 | 7.3% | 3.8% |

## Sanity log

```
pools 34653 | combo (both sides quote) excluded: 13
quote-side decimals in pools.parquet != assumed table: 0
non-combo pools with null decimals side (excluded from PRICE stats only): 4
   null-dec pool 0xec4ea1d2e3 no_hook USDC 6 nan
   null-dec pool 0x309ea63e54 no_hook ETH 18 nan
   null-dec pool 0xc11a09f23a no_hook ETH 18 nan
   null-dec pool 0x66f2695113 no_hook ETH 18 nan
observation end implied by pools (min,max): 1794468376 1794468376 | nominal 07:26 = 1794468360 | used = implied (data-derived)
eth_usd hours 751 last 1794463200 (clipped / forward-filled beyond last hour)
ProtocolFeeUpdated events 12619 pools 12619 | max zeroForOne part 1000 max oneForZero part 1000 (v4-core ProtocolFeeLibrary: zeroForOne = low 12 bits, oneForZero = bits 12..23, MAX 1000 pips)
swaps loaded 4754184 | hook-internal (sender==Zora hook): 14365 | swaps with ts > OBS_END (kept): 0
swaps with ts < pool init ts: 0
static-fee swaps: 4404012 | Swap.fee == v4 formula(pf_event, init fee): 1.0000 | Swap.fee == init fee (pf ignored): 0.7391
   static no_hook 1318782 match v4 formula 1.0000
   static doppler_bdf9 3085230 match v4 formula 1.0000
dynamic-fee swaps: 350172 | with pf_dir>0: 0 | swap.fee < pf_dir: 0 | median swap.fee pips 7000.0 | share swap.fee>=100000 pips 0.0027
ModifyLiquidity events total 1121827 | before init ts: 0 | within first 6h: 512599
L-timeline validation: swaps without tick change: 884081 | predicted pre-swap L == reported post-swap L: 1.0000

=== SANITY ===
combo pools by quote: {'ETH/USDC': 10, 'WETH/USDC': 2, 'ETH/WETH': 1}
   combo 0xd3323c98 ETH/USDC swaps=1: median[price ETH in USDC / eth_usd] = 0.9232
   combo 0x3037ce51 ETH/USDC swaps=1: median[price ETH in USDC / eth_usd] = 0.9072
   combo 0x8c5003be ETH/USDC swaps=1: median[price ETH in USDC / eth_usd] = 0.9073
   combo 0xc15b8ecc ETH/USDC swaps=1: median[price ETH in USDC / eth_usd] = 0.9075
   combo 0x6827e92f ETH/USDC swaps=1: median[price ETH in USDC / eth_usd] = 0.9062
   combo 0x2ed66238 ETH/USDC swaps=1: median[price ETH in USDC / eth_usd] = 0.9084
   combo 0xfb3f58ef ETH/USDC swaps=4: median[price ETH in USDC / eth_usd] = 1.0016
   combo 0x4de1ea65 ETH/USDC swaps=12: median[price ETH in USDC / eth_usd] = 0.9998
   same token: USDC-pool price / (ETH-pool price x eth_usd) within 10 min: n=321, median=0.9915, Q1/med/Q3=(0.6193, 0.9915, 1.122)
pool 0x863438f5e922 group=no_hook quote=USDC dec0=6 dec1=18.0 currency0=0x833589fc init_ts=1794208720
   ref swap block=55092022 ts=1794208780 (init+60s) sqrtPriceX96=125839365786410899112531349249803050
   hand P0=3.96393136e-1  script P0=3.96393136e-01
   +1h swap block=55096215 ts=1794209618 sqrtPriceX96=125556703849846244643178034057355629
   hand P(+1h)=3.98179921e-1  script P(+1h)=3.98179921e-01 | ratio hand 1.00451 vs script 1.00451
   P0 in USD ~ 3.963931e-01
pool 0x4558e7b97bb1 group=zora_0469 quote=WETH dec0=18 dec1=18.0 currency0=0x42000000 init_ts=1793116093
   ref swap block=53206316 ts=1793201979 (init+85886s) sqrtPriceX96=131034284332831692766655209178008
   hand P0=3.65585772e-7  script P0=3.65585772e-07
   +1h swap block=53206320 ts=1793201987 sqrtPriceX96=130847467849538693808933264687450
   hand P(+1h)=3.66630442e-7  script P(+1h)=3.66630442e-07 | ratio hand 1.00286 vs script 1.00286
   P0 in USD ~ 8.522089e-04
```
