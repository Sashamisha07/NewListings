# Step 3: backtest "LP on new pools" (Uniswap v4, Base)

This is a read-only analysis: local parquet from step 1, plus one HyperSync read for the gas sample. No transactions, no commits.
Script: `scripts/step3_sim.py`, stages `gas | prep | train | test | summary | sanity`.
Outputs are in `data/step3/`.

## Rerun log (important)
1. **First run.** I ran the train grid, chose parameters, and then computed the test half once.
2. **Bug found after that.** On Clanker **buys**, the hook protocol fee was charged twice: on the input as p/(1+p) and again on the token output as p, where p = 0.2·lpFee. By the code (ClankerHookV2 L461-474), an exact-in paired→clanker buy pays the fee only on the input.
3. **Fix.** `hook_cut` now takes the side explicitly:
   - Clanker: `buy_in` = p/(1+p), `buy_out` = 0, `sell_out` = p (from the paired output).
   - Doppler Rehype: `buy_in` = 0, `buy_out` = fee, `sell_out` = fee.
   - zora and no_hook: 0.
4. **Checked for the same error elsewhere.** Sells apply exactly one cut, `sell_out`. Doppler buys apply exactly one cut, Rehype on the output. Observed `hook_fee_buy_frac` in the output files: Clanker 0.002 / 0.00299 / 0.00596 for lpFee 1% / 1.5% / 3% (= p/(1+p)), Doppler Rehype 0.0105, all others 0.
5. **Rerun.** I reran the train grid and the selection on train only. **The chosen parameters are identical to the first run in both modes.** Then I recomputed the test half with those same parameters. This is the second test computation: it is a bug-fix rerun, not tuning. The fix only affects Clanker numbers, by about +0.24 pp per pool.
   The first-run files are kept in the scratchpad (`chosen_params_run1.json`, `summary_run1.csv`). All files in `data/step3/` come from the fixed run.

## Two models (both reported; `mode` column)
- **hist (base model, as specified).**
  - The historical price path is replayed unchanged. Our buy's price impact is **not** propagated, and our liquidity does not alter historical swaps.
  - Our fee share on each part of a swap path inside our range = L_ours / (L_seg + L_ours) × LP fee on the pool input of that segment. L_seg is taken per initialized-tick segment from the reconstructed map.
  - The exit sell (B/C) goes through the reconstructed tick map at the exit time, without our position.
- **resim (sensitivity, added because hist is dominated by an artifact; see Caveats).**
  - Full counterfactual. Our buy is executed into the tick map, and our position is inserted into the map.
  - Every later historical swap is re-executed as **exact-in with its historical pool-level input amount** and its historical Swap.fee. Historical ModifyLiquidity events are applied as liquidity deltas.
  - Our fee = per-step LP fee × L_ours / L_active, net of protocol fee, exactly as in v4.
  - Approximations: traders do not react to the changed price; exact-out swaps are treated as exact-in; hook-internal swaps keep their historical amounts.
  - Its parameters were selected separately on train (resim grid), and its test half was computed once with them.
  - The `*_resim.csv` files are **not obsolete**. They are this sensitivity variant.

## Method (both modes)
- **Pools.** All 34,653 pools in `pools.parquet`. Excluded before simulation, with reasons in `excluded_pools_{train,test}.csv`:
  - 4 with null decimals;
  - 13 with an ambiguous quote (10 ETH/USDC, 2 WETH/USDC, 1 ETH/WETH).
- **Not enterable** (counted per parameter set): the buy cannot be filled because there is no liquidity above the price. Clanker uses only N ∈ {120, 600}.
- **Entry state at T = T_init + N.** Every Swap/ModifyLiquidity with timestamp ≤ T is applied. The tick map is liquidityNet from all ModifyLiquidity events. sqrtPrice and tick come from the last Swap (or Initialize if none). Active L = Σ liquidityNet for ticks ≤ current tick.
  - Validation: map L equals Swap.liquidity in **1,346,598 / 1,346,598** train swaps.
- **Buy.** Exact port of the v4 exact-in swap loop (SwapMath.computeSwapStep, SqrtPriceMath, TickMath; Python ints; ticks crossed).
  - Stake = USD 200 at the hour's eth_usd (ETH/WETH), or 200 USDC.
  - **P_entry = pool marginal price (quote per token) right after our buy.** `avg_exec_price` = stake / tokens received, including all fees.
- **Fees on our trades.**
  - Static pools: the Initialize fee combined with the direction-specific protocol fee, using `swapFee = pf + lp − pf·lp/1e6` (lower 12 bits = zeroForOne).
  - Dynamic pools: the Swap.fee of the first same-direction swap at or after the trade time, else the previous one, else either direction. Zora hook-internal swaps are excluded.
  - No swap available: Zora 1%, Doppler 0.7%, Clanker 1%. These are labelled `default_*` in `buy_fee_source`/`sell_fee_source`. Counts (test): Doppler 3,613, Clanker 877, Zora 122.
- **Hook fees.** Clanker: 20% of lpFee, as above. Doppler Rehype: 1.05% at N ≥ 30 s (the decay from 80% ends at 14 s).
  - **Rehype attachment is approximated as "pool key fee is dynamic".** 4,557 train / 4,271 test pools are assumed. Positive evidence (a Rehype sender in swaps or modliq within 6 h) exists for 513 / 595 of them.
- **Position.** Range [1.02·P_entry, K·P_entry] rounded to the tick spacing:
  - the near bound is rounded away from the price, so it is always ≥ 1.02×;
  - the far bound is rounded to the nearest tick;
  - the range is widened to at least one spacing when they collapse (flag `upper_widened_to_1_spacing`: 11 train / 2 test).
  - Actual multiples are in `range_lo_mult`/`range_hi_mult`.
  - L_ours comes from the tokens bought, rounding down; leftover dust is sold at exit.
- **big_vs_liq.** stake > 10% of the quote value of the virtual reserves of active liquidity, V = 2·L·√P (quote = token1) or 2·L/√P (quote = token0), in raw units.
  - This does **not** catch pools where active L is large but a liquidity gap sits just above the price. `buy_impact_pct` shows those; an extra summary filter drops impact > 100%.
- **Exits.**
  - (A) the price crosses the upper bound; everything is in quote.
  - (B) checked once age ≥ 1800 s, at every swap and at every time a fee event leaves the 30-min window. That is the exact earliest time the rolling sum drops, so it is finer than every minute. Fees are valued in quote at the post-swap price of the swap that paid them.
  - (C) 6 h.
  - At exit we withdraw, then sell token = position token + token fees + dust through the map at that moment, with fee and hook fee.
  - (C) never triggers: almost every position exits by (B) at ~30 min, because the fees are far below 0.25% of the stake.
- **Gas.** 4 txs per pool, charged even for (A) exits: buy and mint at entry, burn and sell at exit.
  - Cost = median gas_used × (base_fee of the swap nearest in time over all swaps + priority) + median l1_fee. The priority fee is the median effective_gas_price − base_fee of the sample, 0.0011 gwei.
  - Medians come from a HyperSync sample of clean txs: Universal Router single-Swap txs (buy n=290, sell n=299) and PositionManager single-ModifyLiquidity txs, excluding init txs (mint n=300, burn n=300):

    | tx | median gas_used |
    |---|---|
    | buy | 186,970 |
    | mint | 246,737 |
    | burn | 167,674 |
    | sell | 199,342 |

  - l1_fee medians are 1.5–2.1e9 wei.
  - Total ≈ 4.9e-6 ETH (≈ USD 0.01) per pool, so gas is negligible.
  - The l1_fee is a whole-sample median, not time-varying (approximation). Gas for USDC pools is converted at the entry-hour eth_usd.
- **USD.** result_quote × eth_usd at the entry hour (approximation; the ETH price drift over ≤ 6 h is ignored).
- **Sellability flag.** Swaps in which the swapper pays the token, from ≥ 5 distinct tx_from within the first hour after init.
- **Selection.** Per group, the highest mean result % on train; ties go to the first in ascending (N, K, thr) order. For most groups the threshold makes no difference, because exits are at the 30-min mark with ~0 fees.

## Chosen parameters (train only; identical before and after the fix)
| group | hist (base): N, K, thr | resim: N, K, thr |
|---|---|---|
| clanker_v41 | 120, 3, 1% | 600, 3, 0.25% |
| doppler_bdf9 | 30, 3, 0.25% | 30, 11, 1% |
| no_hook | 30, 11, 1% | 600, 11, 0.25% |
| zora_0469 | 600, 3, 0.25% | 30, 3, 0.25% |

## Sanity checks (`data/step3/sanity.txt`)
1. **Buy math.** I re-executed historical buys exact-in from the reconstructed state in 240 random train pools.
   - The output amount matches exactly in 99.6% (clanker), 99.3% (doppler) and 100% (zora) of swaps, and in 77.7% for no_hook. The rest are exact-out swaps; the p99 relative error there is 2e-8.
   - Buys of about USD 200 near the entry time match exactly in output and price impact:
     - no_hook `0x9caf…3c62`: +102 s, impact 0.347%;
     - doppler `0x3513…28d6`: +332 s, impact 0.045%;
     - zora `0x5ec8…2353`: +118 s, impact 6.64%;
     - clanker `0x6967…f428`: +116 s, impact 18.35%.
2. **Hand trace.** Doppler static-0.3% pool `0x3757…981d`, printed end to end. Its three fee events were recomputed independently and match to 6 digits. It exits via A at +1696 s with +75.8%.
3. **Gas sample.** Stats are as above; 11 of 1,200 sampled txs were dropped as not clean.

## Caveats
- **hist results are dominated by the non-propagated buy.** New launchpad pools hold one-sided token liquidity, so the quote below the price is only what other buyers put in. In hist mode our exit sell goes into a pool that never received our quote, which gives a median of about −100% for every group.
  In resim the same pools give medians of −1.4% to −3.4%. That is roughly the round-trip LP fee plus hook fee: clanker 1.5%+0.3% each way, doppler 0.7%+1.05%, zora 1%, no_hook 1.1%.
  The truth for a real bot lies between the two models. Neither shows a robust edge.
- **Gap / honeypot pools dominate the positive tails in both models.** Examples:
  - Doppler static pools with two positions separated by a huge gap, where bots wash ETH back and forth (train `0x58c9…cd3a`, +73,522% in hist);
  - no_hook pools with 50–90% fees and a 1e8%+ buy impact (test resim `0x1dbf…937a`, +$68.5k).
  These are model artifacts: historical amounts are executed at prices no real trader would accept. The top-5 contribution columns and the `excl_buy_impact_gt_100pct` filter make this visible.
- **Fees are tiny.** Most pools have no swaps inside our range before 30 min, so exit B fires at 30 min. The threshold grid is nearly irrelevant.
- **Assumed fees.** Default fees for pools without swaps are assumptions (labelled). Rehype attachment is approximated as described above.
- **Resim specifics.** Historical swaps are re-executed as exact-in, so a historical exact-out swap, or one whose price limit would bind, is approximated.

## Tables

### train grid, hist (base model)

| group | N | K | threshold | n_entered | n_not_enterable | mean_pct | median_pct | share_pos | sum_usd | n_big_vs_liq | n_exit_A |
|---|---|---|---|---|---|---|---|---|---|---|---|
| clanker_v41 | 120 | 3 | 0.002 | 2919 | 146 | -99.104 | -100.005 | 0.001 | -578570.94 | 2242 | 2 |
| clanker_v41 | 120 | 3 | 0.005 | 2919 | 146 | -99.104 | -100.005 | 0.001 | -578570.94 | 2242 | 2 |
| clanker_v41 | 120 | 3 | 0.01 | 2919 | 146 | -99.104 | -100.005 | 0.001 | -578570.94 | 2242 | 2 |
| clanker_v41 | 120 | 11 | 0.002 | 2919 | 146 | -99.126 | -100.005 | 0.001 | -578697.578 | 2242 | 0 |
| clanker_v41 | 120 | 11 | 0.005 | 2919 | 146 | -99.127 | -100.005 | 0.001 | -578702.691 | 2242 | 0 |
| clanker_v41 | 120 | 11 | 0.01 | 2919 | 146 | -99.124 | -100.005 | 0.001 | -578688.25 | 2242 | 0 |
| clanker_v41 | 600 | 3 | 0.002 | 2923 | 142 | -99.19 | -100.005 | 0.0 | -579864.735 | 2211 | 1 |
| clanker_v41 | 600 | 3 | 0.005 | 2923 | 142 | -99.19 | -100.005 | 0.0 | -579864.735 | 2211 | 1 |
| clanker_v41 | 600 | 3 | 0.01 | 2923 | 142 | -99.19 | -100.005 | 0.0 | -579864.735 | 2211 | 1 |
| clanker_v41 | 600 | 11 | 0.002 | 2923 | 142 | -99.212 | -100.005 | 0.0 | -579992.908 | 2211 | 0 |
| clanker_v41 | 600 | 11 | 0.005 | 2923 | 142 | -99.211 | -100.005 | 0.0 | -579987.432 | 2211 | 0 |
| clanker_v41 | 600 | 11 | 0.01 | 2923 | 142 | -99.213 | -100.005 | 0.0 | -579996.358 | 2211 | 0 |
| doppler_bdf9 | 30 | 3 | 0.002 | 6859 | 8 | -46.864 | -100.006 | 0.066 | -642878.811 | 4248 | 62 |
| doppler_bdf9 | 30 | 3 | 0.005 | 6859 | 8 | -47.309 | -100.006 | 0.066 | -648982.243 | 4248 | 61 |
| doppler_bdf9 | 30 | 3 | 0.01 | 6859 | 8 | -47.284 | -100.006 | 0.066 | -648635.384 | 4248 | 61 |
| doppler_bdf9 | 30 | 11 | 0.002 | 6859 | 8 | -53.836 | -100.006 | 0.064 | -738527.065 | 4248 | 21 |
| doppler_bdf9 | 30 | 11 | 0.005 | 6859 | 8 | -53.778 | -100.006 | 0.064 | -737732.921 | 4248 | 21 |
| doppler_bdf9 | 30 | 11 | 0.01 | 6859 | 8 | -53.775 | -100.006 | 0.064 | -737689.257 | 4248 | 21 |
| doppler_bdf9 | 120 | 3 | 0.002 | 6861 | 6 | -76.911 | -100.006 | 0.044 | -1055367.506 | 4288 | 30 |
| doppler_bdf9 | 120 | 3 | 0.005 | 6861 | 6 | -76.913 | -100.006 | 0.044 | -1055394.233 | 4288 | 29 |
| doppler_bdf9 | 120 | 3 | 0.01 | 6861 | 6 | -76.911 | -100.006 | 0.044 | -1055376.823 | 4288 | 29 |
| doppler_bdf9 | 120 | 11 | 0.002 | 6861 | 6 | -76.811 | -100.006 | 0.043 | -1053996.386 | 4288 | 2 |
| doppler_bdf9 | 120 | 11 | 0.005 | 6861 | 6 | -76.76 | -100.006 | 0.043 | -1053296.55 | 4288 | 2 |
| doppler_bdf9 | 120 | 11 | 0.01 | 6861 | 6 | -76.756 | -100.006 | 0.043 | -1053243.575 | 4288 | 2 |
| doppler_bdf9 | 600 | 3 | 0.002 | 6863 | 4 | -77.955 | -100.006 | 0.019 | -1070012.814 | 4424 | 11 |
| doppler_bdf9 | 600 | 3 | 0.005 | 6863 | 4 | -77.958 | -100.006 | 0.019 | -1070049.08 | 4424 | 10 |
| doppler_bdf9 | 600 | 3 | 0.01 | 6863 | 4 | -77.958 | -100.006 | 0.019 | -1070048.99 | 4424 | 10 |
| doppler_bdf9 | 600 | 11 | 0.002 | 6863 | 4 | -77.996 | -100.006 | 0.019 | -1070567.412 | 4424 | 0 |
| doppler_bdf9 | 600 | 11 | 0.005 | 6863 | 4 | -77.995 | -100.006 | 0.019 | -1070556.458 | 4424 | 0 |
| doppler_bdf9 | 600 | 11 | 0.01 | 6863 | 4 | -77.997 | -100.006 | 0.019 | -1070584.15 | 4424 | 0 |
| no_hook | 30 | 3 | 0.002 | 5540 | 1870 | -94.131 | -100.004 | 0.018 | -1042966.425 | 3343 | 73 |
| no_hook | 30 | 3 | 0.005 | 5540 | 1870 | -94.142 | -100.004 | 0.018 | -1043090.442 | 3343 | 72 |
| no_hook | 30 | 3 | 0.01 | 5540 | 1870 | -94.142 | -100.004 | 0.018 | -1043088.463 | 3343 | 72 |
| no_hook | 30 | 11 | 0.002 | 5540 | 1870 | -93.144 | -100.004 | 0.016 | -1032037.304 | 3343 | 35 |
| no_hook | 30 | 11 | 0.005 | 5540 | 1870 | -93.134 | -100.004 | 0.016 | -1031925.611 | 3343 | 35 |
| no_hook | 30 | 11 | 0.01 | 5540 | 1870 | -93.134 | -100.004 | 0.016 | -1031922.541 | 3343 | 35 |
| no_hook | 120 | 3 | 0.002 | 5527 | 1883 | -95.173 | -100.004 | 0.018 | -1052037.882 | 3299 | 64 |
| no_hook | 120 | 3 | 0.005 | 5527 | 1883 | -95.183 | -100.004 | 0.017 | -1052156.793 | 3299 | 63 |
| no_hook | 120 | 3 | 0.01 | 5527 | 1883 | -95.183 | -100.004 | 0.017 | -1052157.261 | 3299 | 63 |
| no_hook | 120 | 11 | 0.002 | 5527 | 1883 | -94.151 | -100.004 | 0.016 | -1040749.766 | 3299 | 17 |
| no_hook | 120 | 11 | 0.005 | 5527 | 1883 | -94.141 | -100.004 | 0.017 | -1040631.061 | 3299 | 17 |
| no_hook | 120 | 11 | 0.01 | 5527 | 1883 | -94.141 | -100.004 | 0.017 | -1040631.54 | 3299 | 17 |
| no_hook | 600 | 3 | 0.002 | 4632 | 2778 | -95.248 | -100.004 | 0.016 | -882381.904 | 3232 | 26 |
| no_hook | 600 | 3 | 0.005 | 4632 | 2778 | -95.261 | -100.004 | 0.016 | -882496.552 | 3232 | 25 |
| no_hook | 600 | 3 | 0.01 | 4632 | 2778 | -95.261 | -100.004 | 0.016 | -882496.552 | 3232 | 25 |
| no_hook | 600 | 11 | 0.002 | 4632 | 2778 | -94.794 | -100.004 | 0.015 | -878176.076 | 3232 | 8 |
| no_hook | 600 | 11 | 0.005 | 4632 | 2778 | -94.789 | -100.004 | 0.015 | -878128.068 | 3232 | 8 |
| no_hook | 600 | 11 | 0.01 | 4632 | 2778 | -94.789 | -100.004 | 0.015 | -878128.068 | 3232 | 8 |
| zora_0469 | 30 | 3 | 0.002 | 1325 | 0 | -92.23 | -98.302 | 0.001 | -244409.471 | 703 | 0 |
| zora_0469 | 30 | 3 | 0.005 | 1325 | 0 | -92.23 | -98.302 | 0.001 | -244409.471 | 703 | 0 |
| zora_0469 | 30 | 3 | 0.01 | 1325 | 0 | -92.23 | -98.302 | 0.001 | -244409.471 | 703 | 0 |
| zora_0469 | 30 | 11 | 0.002 | 1325 | 0 | -92.23 | -98.302 | 0.001 | -244410.32 | 703 | 0 |
| zora_0469 | 30 | 11 | 0.005 | 1325 | 0 | -92.23 | -98.302 | 0.001 | -244410.32 | 703 | 0 |
| zora_0469 | 30 | 11 | 0.01 | 1325 | 0 | -92.23 | -98.302 | 0.001 | -244410.32 | 703 | 0 |
| zora_0469 | 120 | 3 | 0.002 | 1325 | 0 | -92.179 | -97.999 | 0.001 | -244273.427 | 414 | 0 |
| zora_0469 | 120 | 3 | 0.005 | 1325 | 0 | -92.179 | -97.999 | 0.001 | -244273.427 | 414 | 0 |
| zora_0469 | 120 | 3 | 0.01 | 1325 | 0 | -92.179 | -97.999 | 0.001 | -244273.427 | 414 | 0 |
| zora_0469 | 120 | 11 | 0.002 | 1325 | 0 | -92.179 | -97.999 | 0.001 | -244274.274 | 414 | 0 |
| zora_0469 | 120 | 11 | 0.005 | 1325 | 0 | -92.179 | -97.999 | 0.001 | -244274.274 | 414 | 0 |
| zora_0469 | 120 | 11 | 0.01 | 1325 | 0 | -92.179 | -97.999 | 0.001 | -244274.274 | 414 | 0 |
| zora_0469 | 600 | 3 | 0.002 | 1323 | 2 | -91.962 | -97.212 | 0.0 | -243331.763 | 381 | 0 |
| zora_0469 | 600 | 3 | 0.005 | 1323 | 2 | -91.962 | -97.212 | 0.0 | -243331.763 | 381 | 0 |
| zora_0469 | 600 | 3 | 0.01 | 1323 | 2 | -91.962 | -97.212 | 0.0 | -243331.763 | 381 | 0 |
| zora_0469 | 600 | 11 | 0.002 | 1323 | 2 | -91.962 | -97.212 | 0.0 | -243331.763 | 381 | 0 |
| zora_0469 | 600 | 11 | 0.005 | 1323 | 2 | -91.962 | -97.212 | 0.0 | -243331.763 | 381 | 0 |
| zora_0469 | 600 | 11 | 0.01 | 1323 | 2 | -91.962 | -97.212 | 0.0 | -243331.763 | 381 | 0 |

### train grid, resim (sensitivity)

| group | N | K | threshold | n_entered | n_not_enterable | mean_pct | median_pct | share_pos | sum_usd | n_big_vs_liq | n_exit_A |
|---|---|---|---|---|---|---|---|---|---|---|---|
| clanker_v41 | 120 | 3 | 0.002 | 2919 | 146 | -3.908 | -3.181 | 0.004 | -22812.868 | 2242 | 2 |
| clanker_v41 | 120 | 3 | 0.005 | 2919 | 146 | -3.908 | -3.181 | 0.004 | -22812.868 | 2242 | 2 |
| clanker_v41 | 120 | 3 | 0.01 | 2919 | 146 | -3.908 | -3.181 | 0.004 | -22812.867 | 2242 | 2 |
| clanker_v41 | 120 | 11 | 0.002 | 2919 | 146 | -3.934 | -3.181 | 0.004 | -22965.51 | 2242 | 0 |
| clanker_v41 | 120 | 11 | 0.005 | 2919 | 146 | -3.935 | -3.181 | 0.004 | -22970.56 | 2242 | 0 |
| clanker_v41 | 120 | 11 | 0.01 | 2919 | 146 | -3.932 | -3.181 | 0.004 | -22956.236 | 2242 | 0 |
| clanker_v41 | 600 | 3 | 0.002 | 2923 | 142 | -3.535 | -3.179 | 0.003 | -20665.218 | 2211 | 1 |
| clanker_v41 | 600 | 3 | 0.005 | 2923 | 142 | -3.535 | -3.179 | 0.003 | -20665.218 | 2211 | 1 |
| clanker_v41 | 600 | 3 | 0.01 | 2923 | 142 | -3.535 | -3.179 | 0.003 | -20665.265 | 2211 | 1 |
| clanker_v41 | 600 | 11 | 0.002 | 2923 | 142 | -3.557 | -3.179 | 0.003 | -20793.688 | 2211 | 0 |
| clanker_v41 | 600 | 11 | 0.005 | 2923 | 142 | -3.556 | -3.179 | 0.003 | -20788.238 | 2211 | 0 |
| clanker_v41 | 600 | 11 | 0.01 | 2923 | 142 | -3.558 | -3.179 | 0.003 | -20797.527 | 2211 | 0 |
| doppler_bdf9 | 30 | 3 | 0.002 | 6859 | 8 | 0.24 | -3.147 | 0.082 | 3292.849 | 4248 | 51 |
| doppler_bdf9 | 30 | 3 | 0.005 | 6859 | 8 | 0.217 | -3.147 | 0.082 | 2981.775 | 4248 | 50 |
| doppler_bdf9 | 30 | 3 | 0.01 | 6859 | 8 | 0.243 | -3.147 | 0.083 | 3328.197 | 4248 | 50 |
| doppler_bdf9 | 30 | 11 | 0.002 | 6859 | 8 | 1.31 | -3.147 | 0.08 | 17964.796 | 4248 | 10 |
| doppler_bdf9 | 30 | 11 | 0.005 | 6859 | 8 | 1.377 | -3.147 | 0.081 | 18884.204 | 4248 | 10 |
| doppler_bdf9 | 30 | 11 | 0.01 | 6859 | 8 | 1.38 | -3.147 | 0.081 | 18930.296 | 4248 | 10 |
| doppler_bdf9 | 120 | 3 | 0.002 | 6861 | 6 | -7.082 | -3.147 | 0.06 | -97180.391 | 4288 | 29 |
| doppler_bdf9 | 120 | 3 | 0.005 | 6861 | 6 | -7.084 | -3.147 | 0.06 | -97206.674 | 4288 | 28 |
| doppler_bdf9 | 120 | 3 | 0.01 | 6861 | 6 | -7.083 | -3.147 | 0.06 | -97189.296 | 4288 | 28 |
| doppler_bdf9 | 120 | 11 | 0.002 | 6861 | 6 | -7.05 | -3.147 | 0.059 | -96746.758 | 4288 | 1 |
| doppler_bdf9 | 120 | 11 | 0.005 | 6861 | 6 | -7.0 | -3.147 | 0.059 | -96052.457 | 4288 | 1 |
| doppler_bdf9 | 120 | 11 | 0.01 | 6861 | 6 | -6.996 | -3.147 | 0.059 | -96000.484 | 4288 | 1 |
| doppler_bdf9 | 600 | 3 | 0.002 | 6863 | 4 | -5.927 | -3.147 | 0.035 | -81352.889 | 4424 | 11 |
| doppler_bdf9 | 600 | 3 | 0.005 | 6863 | 4 | -5.93 | -3.147 | 0.035 | -81388.595 | 4424 | 10 |
| doppler_bdf9 | 600 | 3 | 0.01 | 6863 | 4 | -5.93 | -3.147 | 0.035 | -81388.505 | 4424 | 10 |
| doppler_bdf9 | 600 | 11 | 0.002 | 6863 | 4 | -5.964 | -3.147 | 0.034 | -81867.129 | 4424 | 0 |
| doppler_bdf9 | 600 | 11 | 0.005 | 6863 | 4 | -5.964 | -3.147 | 0.034 | -81868.705 | 4424 | 0 |
| doppler_bdf9 | 600 | 11 | 0.01 | 6863 | 4 | -5.967 | -3.147 | 0.034 | -81896.25 | 4424 | 0 |
| no_hook | 30 | 3 | 0.002 | 5540 | 1870 | -32.647 | -4.078 | 0.025 | -361725.424 | 3343 | 69 |
| no_hook | 30 | 3 | 0.005 | 5540 | 1870 | -32.643 | -4.078 | 0.025 | -361685.313 | 3343 | 69 |
| no_hook | 30 | 3 | 0.01 | 5540 | 1870 | -32.643 | -4.078 | 0.025 | -361682.215 | 3343 | 69 |
| no_hook | 30 | 11 | 0.002 | 5540 | 1870 | -31.697 | -4.08 | 0.023 | -351201.001 | 3343 | 32 |
| no_hook | 30 | 11 | 0.005 | 5540 | 1870 | -31.696 | -4.08 | 0.023 | -351194.949 | 3343 | 32 |
| no_hook | 30 | 11 | 0.01 | 5540 | 1870 | -31.697 | -4.08 | 0.023 | -351206.893 | 3343 | 32 |
| no_hook | 120 | 3 | 0.002 | 5527 | 1883 | -37.264 | -4.075 | 0.022 | -411912.594 | 3299 | 59 |
| no_hook | 120 | 3 | 0.005 | 5527 | 1883 | -37.271 | -4.075 | 0.021 | -411994.882 | 3299 | 58 |
| no_hook | 120 | 3 | 0.01 | 5527 | 1883 | -37.271 | -4.075 | 0.021 | -411996.666 | 3299 | 58 |
| no_hook | 120 | 11 | 0.002 | 5527 | 1883 | -36.495 | -4.078 | 0.02 | -403414.725 | 3299 | 10 |
| no_hook | 120 | 11 | 0.005 | 5527 | 1883 | -36.469 | -4.078 | 0.02 | -403133.348 | 3299 | 10 |
| no_hook | 120 | 11 | 0.01 | 5527 | 1883 | -36.475 | -4.078 | 0.02 | -403191.086 | 3299 | 10 |
| no_hook | 600 | 3 | 0.002 | 4632 | 2778 | -26.724 | -2.152 | 0.02 | -247567.589 | 3232 | 18 |
| no_hook | 600 | 3 | 0.005 | 4632 | 2778 | -26.725 | -2.152 | 0.02 | -247578.541 | 3232 | 18 |
| no_hook | 600 | 3 | 0.01 | 4632 | 2778 | -26.783 | -2.152 | 0.02 | -248113.609 | 3232 | 17 |
| no_hook | 600 | 11 | 0.002 | 4632 | 2778 | -26.399 | -2.152 | 0.019 | -244564.821 | 3232 | 3 |
| no_hook | 600 | 11 | 0.005 | 4632 | 2778 | -26.473 | -2.153 | 0.019 | -245244.391 | 3232 | 2 |
| no_hook | 600 | 11 | 0.01 | 4632 | 2778 | -26.506 | -2.154 | 0.019 | -245550.85 | 3232 | 2 |
| zora_0469 | 30 | 3 | 0.002 | 1325 | 0 | -1.246 | -1.424 | 0.181 | -3301.909 | 703 | 0 |
| zora_0469 | 30 | 3 | 0.005 | 1325 | 0 | -1.246 | -1.424 | 0.181 | -3301.909 | 703 | 0 |
| zora_0469 | 30 | 3 | 0.01 | 1325 | 0 | -1.246 | -1.424 | 0.181 | -3301.909 | 703 | 0 |
| zora_0469 | 30 | 11 | 0.002 | 1325 | 0 | -1.247 | -1.424 | 0.18 | -3303.958 | 703 | 0 |
| zora_0469 | 30 | 11 | 0.005 | 1325 | 0 | -1.247 | -1.424 | 0.18 | -3303.958 | 703 | 0 |
| zora_0469 | 30 | 11 | 0.01 | 1325 | 0 | -1.247 | -1.424 | 0.18 | -3303.958 | 703 | 0 |
| zora_0469 | 120 | 3 | 0.002 | 1325 | 0 | -1.74 | -1.853 | 0.094 | -4612.079 | 414 | 0 |
| zora_0469 | 120 | 3 | 0.005 | 1325 | 0 | -1.74 | -1.853 | 0.094 | -4612.079 | 414 | 0 |
| zora_0469 | 120 | 3 | 0.01 | 1325 | 0 | -1.74 | -1.853 | 0.094 | -4612.079 | 414 | 0 |
| zora_0469 | 120 | 11 | 0.002 | 1325 | 0 | -1.741 | -1.853 | 0.094 | -4613.277 | 414 | 0 |
| zora_0469 | 120 | 11 | 0.005 | 1325 | 0 | -1.741 | -1.853 | 0.094 | -4613.277 | 414 | 0 |
| zora_0469 | 120 | 11 | 0.01 | 1325 | 0 | -1.741 | -1.853 | 0.094 | -4613.277 | 414 | 0 |
| zora_0469 | 600 | 3 | 0.002 | 1323 | 2 | -1.953 | -1.898 | 0.031 | -5166.995 | 381 | 0 |
| zora_0469 | 600 | 3 | 0.005 | 1323 | 2 | -1.953 | -1.898 | 0.031 | -5166.995 | 381 | 0 |
| zora_0469 | 600 | 3 | 0.01 | 1323 | 2 | -1.953 | -1.898 | 0.031 | -5166.995 | 381 | 0 |
| zora_0469 | 600 | 11 | 0.002 | 1323 | 2 | -1.953 | -1.898 | 0.031 | -5168.289 | 381 | 0 |
| zora_0469 | 600 | 11 | 0.005 | 1323 | 2 | -1.953 | -1.898 | 0.031 | -5168.289 | 381 | 0 |
| zora_0469 | 600 | 11 | 0.01 | 1323 | 2 | -1.953 | -1.898 | 0.031 | -5168.289 | 381 | 0 |

### summary (all rows of summary.csv)

| mode | half | group | filter | n_pools_in_half | n_excluded_pre_sim | n_not_enterable | n_entered_in_filter | sum_usd | sum_pct_of_stakes | mean_pct | median_pct | share_profit | top5_sum_usd | sum_usd_without_top5 | NEGATIVE_WITHOUT_TOP5 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| hist | train | clanker_v41 | all | 3065 | 0 | 146 | 2919 | -578571 | -289285 | -99.1 | -100.0 | 0.001 | 408 | -578979 | True |
| hist | train | clanker_v41 | sellable_only | 3065 | 0 | 146 | 37 | -5537 | -2769 | -74.83 | -99.69 | 0.081 | 394 | -5931 | True |
| hist | train | clanker_v41 | excl_big_vs_liq | 3065 | 0 | 146 | 677 | -130384 | -65192 | -96.3 | -100.0 | 0.004 | 408 | -130791 | True |
| hist | train | clanker_v41 | sellable_and_excl_big | 3065 | 0 | 146 | 33 | -4738 | -2369 | -71.78 | -99.34 | 0.091 | 394 | -5131 | True |
| hist | train | clanker_v41 | excl_buy_impact_gt_100pct(extra) | 3065 | 0 | 146 | 2812 | -557172 | -278586 | -99.07 | -100.0 | 0.001 | 408 | -557579 | True |
| hist | train | doppler_bdf9 | all | 6867 | 0 | 8 | 6859 | -642879 | -321439 | -46.86 | -100.01 | 0.066 | 387936 | -1030815 | True |
| hist | train | doppler_bdf9 | sellable_only | 6867 | 0 | 8 | 681 | 163884 | 81942 | 120.33 | -0.67 | 0.261 | 205136 | -41252 | True |
| hist | train | doppler_bdf9 | excl_big_vs_liq | 6867 | 0 | 8 | 2611 | 168897 | 84448 | 32.34 | -10.79 | 0.16 | 376316 | -207419 | True |
| hist | train | doppler_bdf9 | sellable_and_excl_big | 6867 | 0 | 8 | 586 | 163986 | 81993 | 139.92 | -0.66 | 0.276 | 192774 | -28788 | True |
| hist | train | doppler_bdf9 | excl_buy_impact_gt_100pct(extra) | 6867 | 0 | 8 | 6420 | -963974 | -481987 | -75.08 | -100.01 | 0.066 | 997 | -964971 | True |
| hist | train | no_hook | all | 7422 | 12 | 1870 | 5540 | -1031923 | -515961 | -93.13 | -100.0 | 0.016 | 2504 | -1034426 | True |
| hist | train | no_hook | sellable_only | 7422 | 12 | 1870 | 209 | 9620 | 4810 | 23.01 | -15.56 | 0.411 | 2412 | 7208 | False |
| hist | train | no_hook | excl_big_vs_liq | 7422 | 12 | 1870 | 2197 | -371997 | -185999 | -84.66 | -100.0 | 0.038 | 2422 | -374420 | True |
| hist | train | no_hook | sellable_and_excl_big | 7422 | 12 | 1870 | 159 | 16639 | 8319 | 52.32 | 1.74 | 0.516 | 2412 | 14227 | False |
| hist | train | no_hook | excl_buy_impact_gt_100pct(extra) | 7422 | 12 | 1870 | 3309 | -589265 | -294633 | -89.04 | -100.01 | 0.027 | 2422 | -591688 | True |
| hist | train | zora_0469 | all | 1325 | 0 | 2 | 1323 | -243332 | -121666 | -91.96 | -97.21 | 0.0 | -155 | -243176 | True |
| hist | train | zora_0469 | sellable_only | 1325 | 0 | 2 | 12 | -1992 | -996 | -83.0 | -88.86 | 0.0 | -645 | -1347 | True |
| hist | train | zora_0469 | excl_big_vs_liq | 1325 | 0 | 2 | 942 | -168693 | -84346 | -89.54 | -95.62 | 0.0 | -155 | -168537 | True |
| hist | train | zora_0469 | sellable_and_excl_big | 1325 | 0 | 2 | 10 | -1658 | -829 | -82.92 | -88.86 | 0.0 | -686 | -973 | True |
| hist | train | zora_0469 | excl_buy_impact_gt_100pct(extra) | 1325 | 0 | 2 | 1131 | -205009 | -102504 | -90.63 | -96.26 | 0.0 | -155 | -204854 | True |
| hist | test | clanker_v41 | all | 3810 | 0 | 242 | 3568 | -698033 | -349017 | -97.82 | -100.0 | 0.008 | 917 | -698950 | True |
| hist | test | clanker_v41 | sellable_only | 3810 | 0 | 242 | 64 | -6302 | -3151 | -49.24 | -92.67 | 0.172 | 917 | -7219 | True |
| hist | test | clanker_v41 | excl_big_vs_liq | 3810 | 0 | 242 | 975 | -181760 | -90880 | -93.21 | -100.0 | 0.028 | 917 | -182676 | True |
| hist | test | clanker_v41 | sellable_and_excl_big | 3810 | 0 | 242 | 61 | -5809 | -2905 | -47.62 | -90.81 | 0.18 | 917 | -6726 | True |
| hist | test | clanker_v41 | excl_buy_impact_gt_100pct(extra) | 3810 | 0 | 242 | 3453 | -675859 | -337930 | -97.87 | -100.0 | 0.008 | 917 | -676776 | True |
| hist | test | doppler_bdf9 | all | 4667 | 0 | 0 | 4667 | -855289 | -427644 | -91.63 | -100.01 | 0.017 | 1523 | -856812 | True |
| hist | test | doppler_bdf9 | sellable_only | 4667 | 0 | 0 | 229 | -8024 | -4012 | -17.52 | -0.67 | 0.271 | 1060 | -9084 | True |
| hist | test | doppler_bdf9 | excl_big_vs_liq | 4667 | 0 | 0 | 956 | -118560 | -59280 | -62.01 | -100.01 | 0.075 | 931 | -119491 | True |
| hist | test | doppler_bdf9 | sellable_and_excl_big | 4667 | 0 | 0 | 196 | -4440 | -2220 | -11.33 | -0.67 | 0.281 | 787 | -5227 | True |
| hist | test | doppler_bdf9 | excl_buy_impact_gt_100pct(extra) | 4667 | 0 | 0 | 4540 | -831746 | -415873 | -91.6 | -100.01 | 0.017 | 931 | -832677 | True |
| hist | test | no_hook | all | 5684 | 5 | 678 | 5001 | -828960 | -414480 | -82.88 | -100.0 | 0.042 | 15438 | -844398 | True |
| hist | test | no_hook | sellable_only | 5684 | 5 | 678 | 441 | 35690 | 17845 | 40.46 | -18.74 | 0.458 | 15438 | 20252 | False |
| hist | test | no_hook | excl_big_vs_liq | 5684 | 5 | 678 | 3169 | -476024 | -238012 | -75.11 | -100.01 | 0.06 | 15425 | -491449 | True |
| hist | test | no_hook | sellable_and_excl_big | 5684 | 5 | 678 | 395 | 35052 | 17526 | 44.37 | -6.58 | 0.471 | 15425 | 19628 | False |
| hist | test | no_hook | excl_buy_impact_gt_100pct(extra) | 5684 | 5 | 678 | 3656 | -575610 | -287805 | -78.72 | -100.01 | 0.057 | 2664 | -578273 | True |
| hist | test | zora_0469 | all | 1813 | 0 | 0 | 1813 | -323235 | -161617 | -89.14 | -98.42 | 0.001 | 123 | -323358 | True |
| hist | test | zora_0469 | sellable_only | 1813 | 0 | 0 | 45 | -5249 | -2624 | -58.32 | -44.23 | 0.0 | -242 | -5007 | True |
| hist | test | zora_0469 | excl_big_vs_liq | 1813 | 0 | 0 | 1263 | -216328 | -108164 | -85.64 | -93.28 | 0.001 | 57 | -216384 | True |
| hist | test | zora_0469 | sellable_and_excl_big | 1813 | 0 | 0 | 39 | -4136 | -2068 | -53.03 | -43.09 | 0.0 | -242 | -3894 | True |
| hist | test | zora_0469 | excl_buy_impact_gt_100pct(extra) | 1813 | 0 | 0 | 1684 | -297598 | -148799 | -88.36 | -97.3 | 0.001 | 123 | -297721 | True |
| resim | train | clanker_v41 | all | 3065 | 0 | 142 | 2923 | -20665 | -10333 | -3.53 | -3.18 | 0.003 | 202 | -20868 | True |
| resim | train | clanker_v41 | sellable_only | 3065 | 0 | 142 | 37 | -600 | -300 | -8.11 | -2.38 | 0.054 | 160 | -760 | True |
| resim | train | clanker_v41 | excl_big_vs_liq | 3065 | 0 | 142 | 712 | -6806 | -3403 | -4.78 | -2.34 | 0.01 | 202 | -7008 | True |
| resim | train | clanker_v41 | sellable_and_excl_big | 3065 | 0 | 142 | 33 | -580 | -290 | -8.78 | -2.39 | 0.061 | 159 | -739 | True |
| resim | train | clanker_v41 | excl_buy_impact_gt_100pct(extra) | 3065 | 0 | 142 | 2816 | -20010 | -10005 | -3.55 | -3.18 | 0.003 | 202 | -20212 | True |
| resim | train | doppler_bdf9 | all | 6867 | 0 | 8 | 6859 | 18930 | 9465 | 1.38 | -3.15 | 0.081 | 105763 | -86833 | True |
| resim | train | doppler_bdf9 | sellable_only | 6867 | 0 | 8 | 681 | 41588 | 20794 | 30.53 | -0.6 | 0.294 | 64219 | -22631 | True |
| resim | train | doppler_bdf9 | excl_big_vs_liq | 6867 | 0 | 8 | 2611 | 20951 | 10475 | 4.01 | -0.6 | 0.175 | 83451 | -62500 | True |
| resim | train | doppler_bdf9 | sellable_and_excl_big | 6867 | 0 | 8 | 586 | 20828 | 10414 | 17.77 | -0.6 | 0.288 | 41544 | -20716 | True |
| resim | train | doppler_bdf9 | excl_buy_impact_gt_100pct(extra) | 6867 | 0 | 8 | 6420 | -90249 | -45125 | -7.03 | -3.15 | 0.075 | 2693 | -92942 | True |
| resim | train | no_hook | all | 7422 | 12 | 2778 | 4632 | -244565 | -122282 | -26.4 | -2.15 | 0.019 | 2820 | -247385 | True |
| resim | train | no_hook | sellable_only | 7422 | 12 | 2778 | 193 | -2779 | -1389 | -7.2 | -5.85 | 0.389 | 2265 | -5044 | True |
| resim | train | no_hook | excl_big_vs_liq | 7422 | 12 | 2778 | 1400 | -8986 | -4493 | -3.21 | -2.14 | 0.055 | 2265 | -11251 | True |
| resim | train | no_hook | sellable_and_excl_big | 7422 | 12 | 2778 | 144 | 4486 | 2243 | 15.58 | 0.78 | 0.507 | 2265 | 2221 | False |
| resim | train | no_hook | excl_buy_impact_gt_100pct(extra) | 7422 | 12 | 2778 | 2442 | -30715 | -15357 | -6.29 | -2.14 | 0.032 | 2265 | -32980 | True |
| resim | train | zora_0469 | all | 1325 | 0 | 0 | 1325 | -3302 | -1651 | -1.25 | -1.42 | 0.181 | 132 | -3434 | True |
| resim | train | zora_0469 | sellable_only | 1325 | 0 | 0 | 12 | -211 | -106 | -8.81 | -1.73 | 0.417 | 25 | -236 | True |
| resim | train | zora_0469 | excl_big_vs_liq | 1325 | 0 | 0 | 622 | -1309 | -654 | -1.05 | -1.57 | 0.207 | 75 | -1383 | True |
| resim | train | zora_0469 | sellable_and_excl_big | 1325 | 0 | 0 | 3 | -24 | -12 | -4.03 | -1.99 | 0.0 | -24 | 0 | False |
| resim | train | zora_0469 | excl_buy_impact_gt_100pct(extra) | 1325 | 0 | 0 | 1116 | -2122 | -1061 | -0.95 | -1.6 | 0.21 | 114 | -2237 | True |
| resim | test | clanker_v41 | all | 3810 | 0 | 241 | 3569 | -39954 | -19977 | -5.6 | -3.16 | 0.01 | 600 | -40553 | True |
| resim | test | clanker_v41 | sellable_only | 3810 | 0 | 241 | 64 | -1448 | -724 | -11.31 | -2.98 | 0.172 | 585 | -2033 | True |
| resim | test | clanker_v41 | excl_big_vs_liq | 3810 | 0 | 241 | 1015 | -9840 | -4920 | -4.85 | -2.38 | 0.031 | 600 | -10440 | True |
| resim | test | clanker_v41 | sellable_and_excl_big | 3810 | 0 | 241 | 62 | -1423 | -712 | -11.48 | -2.98 | 0.177 | 585 | -2009 | True |
| resim | test | clanker_v41 | excl_buy_impact_gt_100pct(extra) | 3810 | 0 | 241 | 3451 | -39371 | -19686 | -5.7 | -3.16 | 0.009 | 600 | -39971 | True |
| resim | test | doppler_bdf9 | all | 4667 | 0 | 0 | 4667 | -32048 | -16024 | -3.43 | -3.16 | 0.019 | 2677 | -34725 | True |
| resim | test | doppler_bdf9 | sellable_only | 4667 | 0 | 0 | 229 | -1832 | -916 | -4.0 | -0.6 | 0.253 | 2398 | -4230 | True |
| resim | test | doppler_bdf9 | excl_big_vs_liq | 4667 | 0 | 0 | 956 | -7993 | -3997 | -4.18 | -3.19 | 0.07 | 2480 | -10473 | True |
| resim | test | doppler_bdf9 | sellable_and_excl_big | 4667 | 0 | 0 | 196 | -1914 | -957 | -4.88 | -0.6 | 0.25 | 2398 | -4313 | True |
| resim | test | doppler_bdf9 | excl_buy_impact_gt_100pct(extra) | 4667 | 0 | 0 | 4540 | -31640 | -15820 | -3.48 | -3.16 | 0.018 | 2480 | -34121 | True |
| resim | test | no_hook | all | 5684 | 5 | 2994 | 2685 | -137711 | -68856 | -25.64 | -13.94 | 0.065 | 72113 | -209824 | True |
| resim | test | no_hook | sellable_only | 5684 | 5 | 2994 | 308 | -1229 | -614 | -1.99 | -0.02 | 0.494 | 2147 | -3375 | True |
| resim | test | no_hook | excl_big_vs_liq | 5684 | 5 | 2994 | 956 | -10137 | -5068 | -5.3 | -2.13 | 0.162 | 2147 | -12284 | True |
| resim | test | no_hook | sellable_and_excl_big | 5684 | 5 | 2994 | 281 | 3138 | 1569 | 5.58 | 1.79 | 0.541 | 2147 | 992 | False |
| resim | test | no_hook | excl_buy_impact_gt_100pct(extra) | 5684 | 5 | 2994 | 1382 | -20687 | -10344 | -7.48 | -2.14 | 0.113 | 2147 | -22834 | True |
| resim | test | zora_0469 | all | 1813 | 0 | 0 | 1813 | -3915 | -1958 | -1.08 | -1.69 | 0.167 | 379 | -4294 | True |
| resim | test | zora_0469 | sellable_only | 1813 | 0 | 0 | 45 | -411 | -206 | -4.57 | -1.96 | 0.044 | 127 | -538 | True |
| resim | test | zora_0469 | excl_big_vs_liq | 1813 | 0 | 0 | 878 | -1907 | -954 | -1.09 | -1.77 | 0.151 | 208 | -2116 | True |
| resim | test | zora_0469 | sellable_and_excl_big | 1813 | 0 | 0 | 35 | -119 | -60 | -1.7 | -1.95 | 0.029 | -7 | -112 | True |
| resim | test | zora_0469 | excl_buy_impact_gt_100pct(extra) | 1813 | 0 | 0 | 1680 | -3182 | -1591 | -0.95 | -1.73 | 0.177 | 286 | -3468 | True |
