# Email to the business owners — Watchlist perimeter (scope_b) and CST / non-CST perimeters (scope_a)

**Subject:** RiskFlow – new perimeters: Watchlist (scope_b) and CST / non-CST (scope_a)

Hi,

The Watchlist perimeter you requested (point B1) is now computed in RiskFlow for scope_b, as a fourth perimeter next to All lines, Sain and Douteux.

How it is built:
- Each line of facility_lines is joined to counterparty_reference on ID_TIERS.
- A line is in the Watchlist when IND_CLIENT_SOUS_SURV_XBTX = '1'.
- For each quarter we use counterparty_reference of the same quarter, in its latest version. The versions of the two tables do not always match (e.g. 2024Q4: facilities v3x3, reference v1x0). For 2026Q2 both are v3x1.

Results for 2026Q2 (scope_b, v3x1):

| Perimeter | Lines | % of lines |
| --- | --- | --- |
| All lines | 5,737,383 | 100% |
| Sain | 5,255,719 | 91.6% |
| Douteux | 473,379 | 8.3% |
| Watchlist | 84,515 | 1.5% |

Watchlist: 15,374 counterparties.

Breakdown of the scope_b lines by watchlist status:

| Status | Lines | % of lines |
| --- | --- | --- |
| Flag = '1' (Watchlist) | 84,515 | 1.5% |
| Flag = '0' | 2,679,976 | 46.7% |
| ID_TIERS not found in counterparty_reference, or flag empty | 2,475,966 | 43.2% |
| No ID_TIERS | 496,926 | 8.7% |

Consistency checks:
- Sain and Douteux do not overlap.
- The Watchlist overlaps them, as expected: 83,465 Watchlist lines are Sain and 1,050 are Douteux.
- 8,285 lines are neither Sain nor Douteux (rating not filled). They are only in All lines.

Could you please confirm the following points:

1. Do these figures (84,515 lines, 15,374 counterparties) match your own view of the counterparties under surveillance for 2026Q2?
2. Definition: we keep only the value '1'. Values '0' and empty are treated as not in the Watchlist. Is that correct?
3. Reference version: for each quarter we take the latest version of counterparty_reference in that quarter, not necessarily the same version as facility_lines. Is that the right rule?
4. About half of the scope_b lines (51.9%) cannot be assessed for the Watchlist:
   - 496,926 lines (8.7%) have no ID_TIERS;
   - 2,475,966 lines (43.2%) have an ID_TIERS that is not found in counterparty_reference, or found with an empty flag.

   Today both are treated as not in the Watchlist. Is that acceptable, or is there another source or key to identify these counterparties?
5. A Watchlist line also appears in All lines and in Sain or Douteux: the perimeters are separate views, not a split. Is that fine for your analysis?
6. The 8,285 lines without rating are in neither Sain nor Douteux. Should they stay outside both perimeters?

Once you confirm, the Watchlist will be added to the perimeter filter of the dashboard.

## scope_a: CST / non-CST perimeters (for information)

The CST / non-CST split requested by the scope_a business owner (definition confirmed on 04/12/2026) is also in production.

How it is built:
- CST = lines that meet the five business filters FILTER_1 to FILTER_5 (substitution, exposure class / risk sub-type, risk transfer, securitisation / CVA / EQ, risk file), applied on the raw values of facility_lines.
- non-CST = every other line, including the lines where a condition cannot be evaluated (empty value).
- CST + non-CST = all scope_a lines: no line is lost or counted twice.
- Each perimeter is computed as its own run, with its own history, thresholds and anomalies. scope_a no longer has an "all lines" run.
- In the outputs and the dashboard, `perimeters_list` is always `CST` or `non-CST` for scope_a.

Results for 2026Q2 (scope_a, both run versions):

| Perimeter | v2x1 lines | % | v3x1 lines | % |
| --- | --- | --- | --- | --- |
| All scope_a lines | 5,668,051 | 100% | 5,737,383 | 100% |
| CST | 4,994,460 | 88.1% | 5,063,835 | 88.3% |
| non-CST | 673,591 | 11.9% | 673,548 | 11.7% |

Checked on the lines: CST + non-CST = all scope_a lines for both versions, and no line is outside the two perimeters.

CST contains only the risk sub-types SR_CC and SR_AAR.

Best regards
