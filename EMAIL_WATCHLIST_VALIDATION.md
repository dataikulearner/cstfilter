# Email to the scope_b business owner — Watchlist perimeter: 2026Q2 results to validate

**Subject:** RiskFlow – Watchlist perimeter (scope_b): 2026Q2 results to validate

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

Best regards
