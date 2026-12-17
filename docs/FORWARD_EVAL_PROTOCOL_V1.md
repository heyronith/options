# Forward evaluation protocol v1

**Status:** frozen before any prospective sample. Not a promotion review.  
**Policy:** `research_paper_v1`  
**Fill model:** `conservative_limit_v1`

This protocol is recorded before Phase 6 engineering ACCEPT. Later scoring claims may use only this frozen split, purge, holdout, and reporting rule. The holdout is not tuned.

## Splits

- Chronological session splits only. No random splits.
- Final holdout is the last configured sessions and is fixed before any scoring claim.
- Adjacent folds purge overlapping label and holding horizons (900 s max hold).

## Reporting

Engineering ACCEPT may report:

- fixture replay/fill/policy tests passed
- prospective session count
- insufficient sample
- no promotion

The frozen minimum prospective sample is 20 filled sessions. Two sessions remain insufficient. Sample uncertainty is reported; synthetic profit is not edge.

Synthetic profit is not edge. No ranking score is emitted.

## Forbidden

- tuning on the holdout
- changing policy, fill model, fee version, latency version, or risk caps without a new policy version and a new frozen sample
- treating marks, mids, last trades, or closes as executable prices
