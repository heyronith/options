# Phase 3 — status after synthetic foundation (3A–3D)

**Status:** **3A–3D local synthetic foundation COMPLETE** and merged.  
**Merge:** [PR #5](https://github.com/heyronith/options/pull/5) at exact head `646ca2e` → merge commit `4846b3c` (independent ACCEPT [comment 7752585397](https://github.com/heyronith/options/pull/5#issuecomment-7752585397); owner-authorized merge).  
**Defaults (unchanged):** `storage.enabled=false`, `allow_real_market_persistence=false`, R2 off, orders/live off.

This document no longer tracks A–C residuals. Remaining Phase 3 work is **3E / G1** and **3F / G2** only. **Phase 4 has not started.**

---

## Completed: synthetic foundation (3A–3D)

| Gate | Outcome |
|---|---|
| A Origin / rights boundary | Trusted synthetic capture factories; identity-bound `CaptureOrigin`; REAL/relabel denied; real unlock absent |
| B Publisher / worker durability | Same-publisher rebuild; partition accounting; B3 under budgets with post-pressure paired recovery asserts |
| C Decision-frame replay | Live admission vs storage loss; watermarks; multi-run selection; clock/no-pair/reconnect equivalence |
| Scoped PR #4 foundation | Retained as disabled synthetic development base |

Acceptance is **not** real-data rights clearance, production capacity certification, or permission to trade.

---

## Remaining Phase 3 (owner-gated)

| Subphase | Blocker | What happens next |
|---|---|---|
| **3E** | **G1** owner evidence | Record scope-specific retention/derived-use/expiration/revocation; narrow fence unlock that still fail-closes without valid evidence |
| **3F-synth** | **G2** owner authorization | Optional Cloudflare R2 synthetic-only client after bucket/creds + cost review |
| **3F-real** | **G1 + G2** + per-session Webull auth | Real persistence local and/or R2; still no fills / Phase 4 |

Owner packages (checklists only — not evidence, not provisioning):

- [G1_OWNER_EVIDENCE_PACKAGE.md](G1_OWNER_EVIDENCE_PACKAGE.md)
- [G2_R2_SETUP_PACKAGE.md](G2_R2_SETUP_PACKAGE.md)
- [G1_RIGHTS_INVESTIGATION.md](G1_RIGHTS_INVESTIGATION.md) (public-doc investigation; G1 still open)

---

## Explicit non-goals until further owner authorization

- No R2 bucket/API credential creation
- No real market-data persistence or authenticated Webull collection for storage
- No orders, live trading, or Phase 4
