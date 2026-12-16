# Vendored Kronos inference subset

**Upstream:** https://github.com/shiyu-coder/Kronos  
**Commit:** `67b630e67f6a18c9e9be918d9b4337c960db1e9a`  
**License:** MIT (`LICENSE`, Copyright (c) 2025 ShiYu)

Pinned inference files copied 2026-12-15:

| File | Upstream SHA-256 |
|---|---|
| `model/__init__.py` | `f8f856ca3fedadcaac97e196be23d1aeda1c3c9ffe8903d66d43ea3bcac6240c` |
| `model/kronos.py` | `0a5f90282e2039c2de0771473419715c845def154896dbd0f5747837e6241032` |
| `model/module.py` | `a07edbadc0e96804c8158c021bbc6063bb7cc43b34d7fc470d5c8ff2005a409f` |
| `LICENSE` | `acb2d194d378204e5f2be4dcd24d39ecac437903620c790c3315a96dab388fdc` |

Local packaging patches only:

1. `kronos.py` import `from model.module import *` → `from .module import *` so the subset loads as `optionsbeta.intelligence.vendor.kronos`.
2. Unused `sys.path.append("../")` / `import sys` removed.
3. `auto_regressive_inference(..., return_samples=False)` added. When `True`, the function returns un-averaged sample paths `[batch, sample, time, feat]` instead of the sample mean. Default remains the upstream mean. Model math is otherwise unchanged.

Do not load Chronos-3. Do not treat Kronos sample means as medians or calibrated quantiles.
