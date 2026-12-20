"""Production operator entrypoint checks with controlled SDK inputs.

The SDK responses, authorization files, and shifted clock are synthetic fixtures.
Local model weights are used when OPTIONSBETA_FORECAST_WEIGHTS=1.
No Webull authentication and no live orders.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _runner(root: Path, *, speed: int, mode: str) -> Path:
    script = root / "entrypoint_runner.py"
    script.write_text(
        textwrap.dedent(
            f"""
            import os, sys, time
            from datetime import datetime, timezone
            from pathlib import Path

            repo = Path({str(ROOT)!r})
            root = Path(__file__).resolve().parent
            sys.path.insert(0, str(repo / "tests"))
            sys.path.insert(0, str(repo / "src"))

            target = int(datetime(2026, 12, 21, 16, 0, tzinfo=timezone.utc).timestamp() * 1_000_000_000)
            real_ns = time.time_ns
            real_s = time.time
            started = real_ns()
            speed = {speed}
            def shifted_ns():
                return target + (real_ns() - started) * speed
            time.time_ns = shifted_ns
            time.time = lambda: shifted_ns() / 1_000_000_000

            import sdk_fixture_7891200762 as fixture
            import optionsbeta.market_data.probe as probe
            probe._clients = lambda *args, **kwargs: fixture.clients()

            from optionsbeta.activation.review import current_git_head
            local = root / ".local"
            local.mkdir(exist_ok=True)
            session_id = "monday-integrated-7891200762"
            def write(name, text):
                (local / name).write_text(text, encoding="utf-8")
            for name, mode in (("session_discovery.txt", "read_only_discovery"), ("session_preflight.txt", "read_only_preflight")):
                write(name, "OPTIONSBETA_SESSION_AUTHORIZATION\\n"
                      f"session_id: {{session_id}}\\nmode: {{mode}}\\nscope: aapl_rule_v1_0_14_dte\\n"
                      "expires_utc: 2026-12-21T20:50:00Z\\nowner_statement: controlled offline authorization fixture\\n")
            write("review.txt", "OPTIONSBETA_ACTIVATION_REVIEW\\n"
                  f"git_head: {{current_git_head()}}\\nstatus: ACCEPT\\nreviewer: controlled-fixture\\n"
                  "reviewed_utc: 2026-12-20T00:00:00Z\\n")
            write("verified_inputs.txt", (repo / ".local/verified_inputs.txt").read_text(encoding="utf-8"))
            write("attestation.txt", (repo / ".local/owner_attestation.txt").read_text(encoding="utf-8"))
            os.environ.update({{
                "OPTIONSBETA_ACTIVATION_REVIEW_PATH": str(local / "review.txt"),
                "OPTIONSBETA_VERIFIED_INPUTS_PATH": str(local / "verified_inputs.txt"),
                "OPTIONSBETA_OWNER_ATTESTATION_PATH": str(local / "attestation.txt"),
                "OPTIONSBETA_SHORTLIST_PATH": str(local / "shortlist.txt"),
                "OPTIONSBETA_PREFLIGHT_REPORT_PATH": str(local / "preflight_report.txt"),
                "OPTIONSBETA_PAPER_AUTHORIZATION_PATH": str(local / "session_paper.txt"),
                "HF_HUB_OFFLINE": "1",
                "TRANSFORMERS_OFFLINE": "1",
                "OPTIONSBETA_DASHBOARD_TOKEN": "controlled-fixture-token",
            }})
            os.chdir(root)
            from optionsbeta.operator.__main__ import main
            if {mode!r} == "discover":
                os.environ["OPTIONSBETA_SESSION_AUTHORIZATION_PATH"] = str(local / "session_discovery.txt")
                sys.argv = ["optionsbeta.operator", "discover", "--authorize-read-only"]
            else:
                os.environ["OPTIONSBETA_SESSION_AUTHORIZATION_PATH"] = str(local / "session_preflight.txt")
                sys.argv = ["optionsbeta.operator", "session", "--authorize-read-only",
                            "--paper-authorization", str(local / "session_paper.txt"), "--poll-seconds", "1"]
            main()
            """
        ),
        encoding="utf-8",
    )
    return script


def _prepare(tmp_path: Path) -> None:
    if not (ROOT / ".local/verified_inputs.txt").is_file() or not (ROOT / ".local/owner_attestation.txt").is_file():
        pytest.skip("local verified inputs and attestation fixtures are unavailable")
    for name in ("config", "dashboard", "models"):
        source = ROOT / name
        if source.exists():
            (tmp_path / name).symlink_to(source, target_is_directory=True)


def _env() -> dict[str, str]:
    env = dict(os.environ)
    env["GIT_DIR"] = str(ROOT / ".git")
    env["GIT_WORK_TREE"] = str(ROOT)
    env.pop("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", None)
    return env


def test_production_discovery_entrypoint_freezes_bound_screened_membership(tmp_path: Path) -> None:
    _prepare(tmp_path)
    script = _runner(tmp_path, speed=1, mode="discover")
    result = subprocess.run(
        [sys.executable, str(script)],
        cwd=tmp_path,
        env=_env(),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
    payload = json.loads(result.stdout.strip().splitlines()[-1])
    assert payload["status"] == "discovered"
    assert payload["shortlist_screened"] is True
    assert 1 <= payload["shortlist_count"] <= 5
    marker = json.loads((tmp_path / ".local/shortlist.txt.screened").read_text(encoding="utf-8"))
    assert marker["session_id"] == "monday-integrated-7891200762"
    assert marker["session_date"] == "2026-12-21"
    assert marker["scope"] == "aapl_rule_v1_0_14_dte"
    shortlist = (tmp_path / ".local/shortlist.txt").read_text(encoding="utf-8").split()
    assert marker["shortlist"] == shortlist
    assert "synthetic-6" not in shortlist


@pytest.mark.skipif(os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1", reason="local model weights required")
def test_production_session_entrypoint_reaches_warmup_and_fails_closed_without_bar_amount(tmp_path: Path) -> None:
    """Controlled lifecycle through the operator session.

    Webull bar parsing does not carry traded amount, and production keeps
    allow_amount_proxy disabled. Kronos therefore rejects the forecast, and
    preflight must fail closed instead of producing a success report.
    """
    _prepare(tmp_path)
    discover = _runner(tmp_path, speed=1, mode="discover")
    discovered = subprocess.run(
        [sys.executable, str(discover)], cwd=tmp_path, env=_env(), capture_output=True, text=True, timeout=120
    )
    assert discovered.returncode == 0, discovered.stdout[-2000:] + discovered.stderr[-2000:]

    session = _runner(tmp_path, speed=20, mode="session")
    process = subprocess.Popen(
        [sys.executable, str(session)],
        cwd=tmp_path,
        env={**_env(), "OPTIONSBETA_FORECAST_WEIGHTS": "1"},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    import urllib.request

    snapshot = None
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and process.poll() is None:
        try:
            request = urllib.request.Request(
                "http://127.0.0.1:8787/api/snapshot",
                headers={"Authorization": "Bearer controlled-fixture-token"},
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                assert response.status == 200
                snapshot = json.loads(response.read().decode("utf-8"))
            if snapshot.get("phase") in {"WARMING_UP", "WARMUP"}:
                break
        except Exception:
            snapshot = None
        time.sleep(0.5)
    unauthorized = None
    try:
        urllib.request.urlopen("http://127.0.0.1:8787/api/snapshot", timeout=2)
    except urllib.error.HTTPError as exc:
        unauthorized = exc.code
    stdout, stderr = process.communicate(timeout=300)
    assert snapshot is not None, stdout[-2000:] + stderr[-2000:]
    assert unauthorized == 403
    assert snapshot["ledger"]["cash"] is None
    assert '"status": "connected"' in stdout
    assert '"underlying_bars": 256' in stdout
    assert '"warmup_state": "READY"' in stdout, stdout[-3000:]
    failed = json.loads((tmp_path / ".local/preflight_report.failed.json").read_text(encoding="utf-8"))
    assert failed["status"] == "NO-GO"
    reasons = failed["detail"]["last_batch"]["reasons"]
    assert "missing amount is rejected unless adapter proxy is explicitly enabled" in reasons
    assert failed["detail"]["last_batch"]["measurements"]["risk_diagnostic"]["risk_diagnostic_passed"] is True
    assert not (tmp_path / ".local/preflight_report.txt").exists()
    assert process.returncode != 0
    assert not (tmp_path / ".local/real-operator/session.sqlite").exists()
