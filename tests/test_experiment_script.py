"""End-to-end test: run scripts/run_experiment.py as a real subprocess."""

from __future__ import annotations

import sys as _sys
from pathlib import Path as _Path

_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from dualstack_layer import TagClient, free_tcp_port

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "run_experiment.py"
SERVE = ROOT / "scripts" / "serve.py"


class TestExperimentScript(unittest.TestCase):
    def test_quick_experiment_passes_and_reports_coexistence(self):
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tmp:
            report_path = Path(tmp.name)
        try:
            proc = subprocess.run(
                [sys.executable, str(SCRIPT), "--quick", "--report", str(report_path)],
                cwd=str(ROOT),
                capture_output=True,
                text=True,
                timeout=180,
            )
            self.assertEqual(
                proc.returncode, 0,
                f"experiment failed\n--- stdout ---\n{proc.stdout}\n--- stderr ---\n{proc.stderr}",
            )
            out = proc.stdout
            self.assertIn("EXPERIMENT_OK", out)
            # All four transitions reported with declared and kernel-measured peaks.
            self.assertRegex(out, r"RESULT switch old=dualstack new=split .*declared_peak=3 proc_peak=3")
            self.assertRegex(out, r"RESULT switch old=split new=dualstack .*declared_peak=3 proc_peak=3")
            self.assertRegex(out, r"RESULT switch old=split new=split .*declared_peak=4 proc_peak=4")
            # Partial occupancy scenarios both consistent.
            self.assertRegex(out, r"scenario=start_split_while_legacy_holds_ipv4 .*consistent=True")
            self.assertRegex(out, r"scenario=reload_half_bound_rollback_keeps_old_gen .*consistent=True")
            # Fleet had zero affinity mismatches.
            self.assertRegex(out, r"RESULT fleet clients=4 pings=\d+ affinity_mismatches=0 worker_errors=0")
            # The headline numeric answer is printed.
            self.assertIn("ANSWER dualstack<->split one switch needs 3 coexisting listener sockets", out)
            # JSON report was written to the requested path.
            self.assertTrue(report_path.exists())
            self.assertGreater(report_path.stat().st_size, 100)
        finally:
            try:
                report_path.unlink()
            except OSError:
                pass


class TestServeScript(unittest.TestCase):
    """Launch scripts/serve.py as a standalone service and talk to it."""

    def _run_serve(self, mode: str) -> tuple[subprocess.Popen, int]:
        port = free_tcp_port()
        proc = subprocess.Popen(
            [sys.executable, str(SERVE), "--port", str(port), "--mode", mode],
            cwd=str(ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

        def _cleanup_proc():
            if proc.poll() is None:
                proc.kill()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
            if proc.stdout is not None:
                try:
                    proc.stdout.close()
                except OSError:
                    pass

        self.addCleanup(_cleanup_proc)
        try:
            first = proc.stdout.readline()  # "listening ..." (flushed)
        except Exception:  # noqa: BLE001
            first = ""
        if "listening" not in first:
            proc.terminate()
            out = proc.stdout.read() if proc.stdout else ""
            self.fail(f"serve.py ({mode}) did not start:\n{first}\n{out}")
        return proc, port

    def test_serve_dualstack_serves_both_families(self):
        proc, port = self._run_serve("dualstack")
        v4 = TagClient("ipv4", "127.0.0.1", port, timeout=8)
        v6 = TagClient("ipv6", "::1", port, timeout=8)
        self.addCleanup(v4.close)
        self.addCleanup(v6.close)
        self.assertEqual(v4.welcome.handler_id, "serve-echo")
        self.assertEqual(v4.welcome.family, "ipv4")
        self.assertEqual(v6.welcome.family, "ipv6")
        self.assertIn("gen=1 handler=serve-echo family=ipv4", v4.ping("serve-v4"))
        self.assertIn("gen=1 handler=serve-echo family=ipv6", v6.ping("serve-v6"))
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            raise

    def test_serve_split_serves_two_listeners(self):
        proc, port = self._run_serve("split")
        v4 = TagClient("ipv4", "127.0.0.1", port, timeout=8)
        v6 = TagClient("ipv6", "::1", port, timeout=8)
        self.addCleanup(v4.close)
        self.addCleanup(v6.close)
        self.assertEqual(v4.welcome.family, "ipv4")
        self.assertEqual(v6.welcome.family, "ipv6")
        self.assertIn("handler=serve-echo", v4.ping())
        self.assertIn("handler=serve-echo", v6.ping())
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            raise


if __name__ == "__main__":
    unittest.main(verbosity=2)
