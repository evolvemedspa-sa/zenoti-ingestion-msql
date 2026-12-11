"""Offline checks for retrying HyperConnect pulls after a rejected bearer."""

import io
import os
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
with patch("dotenv.load_dotenv"), patch.dict(os.environ, {"ZENOTI_API_KEY": "offline-test-key"}):
    from Zenoti.zconnect import _client as client, _report_cli as cli, sync_hc


class TokenRejectedTests(unittest.TestCase):
    def test_hyperconnect_401_reaches_report_cli_as_auth_failure(self):
        for status, body in (
            (401, b'{"message": "Expired"}'),
            (401, b""),
            (401, b"<html>Unauthorized</html>"),
            (200, b'{"statusCode": 401}'),
        ):
            with self.subTest(status=status, body=body):
                response = requests.Response()
                response.status_code = status
                response._content = body
                session = Mock()
                session.post.return_value = response
                with patch.object(client, "hc_session", return_value=session), \
                        redirect_stderr(io.StringIO()) as stderr, self.assertRaises(SystemExit) as error:
                    cli.run_report(lambda: client.hc_post("/report", {}))
                self.assertEqual(error.exception.code, cli.HC_TOKEN_REJECTED_EXIT)
                session.post.assert_called_once()
                self.assertIn("HC_TOKEN rejected (401)", stderr.getvalue())

    def test_hyperconnect_403_stays_a_regular_report_error(self):
        response = requests.Response()
        response.status_code = 403
        response._content = b'{"message": "Forbidden"}'
        session = Mock()
        session.post.return_value = response
        with patch.object(client, "hc_session", return_value=session), self.assertRaises(SystemExit) as error:
            cli.run_report(lambda: client.hc_post("/report", {}))
        self.assertEqual(error.exception.code, "error: 403 from /report: Forbidden")


class SyncTokenRefreshTests(unittest.TestCase):
    def setUp(self):
        self.child = self.enterContext(patch.object(sync_hc, "_run_logged"))
        self.capture = Mock(return_value="fresh-token")
        self.enterContext(patch.dict(sys.modules, {"login_headers": SimpleNamespace(capture_token=self.capture)}))
        self.enterContext(patch.dict(os.environ, {"HC_TOKEN": "environment-token"}))
        self.output = self.enterContext(redirect_stdout(io.StringIO()))

    def pulls(self):
        return [
            (Path(call.args[0][1]).name, call.kwargs["env"]["HC_TOKEN"])
            for call in self.child.call_args_list
        ]

    def test_refreshes_a_rejected_cli_token_and_reuses_it(self):
        self.child.side_effect = [cli.HC_TOKEN_REJECTED_EXIT, 0, 0, 0, 0]
        args = sync_hc.parse_args([
            "--no-ingest", "--token", "Bearer supplied-token", "--headed",
            "--user", "test-user", "--password", "test-password",
            "--start-date", "2026-11-30", "--end-date", "2026-12-06", "--center-id", "BEL",
        ])
        self.assertEqual(sync_hc.run(args), 0)
        self.capture.assert_called_once_with(headed=True, user="test-user", password="test-password")
        self.assertEqual(self.pulls(), [
            ("agent_metrics.py", "supplied-token"),
            ("agent_metrics.py", "fresh-token"),
            ("location_performance.py", "fresh-token"),
            ("get_events.py", "environment-token"),
            ("call_logs.py", "fresh-token"),
        ])
        self.assertEqual(self.child.call_args_list[0].args[0], self.child.call_args_list[1].args[0])
        for secret in ("supplied-token", "fresh-token", "test-password"):
            self.assertNotIn(secret, self.output.getvalue())

    def test_rejected_retry_honors_stop_on_error(self):
        self.capture.side_effect = ["initial-token", "fresh-token"]
        self.child.side_effect = [cli.HC_TOKEN_REJECTED_EXIT, cli.HC_TOKEN_REJECTED_EXIT]
        self.assertEqual(sync_hc.run(sync_hc.parse_args(["--no-ingest", "--stop-on-error"])), 1)
        self.assertEqual(self.pulls(), [
            ("agent_metrics.py", "initial-token"),
            ("agent_metrics.py", "fresh-token"),
        ])
        self.assertEqual(self.capture.call_count, 2)
        self.assertIn("stopped: --stop-on-error", self.output.getvalue())

    def test_refresh_failure_keeps_review_report_running(self):
        self.capture.side_effect = SystemExit("No login credentials configured")
        self.child.side_effect = [cli.HC_TOKEN_REJECTED_EXIT, 0]
        args = sync_hc.parse_args(["--no-ingest", "--token", "old-token", "--only", "agent_metrics", "events"])
        self.assertEqual(sync_hc.run(args), 1)
        self.assertEqual(self.pulls(), [("agent_metrics.py", "old-token"), ("get_events.py", "environment-token")])
        self.assertIn("No login credentials configured", self.output.getvalue())

    def test_regular_pull_failures_do_not_trigger_browser_login(self):
        self.child.side_effect = [1, 1]
        args = sync_hc.parse_args(["--no-ingest", "--token", "old-token", "--only", "events", "agent_metrics"])
        self.assertEqual(sync_hc.run(args), 1)
        self.capture.assert_not_called()
        self.assertEqual(self.child.call_count, 2)

    def test_retry_uses_a_clean_sql_handoff_and_loads_once(self):
        def child(cmd, env):
            csv_path = Path(cmd[cmd.index("--csv") + 1])
            if env["HC_TOKEN"] == "old-token":
                csv_path.write_text("first attempt", encoding="utf-8")
                return cli.HC_TOKEN_REJECTED_EXIT
            self.assertFalse(csv_path.exists())
            csv_path.write_text("successful retry", encoding="utf-8")
            return 0

        def load_report(name, path):
            self.assertEqual(name, "location_performance")
            self.assertEqual(Path(path).read_text(encoding="utf-8"), "successful retry")
            return "ok", 0.0

        self.child.side_effect = child
        with tempfile.TemporaryDirectory() as directory:
            scratch = Path(directory, "pull")
            scratch.mkdir()
            with patch.object(sync_hc.tempfile, "mkdtemp", return_value=str(scratch)), \
                    patch.object(sync_hc, "ingest_report", side_effect=load_report) as load:
                args = sync_hc.parse_args(["--token", "old-token", "--only", "location_performance"])
                self.assertEqual(sync_hc.run(args), 0)
            load.assert_called_once()
            self.assertFalse(scratch.exists())


if __name__ == "__main__":
    unittest.main()
