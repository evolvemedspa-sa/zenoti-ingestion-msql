import csv
import io
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import MagicMock, patch

from Zenoti.member_report import ingest_member_reports as ingest, run_member_reports as runner


class IngestionTests(unittest.TestCase):
    def test_header_only_reports_skip_sql(self):
        header = ",".join(ingest.COLUMNS) + "\n\n"
        paths = [Path(f"Member Report_01-{day:02}-2026.csv") for day in (1, 2)]
        output = io.StringIO()
        with patch.object(Path, "open", side_effect=lambda **kwargs: io.StringIO(header)), \
                patch.object(ingest, "get_connection") as connect, \
                patch.object(ingest, "configured_table") as table, redirect_stdout(output):
            ingest.ingest_reports(paths)
        table.assert_not_called()
        connect.assert_not_called()
        self.assertEqual(output.getvalue().count("CSV has 0 records"), 2)
        self.assertNotIn("Done Ingestion", output.getvalue())

    def test_empty_file_without_headers_is_invalid(self):
        with patch.object(Path, "open", return_value=io.StringIO()), \
                patch.object(ingest, "get_connection") as connect, \
                self.assertRaisesRegex(ValueError, "headers"):
            ingest.ingest_reports([Path("Member Report_01-01-2026.csv")])
        connect.assert_not_called()

    def test_mixed_range_only_replaces_populated_date(self):
        header = ",".join(ingest.COLUMNS) + "\n"
        record = ",".join("Example" if col == "Guest Name" else "" for col in ingest.COLUMNS)
        paths = [Path(f"Member Report_01-{day:02}-2026.csv") for day in (1, 2, 3)]
        streams = [io.StringIO(csv_text) for csv_text in (header, header + record, header)]
        output = io.StringIO()
        with patch.object(Path, "open", side_effect=streams), patch.object(ingest, "load_dotenv"), \
                patch.object(ingest, "configured_table", return_value="test"), \
                patch.object(ingest, "get_connection") as connect, redirect_stdout(output):
            cursor = connect.return_value.cursor.return_value
            cursor.fetchall.return_value = [(col,) for col in (*ingest.COLUMNS, "report_date")]
            cursor.fetchone.return_value = (1,)
            cursor.rowcount = 2
            ingest.ingest_reports(paths)
        _, delete, insert, count = cursor.execute.call_args_list
        self.assertEqual(delete.args[1], "2026-01-02")
        self.assertEqual(insert.args[1][-1], "2026-01-02")
        self.assertEqual(count.args[1], "2026-01-02")
        connect.return_value.commit.assert_called_once()
        self.assertIn("files=1 | skipped=2 | verified=1", output.getvalue())

    def test_duplicate_dates_are_rejected_before_connecting(self):
        first = Path("Member Report_1-2-2026.csv")
        second = Path("Member_Report_01-02-2026.csv")
        with patch.object(ingest, "get_connection") as connect:
            with self.assertRaises(ValueError) as error:
                ingest.ingest_reports([Path("Member Report_01-01-2026.csv"), first, second])
        connect.assert_not_called()
        for detail in ("2026-01-02", first.name, second.name):
            self.assertIn(detail, str(error.exception))

    def test_missing_writable_column_stops_before_delete(self):
        populated = ",".join(ingest.COLUMNS) + "\n" + ",".join("x" for _ in ingest.COLUMNS)
        for missing in ("Payment Amount", "report_date"):
            with self.subTest(missing=missing), patch.object(ingest, "get_connection") as connect, \
                    patch.object(Path, "open", return_value=io.StringIO(populated)), \
                    patch.object(ingest, "load_dotenv"), patch.object(ingest, "configured_table", return_value="test"), \
                    redirect_stdout(io.StringIO()):
                cursor = connect.return_value.cursor.return_value
                cursor.fetchall.return_value = [(col,) for col in (*ingest.COLUMNS, "report_date") if col != missing]
                with self.assertRaisesRegex(ValueError, missing):
                    ingest.ingest_reports([Path("Member Report_01-01-2026.csv")])
                cursor.execute.assert_called_once()
                self.assertIn("FROM sys.columns", cursor.execute.call_args.args[0])
                connect.return_value.commit.assert_not_called()

    def test_full_schema_still_replaces_a_date_and_preserves_payment(self):
        data = io.StringIO()
        writer = csv.DictWriter(data, fieldnames=list(ingest.COLUMNS))
        writer.writeheader()
        writer.writerow({"Payment Amount": "25.00"})
        data.seek(0)
        columns = ["report_date"] + [col.lower().replace(" ", "_") for col in ingest.COLUMNS]
        with patch.object(ingest, "get_connection") as connect, patch.object(ingest, "load_dotenv"), \
                patch.object(ingest, "configured_table", return_value="test"), \
                patch.object(Path, "open", return_value=data), redirect_stdout(io.StringIO()):
            cursor = connect.return_value.cursor.return_value
            cursor.fetchall.return_value = [(col,) for col in columns]
            cursor.fetchone.return_value = (1,)
            cursor.rowcount = 1
            ingest.ingest_reports([Path("Member Report_01-01-2026.csv")])
            schema, delete, insert, count = cursor.execute.call_args_list
            self.assertIn("sys.columns", schema.args[0])
            self.assertTrue(delete.args[0].startswith("DELETE"))
            self.assertEqual(delete.args[1], "2026-01-01")
            self.assertTrue(insert.args[0].startswith("INSERT"))
            self.assertEqual(dict(zip(columns, insert.args[1]))["payment_amount"], "25.00")
            self.assertIn("COUNT_BIG", count.args[0])
            connect.return_value.commit.assert_called_once()


class RunnerTests(unittest.TestCase):
    def test_failed_fetch_logs_original_range_and_skips_sql(self):
        dates = ["--start-date", "2026-11-25", "--end-date", "2026-11-27"]
        errors = io.StringIO()
        with patch.object(runner.service_log, "start"), patch.object(runner, "load_dotenv"), \
                patch.object(runner, "run_fetch", side_effect=subprocess.CalledProcessError(2, "fetch")), \
                patch.object(runner.ingest, "ingest_reports") as load, \
                redirect_stderr(errors), redirect_stdout(io.StringIO()):
            self.assertEqual(runner.main([*dates, "--keep-csv"]), 2)
        load.assert_not_called()
        self.assertIn(" ".join(dates), errors.getvalue())

    def test_run_files_and_retained_log(self):
        for outcome in ("success", "fetch failure", "sql failure", "upload failure", "keep"):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as directory:
                output = Path(directory)
                name = "Member Report_11-27-2026.csv"
                historical = output / name
                historical.write_text("historical", encoding="utf-8")
                args = ["--start-date", "2026-11-27", "--end-date", "2026-11-27", "--output-dir", directory]
                if outcome == "keep":
                    args.append("--keep-csv")

                def fetch(command):
                    folder = Path(command[command.index("--output-dir") + 1])
                    (folder / name).write_text("fresh", encoding="utf-8")
                    if outcome == "fetch failure":
                        raise subprocess.CalledProcessError(2, command)

                def load(paths):
                    self.assertEqual(paths[0].read_text(encoding="utf-8"), "fresh")
                    if outcome == "sql failure":
                        raise ValueError("fixture SQL failure")

                upload_error = ValueError("fixture upload failure") if outcome == "upload failure" else None
                with patch.dict(os.environ, {"GOOGLE_TOKEN_JSON": "fixture", "GDRIVE_PARENT_FOLDER": "folder"}), \
                        patch.object(runner, "run_fetch", fetch), patch.object(runner, "load_dotenv"), \
                        patch.object(runner.ingest, "ingest_reports", side_effect=load) as ingest_call, \
                        patch.object(runner.service_log, "upload_file_to_gdrive", side_effect=upload_error) as upload, \
                        redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                    code = runner.main(args)

                upload.assert_called_once()
                self.assertEqual(code, {"fetch failure": 2, "sql failure": 1}.get(outcome, 0))
                self.assertEqual(ingest_call.called, outcome != "fetch failure")
                self.assertEqual(historical.read_text(encoding="utf-8"), "fresh" if outcome == "keep" else "historical")
                work = list(output.glob("member_run_*"))
                if outcome in ("fetch failure", "sql failure"):
                    self.assertEqual(len(work), 1)
                    self.assertEqual((work[0] / name).read_text(encoding="utf-8"), "fresh")
                else:
                    self.assertEqual(work, [])
                pending = list((output / "pending_logs").glob("*.txt"))
                if outcome == "upload failure":
                    self.assertEqual(len(pending), 1)
                    self.assertIn("Report runtime", pending[0].read_text(encoding="utf-8"))
                else:
                    self.assertEqual(pending, [])

    def test_local_oauth_fallback_only_for_matching_folder(self):
        shared = {"GDRIVE_PARENT_FOLDER": "same", "GOOGLE_TOKEN_JSON": "shared-token"}
        log = MagicMock()
        log.upload.side_effect = lambda **kwargs: os.getenv("GOOGLE_TOKEN_JSON")
        with patch.dict(os.environ, {"GDRIVE_PARENT_FOLDER": "same", "GOOGLE_TOKEN_JSON": ""}), \
                patch.object(runner, "dotenv_values", return_value=shared):
            self.assertEqual(runner.upload_run_log(log), "shared-token")
            self.assertEqual(os.getenv("GOOGLE_TOKEN_JSON"), "")
            os.environ["GDRIVE_PARENT_FOLDER"] = "different"
            self.assertEqual(runner.upload_run_log(log), "")
            os.environ["GOOGLE_TOKEN_JSON"] = "member-token"
            self.assertEqual(runner.upload_run_log(log), "member-token")
