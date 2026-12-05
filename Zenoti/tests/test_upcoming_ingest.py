"""Checks for the next-7-days CSV shaping and SQL alignment."""

import io
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

from Zenoti import appointments_upcoming, attendance_upcoming


class AppointmentTests(unittest.TestCase):
    def test_headers_and_dates_are_normalized(self):
        frame = pd.DataFrame([{
            "Appointment Date": "12/05/2026",
            "Booked Date": "12/01/2026",
            "Start Time": "12/05/2026 09:00 AM",
            "Guest Name": "Example",
        }])
        row = appointments_upcoming.prepare(frame).iloc[0]
        self.assertEqual(row["appointment_date"], "2026-12-05")
        self.assertEqual(row["booked_date"], "2026-12-01")
        self.assertEqual(row["start_time"], "2026-12-05 09:00:00")
        self.assertEqual(row["guest_name"], "Example")


class AttendanceTests(unittest.TestCase):
    def test_schedule_split_status_and_hours(self):
        frame = pd.DataFrame([{
            "Date": "12/05/2026",
            "Employee Name": "Example",
            "Job": "Therapist",
            "Work Center": "Center",
            "Schedule": "09:00 AM - 10:30 AM",
            "Schedule Status": "Working",
            "Scheduled Hours": "1:30",
            "Booked Hours": "0:45",
            "Block Out Hours Paid": "90",
        }])
        row = attendance_upcoming.prepare(frame).iloc[0]
        self.assertEqual(row["start_time"], "09:00:00")
        self.assertEqual(row["end_time"], "10:30:00")
        self.assertEqual(row["status"], 0)
        self.assertEqual(row["date"], "2026-12-05")
        self.assertEqual(row["scheduled_hours"], "01:30")
        self.assertEqual(row["booked_hours"], "00:45")
        self.assertEqual(row["block_out_hours_paid"], "1.50")
        self.assertTrue(row["schedule_id"].endswith("esg"))

    def test_missing_header_is_rejected(self):
        frame = pd.DataFrame([{"Date": "12/05/2026"}])
        with self.assertRaisesRegex(ValueError, "Employee Name"):
            attendance_upcoming.prepare(frame)


class AlignTests(unittest.TestCase):
    def test_uses_sql_names_and_fills_absent_columns(self):
        frame = pd.DataFrame([{"guest_name": "Example", "start_time": "09:00:00"}])
        aligned = appointments_upcoming.align_columns(
            frame, ["Guest_Name", "Start_Time", "room"],
            required=("guest_name",), label="test")
        self.assertEqual(list(aligned.columns), ["Guest_Name", "Start_Time", "room"])
        self.assertEqual(aligned.iloc[0]["Guest_Name"], "Example")
        self.assertIsNone(aligned.iloc[0]["room"])

    def test_source_header_matching_a_derived_column_is_dropped(self):
        frame = attendance_upcoming.prepare(pd.DataFrame([{
            "Date": "12/5/2026",
            "Employee Name": "Example",
            "Job": "Therapist",
            "Work Center": "Center",
            "Schedule": "09:00 AM - 10:30 AM",
            "Schedule Status": "Working",
            "Scheduled Hours": "1:30",
            "Booked Hours": "0:45",
            "Block Out Hours Paid": "90",
        }]))
        columns = ["date", "employee_name", "scheduled_hours", "booked_hours",
                   "block_out_hours_paid", "schedule_id"]
        aligned = appointments_upcoming.align_columns(frame, columns, required=(), label="test")
        self.assertEqual(list(aligned.columns), columns)
        self.assertEqual(aligned.iloc[0]["date"], "2026-12-05")
        self.assertEqual(aligned.iloc[0]["block_out_hours_paid"], "1.50")


class ReplaceTests(unittest.TestCase):
    def test_header_only_run_still_wipes_the_table(self):
        empty = pd.DataFrame(columns=["Date"])
        with patch.object(appointments_upcoming, "download_csvs", return_value=[Path("a.csv")]), \
                patch.object(appointments_upcoming, "read_csvs", return_value=empty), \
                patch.object(appointments_upcoming, "configured_table", return_value="[dbo].[t]"), \
                patch.object(appointments_upcoming, "get_connection"), \
                patch.object(appointments_upcoming, "ensure_table"), \
                patch.object(appointments_upcoming, "writable_columns", return_value=["Date"]), \
                patch.object(appointments_upcoming, "replace_table") as replace, \
                redirect_stdout(io.StringIO()):
            appointments_upcoming.load("TEST", "FOLDER", "TABLE", "SOURCE", lambda frame: frame)
        replace.assert_called_once()
        self.assertEqual(len(replace.call_args.args[3]), 0)

    def test_replace_issues_delete_even_with_no_rows(self):
        conn, cursor = MagicMock(), MagicMock()
        cursor.execute.return_value.fetchval.return_value = 0
        cursor.rowcount = 0
        output = io.StringIO()
        with redirect_stdout(output):
            appointments_upcoming.replace_table(conn, cursor, "[dbo].[t]",
                                                pd.DataFrame(columns=["date"]), "TEST")
        statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertTrue(any(statement.startswith("DELETE") for statement in statements))
        self.assertIn("Delete", output.getvalue())
        cursor.executemany.assert_not_called()
        conn.commit.assert_called_once()

    def test_replace_fills_required_ingestion_timestamp(self):
        conn, cursor = MagicMock(), MagicMock()
        cursor.execute.return_value.fetchval.return_value = 1
        cursor.rowcount = 0
        frame = pd.DataFrame([{"date": "2026-12-05", "ingestion_timestamp": None}])
        with redirect_stdout(io.StringIO()):
            appointments_upcoming.replace_table(conn, cursor, "[dbo].[t]", frame, "TEST")
        rows = cursor.executemany.call_args.args[1]
        self.assertIsInstance(rows[0][1], str)
        self.assertTrue(rows[0][1])

    def test_non_fast_path_batches_rows(self):
        conn, cursor = MagicMock(), MagicMock()
        cursor.execute.return_value.fetchval.return_value = 2
        cursor.rowcount = 0
        frame = pd.DataFrame([{"date": "2026-12-05", "status": 0},
                              {"date": "2026-12-06", "status": 1}])
        with redirect_stdout(io.StringIO()):
            appointments_upcoming.replace_table(conn, cursor, "[dbo].[t]", frame, "TEST",
                                                fast_executemany=False)
        inserts = [call.args[0] for call in cursor.execute.call_args_list
                   if call.args[0].startswith("INSERT")]
        self.assertEqual(len(inserts), 1)
        self.assertEqual(inserts[0].count("(?, ?)"), 2)
        conn.commit.assert_called_once()

    def test_error_message_hides_table_names(self):
        message = ("The DELETE permission was denied on the object "
                   "'dbo.BRONZE_ATTENDANCE_UPCOMING', database 'db', schema 'dbo'.")
        with patch.dict(os.environ, {
                "TABLE_ATTENDANCE_UPCOMING": "dbo.BRONZE_ATTENDANCE_UPCOMING",
                "TABLE_BLOCK_OUT": "dbo.BRONZE_BLOCK_OUT"}):
            hidden = appointments_upcoming.public_error_message(
                ValueError(message), "ATTENDANCE_UPCOMING",
                "TABLE_ATTENDANCE_UPCOMING", "TABLE_BLOCK_OUT")
        self.assertNotIn("BRONZE_ATTENDANCE_UPCOMING", hidden)
        self.assertIn("ATTENDANCE_UPCOMING", hidden)
        self.assertIn("permission was denied", hidden)

    def test_dry_run_skips_sql(self):
        output = io.StringIO()
        with patch.object(appointments_upcoming, "download_csvs", return_value=[Path("a.csv")]), \
                patch.object(appointments_upcoming, "read_csvs", return_value=pd.DataFrame([{"guest_name": "X"}])), \
                patch.object(appointments_upcoming, "configured_table", return_value="[dbo].[t]"), \
                patch.object(appointments_upcoming, "get_connection") as connect, redirect_stdout(output):
            appointments_upcoming.load("TEST", "FOLDER", "TABLE", "SOURCE",
                                       lambda frame: frame, dry_run=True)
        connect.assert_not_called()
        self.assertIn("SQL skipped", output.getvalue())
        self.assertNotIn("[dbo].[t]", output.getvalue())


class FileSelectionTests(unittest.TestCase):
    def test_only_the_matching_report_prefix_is_kept(self):
        with tempfile.TemporaryDirectory() as directory:
            for name in ("appointments_next_7_days_2026-12-05_to_2026-12-12.csv",
                         "attendance_next_7_days_2026-12-05_to_2026-12-12.csv",
                         "notes.csv"):
                (Path(directory) / name).write_text("x", encoding="utf-8")
            with patch.object(appointments_upcoming, "get_csv_from_gdrive", return_value=directory), \
                    patch.dict(os.environ, {"GDRIVE_TEST": "folder"}):
                paths = appointments_upcoming.download_csvs("GDRIVE_TEST", "appointments_next_7_days_")
        self.assertEqual([path.name for path in paths],
                         ["appointments_next_7_days_2026-12-05_to_2026-12-12.csv"])

    def test_newest_dated_export_wins(self):
        older = Path("appointments_next_7_days_2026-11-28_to_2026-12-05.csv")
        newer = Path("appointments_next_7_days_2026-12-05_to_2026-12-12.csv")
        with redirect_stdout(io.StringIO()):
            paths = appointments_upcoming.latest_csv([older, newer])
        self.assertEqual(paths, [newer])


if __name__ == "__main__":
    unittest.main()
