import importlib.util
import os
from pathlib import Path
import tempfile
from datetime import date, datetime
from types import SimpleNamespace
import unittest
from unittest import mock

import polars as pl

from station_summary import build_station_summaries, format_station_summary


class StationCoverageTests(unittest.TestCase):
    def test_calendar_gaps_duplicates_and_invalid_values(self):
        source = pl.DataFrame({
            "region_name": ["R"] * 8,
            "station_name": ["S"] * 8,
            "date": [
                datetime(2024, 2, 28, 12), datetime(2024, 2, 28, 18),
                datetime(2024, 3, 1, 12), datetime(2024, 3, 2, 12),
                datetime(2024, 3, 3, 12), datetime(2024, 3, 4, 12),
                datetime(2024, 3, 5, 12), None,
            ],
            "temperature": [None, 0.0, float("nan"), -9999.0, float("inf"),
                            float("-inf"), -5.0, 12.0],
            "rain": [0, 0, 1, 2, 3, 4, 5, 6],
            "all_missing": [None] * 8,
            "station_id": [1] * 8,
            "region_id": [2] * 8,
            "lat": [30.0] * 8,
            "lon": [50.0] * 8,
            "station_elevation": [100.0] * 8,
        }, schema_overrides={"all_missing": pl.Float64}).lazy()

        summary = build_station_summaries(source)[("R", "S")]
        self.assertEqual(summary.start_date, date(2024, 2, 28))
        self.assertEqual(summary.end_date, date(2024, 3, 5))
        self.assertEqual(summary.expected_days, 7)  # Includes missing leap day.
        self.assertEqual(summary.observed_days, 6)
        self.assertEqual(set(summary.parameters), {"temperature", "rain", "all_missing"})
        temperature = summary.parameters["temperature"]
        self.assertEqual(temperature.valid_days, 2)
        self.assertEqual(temperature.missing_days, 5)
        self.assertAlmostEqual(temperature.coverage_percent, 200 / 7)
        self.assertAlmostEqual(temperature.missing_percent, 500 / 7)
        self.assertEqual(summary.parameters["rain"].valid_days, 6)
        self.assertEqual(summary.parameters["all_missing"].missing_percent, 100)
        text = format_station_summary(summary)
        self.assertIn("2024-02-28", text)
        self.assertIn("temperature: پوشش 28.6٪ | گمشده 71.4٪", text)

    def test_same_station_name_in_different_regions_and_single_day(self):
        source = pl.DataFrame({
            "region_name": ["A", "B"],
            "station_name": ["S", "S"],
            "date": [date(2024, 1, 1), date(2025, 1, 1)],
            "temperature": [0.0, None],
        }).lazy()
        summaries = build_station_summaries(source)
        self.assertEqual(len(summaries), 2)
        self.assertEqual(summaries[("A", "S")].expected_days, 1)
        self.assertEqual(summaries[("A", "S")].parameters["temperature"].coverage_percent, 100)
        self.assertEqual(summaries[("B", "S")].parameters["temperature"].missing_percent, 100)

    def test_station_without_a_valid_date_does_not_count_values(self):
        source = pl.DataFrame({
            "region_name": ["R"], "station_name": ["S"],
            "date": [None], "temperature": [10.0],
        }, schema_overrides={"date": pl.Date}).lazy()
        summary = build_station_summaries(source)[("R", "S")]
        self.assertIsNone(summary.start_date)
        self.assertEqual(summary.expected_days, 0)
        self.assertEqual(summary.parameters["temperature"].valid_days, 0)
        self.assertIn("تاریخ معتبر", format_station_summary(summary))


class StationNavigationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp_dir = tempfile.TemporaryDirectory()
        fixture_path = Path(cls.temp_dir.name) / "stations.parquet"
        pl.DataFrame({
            "region_name": ["R"] * 18 + ["R"],
            "station_name": [f"S{i:02}" for i in range(18)] + ["Undated"],
            "date": [date(2024, 1, 1)] * 18 + [None],
            "temperature": [1.0] * 19,
        }).write_parquet(fixture_path)
        cls.environment = mock.patch.dict(os.environ, {
            "TELEGRAM_BOT_TOKEN": "123456:test-token",
            "ADMIN_ID": "999999999",
            "DB_PATH": str(Path(cls.temp_dir.name) / "test.db"),
            "DATA_PATH": str(fixture_path),
        })
        cls.environment.start()
        spec = importlib.util.spec_from_file_location(
            "station_navigation_test_bot", Path(__file__).resolve().parents[1] / "bot_app.py"
        )
        cls.app = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.app)

    @classmethod
    def tearDownClass(cls):
        cls.app.conn.close()
        cls.environment.stop()
        cls.temp_dir.cleanup()

    def setUp(self):
        # No Telegram calls are made in these tests.
        self.bot = self.enterContext(mock.patch.object(self.app, "bot"))
        self.enterContext(mock.patch.object(self.app, "upsert_user"))
        self.enterContext(mock.patch.object(self.app, "require_membership", return_value=True))
        self.enterContext(mock.patch.object(self.app, "is_debounced", return_value=False))
        self.csv = self.enterContext(mock.patch.object(self.app, "_send_station_csv"))
        self.pdf = self.enterContext(mock.patch.object(self.app, "_send_pdf"))
        self.log = self.enterContext(mock.patch.object(self.app, "log_download"))
        self.access = self.enterContext(mock.patch.object(self.app, "check_download_access", return_value=(True, None)))
        self.enterContext(mock.patch.object(self.app, "process_completed_override_notifications"))

    def call(self, data):
        return SimpleNamespace(
            id="callback-id", data=data,
            from_user=SimpleNamespace(id=123, username="tester", first_name="Tester"),
            message=SimpleNamespace(chat=SimpleNamespace(id=123), message_id=456),
        )

    def test_preview_does_not_download_or_consume_quota(self):
        self.access.return_value = (False, "Quota exhausted")
        self.app.callback_handler(self.call("station|R|S17"))
        self.csv.assert_not_called()
        self.pdf.assert_not_called()
        self.log.assert_not_called()
        self.access.assert_not_called()
        edit = self.bot.edit_message_text.call_args
        self.assertIn("2024-01-01", edit.args[0])
        callbacks = [b.callback_data for row in edit.kwargs["reply_markup"].keyboard for b in row]
        self.assertEqual(callbacks, ["download|R|S17", "stations|R|1"])

    def test_back_returns_to_the_same_station_page(self):
        self.app.callback_handler(self.call("stations|R|1"))
        edit = self.bot.edit_message_text.call_args
        callbacks = [b.callback_data for row in edit.kwargs["reply_markup"].keyboard for b in row]
        self.assertIn("station|R|S17", callbacks)
        self.assertNotIn("station|R|S00", callbacks)
        self.assertIn("back_to_provinces", callbacks)

    def test_download_rechecks_quota_and_logs_only_after_sending(self):
        events = []
        self.csv.side_effect = lambda *args: events.append("csv")
        self.pdf.side_effect = lambda *args: events.append("pdf")
        self.log.side_effect = lambda *args: events.append("log")
        self.app.callback_handler(self.call("download|R|S17"))
        self.access.assert_called_once_with(123, "R")
        self.csv.assert_called_once_with(123, "R", "S17", "2024-01-01", "2024-01-01")
        self.assertEqual(events, ["csv", "pdf", "log"])

    def test_blocked_download_does_not_send_or_log(self):
        self.access.return_value = (False, "Quota exhausted")
        self.app.callback_handler(self.call("download|R|S17"))
        self.csv.assert_not_called()
        self.pdf.assert_not_called()
        self.log.assert_not_called()
        self.bot.answer_callback_query.assert_called_once_with(
            "callback-id", "Quota exhausted", show_alert=True,
        )

    def test_failed_csv_is_not_logged(self):
        self.csv.side_effect = RuntimeError("Send failed")
        with self.assertRaises(RuntimeError):
            self.app.callback_handler(self.call("download|R|S17"))
        self.log.assert_not_called()

    def test_undated_station_has_back_button_without_download(self):
        self.app.callback_handler(self.call("station|R|Undated"))
        markup = self.bot.edit_message_text.call_args.kwargs["reply_markup"]
        self.assertEqual([b.callback_data for row in markup.keyboard for b in row], ["stations|R|1"])

    def test_unknown_station_cannot_trigger_a_download(self):
        self.app.callback_handler(self.call("download|R|Unknown"))
        self.access.assert_not_called()
        self.csv.assert_not_called()
        self.log.assert_not_called()


if __name__ == "__main__":
    unittest.main()
