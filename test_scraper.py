import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import pandas as pd

import scraper


def daily_closes(*prices, days_ago=0):
    end = datetime.now(timezone.utc).date() - pd.Timedelta(days=days_ago)
    return pd.DataFrame({"Close": prices}, index=pd.date_range(end=end, periods=len(prices)))


@patch("scraper.time.sleep")
@patch("scraper.yf.download")
class MarketHistoryTests(unittest.TestCase):
    def test_short_chart_succeeds_without_retry(self, download, sleep):
        download.return_value = daily_closes(100, 103)
        self.assertEqual(scraper.fetch_with_retry("GC=F"), {"price": 103, "trend": 3})
        download.assert_called_once_with("GC=F", period="5d", interval="1d",
                                         progress=False, timeout=15)
        sleep.assert_not_called()

    def test_incomplete_chart_retries_with_recent_daily_closes(self, download, sleep):
        monthly = daily_closes(70, 100, float("nan"), 98, days_ago=2)
        monthly.columns = pd.MultiIndex.from_tuples([("Close", "CL=F")])
        for incomplete in (pd.DataFrame(), daily_closes(90), daily_closes(90, float("nan"))):
            with self.subTest(rows=len(incomplete)):
                download.reset_mock()
                download.side_effect = [incomplete, monthly]
                self.assertEqual(scraper.fetch_with_retry("CL=F"), {"price": 98, "trend": -2})
                self.assertEqual([(c.kwargs["period"], c.kwargs["interval"])
                                  for c in download.call_args_list], [("5d", "1d"), ("1mo", "1d")])

    def test_stale_or_invalid_history_is_omitted_after_bounded_retries(self, download, sleep):
        for unusable in (pd.DataFrame(), daily_closes(100, 99, days_ago=7),
                         daily_closes(0, 100), daily_closes(100, float("inf"))):
            with self.subTest(history=unusable):
                download.reset_mock()
                sleep.reset_mock()
                download.side_effect = [pd.DataFrame(), unusable, unusable]
                self.assertIsNone(scraper.fetch_with_retry("CT=F"))
                self.assertEqual(download.call_count, 3)
                self.assertEqual(sleep.call_count, 2)


if __name__ == "__main__":
    unittest.main()
