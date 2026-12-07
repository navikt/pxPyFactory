import unittest
from unittest.mock import patch

import pandas as pd

from pxpyfactory.data_product import PXDataProduct
from pxpyfactory.keyword import Keyword


class LastUpdatedTests(unittest.TestCase):
    def update(self, value, name="LAST-UPDATED", default_value=None):
        keyword = Keyword("LAST-UPDATED", default_value=default_value)
        metadata = pd.DataFrame([
            {"KEYWORD": name, "LANGUAGE": None, "VALUE": value}
        ])
        product = PXDataProduct.__new__(PXDataProduct)
        product.table_filename = "test_table"
        product._update_standalone_keywords({"LAST-UPDATED": keyword}, metadata)
        return keyword

    def test_metadata_dates_are_written_in_px_format(self):
        for value in ("2026-11-27 09:25:42", "20261127 09:25", " 2026-11-27 09:25:00 "):
            for name in ("LAST-UPDATED", 'LAST-UPDATED("ANTALL")'):
                with self.subTest(value=value, name=name):
                    keyword = self.update(value, name)
                    self.assertEqual(keyword.get_px_lines(), [f'{name}="20261127 09:25";'])

    def test_empty_metadata_stays_empty(self):
        self.assertEqual(self.update("").get_px_lines(), ['LAST-UPDATED="";'])

    def test_invalid_dates_warn_and_preserve_default(self):
        for value in ("2026-02-30 09:25:00", "not a date", "20261327 09:25"):
            for name in ("LAST-UPDATED", 'LAST-UPDATED("ANTALL")'):
                with self.subTest(value=value, name=name):
                    with patch("pxpyfactory.helpers.print_filter") as warn:
                        keyword = self.update(value, name, default_value="20261126 08:00")
                    self.assertEqual(keyword.get_value(), "20261126 08:00")
                    self.assertEqual(keyword.scope_refs, [])
                    warn.assert_called_once()
                    message, priority = warn.call_args.args
                    self.assertIn(value, message)
                    self.assertIn("test_table", message)
                    self.assertEqual(priority, 0)

    def test_invalid_row_does_not_skip_following_metadata(self):
        keyword = Keyword("LAST-UPDATED")
        product = PXDataProduct.__new__(PXDataProduct)
        product.table_filename = "test_table"
        metadata = pd.DataFrame([
            {"KEYWORD": 'LAST-UPDATED("ANTALL")', "LANGUAGE": None, "VALUE": "invalid"},
            {"KEYWORD": 'LAST-UPDATED("PROSENT")', "LANGUAGE": None, "VALUE": "2026-11-27 09:25:42"},
        ])
        with patch("pxpyfactory.helpers.print_filter"):
            product._update_standalone_keywords({"LAST-UPDATED": keyword}, metadata)
        self.assertEqual(keyword.get_px_lines(), ['LAST-UPDATED("PROSENT")="20261127 09:25";'])
