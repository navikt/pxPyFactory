import unittest
from unittest.mock import Mock, patch

import pandas as pd

from pxpyfactory.columns import prepare_columns
from pxpyfactory.data_product import PXDataProduct
from pxpyfactory.main import PXMain


class MetadataControlTests(unittest.TestCase):
    def setUp(self):
        self.product = PXDataProduct.__new__(PXDataProduct)
        self.product.tableid = "test_table"
        self.product.table_filename = "test_table"
        self.product.table_name = "Test table"
        self.product.table_path = "stats/test_table.csv"
        self.product.table_meta_path = "stats/test_table_meta.csv"

    def test_control_defaults_and_normalization_preserve_column_inference(self):
        for value, expected in ((None, True), ("YES", True), ("NO", False), (" no ", False)):
            with self.subTest(value=value):
                rows = [] if value is None else [
                    {"TYPE": " control ", "KEYWORD": " build ", "VALUE": value}
                ]
                cs, px, cr, sq, enabled = self.product._extract_table_metadata(pd.DataFrame(rows))
                self.assertEqual(enabled, expected)
                self.assertTrue(all(frame.empty for frame in (cs, px, cr, sq)))
                columns = prepare_columns(pd.DataFrame({"KJONN": ["K"], "ANTALL": [5]}), cs)
                self.assertEqual(columns[0], ["KJONN"])
                self.assertEqual(columns[2], ["ANTALL"])

    def test_invalid_or_duplicate_build_controls_fail_explicitly(self):
        for values in ([""], ["maybe"], ["NO", "YES"], ["NO", "NO"]):
            with self.subTest(values=values):
                metadata = pd.DataFrame([
                    {"TYPE": "CONTROL", "KEYWORD": "BUILD", "VALUE": value}
                    for value in values
                ])
                with self.assertRaisesRegex(ValueError, "Invalid CONTROL BUILD.*test_table"):
                    self.product._extract_table_metadata(metadata)

    def test_disabled_table_is_skipped_without_reading_data_or_writing_files(self):
        metadata = pd.DataFrame([
            {"TYPE": "CONTROL", "KEYWORD": "BUILD", "VALUE": "NO"}
        ])
        for force_build in (False, True):
            with self.subTest(force_build=force_build):
                self.product.force_build = force_build
                app = PXMain()
                app.production_log = Mock()
                app.production_log.data_product_change.return_value = True
                with (
                    patch("pxpyfactory.data_product.PXDataProduct", return_value=self.product),
                    patch("pxpyfactory.file_io.file_read", return_value=metadata.copy()) as read,
                    patch("pxpyfactory.file_io.file_exists") as exists,
                    patch("pxpyfactory.file_io.file_write") as write,
                    patch.object(self.product, "make_sq") as make_sq,
                    patch("pxpyfactory.helpers.print_filter") as log,
                ):
                    app.process_data_product(0, pd.Series(dtype=object))
                read.assert_called_once_with(self.product.table_meta_path)
                exists.assert_not_called()
                write.assert_not_called()
                make_sq.assert_not_called()
                app.production_log.log_data_product.assert_not_called()
                self.assertEqual(app.px_files_written, 0)
                self.assertFalse(app.deployment_needed)
                messages = [call.args[0] for call in log.call_args_list]
                self.assertTrue(any("INFO: CONTROL BUILD=NO" in message for message in messages))
                self.assertFalse(any("ERROR:" in message for message in messages))
