from contextlib import redirect_stdout
import io
import unittest
from unittest.mock import Mock, patch

import pandas as pd

from pxpyfactory import file_io, helpers
from pxpyfactory.data_product import PXDataProduct
from pxpyfactory.keyword import Keyword
from pxpyfactory.main import PXMain


class BuildLoggingTests(unittest.TestCase):
    def setUp(self):
        self.args = patch.object(helpers, "input_args", {})
        self.args.start()
        self.addCleanup(self.args.stop)

    def test_default_output_is_flushed_and_debug_remains_optional(self):
        output = io.StringIO()
        with redirect_stdout(output), patch.object(output, "flush") as flush:
            helpers.print_filter("Build started")
            helpers.print_filter("Debug detail", 2)
        self.assertEqual(output.getvalue(), "Build started\n")
        flush.assert_called_once()

    def test_missing_file_and_metadata_warnings_are_visible_by_default(self):
        output = io.StringIO()
        with (
            redirect_stdout(output),
            patch.object(file_io, "_resolve_file_path", return_value="missing.csv"),
            patch.object(file_io, "_backend") as backend,
        ):
            backend.file_exists.return_value = False
            self.assertTrue(file_io.file_read("missing.csv").empty)
            backend.file_exists.return_value = True
            backend._read_file.return_value = '"unterminated'
            self.assertTrue(file_io.file_read("broken.csv").empty)
            Keyword("MATRIX", mandatory=True).get_px_lines(warn_on_missing_mandatory=True)
        self.assertIn("missing.csv", output.getvalue())
        self.assertIn("ERROR: Could not read file broken.csv", output.getvalue())
        self.assertIn("WARNING: Mandatory keyword 'MATRIX'", output.getvalue())

    def make_product(self):
        return Mock(
            tableid="SHORTID",
            table_filename="OST_ORIGINAL_PREPUB",
            table_meta_path="stats/OST_ORIGINAL_meta.csv",
            table_meta_sq=pd.DataFrame([("STAT_VAR", "1")], columns=["KEYWORD", "VALUE"]),
            force_build=True,
            px_output_path="px/area/123.px",
            sqa_output_path="sq/1/123.sqa",
            sqs_output_path="sq/1/123.sqs",
            list_of_lines=["DATA=1;"],
            log_reference="'OST_ORIGINAL_PREPUB' (MATRIX 123)",
        )

    def test_validation_failure_identifies_original_table_and_metadata(self):
        app = PXMain()
        product = self.make_product()
        failure = ValueError("CS HEADING refers to unknown column 'STAT_VAR'.")
        product.create_px_content.side_effect = failure
        output = io.StringIO()
        with (
            redirect_stdout(output),
            patch("pxpyfactory.data_product.PXDataProduct", return_value=product),
            patch.object(file_io, "file_write") as write,
            self.assertRaises(ValueError) as raised,
        ):
            app.process_data_product(0, pd.Series(dtype=object))
        for expected in ("OST_ORIGINAL_PREPUB", "stats/OST_ORIGINAL_meta.csv", "STAT_VAR"):
            self.assertIn(expected, str(raised.exception))
        for expected in ("OST_ORIGINAL_PREPUB", "stats/OST_ORIGINAL_meta.csv"):
            self.assertIn(expected, output.getvalue())
        self.assertIs(raised.exception.__cause__, failure)
        write.assert_not_called()

    def test_successful_build_reports_original_table_and_output_paths(self):
        app = PXMain()
        app.production_log = Mock()
        product = self.make_product()
        product.create_px_content.return_value = True
        product.make_sq.return_value = True
        output = io.StringIO()
        with (
            redirect_stdout(output),
            patch("pxpyfactory.data_product.PXDataProduct", return_value=product),
            patch.object(file_io, "file_write", return_value=True),
        ):
            app.process_data_product(0, pd.Series(dtype=object))
        for expected in (
            "OST_ORIGINAL_PREPUB", product.px_output_path,
            product.sqa_output_path, product.sqs_output_path,
        ):
            self.assertIn(expected, output.getvalue())
        self.assertEqual(app.px_files_written, 1)
        self.assertEqual(app.sq_file_pairs_written, 1)

    def test_saved_query_files_require_sq_metadata_but_px_still_succeeds(self):
        for value in (None, "0", "-2"):
            with self.subTest(sq_value=value):
                app = PXMain()
                app.production_log = Mock()
                product = self.make_product()
                rows = [] if value is None else [("STAT_VAR", value)]
                product.table_meta_sq = pd.DataFrame(rows, columns=["KEYWORD", "VALUE"])
                product.create_px_content.return_value = True
                product.make_sq.side_effect = lambda: PXDataProduct.make_sq(product)
                output = io.StringIO()
                with (
                    redirect_stdout(output),
                    patch("pxpyfactory.data_product.PXDataProduct", return_value=product),
                    patch("pxpyfactory.saved_query.SavedQueryGenerator") as generator,
                    patch.object(file_io, "file_write", return_value=True) as write,
                    patch.object(file_io, "file_delete") as delete,
                ):
                    result = app.process_data_product(0, pd.Series(dtype=object))
                self.assertTrue(result)
                app.production_log.log_data_product.assert_called_once_with(product)
                self.assertEqual(app.px_files_written, 1)
                self.assertTrue(app.deployment_needed)
                self.assertEqual(write.call_args_list[0].args[0], product.px_output_path)
                if value is None:
                    product.make_sq.assert_not_called()
                    generator.assert_not_called()
                    write.assert_called_once()
                    self.assertEqual([call.args[0] for call in delete.call_args_list], [
                        product.sqa_output_path, product.sqs_output_path,
                    ])
                    self.assertEqual(app.sq_file_pairs_written, 0)
                    self.assertIn("no SQ metadata", output.getvalue())
                    self.assertNotIn("ERROR:", output.getvalue())
                else:
                    product.make_sq.assert_called_once_with()
                    generator.assert_called_once_with(product)
                    self.assertEqual([call.args[0] for call in write.call_args_list], [
                        product.px_output_path, product.sqa_output_path, product.sqs_output_path,
                    ])
                    self.assertEqual(app.sq_file_pairs_written, 1)
                    delete.assert_not_called()

    def test_existing_sq_is_not_deleted_when_px_build_fails_or_is_skipped(self):
        for result in (False, None, ValueError("Invalid metadata"), True):
            with self.subTest(result=result):
                app = PXMain()
                app.production_log = Mock()
                product = self.make_product()
                product.table_meta_sq = pd.DataFrame(columns=["KEYWORD", "VALUE"])
                if isinstance(result, Exception):
                    product.create_px_content.side_effect = result
                else:
                    product.create_px_content.return_value = result
                with (
                    patch("pxpyfactory.data_product.PXDataProduct", return_value=product),
                    patch.object(file_io, "file_delete") as delete,
                    patch.object(file_io, "file_write", return_value=False) as write,
                    redirect_stdout(io.StringIO()),
                ):
                    if isinstance(result, Exception):
                        with self.assertRaises(ValueError):
                            app.process_data_product(0, pd.Series(dtype=object))
                    else:
                        app.process_data_product(0, pd.Series(dtype=object))
                delete.assert_not_called()
                if result is True:
                    write.assert_called_once()
                else:
                    write.assert_not_called()

    def test_sq_cleanup_failure_is_reported_as_table_failure(self):
        app = PXMain()
        app.mainprep_ok = True
        app.production_log = Mock()
        app.data_products_df = pd.DataFrame({"TABLEID_RAW": ["OST_ORIGINAL_PREPUB"]})
        product = self.make_product()
        product.table_meta_sq = pd.DataFrame(columns=["KEYWORD", "VALUE"])
        product.create_px_content.return_value = True
        output = io.StringIO()
        with (
            patch.object(app, "mainprep"),
            patch.object(app, "create_folder_structure"),
            patch("pxpyfactory.data_product.PXDataProduct", return_value=product),
            patch.object(file_io, "file_write", return_value=True),
            patch.object(file_io, "file_delete", side_effect=PermissionError("Deletion denied")),
            patch("pxpyfactory.deployment.trigger_deployment"),
            redirect_stdout(output),
        ):
            app.run({})
        self.assertEqual(app.failed_tables, ["OST_ORIGINAL_PREPUB"])
        app.production_log.log_data_product.assert_not_called()
        self.assertIn("Deletion denied", output.getvalue())

    def test_table_exceptions_do_not_stop_other_tables_or_deploy(self):
        app = PXMain()
        app.mainprep_ok = True
        app.production_log = Mock()
        names = ["bad-metadata", "good", "bad-sq", "bad-constructor", "disabled"]
        app.data_products_df = pd.DataFrame({"TABLEID_RAW": names})
        products = {}
        for name in names:
            product = self.make_product()
            product.table_filename = name
            product.create_px_content.return_value = True
            product.make_sq.return_value = True
            products[name] = product
        products["bad-metadata"].create_px_content.side_effect = ValueError("Invalid STAT_VAR")
        products["bad-sq"].make_sq.side_effect = RuntimeError("SQ write failed")
        products["disabled"].create_px_content.return_value = None

        def create_product(main_app, definition):
            name = definition["TABLEID_RAW"]
            if name == "bad-constructor":
                raise KeyError("TABLEID")
            return products[name]

        output = io.StringIO()
        with (
            redirect_stdout(output),
            patch.object(app, "mainprep"),
            patch.object(app, "create_folder_structure"),
            patch("pxpyfactory.data_product.PXDataProduct", side_effect=create_product),
            patch.object(file_io, "file_write", return_value=True),
            patch("pxpyfactory.deployment.trigger_deployment") as deploy,
        ):
            app.run({})
        self.assertEqual(set(app.failed_tables), {"bad-metadata", "bad-sq", "bad-constructor"})
        self.assertEqual(app.skipped_tables, ["disabled"])
        self.assertEqual(app.sq_file_pairs_written, 1)
        app.production_log.log_data_product.assert_called_once_with(products["good"])
        app.production_log.write_log.assert_called_once()
        deploy.assert_called_once()
        for expected in ("1 built, 1 skipped, 3 failed", "Invalid STAT_VAR", "SQ write failed", "bad-constructor"):
            self.assertIn(expected, output.getvalue())

    def test_false_results_are_failures_not_deliberate_skips(self):
        for failed_stage in ("content", "px-write", "saved-query"):
            with self.subTest(stage=failed_stage):
                app = PXMain()
                app.mainprep_ok = True
                app.production_log = Mock()
                app.data_products_df = pd.DataFrame({"TABLEID_RAW": ["failed", "good", "disabled"]})
                products = {}
                for name in ("failed", "good", "disabled"):
                    product = self.make_product()
                    product.table_filename = name
                    product.px_output_path = f"px/{name}.px"
                    product.create_px_content.return_value = True
                    product.make_sq.return_value = True
                    products[name] = product
                products["disabled"].create_px_content.return_value = None
                if failed_stage == "content":
                    products["failed"].create_px_content.return_value = False
                elif failed_stage == "saved-query":
                    products["failed"].make_sq.return_value = False
                output = io.StringIO()
                with (
                    redirect_stdout(output),
                    patch.object(app, "mainprep"),
                    patch.object(app, "create_folder_structure"),
                    patch("pxpyfactory.data_product.PXDataProduct",
                          side_effect=lambda _, row: products[row["TABLEID_RAW"]]),
                    patch.object(file_io, "file_write",
                                 side_effect=lambda path, _: not (failed_stage == "px-write" and path == "px/failed.px")),
                    patch("pxpyfactory.deployment.trigger_deployment") as deploy,
                ):
                    app.run({})
                self.assertEqual(app.failed_tables, ["failed"])
                self.assertEqual(app.skipped_tables, ["disabled"])
                app.production_log.log_data_product.assert_called_once_with(products["good"])
                deploy.assert_called_once()
                self.assertIn("1 built, 1 skipped, 1 failed", output.getvalue())
