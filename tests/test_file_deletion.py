from contextlib import redirect_stdout
import io
import unittest
from unittest.mock import Mock, patch

from google.api_core.exceptions import Forbidden, NotFound, PreconditionFailed

from pxpyfactory import file_io, file_io_local, helpers
from pxpyfactory.main import PXMain

with patch("google.cloud.storage.Client"):
    from pxpyfactory import file_io_gcs


class FileDeletionTests(unittest.TestCase):
    def test_local_deletion_removes_only_the_exact_file(self):
        path = r"C:\test-output\sq\2\20006.sqa"
        with (
            patch.object(file_io_local, "_get_local_path", return_value=path),
            patch.object(file_io_local.os, "remove") as remove,
        ):
            self.assertTrue(file_io_local._delete_file("sq/2/20006.sqa"))
        remove.assert_called_once_with(path)

    def test_local_missing_file_is_harmless_but_other_errors_propagate(self):
        with (
            patch.object(file_io_local, "_get_local_path", return_value="missing.sqs"),
            patch.object(file_io_local.os, "remove", side_effect=FileNotFoundError),
        ):
            self.assertFalse(file_io_local._delete_file("sq/2/20006.sqs"))
        with (
            patch.object(file_io_local, "_get_local_path", return_value="denied.sqs"),
            patch.object(file_io_local.os, "remove", side_effect=PermissionError("Denied")),
            self.assertRaises(PermissionError),
        ):
            file_io_local._delete_file("sq/2/20006.sqs")

    def test_gcs_deletion_targets_exact_object_and_observed_generation(self):
        blob = Mock(generation=123)
        with (
            patch.object(file_io_gcs, "bucket_output") as bucket,
            patch.object(file_io_gcs, "bucket_input") as input_bucket,
        ):
            bucket.get_blob.return_value = blob
            self.assertTrue(file_io_gcs._delete_file("sq/2/20006.sqa"))
        bucket.get_blob.assert_called_once_with("sq/2/20006.sqa")
        blob.delete.assert_called_once_with(if_generation_match=123)
        bucket.list_blobs.assert_not_called()
        input_bucket.get_blob.assert_not_called()

    def test_gcs_missing_object_is_harmless_even_if_deleted_concurrently(self):
        with patch.object(file_io_gcs, "_get_file_blob", return_value=None):
            self.assertFalse(file_io_gcs._delete_file("sq/2/20006.sqa"))
        blob = Mock(generation=123)
        blob.delete.side_effect = NotFound("Already removed")
        with patch.object(file_io_gcs, "_get_file_blob", return_value=blob):
            self.assertFalse(file_io_gcs._delete_file("sq/2/20006.sqa"))

    def test_gcs_errors_and_concurrent_replacements_are_not_ignored(self):
        for error in (Forbidden("Denied"), PreconditionFailed("Replaced")):
            with self.subTest(error=error):
                blob = Mock(generation=123)
                blob.delete.side_effect = error
                with (
                    patch.object(file_io_gcs, "_get_file_blob", return_value=blob),
                    self.assertRaises(type(error)),
                ):
                    file_io_gcs._delete_file("sq/2/20006.sqa")
                blob.delete.assert_called_once_with(if_generation_match=123)

    def test_test_modes_do_not_resolve_or_delete_files(self):
        for mode in ("test", "test_full"):
            for operation, path in (
                (file_io.file_delete, "sq/2/20006.sqa"),
                (file_io.delete_content_in_path, "sq"),
            ):
                with self.subTest(mode=mode, operation=operation.__name__):
                    output = io.StringIO()
                    with (
                        patch.object(helpers, "input_args", {mode: True}),
                        patch.object(file_io, "_resolve_file_path") as resolve,
                        patch.object(file_io, "_backend") as backend,
                        redirect_stdout(output),
                    ):
                        operation(path)
                    resolve.assert_not_called()
                    backend._delete_file.assert_not_called()
                    backend.delete_content_in_path.assert_not_called()
                    self.assertIn("would delete", output.getvalue())
                    self.assertIn(path, output.getvalue())

    def test_folder_cleanup_invalidates_lookup_cache(self):
        with (
            patch.object(helpers, "input_args", {}),
            patch.object(file_io, "_backend") as backend,
            patch.object(file_io, "_path_lookup_cache", {"sq/2": ["20006.sqa"]}),
        ):
            file_io.delete_content_in_path("sq")
            self.assertEqual(file_io._path_lookup_cache, {})
        backend.delete_content_in_path.assert_called_once_with("sq")
        backend._delete_file.assert_not_called()

    def test_clean_uses_io_test_mode_protection_for_both_output_folders(self):
        for mode in ("test", "test_full"):
            with self.subTest(mode=mode):
                output = io.StringIO()
                app = PXMain()
                with (
                    patch.object(helpers, "input_args", {}),
                    patch.object(file_io, "configure_backend"),
                    patch.object(file_io, "file_exists", return_value=True),
                    patch.object(file_io, "_backend") as backend,
                    patch("pxpyfactory.log.PXLog") as log,
                    redirect_stdout(output),
                ):
                    log.return_value.common_meta_change.return_value = False
                    log.return_value.input_change.return_value = False
                    app.mainprep({"clean": True, mode: True})
                backend.delete_content_in_path.assert_not_called()
                self.assertIn("would delete contents of px", output.getvalue())
                self.assertIn("would delete contents of sq", output.getvalue())

    def test_deletion_uses_resolved_path_and_invalidates_lookup_cache(self):
        output = io.StringIO()
        with (
            patch.object(helpers, "input_args", {}),
            patch.object(file_io, "_resolve_file_path", return_value="sq/2/20006.SQA"),
            patch.object(file_io, "_backend") as backend,
            patch.object(file_io, "_path_lookup_cache", {"sq/2": ["20006.SQA"]}),
            redirect_stdout(output),
        ):
            backend._delete_file.return_value = True
            file_io.file_delete("sq/2/20006.sqa")
            self.assertEqual(file_io._path_lookup_cache, {})
        backend._delete_file.assert_called_once_with("sq/2/20006.SQA")
        self.assertIn("Deleted: sq/2/20006.SQA", output.getvalue())
