import unittest
from unittest.mock import Mock, patch

import pandas as pd

from pxpyfactory.keyword import Keyword
from pxpyfactory.main import PXMain
from pxpyfactory.main_praparation import get_folder_name, prepare_alias, update_folder_structure


class FolderAliasTests(unittest.TestCase):
    def setUp(self):
        self.aliases = pd.DataFrame([
            {"CODE": " FAMILIE ", "NO": "Familie", "EN": "Family"},
            {"CODE": "Barnetrygd", "NO": "Barnetrygd", "EN": "Child Care"},
        ])
        with patch("pxpyfactory.file_io.file_read", return_value=self.aliases):
            self.prepared = prepare_alias("common_meta.xlsx", ["no", "en"])

    def test_codes_and_translations_resolve_to_lowercase_folder_names(self):
        for value, expected in (
            (" FAMILIE ", "familie"),
            ("Family", "familie"),
            ("CHILD CARE", "barnetrygd"),
            ("Unknown Subject", "unknown_subject"),
            (None, None),
        ):
            with self.subTest(value=value):
                self.assertEqual(get_folder_name(value, self.prepared, ["no", "en"]), expected)
        self.assertEqual(get_folder_name("Familie", pd.DataFrame(), ["no", "en"]), "familie")
        self.assertEqual(self.prepared.loc[0, "NO"], "Familie")

    def test_translation_matches_follow_language_preference_order(self):
        aliases = pd.DataFrame([
            {"CODE": "first", "NO": "Shared", "EN": "Other"},
            {"CODE": "second", "NO": "Other", "EN": "Shared"},
        ])
        self.assertEqual(get_folder_name("Shared", aliases, ["no", "en"]), "first")
        self.assertEqual(get_folder_name("Shared", aliases, ["en", "no"]), "second")
        self.assertEqual(get_folder_name("first", aliases, ["en", "no"]), "first")
        self.assertEqual(get_folder_name("Child Care", self.prepared, ["no"]), "barnetrygd")

    def test_lowercase_folders_keep_translated_alias_texts(self):
        for aliases, expected in (
            (self.prepared, {"no": "Barnetrygd", "en": "Child Care"}),
            (pd.DataFrame(), {"no": "barnetrygd", "en": "barnetrygd"}),
        ):
            with self.subTest(aliases_empty=aliases.empty):
                with (
                    patch("pxpyfactory.file_io.list_files_in_path", return_value=["familie/barnetrygd/ABC.px"]),
                    patch("pxpyfactory.file_io.file_exists", return_value=False),
                    patch("pxpyfactory.file_io.file_write", return_value=True) as write,
                ):
                    update_folder_structure(pd.DataFrame(), aliases, "px", ["no", "en"])
                written = {call.args[0]: call.args[1] for call in write.call_args_list}
                for language, value in expected.items():
                    self.assertEqual(written[f"px/familie/barnetrygd/alias_{language}.txt"], value)

    def test_subject_missing_from_alias_list_gets_short_folder_and_original_display_text(self):
        self.assertEqual(get_folder_name("Ytelser Til Særlig Pårørende", self.prepared, ["no"]), "ytelser_til_saerlig_paarorende")
        self.assertEqual(get_folder_name("AFP (privat/offentlig)-test", self.prepared, ["no"]), "afp_privatoffentlig-test")
        with (
            patch("pxpyfactory.file_io.list_files_in_path", return_value=["ytelser_til_saerlig_paarorende/ABC.px", "gammel/DEF.px"]),
            patch("pxpyfactory.file_io.file_exists", return_value=True),
            patch("pxpyfactory.file_io.file_write", return_value=True) as write,
        ):
            update_folder_structure(pd.DataFrame(), self.prepared, "px", ["no"])
        written = {call.args[0]: call.args[1] for call in write.call_args_list}
        self.assertEqual(written, {"px/ytelser_til_saerlig_paarorende/alias_no.txt": "Ytelser Til Særlig Pårørende"})

    def test_new_px_output_triggers_alias_creation_without_clean(self):
        app = PXMain()
        app.alias_df = self.prepared
        app.language_preference_order = ["no", "en"]
        app.production_log = Mock()
        app.production_log.common_meta_change.return_value = False
        app.px_files_written = 1
        with (
            patch("pxpyfactory.main_praparation.update_folder_structure") as update,
            patch("pxpyfactory.helpers.get_input_args", return_value=None),
        ):
            app.create_folder_structure()
        update.assert_called_once_with(app.data_products_df, self.prepared, app.output_path, ["no", "en"])
        self.assertTrue(app.production_log.alias_built)

    def test_common_alias_changes_rebuild_tables_and_load_aliases_before_processing(self):
        log = Mock()
        log.input_change.return_value = False
        log.common_meta_change.return_value = True
        products = pd.DataFrame({"FORCE_BUILD": [False]})
        keywords = {
            "LANGUAGE": Keyword("LANGUAGE", value="no"),
            "LANGUAGES": Keyword("LANGUAGES", value=["no", "en"]),
        }
        app = PXMain()
        with (
            patch("pxpyfactory.helpers.set_input_args"),
            patch("pxpyfactory.helpers.get_input_args", return_value=None),
            patch("pxpyfactory.file_io.configure_backend"),
            patch("pxpyfactory.file_io.file_exists", return_value=True),
            patch("pxpyfactory.log.PXLog", return_value=log),
            patch("pxpyfactory.main_praparation.prepare_data_products", return_value=products),
            patch("pxpyfactory.main_praparation.prepare_keywords_base", return_value=keywords),
            patch("pxpyfactory.main_praparation.prepare_alias", return_value=self.prepared) as prepare,
        ):
            app.mainprep()
        prepare.assert_called_once_with(app.common_meta_filepath, ["no", "en"])
        self.assertTrue(app.mainprep_ok)
        self.assertIs(app.alias_df, self.prepared)
        self.assertTrue(app.data_products_df["FORCE_BUILD"].all())
