import unittest
from itertools import product
from unittest.mock import patch

import pandas as pd

from pxpyfactory.columns import (
    ensure_correct_formatting,
    prepare_columns,
    prepare_language_columns,
    sort_dimension_values,
)
from pxpyfactory.data_product import PXDataProduct
from pxpyfactory.keyword import Keyword


class ColumnSelectionTests(unittest.TestCase):
    def setUp(self):
        self.data = pd.DataFrame({
            "REGION": ["All"],
            "TID": ["2025"],
            "ANTALL": [10],
            "DVH_LASTET_TID": ["2026-11-26"],
        })

    def select(self, rows):
        return prepare_columns(
            self.data, pd.DataFrame(rows, columns=["KEYWORD", "VALUE"])
        )

    def test_explicit_selection_excludes_unlisted_columns(self):
        result = self.select([
            ("STUB", "REGION"),
            ("HEADING", "TID"),
            ("DATA", "ANTALL#0#personer, "),
            ("TIMEVAL", "TID"),
        ])
        self.assertEqual(result, (
            ["REGION"], ["STAT_VAR", "TID"], ["ANTALL"], ["0"], ["personer"], ["TID"], []
        ))

    def test_no_cs_retains_automatic_selection(self):
        result = self.select([])
        self.assertEqual(result[:3], (
            ["REGION"], ["STAT_VAR", "TID", "DVH_LASTET_TID"], ["ANTALL"]
        ))

    def test_sort_rows_alone_do_not_change_automatic_column_selection(self):
        for keyword in ("SORT(REGION)", "SORT()"):
            with self.subTest(keyword=keyword):
                result = self.select([(keyword, "ASC")])
                self.assertEqual(result[:3], (
                    ["REGION"], ["STAT_VAR", "TID", "DVH_LASTET_TID"], ["ANTALL"]
                ))

    def test_time_and_hierarchy_are_selected_without_inferred_stub(self):
        result = self.select([
            ("DATA", "ANTALL"),
            ("TIMEVAL", "TID"),
            ("HIERARCHY", "REGION"),
        ])
        self.assertEqual(result[:3], ([], ["STAT_VAR", "TID", "REGION"], ["ANTALL"]))
        self.assertEqual(result[5:], (["TID"], ["REGION"]))

    def test_incomplete_or_invalid_cs_does_not_infer_columns(self):
        for rows, message in (
            ([("STUB", "REGION")], "at least one DATA"),
            ([("DATA", "MISSING")], "unknown column"),
            ([("DATA", "ANTALL"), ("STUB", "MISSING")], "unknown column"),
        ):
            with self.subTest(rows=rows), self.assertRaisesRegex(ValueError, message):
                self.select(rows)

    def test_language_columns_remain_translations_of_selected_columns(self):
        data = self.data.assign(REGION__EN=["Total"])
        data, translations = prepare_language_columns(data, ["no", "en"])
        self.assertNotIn("REGION__EN", data.columns)
        self.assertEqual(translations["REGION"]["en"], ["Total"])
        result = prepare_columns(data, pd.DataFrame(
            [("STUB", "REGION"), ("DATA", "ANTALL")],
            columns=["KEYWORD", "VALUE"],
        ))
        self.assertEqual(result[:3], (["REGION"], ["STAT_VAR"], ["ANTALL"]))

    def test_formatting_preserves_dimension_labels_and_normalizes_data(self):
        data = pd.DataFrame({"REGION": [3, None], "ANTALL": ["1,5", "2,0"]})
        result = ensure_correct_formatting(data, ["ANTALL"])
        self.assertEqual(result["REGION"].tolist(), ["3.0", ""])
        self.assertEqual(result["ANTALL"].tolist(), ["1.5", "2.0"])

    def test_stat_var_can_be_placed_at_any_axis_level(self):
        for stub, heading in (
            ("STAT_VAR,REGION", "TID"),
            ("REGION,stat_var", "TID"),
            ("REGION", "TID,STAT_VAR"),
        ):
            with self.subTest(stub=stub, heading=heading):
                result = self.select([
                    ("DATA", "ANTALL"), ("STUB", stub), ("HEADING", heading),
                ])
                self.assertEqual(result[0], stub.upper().split(","))
                self.assertEqual(result[1], heading.upper().split(","))

    def test_duplicate_stat_var_placement_fails_explicitly(self):
        for stub, heading, message in (
            ("REGION,STAT_VAR", "TID,STAT_VAR", "STAT_VAR.*once"),
            ("REGION", "STAT_VAR,TID,STAT_VAR", "STAT_VAR.*once"),
        ):
            with self.subTest(stub=stub, heading=heading), self.assertRaisesRegex(ValueError, message):
                self.select([("DATA", "ANTALL"), ("STUB", stub), ("HEADING", heading)])

    def test_data_column_references_warn_and_keep_existing_default_placement(self):
        for stub, heading in (("REGION,ANTALL", "TID"), ("REGION", "ANTALL,TID")):
            with self.subTest(stub=stub, heading=heading), patch("pxpyfactory.helpers.print_filter") as log:
                result = self.select([("DATA", "ANTALL"), ("STUB", stub), ("HEADING", heading)])
                self.assertEqual(result[:3], (["REGION"], ["STAT_VAR", "TID"], ["ANTALL"]))
                warnings = [call.args[0] for call in log.call_args_list if "WARNING:" in call.args[0]]
                self.assertEqual(len(warnings), 1)
                self.assertIn("Ignoring DATA column 'ANTALL'", warnings[0])
                self.assertIn("Use STAT_VAR", warnings[0])

    def test_stat_var_data_values_follow_the_declared_axis_order(self):
        data = pd.DataFrame({
            "REGION": ["A", "A", "B", "B"],
            "TID": ["2024", "2025", "2024", "2025"],
            "ANTALL": ["11", "12", "13", "14"],
            "PROSENT": ["21", "22", "23", "24"],
        })
        values = {"REGION": ["A", "B"], "TID": ["2024", "2025"]}
        instance = PXDataProduct.__new__(PXDataProduct)
        instance.tableid = "test_table"
        instance.contvariable = "STAT_VAR"
        cases = (
            (["REGION"], ["STAT_VAR", "TID"], ["11 12 21 22", "13 14 23 24"]),
            (["REGION"], ["TID", "STAT_VAR"], ["11 21 12 22", "13 23 14 24"]),
            (["STAT_VAR", "REGION"], ["TID"], ["11 12", "13 14", "21 22", "23 24"]),
            (["REGION", "STAT_VAR"], ["TID"], ["11 12", "21 22", "13 14", "23 24"]),
            (["REGION", "TID", "STAT_VAR"], [], ["11", "21", "12", "22", "13", "23", "14", "24"]),
        )
        for stub, heading, expected in cases:
            with self.subTest(stub=stub, heading=heading):
                lines = instance._get_lines_of_data_from_table(
                    data, values, stub, heading, ["ANTALL", "PROSENT"], ".."
                )
                self.assertEqual(lines, expected)
        with patch("pxpyfactory.config.defaults.MAX_DATA_CELLS", 8):
            self.assertEqual(instance._get_lines_of_data_from_table(
                data, values, ["REGION", "STAT_VAR"], ["TID"], ["ANTALL", "PROSENT"], ".."
            ), ["11 12", "21 22", "13 14", "23 24"])
        with patch("pxpyfactory.config.defaults.MAX_DATA_CELLS", 7):
            self.assertIsNone(instance._get_lines_of_data_from_table(
                data, values, ["REGION", "STAT_VAR"], ["TID"], ["ANTALL", "PROSENT"], ".."
            ))

    def test_stat_var_can_be_the_only_axis(self):
        instance = PXDataProduct.__new__(PXDataProduct)
        instance.tableid = "test_table"
        instance.contvariable = "STAT_VAR"
        data = pd.DataFrame({"ANTALL": ["11"], "PROSENT": ["21"]})
        self.assertEqual(instance._get_lines_of_data_from_table(
            data, {}, ["STAT_VAR"], [], ["ANTALL", "PROSENT"], ".."
        ), ["11", "21"])
        self.assertEqual(instance._get_lines_of_data_from_table(
            data, {}, [], ["STAT_VAR"], ["ANTALL", "PROSENT"], ".."
        ), ["11 21"])


class ValueSortingTests(unittest.TestCase):
    def sort(self, values, translations, rows, hierarchy=()):
        metadata = pd.DataFrame([
            {"TYPE": "CS", "KEYWORD": keyword, "VALUE": value}
            for keyword, value in rows
        ])
        instance = PXDataProduct.__new__(PXDataProduct)
        instance.tableid = "test_table"
        with patch("pxpyfactory.helpers.print_filter"):
            cs, _, _, _, _ = instance._extract_table_metadata(metadata)
        sort_dimension_values(values, translations, cs, hierarchy, instance.tableid)

    def test_pinned_values_and_norwegian_sorting_apply_per_dimension(self):
        values = {
            "FYLKE": ["Ål", "Østfold", "I alt", "æble", "oslo", "Akershus", "Ukjent"],
            "AAR": ["2023", "2025", "2024"],
            "KJONN": ["Menn", "Kvinner"],
        }
        translations = {}
        self.sort(values, translations, [
            (" sort(fylke) ", " i ALT , Ukjent , asc "),
            ("SORT(aar)", "DESC"),
        ])
        self.assertEqual(values["FYLKE"], [
            "I alt", "Ukjent", "Akershus", "oslo", "æble", "Østfold", "Ål"
        ])
        self.assertEqual(values["AAR"], ["2025", "2024", "2023"])
        self.assertEqual(values["KJONN"], ["Menn", "Kvinner"])

    def test_descending_sort_keeps_pinned_values_first(self):
        values = {"FYLKE": ["Oslo", "I alt", "Østfold", "Akershus", "Ål"]}
        self.sort(values, {}, [("SORT(FYLKE)", "I alt,DESC")])
        self.assertEqual(values["FYLKE"], ["I alt", "Ål", "Østfold", "Oslo", "Akershus"])

    def test_pinned_values_can_appear_before_and_after_sort_direction(self):
        cases = [
            ("I alt,ASC,Ukjent", ["I alt", "Akershus", "Oslo", "Østfold", "Ukjent"]),
            ("I alt,DESC,Ukjent", ["I alt", "Østfold", "Oslo", "Akershus", "Ukjent"]),
            (" asc , ukjent ", ["Akershus", "I alt", "Oslo", "Østfold", "Ukjent"]),
            ("I alt,Oslo,ASC,Østfold,Ukjent", ["I alt", "Oslo", "Akershus", "Østfold", "Ukjent"]),
            ("I alt,Oslo,ASC,Akershus,Østfold,Ukjent", ["I alt", "Oslo", "Akershus", "Østfold", "Ukjent"]),
        ]
        for rule, expected in cases:
            with self.subTest(rule=rule), patch("pxpyfactory.helpers.print_filter") as log:
                values = {"FYLKE": ["Oslo", "Ukjent", "I alt", "Østfold", "Akershus"]}
                self.sort(values, {}, [("SORT(FYLKE)", rule)])
                self.assertEqual(values["FYLKE"], expected)
                log.assert_not_called()

    def test_translations_px_labels_and_data_stay_aligned(self):
        data = pd.DataFrame({
            "FYLKE": ["Østfold", "I alt", "Oslo", "Østfold", "I alt", "Oslo"],
            "FYLKE__EN": ["Ostfold", "Total", "Oslo", "Ostfold", "Total", "Oslo"],
            "AAR": ["2024", "2024", "2024", "2025", "2025", "2025"],
            "ANTALL": [11, 31, 21, 12, 32, 22],
            "PROSENT": [1, 3, 2, 4, 6, 5],
        })
        data, translations = prepare_language_columns(data, ["no", "en"])
        data = ensure_correct_formatting(data, ["ANTALL", "PROSENT"])
        instance = PXDataProduct.__new__(PXDataProduct)
        instance.tableid = "test_table"
        instance.contvariable = "STAT_VAR"
        values, _ = instance._create_values_dict(
            data, ["ANTALL", "PROSENT"], [], pd.DataFrame(), translations
        )
        self.sort(values, translations, [
            ("SORT(FYLKE)", "I alt,ASC,Oslo"),
            ("SORT(AAR)", "DESC"),
        ])
        self.assertEqual(values["FYLKE"], ["I alt", "Østfold", "Oslo"])
        self.assertEqual(translations["FYLKE"]["en"], ["Total", "Ostfold", "Oslo"])
        keyword = Keyword("VALUES", language_dependent=True)
        for language, labels in translations["FYLKE"].items():
            keyword.set_value(labels, scope_name="FYLKE", language=language)
        self.assertEqual(keyword.get_px_lines(languages=["no", "en"], main_language="no"), [
            'VALUES("FYLKE")="I alt", "Østfold", "Oslo";',
            'VALUES[en]("FYLKE")="Total", "Ostfold", "Oslo";',
        ])
        lines = instance._get_lines_of_data_from_table(
            data, values, ["FYLKE"], ["AAR"], ["ANTALL", "PROSENT"], ".."
        )
        self.assertEqual(lines, ["32 31 6 3", "12 11 4 1", "22 21 5 2"])
        original = data.set_index(["FYLKE", "AAR"])
        for fylke, line in zip(values["FYLKE"], lines):
            coordinates = product(["ANTALL", "PROSENT"], values["AAR"])
            for cell, (measure, year) in zip(line.split(), coordinates):
                self.assertEqual(cell, str(original.at[(fylke, year), measure]))

    def test_invalid_rows_warn_and_leave_values_and_translations_unchanged(self):
        cases = [
            ("SORT()", "ASC", (), "expected SORT"),
            ("SORT(MISSING)", "ASC", (), "unknown dimension"),
            ("SORT(ANTALL)", "ASC", (), "unknown dimension"),
            ("SORT(FYLKE)", "I alt,UP", (), "ASC or DESC"),
            ("SORT(FYLKE)", "Missing,ASC", (), "unknown or ambiguous value"),
            ("SORT(FYLKE)", "I alt,ASC,Missing", (), "unknown or ambiguous value"),
            ("SORT(FYLKE)", "I alt,I alt,ASC", (), "duplicate value"),
            ("SORT(FYLKE)", "I alt,ASC,I alt", (), "duplicate value"),
            ("SORT(FYLKE)", "I alt,ASC,DESC", (), "exactly one ASC or DESC"),
            ("SORT(FYLKE)", "ASC,ASC", (), "exactly one ASC or DESC"),
            ("SORT(FYLKE)", ",ASC", (), "empty value"),
            ("SORT(FYLKE)", "I alt,ASC,", (), "empty value"),
            ("SORT(FYLKE)", "", (), "ASC or DESC"),
            ("SORT(FYLKE)", '"I alt,ASC', (), "unexpected end of data"),
            ("SORT(FYLKE)", "ASC", ("FYLKE",), "hierarchy dimension"),
        ]
        for keyword, value, hierarchy, message in cases:
            with self.subTest(keyword=keyword, value=value), patch("pxpyfactory.helpers.print_filter") as log:
                values = {"FYLKE": ["Oslo", "I alt", "Akershus"]}
                translations = {"FYLKE": {"en": ["Oslo", "Total", "Akershus"]}}
                self.sort(values, translations, [(keyword, value)], hierarchy)
                self.assertEqual(values["FYLKE"], ["Oslo", "I alt", "Akershus"])
                self.assertEqual(translations["FYLKE"]["en"], ["Oslo", "Total", "Akershus"])
                log.assert_called_once()
                self.assertIn("WARNING: Invalid SORT metadata for table 'test_table'", log.call_args.args[0])
                self.assertIn(message, log.call_args.args[0])
                self.assertIn("Ignoring row", log.call_args.args[0])

    def test_invalid_row_does_not_prevent_later_valid_rows(self):
        values = {"FYLKE": ["Østfold", "Oslo"], "AAR": ["2024", "2025"]}
        with patch("pxpyfactory.helpers.print_filter") as log:
            self.sort(values, {}, [
                ("SORT(FYLKE)", "Missing,ASC"),
                ("SORT(FYLKE)", "ASC"),
                ("SORT(AAR)", "DESC"),
            ])
        self.assertEqual(values, {"FYLKE": ["Oslo", "Østfold"], "AAR": ["2025", "2024"]})
        log.assert_called_once()

    def test_duplicate_sort_rows_keep_the_first_valid_rule(self):
        values = {"FYLKE": ["Østfold", "Oslo"]}
        with patch("pxpyfactory.helpers.print_filter") as log:
            self.sort(values, {}, [("SORT(FYLKE)", "ASC"), ("SORT(FYLKE)", "DESC")])
        self.assertEqual(values["FYLKE"], ["Oslo", "Østfold"])
        self.assertIn("SORT is already set", log.call_args.args[0])

    def test_ambiguous_pinned_value_and_misaligned_translation_warn(self):
        for values, translations, rule in [
            (["I alt", "i ALT", "Oslo"], {}, "I alt,ASC"),
            (["Østfold", "Oslo"], {"en": ["Ostfold"]}, "ASC"),
        ]:
            with self.subTest(rule=rule), patch("pxpyfactory.helpers.print_filter") as log:
                original = values.copy()
                dictionary = {"FYLKE": values}
                self.sort(dictionary, {"FYLKE": translations}, [("SORT(FYLKE)", rule)])
                self.assertEqual(dictionary["FYLKE"], original)
                log.assert_called_once()
