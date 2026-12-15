import unittest

import pandas as pd

from pxpyfactory.data_product import PXDataProduct
from pxpyfactory.keyword import Keyword


class KeywordTests(unittest.TestCase):
    def test_mixed_type_writes_yes_and_no_as_booleans(self):
        for value_type in ("{YES,NO,text}", "{ text, no, yes }"):
            for value, expected in (
                ("YES", "YES"), (" yes ", "YES"), (True, "YES"),
                ("NO", "NO"), ("No", "NO"), (False, "NO"),
            ):
                with self.subTest(value_type=value_type, value=value):
                    keyword = Keyword("ELIMINATION", value_type=value_type)
                    keyword.set_value(value, scope_name="YES")
                    self.assertEqual(keyword.get_px_lines(), [
                        f'ELIMINATION("YES")={expected};'
                    ])

    def test_mixed_type_keeps_other_values_as_text(self):
        for value in ("00 I alt", " True ", "FALSE", "JA", "1", "0", "YSE", ""):
            with self.subTest(value=value):
                keyword = Keyword("ELIMINATION", value_type="{YES,NO,text}")
                keyword.set_value(value, scope_name="FYLKE")
                self.assertEqual(keyword.get_px_lines(), [
                    f'ELIMINATION("FYLKE")="{value.strip()}";'
                ])

    def test_mixed_type_applies_to_default_values(self):
        for value, expected in (
            ("YES", "YES"), ("NO", "NO"), ("00 I alt", '"00 I alt"'),
        ):
            with self.subTest(value=value):
                keyword = Keyword(
                    "ELIMINATION", value_type="{YES,NO,text}",
                    mandatory=True, default_value=value,
                )
                self.assertEqual(keyword.get_px_lines(), [f"ELIMINATION={expected};"])

    def test_plain_text_and_boolean_types_keep_existing_output(self):
        for value_type in ("text", "str", str, "{YES,NO,OTHER}"):
            for value in ("YES", "NO", "True", True):
                with self.subTest(value_type=value_type, value=value):
                    keyword = Keyword("INFO", value_type=value_type, value=value)
                    self.assertEqual(keyword.get_px_lines(), [f'INFO="{value}";'])
        for value, expected in (("True", "YES"), ("FALSE", "NO")):
            with self.subTest(value=value):
                keyword = Keyword("AGGREGALLOWED", value_type=bool, value=value)
                self.assertEqual(keyword.get_px_lines(), [f"AGGREGALLOWED={expected};"])

    def test_table_metadata_can_mix_booleans_and_total_names(self):
        product = PXDataProduct.__new__(PXDataProduct)
        metadata = pd.DataFrame([
            {"TYPE": "PX", "KEYWORD": "ELIMINATION(antall)", "LANGUAGE": "", "VALUE": "YES"},
            {"TYPE": "PX", "KEYWORD": "ELIMINATION(fylke)", "LANGUAGE": "", "VALUE": "00 I alt"},
            {"TYPE": "PX", "KEYWORD": "ELIMINATION(aar)", "LANGUAGE": "", "VALUE": "NO"},
        ])
        _, px, _, _, _ = product._extract_table_metadata(metadata)
        keyword = Keyword("ELIMINATION", value_type="{YES,NO,text}")
        product._update_standalone_keywords({"ELIMINATION": keyword}, px)
        self.assertEqual(keyword.get_px_lines(), [
            'ELIMINATION("ANTALL")=YES;',
            'ELIMINATION("FYLKE")="00 I alt";',
            'ELIMINATION("AAR")=NO;',
        ])

    def test_data_note_cell_uses_the_actual_heading_order(self):
        product = PXDataProduct.__new__(PXDataProduct)
        product.heading_list = ["TID", "STAT_VAR"]
        values = Keyword("VALUES", language_dependent=True)
        values.set_value(["2025"], scope_name="TID")
        values.set_value(["ANTALL", "PROSENT"], scope_name="STAT_VAR")
        values.set_value(["Amount", "Percent"], scope_name="STAT_VAR", language="en")
        note = Keyword("DATANOTECELL", language_dependent=True)
        note.set_value("Note", scope_name=["Oslo", "2025", "ANTALL"])
        product._update_data_note_cell_references(
            {"VALUES": values, "DATANOTECELL": note}, ["no", "en"]
        )
        self.assertEqual(
            note.scope_refs[0].get_name(language="en", strictly_enforce_language=True),
            ["Oslo", "2025", "Amount"],
        )
