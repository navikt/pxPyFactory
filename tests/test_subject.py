import unittest
from itertools import permutations
from types import SimpleNamespace

import pandas as pd

from pxpyfactory.data_product import PXDataProduct
from pxpyfactory.keyword import Keyword


class SubjectTests(unittest.TestCase):
    def update_subjects(self, rows, language_dependent=False, language_order=("no", "en")):
        product = PXDataProduct.__new__(PXDataProduct)
        product.main_app = SimpleNamespace(language_preference_order=language_order)
        product.subject = "Existing"
        metadata = pd.DataFrame([
            {"TYPE": "PX", "KEYWORD": name, "LANGUAGE": language, "VALUE": value}
            for name in ("SUBJECT", "SUBJECT-AREA", "SUBJECT-CODE")
            for language, value in rows
        ])
        _, px, _, _, _ = product._extract_table_metadata(metadata)
        keywords = {
            name: Keyword(name, language_dependent=language_dependent, value="Existing")
            for name in ("SUBJECT-AREA", "SUBJECT-CODE")
        }
        product._update_standalone_keywords(keywords, px)
        return product, keywords

    def test_subject_language_priority_is_independent_of_row_order(self):
        cases = [
            [(None, "Default"), (" NO ", "Norwegian"), ("EN", "English"), ("SV", "Swedish")],
            [("", "Default"), ("NO", "Norwegian")],
            [("NO", "Norwegian"), ("EN", "English"), ("SV", "Swedish")],
            [("EN", "English"), ("SV", "Swedish")],
            [("SV", "Swedish")],
        ]
        for rows in cases:
            for order in permutations(rows):
                with self.subTest(rows=order):
                    product, _ = self.update_subjects(order)
                    self.assertEqual(product.subject, rows[0][1])

    def test_non_language_dependent_keywords_keep_existing_last_row_behavior(self):
        product, keywords = self.update_subjects([(None, "Default"), ("NO", "Norwegian"), ("EN", "English")])
        self.assertEqual(product.subject, "Default")
        for keyword in keywords.values():
            self.assertEqual(keyword.get_value(), "English")

    def test_language_dependent_keywords_keep_translations(self):
        _, keywords = self.update_subjects([(None, "Default"), ("NO", "Norwegian"), ("EN", "English")], True)
        for keyword in keywords.values():
            self.assertEqual(keyword.get_value(language="no"), "Norwegian")
            self.assertEqual(keyword.get_value(language="en"), "English")

    def test_subject_uses_the_application_language_order(self):
        product, _ = self.update_subjects(
            [("NO", "Norwegian"), ("EN", "English")], language_order=("en", "no")
        )
        self.assertEqual(product.subject, "English")

    def test_missing_subject_metadata_preserves_existing_values(self):
        product, keywords = self.update_subjects([])
        self.assertEqual(product.subject, "Existing")
        for keyword in keywords.values():
            self.assertEqual(keyword.get_value(), "Existing")
