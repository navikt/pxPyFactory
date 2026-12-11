from contextlib import redirect_stdout
import io
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import pandas as pd

import pxpyfactory.config
from pxpyfactory.keyword import Keyword
from pxpyfactory.saved_query import SavedQueryGenerator


class SavedQueryTests(unittest.TestCase):
    def generate(self, metadata):
        product = SimpleNamespace(
            table_meta_sq=pd.DataFrame(metadata.items(), columns=["KEYWORD", "VALUE"]),
            stub_list=["FYLKE", "STATUS"],
            heading_list=["TID"],
            data_list=["ANTALL", "PROSENT"],
            values_dict={
                "FYLKE": ["Total", "Oslo", "Rogaland"],
                "STATUS": ["A", "B", "C"],
                "TID": ["2024", "2025", "2026"],
            },
            contvariable="STAT_VAR",
            keywords={
                "MATRIX": Keyword("MATRIX", value="TEST"),
                "LANGUAGE": Keyword("LANGUAGE", value="no"),
                "HEADING": Keyword("HEADING", value=["statistikkvariabel", "periode"]),
                "STUB": Keyword("STUB", value=["fylke", "status"]),
            },
        )
        return json.loads(SavedQueryGenerator(product).generate_sqa())["Selection"]

    def test_zero_selects_no_values_and_removes_variable_from_placement(self):
        for variable, translated, axis in (
            ("FYLKE", "fylke", "Stub"),
            ("TID", "periode", "Heading"),
        ):
            with self.subTest(variable=variable):
                result = self.generate({variable: "0"})
                selection = {
                    item["VariableCode"]: item["ValueCodes"]
                    for item in result["Selection"]
                }
                self.assertEqual(selection[translated], [])
                self.assertNotIn(translated, result["Placement"][axis])
                self.assertEqual(selection["status"], ["0", "1", "2"])
                self.assertIn("status", result["Placement"]["Stub"])
                self.assertIn("statistikkvariabel", result["Placement"]["Heading"])

    def test_zero_does_not_disable_cell_limit_for_following_variables(self):
        with patch("pxpyfactory.config.defaults.MAX_SQ_CELLS", 8):
            result = self.generate({"TID": "2", "FYLKE": "0"})
        selection = {
            item["VariableCode"]: item["ValueCodes"]
            for item in result["Selection"]
        }
        self.assertEqual(selection["periode"], ["0", "1"])
        self.assertEqual(selection["fylke"], [])
        self.assertEqual(selection["status"], ["0"])

    def test_other_constraints_keep_existing_selection_and_placement(self):
        for constraint, expected in (
            ("2", ["0", "1"]),
            ("-2", ["1", "2"]),
            ("99", ["0", "1", "2"]),
            ("invalid", ["0", "1", "2"]),
            (None, ["0", "1", "2"]),
        ):
            with self.subTest(constraint=constraint):
                metadata = {} if constraint is None else {"FYLKE": constraint}
                result = self.generate(metadata)
                selection = {
                    item["VariableCode"]: item["ValueCodes"]
                    for item in result["Selection"]
                }
                self.assertEqual(selection["fylke"], expected)
                self.assertEqual(result["Placement"], {
                    "Heading": ["statistikkvariabel", "periode"],
                    "Stub": ["fylke", "status"],
                })

    def test_invalid_constraint_and_cell_limit_warn_without_print_argument(self):
        output = io.StringIO()
        with (
            patch("pxpyfactory.helpers.input_args", {}),
            patch("pxpyfactory.config.defaults.MAX_SQ_CELLS", 8),
            redirect_stdout(output),
        ):
            self.generate({"FYLKE": "invalid"})
        self.assertIn("WARNING: Table 'TEST': invalid SQ value 'invalid' for 'FYLKE'", output.getvalue())
        self.assertIn("8-cell Saved Query limit", output.getvalue())
