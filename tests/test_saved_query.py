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
    def generate(self, metadata, stub=None, heading=None):
        stub = ["FYLKE", "STATUS"] if stub is None else stub
        heading = ["STAT_VAR", "TID"] if heading is None else heading
        translations = {
            "STAT_VAR": "statistikkvariabel", "TID": "periode",
            "FYLKE": "fylke", "STATUS": "status",
        }
        product = SimpleNamespace(
            table_meta_sq=pd.DataFrame(metadata.items(), columns=["KEYWORD", "VALUE"]),
            stub_list=stub,
            heading_list=heading,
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
                "HEADING": Keyword("HEADING", value=[translations[name] for name in heading]),
                "STUB": Keyword("STUB", value=[translations[name] for name in stub]),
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

    def test_stat_var_selection_follows_its_axis_and_level(self):
        for stub, heading in (
            (["FYLKE", "STAT_VAR", "STATUS"], ["TID"]),
            (["FYLKE", "STATUS"], ["TID", "STAT_VAR"]),
        ):
            with self.subTest(stub=stub, heading=heading):
                result = self.generate({"STAT_VAR": "-1", "TID": "2"}, stub, heading)
                selections = result["Selection"]
                by_name = {item["VariableCode"]: item["ValueCodes"] for item in selections}
                self.assertEqual(by_name["statistikkvariabel"], ["1"])
                self.assertEqual(by_name["periode"], ["0", "1"])
                self.assertEqual(len(selections), 4)
                self.assertEqual(result["Placement"]["Heading"],
                                 ["periode"] if "STAT_VAR" in stub else ["periode", "statistikkvariabel"])
                self.assertEqual(result["Placement"]["Stub"],
                                 ["fylke", "statistikkvariabel", "status"] if "STAT_VAR" in stub else ["fylke", "status"])

    def test_all_variables_can_be_in_stub_with_empty_heading(self):
        result = self.generate(
            {"STAT_VAR": "-1", "TID": "2"},
            ["FYLKE", "STAT_VAR", "STATUS", "TID"], [],
        )
        selections = {
            item["VariableCode"]: item["ValueCodes"] for item in result["Selection"]
        }
        self.assertEqual(selections["statistikkvariabel"], ["1"])
        self.assertEqual(selections["periode"], ["0", "1"])
        self.assertEqual(result["Placement"], {
            "Heading": [], "Stub": ["fylke", "statistikkvariabel", "status", "periode"],
        })
