from datetime import datetime, timezone
import json
import pxpyfactory.helpers


class SavedQueryGenerator:
    
    def __init__(self, data_product):
        self.table_id = data_product.keywords['MATRIX'].get_value()
        self.table_meta_sq = data_product.table_meta_sq.copy()
        self.stub_list = data_product.stub_list
        self.heading_list = data_product.heading_list
        self.data_list = data_product.data_list
        self.values_dict = data_product.values_dict
        self.contvariable = data_product.contvariable
        self.keywords = data_product.keywords
    
    def generate_sqs(self):
        current_time = datetime.now(timezone.utc).isoformat()
        sqs_structure = {
            "Created": current_time,
            "LastUsed": current_time,
            "UsageCount": 1
        }
        return json.dumps(sqs_structure, indent=4, ensure_ascii=False)
    
    def generate_sqa(self):
        
        # Build selection array with all variables
        selection = []
        all_variables = [self.contvariable] + self.heading_list + self.stub_list

        # Create translated twin
        language = self.keywords['LANGUAGE'].get_value()
        # heading_translated inneholder også contvariable
        heading_translated = self.keywords['HEADING'].get_value(language=language)
        if not isinstance(heading_translated, (list, tuple)):
            heading_translated = [heading_translated]
        stub_translated = self.keywords['STUB'].get_value(language=language)
        if not isinstance(stub_translated, (list, tuple)):
            stub_translated = [stub_translated]
        all_variables_translated = heading_translated + stub_translated

        
        total_cells = 1
        for var, var_translated in zip(all_variables, all_variables_translated):
            if var == self.contvariable:
                value_count = len(self.data_list)
            else:
                value_count = len(self.values_dict[var])
     
            sq_meta_value = self.table_meta_sq.loc[self.table_meta_sq['KEYWORD'] == var, 'VALUE']
            if sq_meta_value.empty:
                sq_meta_value = None
            else:
                if len(sq_meta_value) > 1:
                    pxpyfactory.helpers.print_filter(
                        f"WARNING: Table '{self.table_id}': multiple SQ rows for '{var}'. Using the first row.", 0
                    )
                sq_meta_value = str(sq_meta_value.iloc[0]).strip() # only use first value found in table_meta_sq

            constraint_from_top = True
            try:
                value_constraint = int(sq_meta_value)
                if value_constraint < 0:
                    constraint_from_top = False
                    value_constraint = abs(value_constraint)
                value_constraint = min(value_constraint, value_count)
            except (IndexError, TypeError, ValueError):
                value_constraint = value_count
                if sq_meta_value is not None:
                    pxpyfactory.helpers.print_filter(
                        f"WARNING: Table '{self.table_id}': invalid SQ value '{sq_meta_value}' for '{var}'. "
                        f"Selecting all {value_count} values.", 0
                    )
            
            # If number of cells exceeds maximum viewable cells in pxWeb2, reduce with hard limit
            if total_cells * value_constraint > pxpyfactory.config.defaults.MAX_SQ_CELLS:
                pxpyfactory.helpers.print_filter(
                    f"WARNING: Table '{self.table_id}': SQ selection for '{var}' reduced from "
                    f"{value_constraint} values to 1 to stay within the "
                    f"{pxpyfactory.config.defaults.MAX_SQ_CELLS:,}-cell Saved Query limit.", 0
                )
                value_constraint = 1
            else:
                total_cells *= max(value_constraint, 1)
            
            pxpyfactory.helpers.print_filter(
                f"sq: column {var} has {value_count} values, and it set to show "
                f"{'first' if constraint_from_top else 'last'} {value_constraint} values.", 3
            )
            
            # Take first or last N values
            if constraint_from_top:
                selected_indices = list(range(0, value_constraint))
            else:
                selected_indices = list(range(value_count - value_constraint, value_count))
            
            value_codes = [str(i) for i in selected_indices]
            
            selection.append({
                "VariableCode": var_translated,
                "CodeList": None,
                "ValueCodes": value_codes
            })
        
        selected_variables = {
            item["VariableCode"] for item in selection if item["ValueCodes"]
        }
        
        # Build the complete structure
        sqa_structure = {
            "Id": "",
            "Selection": {
                "Selection": selection,
                "Placement": {
                    "Heading": [var for var in heading_translated if var in selected_variables],
                    "Stub": [var for var in stub_translated if var in selected_variables]
                }
            },
            "Language": language,
            "TableId": self.table_id,
            "OutputFormat": 2,
            "OutputFormatParams": []
        }
        
        return json.dumps(sqa_structure, indent=4, ensure_ascii=False)
