import re
import copy
import csv
from datetime import datetime
import pandas as pd
from hashlib import sha256
from itertools import product
import pxpyfactory.config
import pxpyfactory.columns
import pxpyfactory.file_io
import pxpyfactory.saved_query
import pxpyfactory.helpers
import pxpyfactory.validation
import pxpyfactory.keyword_contact
import pxpyfactory.main_praparation
# import pxpyfactory.multilingual_column_value


class PXDataProduct:
    def __init__(self, main_app, dp_row):
        self.main_app = main_app

        self.force_build         = dp_row.pop('FORCE_BUILD')
        self.hashed_params       = sha256(dp_row.to_string().encode()).hexdigest() # Store hashed parameters to detect changes in input files

        self.tableid             = '' + dp_row['TABLEID'] # Nav uses NAV_ as a prefix for table numbers
        self.tableid_raw         = dp_row['TABLEID_RAW']            if pxpyfactory.validation.valid_value(dp_row['TABLEID_RAW'])    else self.tableid
        self.table_filename      = self.tableid_raw
        self.matrix              = None # Set when PX content is created; used in log messages
        self.table_name          = dp_row['TITLE']                  if pxpyfactory.validation.valid_value(dp_row['TITLE'])          else self.tableid
        self.subject_code        = dp_row['SUBJECT-CODE'].upper()   if pxpyfactory.validation.valid_value(dp_row['SUBJECT-CODE'])   else None
        self.subject_area        = dp_row['SUBJECT-AREA']           if pxpyfactory.validation.valid_value(dp_row['SUBJECT-AREA'])   else None
        self.subject             = None
        self.contents_var        = dp_row['CONTENTS']               if pxpyfactory.validation.valid_value(dp_row['CONTENTS'])       else (self.table_name + ',')
        self.contvariable        = 'STAT_VAR' # data_list[0] # Column name for contents variable - can probably be anything..

        self.stub_list           = [] # pxpyfactory.helpers.prep_list_from_string(dp_row['STUB'])
        self.heading_list        = [] # pxpyfactory.helpers.prep_list_from_string(dp_row['HEADING'])
        self.data_list           = [] # pxpyfactory.helpers.prep_list_from_string(dp_row['DATA'])
        # self.data_list_pure      = pxpyfactory.helpers.prep_list_from_string(dp_row['DATA'], to_upper=False) # keep formatting of data columns since they are used as values
        self.data_precision_list = [] # pxpyfactory.helpers.prep_list_from_string(dp_row['DATA'], split_part=1) # get precision part only
        self.data_units_list     = [] # pxpyfactory.helpers.prep_list_from_string(dp_row['UNITS'])
        self.timeval_list        = [] # pxpyfactory.helpers.prep_list_from_string(dp_row['TIMEVAL'])

        self.table_path          = "/".join([self.main_app.input_path, self.table_filename + '.csv'])
        if self.tableid_raw.lower().endswith('_prepub'): # Remove the '_prepub' suffix for internal use. Must be done after setting the table path and before setting the meta path.
            self.tableid_raw = self.tableid_raw[:-len('_prepub')]
        self.table_meta_path     = "/".join([self.main_app.input_path, self.tableid_raw + '_meta' + '.csv'])
        # self.px_output_path      = "/".join([self.main_app.output_path, dp_row['SUBJECT-AREA'], dp_row['SUBJECT'], self.tableid + '.px'])
        self.px_output_path      = None # Set later based on subject area and subject (since this can be updated based on metadata)
        self.sqa_output_path     = None
        self.sqs_output_path     = None

        self.keywords            = {}

        # Common variables to be set later:
        # self.table_data          = pd.DataFrame() # DataFrame with the actual data from input file
        # self.table_meta_px       = pd.DataFrame() # DataFrame with px parameters from spesific metadata file
        self.table_meta_sq       = pd.DataFrame() # DataFrame with sq parameters from spesific metadata file (this is used in the SavedQueryGenerator)
        self.values_dict         = {} # Dictionary with unique values for each column in the data table (this is also used in the SavedQueryGenerator)
        self.hierarchy_list       = [] # List of hierarchies for each column in the data table
        self.language_values_dict   = {} # Dictionary with unique values per logical column and language

        self.list_of_lines       = [] # Final list of lines to be written to .px file

        # self.fill_value          = None # Value used to fill empty cells in data table; this is needed to be able to get unique values for each column without losing information about empty cells, and must be set before preparing the data lines from the data table

    @property
    def log_reference(self) -> str:
        if self.matrix:
            return f"'{self.table_filename}' (MATRIX {self.matrix})"
        return f"'{self.table_filename}'"

    # _____________________________________________________________________________
    def create_px_content(self) -> bool | None:
        """Return True on success, False on failure, or None for CONTROL BUILD=NO."""
        pxpyfactory.helpers.print_filter(f"{self.tableid} {self.table_name}", 1)

        table_meta = pxpyfactory.file_io.file_read(self.table_meta_path)
        table_meta_cs, table_meta_px, table_meta_cr, self.table_meta_sq, build_enabled = self._extract_table_metadata(table_meta)
        matrix_values = table_meta_px.loc[table_meta_px['KEYWORD'] == 'MATRIX', 'VALUE']
        if not matrix_values.empty and matrix_values.iloc[0]:
            self.matrix = matrix_values.iloc[0]  # Early value for log messages; final value is set later
        if not build_enabled:
            pxpyfactory.helpers.print_filter(f"INFO: CONTROL BUILD=NO for table '{self.tableid}'. Skipping this table.", 0)
            return None

        if not pxpyfactory.file_io.file_exists(self.table_path):
            pxpyfactory.helpers.print_filter(f"ERROR: Table '{self.table_filename}': data file not found: {self.table_path}. Skipping this table.", 0)
            return False
        
        table_data = pxpyfactory.file_io.file_read(self.table_path) # Fetch data table from .parquet or .csv file

        table_data, self.language_values_dict = pxpyfactory.columns.prepare_language_columns(
            table_data,
            self.main_app.language_preference_order
        )
        self.stub_list, self.heading_list, self.data_list, self.data_precision_list, self.data_units_list, self.timeval_list, hierarchy_list = pxpyfactory.columns.prepare_columns(table_data, table_meta_cs) 
        pxpyfactory.helpers.print_filter(
            f"INFO: Table '{self.table_filename}': {len(table_data):,} input rows; "
            f"STUB={self.stub_list}, HEADING={self.heading_list}, DATA={self.data_list}.", 0
        )
        selected_columns = dict.fromkeys(
            column for column in self.stub_list + self.heading_list + self.data_list + hierarchy_list
            if column != self.contvariable
        )
        table_data = table_data[list(selected_columns)].copy()

        table_data = pxpyfactory.columns.ensure_correct_formatting(table_data, self.data_list)
        
        self.values_dict, table_meta_px = self._create_values_dict(
            table_data,
            self.data_list,
            hierarchy_list,
            table_meta_px,
            self.language_values_dict
        )
        pxpyfactory.columns.sort_dimension_values(
            self.values_dict,
            self.language_values_dict,
            table_meta_cs,
            hierarchy_list,
            self.tableid,
        )

        # Update keyword instances with spesific metadata for this data product.
        keywords = self._set_keywords_base_for_data_product() # OBS # This function uses a lot of self variables.

        # Update keyword values from spesific metadata for this data product
        keywords = self._update_standalone_keywords(keywords, table_meta_px)

        # Update interconnected keyword values (for example adding data column names and values in different languages)
        keywords = self._update_interconnected_keywords(keywords, table_meta_cr)

        output_main_language = keywords['LANGUAGE'].get_value().lower()
        output_languages     = [lang.lower() for lang in keywords['LANGUAGES'].get_value()]

        # -- Kode for å lage norsk fra bokmål og nynorsk.
        # # If the dataset contains NB of NN, but not NO, then add NO to the list of output languages and set it as the main language if NB or NN is the main language.
        # if ('no' not in output_languages) and (('nb' in output_languages) or ('nn' in output_languages)):
        #     output_languages.append('no')
        #     if output_main_language in ['nb', 'nn']:
        #         output_main_language = 'no'
        #     self._create_norwegian(keywords)
        # -- /

        # Ensure that main language is the first in the list of output languages.
        output_languages = [output_main_language] + [language for language in output_languages if language != output_main_language]
        keywords['LANGUAGES'].set_value(output_languages)
        keywords['LANGUAGE'].set_value(output_main_language)
        self._update_value_note_references(keywords, output_languages)
        self._update_data_note_cell_references(keywords, output_languages)

        matrix = keywords['MATRIX'].get_value()
        if not pxpyfactory.validation.valid_value(matrix):
            raise ValueError(f"Missing MATRIX for input table '{self.table_filename}'")

        with self.main_app._log_lock:
            while matrix in self.main_app._used_matrices:
                matrix += 'X'
            self.main_app._used_matrices.add(matrix)
        if matrix != keywords['MATRIX'].get_value():
            pxpyfactory.helpers.print_filter(f"WARNING: Duplicate MATRIX '{keywords['MATRIX'].get_value()}'. Using '{matrix}' for '{self.table_filename}'.", 0)
        keywords['MATRIX'].set_value(matrix)
        self.matrix = matrix
        contents_by_language = {
            language: keywords['CONTENTS'].get_value(language=language)
            for language in output_languages
        }
        for language, contents in contents_by_language.items():
            if contents is not None:
                keywords['CONTENTS'].set_value(f'{matrix}: {contents}', language=language)
        keywords['TABLEID'].set_value(matrix)
        self.sqa_output_path = "/".join([self.main_app.sq_output_path, matrix[0].lower(), matrix + '.sqa'])
        self.sqs_output_path = "/".join([self.main_app.sq_output_path, matrix[0].lower(), matrix + '.sqs'])

        # Get px-lines for all keywords. Requested languages are included. Main language is included if that language should be without language tag in the .px file.
        meta_lines = self._get_all_px_lines_from_keywords(keywords, output_languages, output_main_language)
 
        # data_lines are the lines with the actual data content to be written to the .px file.
        fill_value = keywords['DATASYMBOL2'].get_value()
        data_lines = self._get_lines_of_data_from_table(table_data, self.values_dict, self.stub_list, self.heading_list, self.data_list, fill_value)
        if data_lines is None:
            return False

        # Combine meta lines and data lines into final list of lines to be written to .px file
        self.list_of_lines = meta_lines + ['DATA='] + data_lines + [';']

        folders = [
            pxpyfactory.main_praparation.get_folder_name(
                value, self.main_app.alias_df, self.main_app.language_preference_order
            )
            for value in (keywords['SUBJECT-AREA'].get_value(), self.subject)
        ]
        self.px_output_path = "/".join(
            [self.main_app.output_path, *(folder for folder in folders if folder), matrix + '.px']
        )

        self.keywords = keywords # Store keywords in self to be able to use them later when creating Saved Query files (.sqa and .sqs)
        
        return True

    # _____________________________________________________________________________
    def _prepare_values_and_languages(self, table_data, data_list, hierarchy_list, table_meta_px, language_preference_order):
        table_data, language_values_dict = pxpyfactory.columns.prepare_language_columns(
            table_data,
            language_preference_order,
            hierarchy_list
        )
        values_dict, table_meta_px = self._create_values_dict(
            table_data,
            data_list,
            hierarchy_list,
            table_meta_px,
            language_values_dict
        )
        return table_data, language_values_dict, values_dict, table_meta_px

    # _____________________________________________________________________________
    # _____________________________________________________________________________
    def _prepare_hierarchy(self, table_data, hierarchy_list, language_values_dict):
        hierarchy_rows = table_data[hierarchy_list].drop_duplicates()
        hierarchy_nodes = []
        hierarchy_entries = []

        for _, row in hierarchy_rows.iterrows():
            row_nodes = [str(row[column]) for column in hierarchy_list]
            for node in row_nodes:
                if node not in hierarchy_nodes:
                    hierarchy_nodes.append(node)
            if row_nodes[0] not in hierarchy_entries:
                hierarchy_entries.append(row_nodes[0])
            for parent, child in zip(row_nodes, row_nodes[1:]):
                entry = f'{parent}\":\"{child}'
                if entry not in hierarchy_entries:
                    hierarchy_entries.append(entry)

        hierarchy_column = hierarchy_list[-1]
        languages = {None}
        for column in hierarchy_list:
            languages.update(language_values_dict.get(column, {}).keys())

        translated_nodes = {}
        for language in languages:
            values = []
            for node in hierarchy_nodes:
                source_column = next(
                    (column for column in hierarchy_list if node in table_data[column].tolist()),
                    None
                )
                source_values = language_values_dict.get(source_column, {}).get(language, [])
                source_nodes = table_data[source_column].unique().tolist() if source_column else []
                try:
                    source_index = source_nodes.index(node)
                    values.append(source_values[source_index])
                except (ValueError, IndexError):
                    values.append(node)
            translated_nodes[language] = values

        language_values_dict[hierarchy_column] = translated_nodes
        return hierarchy_nodes, hierarchy_entries, translated_nodes

    # _____________________________________________________________________________
    # Get unique values for each column in the data table to be able to create all combinations of stub and heading values later.
    # If there are any columns in the hierarchy_list, create a list of hierarchies based on the unique values in those columns and their relationships.
    def _create_values_dict(self, table_data, data_list, hierarchy_list, table_meta_px, language_values_dict):
        if hierarchy_list: 
            hierarchy_scope = hierarchy_list[-1]
            hierarchy_nodes, hierarchy_entries, translated_nodes = self._prepare_hierarchy(
                table_data,
                hierarchy_list,
                language_values_dict
            )
            hierarchy_metadata_rows = []
            for language, values in translated_nodes.items():
                translated_by_node = dict(zip(hierarchy_nodes, values))
                translated_entries = []
                for entry in hierarchy_entries:
                    translated_entries.append('\":\"'.join(
                        translated_by_node[node]
                        for node in entry.split('\":\"')
                    ))
                hierarchy_metadata_rows.append({
                    'KEYWORD': f'HIERARCHIES({hierarchy_scope})',
                    'LANGUAGE': language,
                    'VALUE': translated_entries
                })
            hierarchy_metadata_rows.extend([
                {'KEYWORD': f'HIERARCHYNAMES({hierarchy_scope})', 'LANGUAGE': None, 'VALUE': hierarchy_list},
                {'KEYWORD': f'HIERARCHYLEVELS({hierarchy_scope})', 'LANGUAGE': None, 'VALUE': str(len(hierarchy_list))},
                {'KEYWORD': f'HIERARCHYLEVELSOPEN({hierarchy_scope})', 'LANGUAGE': None, 'VALUE': '1'}
            ])
            hierarchy_metadata = pd.DataFrame(hierarchy_metadata_rows)
            hierarchy_metadata = hierarchy_metadata[['KEYWORD', 'LANGUAGE', 'VALUE']]
            table_meta_px = pd.concat([table_meta_px, hierarchy_metadata], ignore_index=True) # Append necessary hierarchy metadata to the table metadata
            
        # Create a dictionary with unique values for each column
        values_dict = {}
        for column in table_data.columns:
            if column in data_list:
                continue
            elif hierarchy_list and column == hierarchy_list[-1]:
                values_dict[column] = hierarchy_nodes
                continue
            else:
                value_series = table_data[column]

            # Store unique values in column for use in VALUES-keywords:
            values_dict[column] = list(pd.unique(value_series))
    
        if hierarchy_list:
            hierarchy_column = hierarchy_list[-1]
            pxpyfactory.helpers.print_filter(f'--- Unique values for hierarchy column {hierarchy_column} stored in values_dict (first 15): {values_dict[hierarchy_column][:15]}', 2)
        return values_dict, table_meta_px
    # _____________________________________________________________________________
    def _create_norwegian(self, keywords):
        for keyword in keywords.values():
            if not keyword.language_dependent:
                continue
            for scope_ref in keyword.scope_refs:
                if scope_ref.get_name(language='no', strictly_enforce_language=True) is None:
                    source_name = None
                    for source_language in ['nb', 'nn']:
                        source_name = scope_ref.get_name(language=source_language, strictly_enforce_language=True)
                        if source_name is not None:
                            break
                    if source_name is not None:
                        scope_ref.set_name(scope_name=source_name, language='no')

                if scope_ref.get_value(language='no', strictly_enforce_language=True) is None:
                    source_value = None
                    for source_language in ['nb', 'nn']:
                        source_value = scope_ref.get_value(language=source_language, strictly_enforce_language=True)
                        if source_value is not None:
                            break
                    if source_value is not None:
                        scope_ref.set_value(value=source_value, language='no')

    # _____________________________________________________________________________
    # Generate saved query files (.sqa and .sqs) for this data product
    def make_sq(self) -> bool:
        sq_generator = pxpyfactory.saved_query.SavedQueryGenerator(self)
        
        sqa_content = sq_generator.generate_sqa()
        sqa_ok = pxpyfactory.file_io.file_write(self.sqa_output_path, sqa_content)
        
        sqs_content = sq_generator.generate_sqs()
        sqs_ok = pxpyfactory.file_io.file_write(self.sqs_output_path, sqs_content)

        return sqa_ok and sqs_ok
    # _____________________________________________________________________________
    # _____________________________________________________________________________

   
    # _____________________________________________________________________________

    # _____________________________________________________________________________
    # Update or add keyword values from _meta file (spesific for this data product - table_meta_px).
    # For each row in table_meta_px, the value and language are added to the corresponding keyword instance in keywords.
    # If the keyword from table_meta_px is not found in keywords, a warning is printed and the keyword is ignored.
    def _update_standalone_keywords(self, keywords, table_meta_px):
        subject_values = {}
        for _, row in table_meta_px.iterrows():
            keyword = row['KEYWORD']
            scope_name = None
            language = row['LANGUAGE']
            value = row['VALUE']
            if keyword == 'CONTACT':
                value = pxpyfactory.keyword_contact.shape_to_px(value) # Ensure correct formatting of contact information.
            elif keyword == 'SUBJECT':
                # This is not a PX keyword. It is used to set the subgroup of SUBJECT-AREA and output path.
                language = language if pxpyfactory.validation.valid_value(language) else None
                subject_values[language] = value
                continue

            # Check if keyword has a scope in parentheses, for example "VALUES(COLUMN1)". If it does, extract the keyword and scope name.
            keyword_with_scope = re.fullmatch(r'([^()]+)\(([^()]+)\)', keyword)
            if keyword_with_scope:
                keyword = keyword_with_scope.group(1).strip()
                scope_text = keyword_with_scope.group(2).strip()
                quotechar = "'" if scope_text.startswith("'") else '"'
                scope_names = next(csv.reader([scope_text], skipinitialspace=True, quotechar=quotechar))
                scope_names = [name.strip() for name in scope_names]
                scope_name = scope_names[0] if len(scope_names) == 1 else scope_names

            if keyword in keywords:
                if keyword == 'LAST-UPDATED' and value:
                    value = value.strip()
                    date_format = '%Y-%m-%d %H:%M:%S' if '-' in value[:10] else '%Y%m%d %H:%M'
                    try:
                        value = pxpyfactory.validation.get_time_formatted(datetime.strptime(value, date_format))
                    except ValueError:
                        pxpyfactory.helpers.print_filter(
                            f"WARNING: Invalid LAST-UPDATED '{value}' for table '{self.table_filename}' "
                            f"(scope={scope_name}). Expected YYYY-MM-DD hh:mm:ss or YYYYMMDD hh:mm. Ignoring metadata value.", 0
                        )
                        continue
                if keyword == 'NOTE':
                    keywords[keyword].scope_can_not_be_both_none_and_specific = False
                if keywords[keyword].language_dependent and pxpyfactory.validation.valid_value(language):
                    keywords[keyword].set_value(value, language=language, scope_name=scope_name, value_none_to_empty_string=True) # Add value and language to the keyword instance
                else:
                    keywords[keyword].set_value(value, scope_name=scope_name, value_none_to_empty_string=True) # Add value to the keyword instance without language
            else:
                pxpyfactory.helpers.print_filter(f"WARNING: Keyword '{keyword}' from specific metadata not found in metadata base. This keyword will be ignored.", 0)

        if subject_values:
            for language in [None, *self.main_app.language_preference_order, *subject_values]:
                if language in subject_values:
                    self.subject = subject_values[language]
                    break

        return keywords

    def _update_value_note_references(self, keywords, languages):
        reference_languages = ['raw', None] + list(languages)
        for keyword_name in ('VALUENOTE', 'VALUENOTEX'):
            keyword = keywords.get(keyword_name)
            if keyword is None or not keyword.scope_refs:
                continue
            original_scopes = keyword.scope_refs
            keyword.scope_refs = []
            for note_scope in original_scopes:
                reference = note_scope.get_name(language='raw')
                if not isinstance(reference, (list, tuple)) or len(reference) != 2:
                    keyword.scope_refs.append(note_scope)
                    continue
                matching_scopes = [
                    values_scope for values_scope in keywords['VALUES'].scope_refs
                    if any(
                        isinstance(name, str) and name.casefold() == reference[0].casefold()
                        for name in (
                            values_scope.get_name(language=language, strictly_enforce_language=True)
                            for language in reference_languages
                        )
                    )
                ]
                if len(matching_scopes) != 1:
                    raise ValueError(f"Unknown or ambiguous variable in {keyword_name}: {reference[0]}")
                values_scope = matching_scopes[0]
                value_lists = [
                    values for language in reference_languages
                    if isinstance(values := values_scope.get_value(language=language, strictly_enforce_language=True), (list, tuple))
                ]
                matching_indices = {
                    index for values in value_lists for index, value in enumerate(values)
                    if value == reference[1]
                }
                if not matching_indices:
                    matching_indices = {
                        index for values in value_lists for index, value in enumerate(values)
                        if isinstance(value, str) and value.casefold() == reference[1].casefold()
                    }
                if len(matching_indices) != 1:
                    raise ValueError(f"Unknown or ambiguous value in {keyword_name}({reference[0]}): {reference[1]}")
                value_index = next(iter(matching_indices))
                base_values = values_scope.get_value(language=None, strictly_enforce_language=False)
                scope_name = [values_scope.get_name(language='raw'), base_values[value_index]]
                target_scope = keyword.get_scope_ref(scope_name_to_match=scope_name, only_exact_match=True, create_if_not_exist=True)[0]
                for language in reference_languages:
                    note_text = note_scope.get_value(language=language, strictly_enforce_language=True)
                    if note_text is not None:
                        target_scope.set_value(value=note_text, language=language)
                for language in [None] + list(languages):
                    translated_values = values_scope.get_value(language=language, strictly_enforce_language=False)
                    translated_name = values_scope.get_name(language=language, strictly_enforce_language=False)
                    target_scope.set_name([translated_name, translated_values[value_index]], language=language)

    def _update_data_note_cell_references(self, keywords, languages):
        keyword = keywords.get('DATANOTECELL')
        if keyword is None or not keyword.scope_refs:
            return

        reference_languages = ['raw', None] + list(languages)
        heading_variables = self.heading_list
        values_keyword = keywords['VALUES']

        for scope_ref in keyword.scope_refs:
            reference = scope_ref.get_name(language='raw')
            if not isinstance(reference, (list, tuple)) or len(reference) != len(heading_variables) + 1:
                continue

            resolved_values = []
            for variable, reference_value in zip(heading_variables, reference[1:]):
                if reference_value == '*':
                    resolved_values.append(None)
                    continue

                matching_scopes = values_keyword.get_scope_ref(
                    scope_name_to_match=variable,
                    only_exact_match=True
                )
                if len(matching_scopes) != 1:
                    raise ValueError(f"Unknown or ambiguous variable in DATANOTECELL: {variable}")
                values_scope = matching_scopes[0]
                matching_indices = {
                    index for language in reference_languages
                    for values in [values_scope.get_value(language=language, strictly_enforce_language=True)]
                    if isinstance(values, (list, tuple))
                    for index, value in enumerate(values)
                    if isinstance(value, str) and value.casefold() == str(reference_value).casefold()
                }
                if len(matching_indices) != 1:
                    raise ValueError(f"Unknown or ambiguous value in DATANOTECELL({variable}): {reference_value}")
                value_index = next(iter(matching_indices))
                resolved_values.append((values_scope, value_index, reference_value))

            for language in [None] + list(languages):
                localized_reference = [reference[0]]
                for resolved_value in resolved_values:
                    if resolved_value is None:
                        localized_reference.append('*')
                        continue
                    values_scope, value_index, reference_value = resolved_value
                    translated_values = values_scope.get_value(language=language, strictly_enforce_language=False)
                    if not isinstance(translated_values, (list, tuple)) or value_index >= len(translated_values):
                        raise ValueError(f"Missing translated value in DATANOTECELL: {reference_value}")
                    localized_reference.append(translated_values[value_index])
                scope_ref.set_name(scope_name=localized_reference, language=language)

    # _____________________________________________________________________________
    # Rename columns from table data based on values from _meta file (spesific for this data product - table_meta_cr).
    # Renaming of columns triggers updating several interconnected keywords.
    def _update_interconnected_keywords(self, keywords, table_meta_cr):
        # Order the rows in table_meta_cr to enshure that updates on spesified languages are done after updates on non-specified languages (all languages)
        table_meta_cr = table_meta_cr.sort_values(by=['LANGUAGE'], na_position='first')

        for _, row in table_meta_cr.iterrows():
            column = row['KEYWORD']
            language = row['LANGUAGE']
            value = row['VALUE']

            if not pxpyfactory.validation.valid_value(column) or not pxpyfactory.validation.valid_value(value):
                continue
            if not pxpyfactory.validation.valid_value(language):
                language = None

            # List of keywords that have interconnected values that need to be updated together
            # These keywords are interconnected because they all refer to the same column names and values in the data table,
            #   and changes in one of them should be reflected in the others to maintain consistency.
            # For example, if a column name is renamed, it should be updated in all keywords using it
            #   to ensure that the correct values are associated with the correct columns in the generated .px file.
            # The name/scope is the refrence to a column, and in the px-file this is typed in as the word in parentheses after the keyword, for example "VALUES(COLUMN1)". The value is the actual name of the column that should be used in the .px file, for example "SALES". If COLUMN1 is renamed to COLUMN_A in the data table, then the value should also be updated to SALES_A to maintain the connection between the column name and the values in the .px file.
            # It is safe to update all names/scopes in all keywords, but values is more riscy, and should only be done on spesific keywords.
            for keyword in keywords:
                keywords[keyword].update_columns(column=column, value=value, language=language, target="name") # target can be None, "name" or "value" 

            keywords_value_update = ['STUB', 'HEADING', 'CONTVARIABLE', 'VALUES', 'UNITS'] # , 'TIMEVAL', 'PRECISION', 'LAST-UPDATED', 'CONTACT'
            for keyword in keywords_value_update:
                if keywords[keyword] is None:
                    pxpyfactory.helpers.print_filter(f"WARNING: Keyword '{keyword}' is missing.", 0)
                    continue
                keywords[keyword].update_columns(column=column, value=value, language=language, target="value")

        return keywords

    # _____________________________________________________________________________
    # Extract metadata from table_meta to spesific PX parameters, renaming of columns, and Saved Query parameters
    # use table_meta created in make_px()
    def _extract_table_metadata(self, table_meta):
        if {'TYPE', 'KEYWORD', 'VALUE'}.issubset(table_meta.columns):
            pxpyfactory.helpers.print_filter("Valid file for spesific metadata.", 2)
        else:
            pxpyfactory.helpers.print_filter("WARNING: Missing or invalid table metadata (expected TYPE, KEYWORD and VALUE). Using defaults.", 0)
            table_meta = table_meta.reindex(columns=table_meta.columns.tolist() + ['TYPE', 'KEYWORD', 'VALUE'], fill_value=None) # add missing columns to avoid faults

        if 'LANGUAGE' not in table_meta.columns:
            table_meta['LANGUAGE'] = None

        def _normalize_meta_text(series):
            return (
                series
                .fillna('')
                .astype(str)
                .str.strip()
                .str.replace(r'^"(.*)"$', r'\1', regex=True)
            )

        table_meta['TYPE'] = _normalize_meta_text(table_meta['TYPE']).str.upper()
        keyword_text = _normalize_meta_text(table_meta['KEYWORD'])
        table_meta['KEYWORD'] = keyword_text.str.upper()
        note_scope_mask = (table_meta['TYPE'] == 'PX') & keyword_text.str.match(r'(?i)^(VALUENOTEX?|DATANOTECELL)\s*\(')
        table_meta.loc[note_scope_mask, 'KEYWORD'] = keyword_text[note_scope_mask].str.replace(
            r'^[^(]+', lambda match: match.group(0).upper(), regex=True
        )
        table_meta['LANGUAGE'] = _normalize_meta_text(table_meta['LANGUAGE']).str.lower()
        table_meta.loc[table_meta['LANGUAGE'] == '', 'LANGUAGE'] = None
        table_meta['VALUE'] = _normalize_meta_text(table_meta['VALUE'])

        table_meta = table_meta[(table_meta['TYPE'] != '') & (table_meta['KEYWORD'] != '')]

        build_values = table_meta.loc[
            (table_meta['TYPE'] == 'CONTROL') & (table_meta['KEYWORD'] == 'BUILD'), 'VALUE'
        ].str.upper()
        if not build_values.empty and (len(build_values) != 1 or not build_values.isin(['YES', 'NO']).all()):
            raise ValueError(f"Invalid CONTROL BUILD for table '{self.tableid}': expected one row with YES or NO.")
        build_enabled = build_values.empty or build_values.iloc[0] == 'YES'

        table_meta_cs      = table_meta[table_meta['TYPE'] == 'CS'][['KEYWORD', 'VALUE']]      # create df with only cs parameters
        table_meta_px      = table_meta[table_meta['TYPE'] == 'PX'][['KEYWORD', 'LANGUAGE', 'VALUE']]      # create df with only px parameters
        table_meta_cr      = table_meta[table_meta['TYPE'] == 'CR'][['KEYWORD', 'LANGUAGE', 'VALUE']]      # create df with only cr parameters
        table_meta_sq      = table_meta[table_meta['TYPE'] == 'SQ'][['KEYWORD', 'VALUE']]      # create df with only sq parameters
        return table_meta_cs, table_meta_px, table_meta_cr, table_meta_sq, build_enabled
        


    # _____________________________________________________________________________
    # Raw keyword values from input table and metadata are set in keywords base. This is done before interconnected keywords are updated to ensure that there are values to update from.
    # Language for initial values taken directly from input table or metadata without translation
    def _set_keywords_base_for_data_product(self, language_initial='raw'):
        keywords = copy.deepcopy(self.main_app.keywords_base) # Detached copy of keywords_base and keywords in it; changes here must not affect main_app.keywords_base

        initial_keyword_values = {
            'TABLEID':       self.tableid,
            'MATRIX':        self.tableid,
            'TITLE':         self.table_name,
            'STUB':          self.stub_list,
            'HEADING':       self.heading_list,
            'CONTVARIABLE':  self.contvariable,
            'SUBJECT-CODE':  self.subject_code,
            'SUBJECT-AREA':  self.subject_area,
            'CONTENTS':      self.contents_var,
        }

        for keyword_name, keyword_value in initial_keyword_values.items():
            if keyword_value is not None and keyword_name in keywords:
                keywords[keyword_name].set_value(keyword_value, language=language_initial)

        # Values for contents variable must be added first. Must also be in correct formatting
        keywords['VALUES'].set_value(self.data_list, scope_name=self.contvariable, language=language_initial) 

        for key, value in self.values_dict.items():
            language_values = self.language_values_dict.get(key, {})
            
            for language, value_list in language_values.items():
                keywords['VALUES'].set_value(value_list, scope_name=key, language=language)
                # keywords['VALUES'].set_value(default_values, scope_name=key, language=None)


            if key in self.timeval_list:
                tlist_id = None
                check_value = value[0]
                # letters = re.sub(r'[^a-zA-Z]', '', check_value)
                if check_value.isdigit() and len(check_value) == 4:
                    tlist_id = 'A1' # Yearly data
                elif len(check_value) >= 6:
                    time_code = check_value[4]
                    if time_code == 'K':
                        tlist_id = 'Q1' # Quarterly data
                    elif time_code == 'M':
                        tlist_id = 'M1' # Monthly data
                    elif time_code == 'U':
                        tlist_id = 'W1' # Weekly data
                    # else:
                    #     tlist_id = 'x'  # Interval data
                if tlist_id is not None:
                    timeval_value = ['TLIST(' + tlist_id + ')'] + value
                    keywords['TIMEVAL'].set_value(timeval_value, scope_name=key, language=language_initial)

        ## Prepare px-parameters
        # If it is not stated in metadata, get last updated time from data file
        table_file_updated = pxpyfactory.file_io.get_last_updated(self.table_path)
        keywords['LAST-UPDATED'].set_value(table_file_updated, set_as_default_value=True)
        keywords['LAST-UPDATED'].strictly_enforce_scope = False
        # keywords['LAST-UPDATED'].allow_empty_return_value = False

        shaped_contact_value = pxpyfactory.keyword_contact.shape_to_px(keywords['CONTACT'].default_value) # Ensure correct formatting of contact information.
        keywords['CONTACT'].set_value(shaped_contact_value, set_as_default_value=True)
        keywords['CONTACT'].strictly_enforce_scope = False
        keywords['CONTACT'].use_default_value_as_base = True # This must be set before setting separate values.
        keywords['CONTACT'].set_value_use_append = True # This must be set before setting separate values.
        keywords['NOTE'].set_value_use_append = True

        # Due to a faulty need for only plain UNITS in addition to the others, it is added here.
        keywords['UNITS'].set_value('-')
        keywords['UNITS'].scope_can_not_be_both_none_and_specific = False

        # Add px-parameter for each data column:
        for index, data_col in enumerate(self.data_list):
            # Some keyword values are set to None for each data column. This will make them find a value set for other scopes and languages or use the default value.
            keywords['LAST-UPDATED'].set_value(None, scope_name=data_col, language=language_initial)
            keywords['CONTACT'].set_value(None, scope_name=data_col, language=language_initial)

            # If there is more data columns than units, use the first unit for the rest
            if self.data_units_list == []:
                units_value = ''
            elif index < len(self.data_units_list):
                units_value = self.data_units_list[index]
            else:
                units_value = self.data_units_list[0]

            keywords['UNITS'].set_value(units_value, scope_name=data_col, language=language_initial)

            try:
                data_precision = int(self.data_precision_list[index])
            except Exception:
                data_precision = None
            if data_precision is not None:
                keywords['PRECISION'].set_value(data_precision, scope_name=[self.contvariable, data_col], language=language_initial)
            
            # If needed, more data-column specific px-parameters can be added. Value can be based on 'spesific_value' and implementet a few lines lower.
            # keywords['STOCKFA'].set_value(value, scope_name=data_col, language=language_initial)
            # keywords['CFPRICES'].set_value(value, scope_name=data_col, language=language_initial)
            # keywords['DAYADJ'].set_value(value, scope_name=data_col, language=language_initial)
            # keywords['SEASADJ'].set_value(value, scope_name=data_col, language=language_initial)
            # keywords['REFPERIOD'].set_value(value, scope_name=data_col, language=language_initial)

        return keywords

    # _____________________________________________________________________________
    def _get_all_px_lines_from_keywords(self, keywords, languages, main_language):
        # Get lines for all keywords to be written to the .px file. This includes handling of language-specific values and warnings for missing mandatory values.
        keyword_output_lines = []
        
        sorted_keywords = sorted(keywords.items(), key=lambda item: item[1].order)

        for keyword_name, keyword in sorted_keywords:
            pxpyfactory.helpers.print_filter(f"Keyword: {keyword_name} - order: {keyword.order} - scope_refs: {keyword.scope_refs} - default_value: {keyword.default_value}", 4)
            if keyword.order < 1000: # Only include keywords with order < 1000 in the .px file; the rest are used for internal handling and not part of the final .px content
                keyword_lines = keyword.get_px_lines(languages=languages, main_language=main_language, warn_on_missing_mandatory=True)
                keyword_output_lines.extend(keyword_lines)

        return keyword_output_lines

    # _____________________________________________________________________________
    # Create the data content lines to the px-file.
    # To get the correct format all possible combinations of stub and heading values must be created, and merged with the data table.
    # Missing values are filled with the provided fill_value.
    def _get_lines_of_data_from_table(self, table_data, values_dict, stub_list, heading_list, data_list, fill_value):
        stub_list, heading_list = pxpyfactory.columns.resolve_content_axes(
            stub_list, heading_list, self.contvariable
        )
        stub_and_headings = [
            variable for variable in stub_list + heading_list if variable != self.contvariable
        ]

        stub_axis_values = [
            data_list if axis == self.contvariable else values_dict[axis] for axis in stub_list
        ]
        heading_axis_values = [
            data_list if axis == self.contvariable else values_dict[axis] for axis in heading_list
        ]

        stub_size = 1
        for axis_values in stub_axis_values:
            stub_size *= len(axis_values)
        heading_size = 1
        for axis_values in heading_axis_values:
            heading_size *= len(axis_values)
        total_cells = stub_size * heading_size
        pxpyfactory.helpers.print_filter(
            f"INFO: Table '{self.tableid}': {total_cells:,} data cells "
            f"(stub={stub_size:,} x heading={heading_size:,}, including {len(data_list)} DATA columns).", 0
        )
        if total_cells > pxpyfactory.config.defaults.MAX_DATA_CELLS:
            pxpyfactory.helpers.print_filter(
                f"ERROR: Table '{self.tableid}' would produce {total_cells:,} data cells "
                f"(stub={stub_size:,} x heading={heading_size:,}, including {len(data_list)} DATA columns), "
                f"which exceeds the limit of {pxpyfactory.config.defaults.MAX_DATA_CELLS:,}. Skipping this table.", 0)
            return None

        fill_str = str(fill_value)
        value_lookup = {}
        lookup_columns = stub_and_headings + data_list
        for row in table_data[lookup_columns].itertuples(index=False, name=None):
            key = tuple(fill_value if pd.isna(value) else value for value in row[:len(stub_and_headings)])
            if key not in value_lookup:  # keep='first' behaviour
                data_values = row[len(stub_and_headings):]
                value_lookup[key] = {
                    data_col: fill_str if pd.isna(value) else str(value)
                    for data_col, value in zip(data_list, data_values)
                }

        data_lines = []
        for stub_combination in product(*stub_axis_values):
            row_values = []
            for heading_combination in product(*heading_axis_values):
                coordinates = dict(zip(stub_list + heading_list, stub_combination + heading_combination))
                key = tuple(coordinates[variable] for variable in stub_and_headings)
                data_col = coordinates[self.contvariable]
                row_values.append(value_lookup.get(key, {}).get(data_col, fill_str))
            data_lines.append(' '.join(row_values))

        return data_lines
    

