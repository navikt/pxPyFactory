import csv
import re

import pandas as pd

import pxpyfactory.helpers
import pxpyfactory.validation


def resolve_content_axes(
    stub_list: list[str], heading_list: list[str], contvariable: str = "STAT_VAR"
) -> tuple[list[str], list[str]]:
    occurrences = (stub_list + heading_list).count(contvariable)
    if occurrences > 1:
        raise ValueError(f"{contvariable} may appear only once in CS STUB or HEADING.")
    if occurrences == 0:
        heading_list = [contvariable] + heading_list
    return stub_list, heading_list


def prepare_columns(table_data, table_meta_cs):
    if isinstance(table_meta_cs, pd.DataFrame) and 'KEYWORD' in table_meta_cs.columns:
        table_meta_cs = table_meta_cs[
            ~table_meta_cs['KEYWORD'].str.match(r'(?i)^\s*SORT', na=False)
        ]
    remaining_columns = table_data.columns.tolist().copy()
    has_cs_metadata = isinstance(table_meta_cs, pd.DataFrame) and not table_meta_cs.empty
    pxpyfactory.helpers.print_filter(f"  All columns in table: {remaining_columns}", 2)


    def _get_columns_from_meta(cs_df, column_type, split_part=None, keep_case=False):
        columns = []
        if not isinstance(cs_df, pd.DataFrame) or not {'KEYWORD', 'VALUE'}.issubset(cs_df.columns):
            return columns
        if (cs_df['KEYWORD'] == column_type).any():
            column_str = cs_df.loc[cs_df['KEYWORD'] == column_type, 'VALUE'].iloc[0]
            for col in column_str.split(','):
                if split_part is not None:
                    col = col.split('#')
                    if len(col) > split_part:
                        col = col[split_part]
                    else:
                        col = None
                if col is not None:
                    col = col.strip()
                    if not col:
                        continue
                    if column_type in ('STUB', 'HEADING'):
                        if col.upper() == 'STAT_VAR':
                            columns.append('STAT_VAR')
                            continue
                        if col.upper() in data_list:
                            pxpyfactory.helpers.print_filter(
                                f"WARNING: Ignoring DATA column '{col}' in CS {column_type}. "
                                "Use STAT_VAR to place all DATA columns together.", 0
                            )
                            continue
                    if split_part in [None, 0] and col.upper() not in table_data.columns:
                        raise ValueError(f"CS {column_type} refers to unknown column '{col}'.")
                    if col.upper() in remaining_columns or split_part not in [None, 0]:
                        if not keep_case:
                            col = col.upper()
                        columns.append(col)
        return columns

    # Data precision can be set in metadata as a part of the DATA keyword value, separated by #.
    # For example: "VALUE=SALES#2" would set data column to SALES and data precision to 2.
    # This is implemented to be able to set data precision for each data column separately if needed.
    data_precision_list = _get_columns_from_meta(table_meta_cs, 'DATA', 1)
    data_units_list = _get_columns_from_meta(table_meta_cs, 'DATA', 2, keep_case=True) # Get units part of the DATA keyword value if it exists. Units can be set for each data column separately if needed.
    timeval_list = _get_columns_from_meta(table_meta_cs, 'TIMEVAL')
    hierarchy_list = _get_columns_from_meta(table_meta_cs, 'HIERARCHY')
    # remove hierarchy columns from remaining_columns
    for hierarchy_col in hierarchy_list[:-1]: # keep last hierarchy column in remaining_columns since it is used as the scope for the HIERARCHIES keyword
        if hierarchy_col in remaining_columns:
            remaining_columns.remove(hierarchy_col)

    data_list = _get_columns_from_meta(table_meta_cs, 'DATA', 0) # Update data_list based on content in spesific metadata if it exists
    pxpyfactory.helpers.print_filter(f"  Initial data_list: {data_list}", 2)
    if pxpyfactory.validation.is_list_empty(data_list):
        if has_cs_metadata:
            raise ValueError("CS metadata must specify at least one DATA column.")
        def _find_best_data_column(remaining_columns):
            # Try to find hint in column names to identify data column.
            for name_hint in ['PX_DATA', 'DATA', 'VALUE', 'VERDI', 'ANTALL', 'COUNT', 'RATE', 'AMOUNT']:
                for column in remaining_columns:
                    if name_hint in column.upper():
                        return column
            # Try to find column with most unique values and set as data column.  
            unique_values_in_columns = {}
            for column in remaining_columns:
                unique_values_in_columns[column] = len(pd.unique(table_data[column]))
            matched_column = max(unique_values_in_columns, key=unique_values_in_columns.get)
            # for key, value in unique_values_in_columns.items():
            #     if (key in remaining_columns) and (value > 1000):
            #         data_list.append(key)
            #         remaining_columns.remove(key)
            return matched_column

        pxpyfactory.helpers.print_filter(f"  Remaining columns before finding best data column: {remaining_columns}", 2)
        if remaining_columns:
            data_column = _find_best_data_column(remaining_columns)
            data_list = [data_column]
            remaining_columns.remove(data_column)
    else:
        for column in data_list:
            if column in remaining_columns:
                remaining_columns.remove(column)
    pxpyfactory.helpers.print_filter(f"  Updated data_list: {data_list}", 2)

    # If there are more data columns than precision values, the remaining data columns will have None as data precision.
    if len(data_precision_list) != len(data_list):
        data_precision_list = [None] * len(data_list)
    pxpyfactory.helpers.print_filter(f"  Updated data_precision_list: {data_precision_list}", 2)
    if len(data_units_list) != len(data_list):
        data_units_list = [None] * len(data_list)
    pxpyfactory.helpers.print_filter(f"  Updated data_units_list: {data_units_list}", 2)

    heading_list = _get_columns_from_meta(table_meta_cs, 'HEADING') # Update heading_list based on content in spesific metadata if it exists
    pxpyfactory.helpers.print_filter(f"  Initial heading_list: {heading_list}", 2)
    if pxpyfactory.validation.is_list_empty(heading_list):
        heading_list = []

    stub_list = _get_columns_from_meta(table_meta_cs, 'STUB') # Update stub_list based on content in spesific metadata if it exists
    pxpyfactory.helpers.print_filter(f"  Initial stub_list: {stub_list}", 2)
    if pxpyfactory.validation.is_list_empty(stub_list) and not has_cs_metadata:
        for column in remaining_columns:
            if column not in heading_list:
                stub_list = [column]
                remaining_columns.remove(column)
                break # only pick the first column found as stub
    else:
        for column in stub_list:
            if column in remaining_columns:
                remaining_columns.remove(column)
    pxpyfactory.helpers.print_filter(f"  Updated stub_list: {stub_list}", 2)

    if has_cs_metadata:
        remaining_columns = [
            column for column in timeval_list + hierarchy_list[-1:]
            if column not in stub_list + data_list
        ]
    for column in remaining_columns:
        if column not in heading_list:
            heading_list.append(column)
    pxpyfactory.helpers.print_filter(f"  Updated heading_list: {heading_list}", 2)

    timeval_must_be_in_headings_or_stubs = stub_list + heading_list
    for timeval_col in timeval_list.copy():
        if timeval_col not in timeval_must_be_in_headings_or_stubs:
            pxpyfactory.helpers.print_filter(f"WARNING: TIMEVAL column '{timeval_col}' is not a STUB or HEADING. This column will not be treated as a time variable.", 0)
            timeval_list.remove(timeval_col)

    stub_list, heading_list = resolve_content_axes(stub_list, heading_list)
    return stub_list, heading_list, data_list, data_precision_list, data_units_list, timeval_list, hierarchy_list


def sort_dimension_values(values_dict, language_values_dict, table_meta_cs, hierarchy_list, tableid):
    applied_columns = set()

    def norwegian_sort_key(value):
        return tuple(
            (1, 'æøå'.index(character)) if character in 'æøå' else (0, character)
            for character in value.casefold()
        )

    for _, row in table_meta_cs.iterrows():
        keyword = row['KEYWORD'].strip()
        if not keyword.upper().startswith('SORT'):
            continue
        value = row['VALUE']
        try:
            match = re.fullmatch(r'SORT\s*\(\s*([^()]+?)\s*\)', keyword, re.IGNORECASE)
            if match is None:
                raise ValueError("expected SORT(column)")
            column = match.group(1).strip().upper()
            if column not in values_dict:
                raise ValueError(f"unknown dimension '{column}'")
            if column in hierarchy_list:
                raise ValueError(f"sorting hierarchy dimension '{column}' is not supported")
            if column in applied_columns:
                raise ValueError(f"SORT is already set for '{column}'")
            if not isinstance(value, str):
                raise ValueError("expected a value containing ASC or DESC")
            parts = [part.strip() for part in next(csv.reader([value], skipinitialspace=True, strict=True), [])]
            direction_indices = [
                index for index, part in enumerate(parts) if part.upper() in ('ASC', 'DESC')
            ]
            if len(direction_indices) != 1:
                raise ValueError("expected exactly one ASC or DESC")
            direction_index = direction_indices[0]

            translations = language_values_dict.get(column, {})
            labels = [
                str(label).strip()
                for label in translations.get(None, values_dict[column])
            ]
            if len(labels) != len(values_dict[column]) or any(
                len(translation) != len(labels) for translation in translations.values()
            ):
                raise ValueError(f"translations do not match the values for '{column}'")

            pinned_indices = []
            for index, pinned_value in enumerate(parts):
                if index == direction_index:
                    continue
                if not pinned_value:
                    raise ValueError("empty value before or after ASC or DESC")
                matches = [
                    index for index, label in enumerate(labels)
                    if label.casefold() == pinned_value.casefold()
                ]
                if len(matches) != 1:
                    raise ValueError(f"unknown or ambiguous value '{pinned_value}' for '{column}'")
                if matches[0] in pinned_indices:
                    raise ValueError(f"duplicate value '{pinned_value}'")
                pinned_indices.append(matches[0])

            remaining_indices = [
                index for index in range(len(labels)) if index not in pinned_indices
            ]
            ordered_indices = pinned_indices[:direction_index] + sorted(
                remaining_indices,
                key=lambda index: norwegian_sort_key(labels[index]),
                reverse=parts[direction_index].upper() == 'DESC',
            ) + pinned_indices[direction_index:]
        except (ValueError, csv.Error) as error:
            pxpyfactory.helpers.print_filter(
                f"WARNING: Invalid SORT metadata for table '{tableid}' "
                f"(KEYWORD='{keyword}', VALUE='{value}'): {error}. Ignoring row.", 0
            )
            continue

        values_dict[column] = [values_dict[column][index] for index in ordered_indices]
        if column in language_values_dict:
            language_values_dict[column] = {
                language: [translation[index] for index in ordered_indices]
                for language, translation in translations.items()
            }
        applied_columns.add(column)


def ensure_correct_formatting(table_data, data_list):
    # Ensure correct formatting of content
    for column in table_data.columns:
        if column in data_list:
            # Ensure all decimal commas are replaced with dots in data columns
            table_data[column] = table_data[column].apply(lambda x: x.replace(',', '.') if isinstance(x, str) and ',' in x else x)
            table_data[column] = table_data[column].apply(lambda x: x.replace(' ', '_') if isinstance(x, str) and ' ' in x else x)
        else:
            # Ensure all values in non-data columns are strings (to avoid issues with mixed types):
            table_data[column] = table_data[column].apply(lambda x: str(x) if pd.notnull(x) else '')

    return table_data


def prepare_language_columns(table_data, language_preference_order, hierarchy_list=None):
    language_columns_mapping = {} # Mapping of column_name -> base_value -> language -> translation, e.g., {'FYLKE': {'Oslo': {'en': 'Oslo County', 'no': 'Oslo'}}}
    base_columns = {}
    columns_to_drop = set()

    for column_name in table_data.columns:
        # If the column name ends with a pattern like __EN, __NO, etc.. it is considered a language-specific column,
        # and the base column name is extracted by removing the language suffix, and the language code is extracted from the suffix.
        # For example, for a column named 'FYLKE__EN', the base column name would be 'FYLKE' and the language code would be 'en'.
        language = None
        if column_name[-4:-2] == "__" and column_name[-2:].isalpha():
            column_name_base = column_name[:-4]
            language = column_name[-2:].lower()
            columns_to_drop.add(column_name)
        else:
            column_name_base = column_name
        if column_name_base not in base_columns:
            base_columns[column_name_base] = {}
        base_columns[column_name_base][language] = column_name

    for base_column in base_columns:
        # If the base column (default language column) does not exist in the table, create it by taking the first available language-specific column
        #   based on the defined language preference order, to ensure there is a fallback column for each set of language-specific columns.
        if base_columns[base_column].get(None) is None:
            for preferred_language in language_preference_order:
                if preferred_language in base_columns[base_column]:
                    table_data[base_column] = table_data[base_columns[base_column][preferred_language]]
                    base_columns[base_column][None] = base_columns[base_column][preferred_language]
                    break

        unique_values = list(table_data[base_column].unique())
        values = {}
        for language, column_name in base_columns[base_column].items():
            # Find the first non-empty translation per unique base value with one grouped pass over the table,
            # instead of scanning the whole table again for every unique value (which does not scale with high-cardinality columns).
            cleaned = table_data[column_name].dropna().astype(str).str.strip()
            cleaned = cleaned[cleaned != '']
            first_valid_per_group = cleaned.groupby(table_data.loc[cleaned.index, base_column], sort=False).first()

            translated_values = []
            for value in unique_values:
                translated_value = first_valid_per_group.get(value) if pd.notna(value) else None
                translated_values.append(translated_value if translated_value is not None else value) # Use the value from the base column as fallback
            values[language] = translated_values
        language_columns_mapping[base_column] = values

    if hierarchy_list:
        hierarchy_nodes = list(
            pd.unique(table_data[hierarchy_list].to_numpy().ravel())
        )
        hierarchy_column = hierarchy_list[-1]
        hierarchy_values = {language: [] for language in language_preference_order}
        hierarchy_values[None] = []

        for node in hierarchy_nodes:
            source_column = next(
                (
                    column
                    for column in hierarchy_list
                    if node in table_data[column].tolist()
                ),
                None
            )
            source_values = language_columns_mapping.get(source_column, {})
            source_index = (
                table_data[source_column].tolist().index(node)
                if source_column is not None
                else None
            )

            for language in hierarchy_values:
                translated_values = source_values.get(language, [])
                translated_value = (
                    translated_values[source_index]
                    if source_index is not None and source_index < len(translated_values)
                    else node
                )
                hierarchy_values[language].append(translated_value)

        language_columns_mapping[hierarchy_column] = hierarchy_values

    # Remove language-specific columns from the table data to clean up the DataFrame,
    # as the translations are now stored in the mapping and fallback columns are created for use.
    table_data = table_data.drop(columns=columns_to_drop)
    return table_data, language_columns_mapping
