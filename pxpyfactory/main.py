import pxpyfactory.data_product
import pxpyfactory.file_io
import pxpyfactory.log
import pxpyfactory.deployment
import pxpyfactory.helpers
import pxpyfactory.main_praparation
import pandas as pd
import threading
import time
from concurrent.futures import ThreadPoolExecutor

class PXMain:
    def __init__(self):
        # Set folders and file-paths using config
        self.input_path = pxpyfactory.config.paths.INPUT
        self.output_path = pxpyfactory.config.paths.OUTPUT
        self.sq_output_path = pxpyfactory.config.paths.SAVED_QUERY_OUTPUT
        self.common_meta_filepath = pxpyfactory.config.paths.COMMON_METADATA_FILE
        self.production_log_filepath = pxpyfactory.config.paths.PRODUCTION_LOG_FILE

        self.data_products_df: pd.DataFrame = pd.DataFrame()
        self.keywords_base: dict = {}
        self.language_preference_order: list = []
        self.production_log: pxpyfactory.log.PXLog = None
        self.alias_df: pd.DataFrame = pd.DataFrame()
        self.mainprep_ok: bool = False

        self.px_files_written: int = 0
        self.px_files_written_ref: list[str] = []
        self.sq_file_pairs_written: int = 0
        self.deployment_needed: bool = False
        self._log_lock = threading.Lock()
        self._used_matrices: set[str] = set()


    def run(self, input_args_dict=None):
        run_start = time.perf_counter()
        self._used_matrices.clear()
        self.mainprep(input_args_dict)
        if not self.mainprep_ok:
            return
        ### Start processing each data product (in parallel threads, since each is mostly I/O-bound file reads/writes):
        products_start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(lambda item: self.process_data_product(*item), self.data_products_df.iterrows()))
        pxpyfactory.helpers.print_filter(f"TIMING: all data products processed in {time.perf_counter() - products_start:.1f}s", 3)

        folders_start = time.perf_counter()
        self.create_folder_structure()
        pxpyfactory.helpers.print_filter(f"TIMING: folder structure updated in {time.perf_counter() - folders_start:.1f}s", 3)

        deploy_start = time.perf_counter()
        self.log_and_deploy()
        pxpyfactory.helpers.print_filter(f"TIMING: log_and_deploy finished in {time.perf_counter() - deploy_start:.1f}s", 3)
        pxpyfactory.helpers.print_filter(f"TIMING: total run() time: {time.perf_counter() - run_start:.1f}s", 3)

    def mainprep(self, input_args_dict=None):
        self.mainprep_ok = False
        pxpyfactory.helpers.set_input_args(input_args_dict) # Initialize input arguments from command line into helpers module (will be used several places later)
        pxpyfactory.file_io.configure_backend(local=pxpyfactory.helpers.get_input_args('local'))

        # Update input path if given as command line argument (overrides default in config)
        if pxpyfactory.helpers.get_input_args('input') is not None:
            self.input_path = pxpyfactory.helpers.get_input_args('input')
            pxpyfactory.helpers.print_filter(f"--- Input path set from command line argument: {self.input_path} ---", 1)

        pxpyfactory.helpers.print_filter(f"--- Main input found: {pxpyfactory.file_io.file_exists(self.common_meta_filepath)} ---", 1)

        # Clean = remove all previous content in output folders, build new structure, and deploy needed
        if pxpyfactory.helpers.get_input_args('clean'):
            if pxpyfactory.helpers.get_input_args('test') or pxpyfactory.helpers.get_input_args('test_full'):
                pxpyfactory.helpers.print_filter(f"--- Test mode: Skipping actual deletion of content in output folders ---", 0)
            else:
                pxpyfactory.helpers.print_filter(f"--- Clean (delete all content in output folder before creating new structure) ---", 0)
                pxpyfactory.file_io.delete_content_in_path(self.output_path)    # Clean output folder before creating new structure
                pxpyfactory.file_io.delete_content_in_path(self.sq_output_path) # Clean saved query output folder before creating new structure
            self.deployment_needed = True
    
        self.production_log = pxpyfactory.log.PXLog(self, self.production_log_filepath)
        common_meta_changed = self.production_log.common_meta_change()
        # Check if there has been any changes to input files since last production
        if not self.production_log.input_change() and not common_meta_changed and pxpyfactory.helpers.get_input_args('build') is None:
            pxpyfactory.helpers.print_filter(f"--- Content in input folder has not changed since last run (exit)---", 0)
            return

        self.data_products_df = pxpyfactory.main_praparation.prepare_data_products(self.common_meta_filepath, self.input_path) # Get and prepare data products for px file generation from Excel-sheet.
        self.keywords_base = pxpyfactory.main_praparation.prepare_keywords_base(self.common_meta_filepath) # Get and prepare keywords base for px file generation from Excel-sheet.

        if pxpyfactory.helpers.get_input_args('only_no'):
            pxpyfactory.helpers.print_filter(f"--- Only Norwegian output requested ---", 0)
            self.keywords_base['LANGUAGE'].set_value('no')
            self.keywords_base['LANGUAGES'].set_value(['no'])
        else: # Ensure languages value/default value is not a string but a list
            if self.keywords_base['LANGUAGES'] is not None and isinstance(self.keywords_base['LANGUAGES'].get_value(), str):
                self.keywords_base['LANGUAGES'].set_value([self.keywords_base['LANGUAGES'].get_value()])

        keyword_language = self.keywords_base['LANGUAGE'].get_value() if self.keywords_base['LANGUAGE'] is not None else 'no' # Norwegian is set as default language
        keyword_languages = self.keywords_base['LANGUAGES'].get_value() if self.keywords_base['LANGUAGES'] is not None else []
        self.language_preference_order = [keyword_language] + [language for language in (keyword_languages or []) if language != keyword_language]
        self.alias_df = pxpyfactory.main_praparation.prepare_alias(self.common_meta_filepath, self.language_preference_order)
        if common_meta_changed:
            self.data_products_df['FORCE_BUILD'] = True

        self.mainprep_ok = True


    def process_data_product(self, process_number, product_definition):
        table_start = time.perf_counter()
        pxpyfactory.helpers.print_filter(f"--- Start processing data product / table from orderline: {process_number+2} ---", 1)
        px_data_product = pxpyfactory.data_product.PXDataProduct(self, product_definition)
        # Check if input files have changed since last production (Any need for rebuild of px for this table?)
        build_this_data_product = (px_data_product.force_build or self.production_log.data_product_change(px_data_product))
        if not build_this_data_product:
            pxpyfactory.helpers.print_filter(f"INFO: No changes in input files since last run. Skipping this data product / table.", 1)
            return
        
        create_start = time.perf_counter()
        successfull_make = px_data_product.create_px_content()
        pxpyfactory.helpers.print_filter(f"TIMING: {px_data_product.tableid} create_px_content took {time.perf_counter() - create_start:.1f}s", 3)
        if not successfull_make:
            pxpyfactory.helpers.print_filter(f"ERROR: Failed to create PX content for table '{px_data_product.tableid}' (skip writing px file)", 0)
            return
        pxpyfactory.helpers.print_filter(f"PX content successfully created for table '{px_data_product.tableid}'", 1)
        
        write_start = time.perf_counter()
        sucessfull_write = pxpyfactory.file_io.file_write(px_data_product.px_output_path, "\n".join(px_data_product.list_of_lines))
        pxpyfactory.helpers.print_filter(f"TIMING: {px_data_product.tableid} file_write took {time.perf_counter() - write_start:.1f}s", 3)
        if not sucessfull_write: # If writing px file to disk is successful, log the production
            pxpyfactory.helpers.print_filter(f"ERROR: Failed to write PX file for table '{px_data_product.tableid}'", 0)
            return
        pxpyfactory.helpers.print_filter(f"PX file successfully written: {px_data_product.px_output_path}", 1)
        with self._log_lock:
            self.production_log.log_data_product(px_data_product)
            self.px_files_written += 1
            self.px_files_written_ref.append(px_data_product.tableid)
            self.deployment_needed = True

        sq_start = time.perf_counter()
        successfull_sq = px_data_product.make_sq() # Create standard Saved Query for the px file
        pxpyfactory.helpers.print_filter(f"TIMING: {px_data_product.tableid} make_sq took {time.perf_counter() - sq_start:.1f}s", 3)
        if not successfull_sq:
            pxpyfactory.helpers.print_filter("ERROR: Failed to create Saved Query files", 0)
            return
        pxpyfactory.helpers.print_filter("Saved Query files generated", 1)
        with self._log_lock:
            self.sq_file_pairs_written += 1
        pxpyfactory.helpers.print_filter(f"TIMING: {px_data_product.tableid} total processing took {time.perf_counter() - table_start:.1f}s", 3)

    def create_folder_structure(self):
        if self.px_files_written or self.production_log.common_meta_change() or pxpyfactory.helpers.get_input_args('clean'):
            pxpyfactory.helpers.print_filter("--- Output or common metadata changed. Updating folder aliases. ---", 1)
            #### USE CSV FILES FROM DVH-P TABLES INSTEAD OF EXCEL - SUBJECT_L1 = "subject_area.csv", SUBJECT_L2 = "subject_alias.csv"
            pxpyfactory.main_praparation.update_folder_structure(self.data_products_df, self.alias_df, self.output_path, self.language_preference_order) # Create folder structure from data_products dataframe
            self.production_log.alias_built = True
            self.deployment_needed = True
        else:
            pxpyfactory.helpers.print_filter(f"--- No changes in common meta since last run (skip rebuild of aliases and folders) ---", 1)

    def log_and_deploy(self):
        # After processing all data products, print summary and trigger deployment if not in test mode
        if pxpyfactory.helpers.get_input_args('test') or pxpyfactory.helpers.get_input_args('test_full'):
            pxpyfactory.helpers.print_filter(f"--- PX file generation test finished.", 0)
            return

        pxpyfactory.helpers.print_filter(f"--- PX file generation completed. Total PX files written: {self.px_files_written} (included saved query file pairs: {self.sq_file_pairs_written}) ---", 0)
        if len(self.px_files_written_ref) > 0:
            pxpyfactory.helpers.print_filter(f"PX files written for these tables: {', '.join(self.px_files_written_ref)}", 0)

        # Log successful productions to production_log with list of tables built
        self.production_log.write_log(self.px_files_written_ref)

        if (self.deployment_needed and not pxpyfactory.helpers.get_input_args('no_deploy')) or pxpyfactory.helpers.get_input_args('deploy'):
            environment = pxpyfactory.helpers.get_input_args('environment')
            branch = pxpyfactory.helpers.get_input_args('branch')
            pxpyfactory.deployment.trigger_deployment(environment, branch)



