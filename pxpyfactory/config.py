# Code partly AI generated
# Many not in use, but kept for potential future use
"""
Configuration settings for pxPyFactory
Centralizes all configuration values, paths, and constants
"""
from dataclasses import dataclass
from typing import List


# ============================================================================
# CLOUD & EXTERNAL SERVICES
# ============================================================================

@dataclass
class GoogleCloudStorage:
    """Google Cloud Storage configuration"""
    # Input bucket - CSV files, logs, work files (private)
    BUCKET_INPUT = "pxpyfactory-input" #in_use#
    
    # Output bucket - Generated PX files (shared with API)
    BUCKET_OUTPUT = "pxpyfactory-output" # "pxweb-api-input" #in_use#


@dataclass
class GitHubConfig:
    """GitHub deployment configuration"""
    OWNER = "navikt" #in_use#
    REPO = "pxweb-api" #in_use#
    WORKFLOW_FILE = "deploy.yml" #in_use#
    DEFAULT_ENVIRONMENT = "dev" #in_use#
    DEFAULT_BRANCH = "main" #in_use#
    API_VERSION = "2022-11-28" #in_use#
    ENV_VAR_TOKEN = "GITHUB_TOKEN_PX" #in_use#
    ACCEPT_HEADER = "application/vnd.github+json" #in_use#
    SUCCESS_STATUS_CODE = 204 #in_use#


# ============================================================================
# PATHS & FILE STRUCTURE
# ============================================================================

@dataclass
class Paths: #in_use#
    """File and directory paths"""
    PENDING = "pending" #in_use#
    INPUT = "stats" #in_use#
    # INPUT = "workshop" #in_use#
    OUTPUT = "px" #in_use#
    SAVED_QUERY_OUTPUT = "sq" #in_use#

    COMMON_METADATA_FILE = "common_meta.xlsx" #in_use#
    # COMMON_METADATA_FILE = "workshop/common_meta_workshop.xlsx" #in_use#
    PRODUCTION_LOG_FILE = "log/production_log.jsonl" #in_use#
    SUBJECT_AREA_FILE = "stats/subject_area.csv" #in_use#
    SUBJECT_ALIAS_FILE = "stats/subject_alias.csv" #in_use#

    # Tables from DVH-P
    SUBJECT_L1 = "subject_area.csv" #in_use#
    SUBJECT_L2 = "subject_alias.csv" #in_use#

@dataclass
class LogTypes:
    """Log entry type identifiers used in production log"""
    SUMMARY = "summary" #in_use#
    TABLE = "table" #in_use#

@dataclass
class Defaults:
    """Default values"""
    MAX_SQ_CELLS = 150_000  # Maximum cells viewable in pxWeb2 #in_use#
    MAX_DATA_CELLS = 5_000_000  # Safety limit for stub * heading * data_col combinations in a px table #in_use#

# Cloud & External
gcs = GoogleCloudStorage()
github = GitHubConfig()

# Paths & Files
paths = Paths()
log_types = LogTypes()

# Defaults & Constants
defaults = Defaults()