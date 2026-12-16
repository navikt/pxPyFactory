import time
import pxpyfactory.config
import pxpyfactory.helpers
from google.api_core.exceptions import NotFound
from google.cloud import storage

storage_client = storage.Client()
bucket_input = storage_client.bucket(pxpyfactory.config.gcs.BUCKET_INPUT)
bucket_output = storage_client.bucket(pxpyfactory.config.gcs.BUCKET_OUTPUT)

# _____________________________________________________________________________
def _get_full_path(in_path):
    in_path = str(in_path).strip().lstrip('/')
    if '.' not in in_path and not in_path.endswith('/'):
        in_path += '/'
    return in_path

# _____________________________________________________________________________
def _get_bucket(in_path):
    in_path = str(in_path).strip().lstrip('/')
    if in_path.startswith(('px/', 'sq/', pxpyfactory.config.paths.OUTPUT + '/', pxpyfactory.config.paths.SAVED_QUERY_OUTPUT + '/')):
        return bucket_output
    return bucket_input

# _____________________________________________________________________________
def _get_file_blob(file_path, with_metadata=False):
    file_path = _get_full_path(file_path)
    bucket = _get_bucket(file_path)
    if with_metadata:
        return bucket.get_blob(file_path)
    return bucket.blob(file_path)

# _____________________________________________________________________________
def file_exists(file_path):
    try:
        file_blob = _get_file_blob(file_path, with_metadata=True)
        return file_blob is not None
    except Exception as e:
        pxpyfactory.helpers.print_filter(f"ERROR: Could not check file existence for {file_path}: {e}", 0)
        return False

# _____________________________________________________________________________
def get_file_info(file_path):
    try:
        file_blob = _get_file_blob(file_path, with_metadata=True)
        if file_blob is None:
            return None, None
        file_size = file_blob.size
        raw_time = file_blob.updated
        return file_size, raw_time
    except Exception as e:
        pxpyfactory.helpers.print_filter(f"ERROR: Could not read file info for {file_path}: {e}", 0)
        return None, None

# _____________________________________________________________________________
def _get_folder_info(folder_path, ignore=None):
    if not folder_path.endswith('/'):
        folder_path += '/'
    bucket = _get_bucket(folder_path)
    blobs = bucket.list_blobs(prefix=_get_full_path(folder_path))
    total_size = 0
    latest_time = None
    for blob in blobs:
        if ignore is not None and blob.name == ignore:
            continue
        total_size += blob.size
        if latest_time is None or blob.updated > latest_time:
            latest_time = blob.updated
    return total_size, latest_time

# _____________________________________________________________________________
def _list_files_in_path(folder_path):
    if not folder_path.endswith('/'):
        folder_path += '/'

    prefix = _get_full_path(folder_path)
    bucket = _get_bucket(folder_path)
    blobs = bucket.list_blobs(prefix=prefix)

    files = []
    for blob in blobs:
        if blob.name.endswith('/'):
            continue
        rel = blob.name[len(prefix):] if blob.name.startswith(prefix) else blob.name
        if rel != '':
            files.append(rel)
    return files

# _____________________________________________________________________________
def _read_file(file_path, download_as_bytes=False):
    try:
        file_blob = _get_file_blob(file_path, with_metadata=True)
        if file_blob is None:
            pxpyfactory.helpers.print_filter(f"WARNING: File not found: {file_path}", 0)
            return None
        content_bytes = file_blob.download_as_bytes()
        if download_as_bytes:
            return content_bytes
        
        for encoding in ("utf-8", "cp1252", "iso-8859-1"):
            try:
                return content_bytes.decode(encoding)
            except UnicodeDecodeError:
                pxpyfactory.helpers.print_filter(f"WARNING: Could not decode {file_path} with {encoding}; trying the next encoding.", 0)

        raise UnicodeDecodeError("unknown", b"", 0, 0, "Unable to decode file with supported encodings")

    except Exception as e:
        pxpyfactory.helpers.print_filter(f"ERROR: Could not read file {file_path}: {e}", 0)
        return None
# _____________________________________________________________________________
def _write_file(file_path, content, max_retries=3, timeout=600):
    for attempt in range(1, max_retries + 1):
        try:
            file_blob = _get_file_blob(file_path, with_metadata=False)
            file_blob.upload_from_string(str(content), timeout=timeout)
            return True
        except Exception as e:
            if attempt < max_retries:
                pxpyfactory.helpers.print_filter(f"WARNING: Retrying write of file {file_path} after error (attempt {attempt}/{max_retries}): {e}", 0)
                time.sleep(2 ** attempt)
            else:
                pxpyfactory.helpers.print_filter(f"ERROR: Could not write file {file_path}: {e}", 0)
                return False

# _____________________________________________________________________________
def _delete_file(file_path: str) -> bool:
    file_blob = _get_file_blob(file_path, with_metadata=True)
    if file_blob is None:
        return False
    try:
        file_blob.delete(if_generation_match=file_blob.generation)
    except NotFound:
        return False
    return True


# _____________________________________________________________________________
def delete_content_in_path(folder_path):
    if not folder_path.endswith('/'):
        folder_path += '/'
    bucket = _get_bucket(folder_path)
    blobs = bucket.list_blobs(prefix=_get_full_path(folder_path))
    for blob in blobs:
        try:
            blob.delete()
            pxpyfactory.helpers.print_filter(f"Deleted: {blob.name}", 1)
        except Exception as e:
            pxpyfactory.helpers.print_filter(f"ERROR: Could not delete file {blob.name}: {e}", 0)
