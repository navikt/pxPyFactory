import requests
import os
import time
from urllib3.exceptions import MaxRetryError, NewConnectionError
import pxpyfactory.config
from dotenv import load_dotenv
import pxpyfactory.helpers

# Load environment variables from .env file
load_dotenv()


def trigger_deployment(environment=None, branch=None):
    environment = environment or pxpyfactory.config.github.DEFAULT_ENVIRONMENT
    branch = branch or pxpyfactory.config.github.DEFAULT_BRANCH
    deployment_success = trigger_github_deployment(environment, branch)

    if deployment_success:
        pxpyfactory.helpers.print_filter(f"--- Deployment triggered successfully - environment='{environment}', branch='{branch}'---", 0)
    else:
        pxpyfactory.helpers.print_filter(f"--- Deployment trigger failed - environment='{environment}', branch='{branch}'---", 0)
        raise RuntimeError("GitHub PXWeb deployment could not be triggered")

    return deployment_success


def trigger_github_deployment(environment, branch):
    github_token = os.environ.get(pxpyfactory.config.github.ENV_VAR_TOKEN)
    if not github_token:
        pxpyfactory.helpers.print_filter(f"ERROR: {pxpyfactory.config.github.ENV_VAR_TOKEN} environment variable not set", 0)
        return False
    
    github_host = os.environ.get('GITHUB_HOST', 'https://api.github.com').rstrip('/')
    url = f"{github_host}/repos/{pxpyfactory.config.github.OWNER}/{pxpyfactory.config.github.REPO}/actions/workflows/{pxpyfactory.config.github.WORKFLOW_FILE}/dispatches"
    
    headers = {
        'Accept': pxpyfactory.config.github.ACCEPT_HEADER,
        'Authorization': f'Bearer {github_token}',
        'X-GitHub-Api-Version': pxpyfactory.config.github.API_VERSION
    }
    
    data = {
        'ref': branch,
        'inputs': {
            'environment': environment
        }
    }
    
    pxpyfactory.helpers.print_filter(f"Triggering deployment to '{environment}' from branch '{branch}'...", 0)
    pxpyfactory.helpers.print_filter(f"GitHub endpoint: {url}", 1)
    
    max_attempts = 8
    started_at = time.monotonic()
    for attempt in range(1, max_attempts + 1):
        timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        print(f"{timestamp} GitHub deployment attempt {attempt}/{max_attempts}", flush=True)
        try:
            response = requests.post(url, headers=headers, json=data, timeout=(10, 30))

            if response.status_code == pxpyfactory.config.github.SUCCESS_STATUS_CODE:
                return True
            else:
                pxpyfactory.helpers.print_filter(f"ERROR: GitHub API returned status code: {response.status_code}", 0)
                pxpyfactory.helpers.print_filter(f"ERROR: GitHub deployment response: {response.text[:1000]}", 0)
                return False
        except Exception as e:
            timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            elapsed = time.monotonic() - started_at
            if not _is_connection_setup_error(e) or attempt == max_attempts:
                print(f"{timestamp} GitHub deployment request failed on attempt {attempt}/{max_attempts} after {elapsed:.1f}s: {type(e).__name__}: {e!r}", flush=True)
                return False
            delay = min(5 * attempt, 15)
            print(f"{timestamp} Retrying GitHub deployment in {delay}s after connection setup error (attempt {attempt}/{max_attempts}, elapsed {elapsed:.1f}s): {e}", flush=True)
            time.sleep(delay)


def _is_connection_setup_error(error):
    if isinstance(error, requests.exceptions.ConnectTimeout):
        return True
    if isinstance(error, requests.exceptions.ConnectionError) and error.args:
        retry_error = error.args[0]
        return isinstance(retry_error, MaxRetryError) and isinstance(retry_error.reason, NewConnectionError)
    return False
