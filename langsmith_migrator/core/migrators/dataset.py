"""Dataset migration logic."""

from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Any, Optional, Generator, Tuple
import requests
import tempfile
import threading
from urllib.parse import urljoin, urlparse
import os
import json
import hashlib
import urllib3

from .base import BaseMigrator
from ..api_client import APIError, NotFoundError


# Maximum attachment size in bytes (100 MB)
MAX_ATTACHMENT_SIZE_BYTES = 100 * 1024 * 1024

# Allowed MIME types for attachments (add more as needed)
ALLOWED_ATTACHMENT_TYPES = {
    'application/octet-stream',
    'application/json',
    'application/pdf',
    'image/png',
    'image/jpeg',
    'image/gif',
    'image/webp',
    'text/plain',
    'text/csv',
    'text/html',
    'audio/mpeg',
    'audio/wav',
    'video/mp4',
}


def _example_unchanged(
    existing: Dict[str, Any], source: Dict[str, Any], *, compare_inputs: bool = False
) -> bool:
    """Compare content, including inputs when matching by ID rather than input hash."""
    fields = ("inputs", "outputs", "metadata") if compare_inputs else ("outputs", "metadata")
    return all(
        (existing.get(key) or {}) == (source.get(key) or {})
        for key in fields
    )


class DatasetMigrator(BaseMigrator):
    """Handles dataset migration with streaming and batching."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._lazy_lock = threading.Lock()
        # Destination workspace ID -> SDK client; built once, not once per batch.
        self._sdk_clients: Dict[Optional[str], Any] = {}
        # Shared by every dataset this migrator handles, so the number of
        # concurrent attachment uploads stays at concurrent_workers in total.
        self._attachment_pool: Optional[ThreadPoolExecutor] = None

    def close(self) -> None:
        """Stop the attachment upload threads."""
        with self._lazy_lock:
            pool, self._attachment_pool = self._attachment_pool, None
        if pool is not None:
            pool.shutdown(wait=True, cancel_futures=True)

    def _attachment_executor(self) -> ThreadPoolExecutor:
        with self._lazy_lock:
            if self._attachment_pool is None:
                self._attachment_pool = ThreadPoolExecutor(
                    max_workers=max(1, self.config.migration.concurrent_workers),
                    thread_name_prefix="attachments",
                )
            return self._attachment_pool

    @property
    def _preserve_ids(self) -> bool:
        """Create datasets and examples with their source IDs."""
        return bool(getattr(self.config.migration, "preserve_ids", False))

    def _find_dataset_by_id(self, dataset_id: str) -> bool:
        """True when the destination already has a dataset with this ID."""
        try:
            response = self.dest.get(f"/datasets/{dataset_id}")
        except NotFoundError:
            return False
        return isinstance(response, dict) and response.get("id") == dataset_id

    def list_datasets(self) -> List[Dict[str, Any]]:
        """List all datasets from source."""
        datasets = []
        count = 0
        for dataset in self.source.get_paginated("/datasets", page_size=100):
            if isinstance(dataset, dict):
                datasets.append(dataset)
                count += 1

        if self.config.migration.verbose:
            self.log(f"Fetched {count} datasets from source", "info")

        return datasets

    def get_dataset(self, dataset_id: str) -> Dict[str, Any]:
        """Get a specific dataset."""
        response = self.source.get(f"/datasets/{dataset_id}")
        if not isinstance(response, dict):
            raise APIError(f"Invalid response format for dataset {dataset_id}")
        return response

    def find_existing_dataset(self, name: str, dataset_id: Optional[str] = None) -> Optional[str]:
        """Check if dataset already exists in destination.

        With preserve_ids the source ID is authoritative: a destination dataset with
        that ID is reused, and one that only shares the name is a conflict, because
        creating the dataset under its source ID would collide on the name.
        """
        if self._preserve_ids and dataset_id:
            if self._find_dataset_by_id(dataset_id):
                return dataset_id
            by_name = self._find_dataset_by_name(name)
            if by_name and by_name != dataset_id:
                raise APIError(
                    f"Dataset '{name}' exists on the destination as {by_name}, not {dataset_id}; "
                    "rename or delete it, or migrate without --preserve-ids"
                )
            return None
        return self._find_dataset_by_name(name)

    def _find_dataset_by_name(self, name: str) -> Optional[str]:
        """Destination dataset ID for a unique name, if any."""
        try:
            response = self.dest.get("/datasets", params={"name": name})
            datasets = response if isinstance(response, list) else []

            if len(datasets) == 1:
                first_dataset = datasets[0]
                if isinstance(first_dataset, dict):
                    return first_dataset.get("id")
            elif len(datasets) > 1:
                self.log(f"Multiple datasets found with name '{name}'", "warning")
        except NotFoundError:
            pass

        return None

    def _hash_inputs(self, inputs: Dict[str, Any]) -> str:
        """Create a stable hash of example inputs for matching."""
        # Sort keys to ensure consistent ordering
        serialized = json.dumps(inputs, sort_keys=True, default=str)
        return hashlib.sha256(serialized.encode()).hexdigest()

    def _example_key(self, example: Dict[str, Any]) -> Optional[str]:
        """Key that matches a source example to its destination copy.

        The example ID when IDs are preserved, otherwise a hash of the inputs.
        """
        if self._preserve_ids:
            return example.get("id")
        inputs = example.get("inputs")
        return self._hash_inputs(inputs) if inputs else None

    def get_existing_examples(self, dataset_id: str) -> Dict[str, Dict[str, Any]]:
        """
        Get existing examples from destination dataset, indexed by example key.

        Returns:
            Dict mapping example key (see _example_key) -> example dict
            (with id, inputs, outputs, metadata)
        """
        existing = {}
        params = {
            "dataset": dataset_id,
            "select": ["inputs", "outputs", "metadata"]
        }
        for example in self.dest.get_paginated("/examples", params=params):
            if isinstance(example, dict):
                key = self._example_key(example)
                if key:
                    existing[key] = example
        return existing

    def update_example(self, example_id: str, example_data: Dict[str, Any]) -> None:
        """Update an existing example in destination."""
        if self.config.migration.dry_run:
            self.log(f"[DRY RUN] Would update example: {example_id}")
            return

        payload = {
            "inputs": example_data.get("inputs"),
            "outputs": example_data.get("outputs"),
            "metadata": example_data.get("metadata"),
        }
        # Remove None values
        payload = {k: v for k, v in payload.items() if v is not None}

        self.dest.patch(f"/examples/{example_id}", payload)

    def update_dataset(self, dataset_id: str, dataset: Dict[str, Any]) -> None:
        """Update existing dataset in destination."""
        if self.config.migration.dry_run:
            self.log(f"[DRY RUN] Would update dataset: {dataset['name']} ({dataset_id})")
            return

        payload = {
            "name": dataset["name"],
            "description": dataset.get("description") or "",
            "inputs_schema_definition": dataset.get("inputs_schema_definition"),
            "outputs_schema_definition": dataset.get("outputs_schema_definition"),
            "transformations": dataset.get("transformations") or [],
            "metadata": dataset.get("metadata"),
        }

        # Remove None values
        payload = {k: v for k, v in payload.items() if v is not None}

        self.dest.patch(f"/datasets/{dataset_id}", payload)
        self.log(f"Updated dataset: {dataset['name']} ({dataset_id})", "success")

    def create_dataset(self, dataset: Dict[str, Any]) -> str:
        """Create dataset in destination."""
        if self.config.migration.dry_run:
            self.log(f"[DRY RUN] Would create dataset: {dataset['name']}")
            return f"dry-run-{dataset['id']}"

        payload = {
            "name": dataset["name"],
            "description": dataset.get("description") or "",
            "created_at": dataset.get("created_at"),
            "inputs_schema_definition": dataset.get("inputs_schema_definition"),
            "outputs_schema_definition": dataset.get("outputs_schema_definition"),
            "externally_managed": dataset.get("externally_managed", False),
            "transformations": dataset.get("transformations") or [],
            "data_type": dataset.get("data_type", "kv"),
            "metadata": dataset.get("metadata"),
        }
        if self._preserve_ids:
            payload["id"] = dataset["id"]

        # Remove None values
        payload = {k: v for k, v in payload.items() if v is not None}

        response = self.dest.post("/datasets", payload)

        # Validate response has expected fields
        if not isinstance(response, dict):
            raise APIError(f"Invalid response creating dataset: expected dict, got {type(response)}")
        if "id" not in response:
            raise APIError(f"Invalid response creating dataset: missing 'id' field. Response: {response}")

        return response["id"]

    def stream_examples(self, dataset_id: str) -> Generator[Dict[str, Any], None, None]:
        """Stream examples from a dataset without loading all into memory."""
        # Include attachment_urls, outputs, and metadata in the select to get all necessary data
        params = {
            "dataset": dataset_id,
            "select": ["attachment_urls", "outputs", "metadata"]
        }
        for example in self.source.get_paginated("/examples", params=params):
            yield example

    def _absolute_source_url(self, url: str) -> str:
        """Resolve a presigned attachment URL and pin it to the source host.

        Self-hosted LangSmith serves attachment downloads through its own API
        (``/api/v1/public/download?jwt=...``) and returns that path without a
        scheme or host, so root-relative URLs are resolved against the source
        instance's own base URL. Anything that resolves to a different host is
        rejected outright rather than silently followed - this also covers a
        protocol-relative URL (``//evil/x``), which parses with an empty
        ``scheme`` but still carries its own ``netloc`` that ``urljoin`` would
        otherwise honor verbatim. This mirrors the validation the trace
        migrator applies to the same class of URL (see
        ``TraceMigrator._fetch_blob``).
        """
        source = urlparse(self.source.base_url)
        resolved = urljoin(self.source.base_url, url)
        parsed = urlparse(resolved)
        if parsed.scheme != source.scheme or parsed.netloc != source.netloc:
            raise PermissionError("attachment_host_rejected")
        return resolved

    def download_attachments(self, attachments: Dict[str, Any]) -> Dict[str, Tuple[str, str, str]]:
        """
        Download attachments from source to temporary files.

        Includes safety checks:
        - File size limit (MAX_ATTACHMENT_SIZE_BYTES)
        - Content-type validation
        - Integrity verification via Content-Length header

        Args:
            attachments: Dictionary of attachment URLs from source example

        Returns:
            Dictionary mapping attachment names to (mime_type, temp_file_path, original_filename) tuples
        """
        if not attachments:
            return {}

        downloaded = {}

        for key, attachment_info in attachments.items():
            try:
                # Debug: log all available fields in attachment_info
                if self.config.migration.verbose:
                    self.log(f"Attachment '{key}' metadata fields: {list(attachment_info.keys())}", "info")

                # Get the presigned URL from source
                presigned_url = attachment_info.get("presigned_url")
                if not presigned_url:
                    self.log(f"No presigned URL for attachment '{key}', skipping", "warning")
                    continue
                presigned_url = self._absolute_source_url(presigned_url)

                # Suppress SSL warnings if verification is disabled
                if not self.source.verify_ssl:
                    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

                # First, make a HEAD request to check size and content-type
                try:
                    head_response = requests.head(
                        presigned_url,
                        verify=self.source.verify_ssl,
                        timeout=30,
                        allow_redirects=False
                    )
                    head_response.raise_for_status()

                    # Check content length
                    content_length = head_response.headers.get('Content-Length')
                    if content_length:
                        file_size = int(content_length)
                        if file_size > MAX_ATTACHMENT_SIZE_BYTES:
                            self.log(
                                f"Attachment '{key}' too large ({file_size} bytes > "
                                f"{MAX_ATTACHMENT_SIZE_BYTES} bytes limit), skipping",
                                "warning"
                            )
                            continue

                    # Check content type (optional validation)
                    server_content_type = head_response.headers.get('Content-Type', '').split(';')[0].strip()
                    if server_content_type and server_content_type not in ALLOWED_ATTACHMENT_TYPES:
                        self.log(
                            f"Attachment '{key}' has unusual content type '{server_content_type}', "
                            "proceeding with caution",
                            "warning"
                        )

                except requests.exceptions.RequestException as e:
                    # HEAD request failed, continue with download anyway
                    self.log(f"HEAD request failed for '{key}': {e}, attempting download", "warning")

                # Download the attachment content streaming to a temp file
                with requests.get(
                    presigned_url,
                    verify=self.source.verify_ssl,
                    timeout=300,  # 5 minute timeout for large files
                    stream=True,
                    allow_redirects=False
                ) as response:
                    response.raise_for_status()

                    # Create a temp file
                    fd, temp_path = tempfile.mkstemp()
                    bytes_written = 0

                    try:
                        with os.fdopen(fd, 'wb') as f:
                            for chunk in response.iter_content(chunk_size=8192):
                                if chunk:
                                    bytes_written += len(chunk)
                                    # Enforce size limit during streaming
                                    if bytes_written > MAX_ATTACHMENT_SIZE_BYTES:
                                        raise ValueError(
                                            f"Attachment exceeds size limit "
                                            f"({MAX_ATTACHMENT_SIZE_BYTES} bytes)"
                                        )
                                    f.write(chunk)
                    except Exception:
                        # Clean up partial download
                        try:
                            os.remove(temp_path)
                        except OSError:
                            pass
                        raise

                # Verify download size matches Content-Length if provided
                actual_size = os.path.getsize(temp_path)
                expected_size = response.headers.get('Content-Length')
                if expected_size and int(expected_size) != actual_size:
                    self.log(
                        f"Size mismatch for '{key}': expected {expected_size} bytes, "
                        f"got {actual_size} bytes",
                        "warning"
                    )

                # Get attachment metadata - use mime_type from attachment_info
                content_type = attachment_info.get("mime_type") or attachment_info.get("content_type", "application/octet-stream")

                # Extract filename from key by removing 'attachment.' prefix
                original_filename = key.replace("attachment.", "", 1) if key.startswith("attachment.") else key

                # Store as tuple of (mime_type, temp_file_path, original_filename)
                downloaded[key] = (content_type, temp_path, original_filename)
                self.log(f"Downloaded attachment '{key}' ({actual_size} bytes)", "info")

            except requests.exceptions.Timeout:
                self.log(f"Timeout downloading attachment '{key}'", "error")
                continue
            except requests.exceptions.RequestException as e:
                self.log(f"Network error downloading attachment '{key}': {e}", "error")
                continue
            except PermissionError as e:
                self.log(f"Attachment '{key}' rejected: {e}", "error")
                continue
            except ValueError as e:
                self.log(f"Validation error for attachment '{key}': {e}", "error")
                continue
            except Exception as e:
                self.log(f"Unexpected error downloading attachment '{key}': {e}", "error")
                continue

        return downloaded

    def _create_example_individual_with_attachments(
        self,
        dataset_id: str,
        example_data: Dict[str, Any],
        attachments: Dict[str, tuple]
    ) -> Optional[str]:
        """
        Create a single example with attachments using direct API (fallback method).

        Args:
            dataset_id: Destination dataset ID
            example_data: Example data dict with inputs, outputs, metadata
            attachments: Dict mapping attachment name to (mime_type, data) tuple

        Returns:
            Created example ID or None if failed
        """
        try:
            # First, create the example without attachments using direct API
            payload = {
                "dataset_id": dataset_id,
                "inputs": example_data.get("inputs", {}),
                "outputs": example_data.get("outputs", {}),
                "metadata": example_data.get("metadata", {}),
            }
            if example_data.get("id"):
                payload["id"] = example_data["id"]
            if example_data.get("created_at"):
                payload["created_at"] = example_data["created_at"]

            # Use POST /examples (singular) to create one example
            response = self.dest.post("/examples", payload)
            example_id = response.get("id")

            if not example_id:
                self.log("Failed to create example: no ID returned", "error")
                return None

            self.log(f"Created example {example_id}, now uploading {len(attachments)} attachment(s)", "info")

            # Now upload attachments one by one
            # This requires getting presigned URLs for upload
            for att_name, (mime_type, data) in attachments.items():
                try:
                    # Get presigned URL for upload
                    upload_url_response = self.dest.post(
                        f"/examples/{example_id}/attachments",
                        {
                            "name": att_name,
                            "content_type": mime_type,
                        }
                    )

                    presigned_url = upload_url_response.get("presigned_url") or upload_url_response.get("upload_url")

                    if not presigned_url:
                        self.log(f"No presigned URL for attachment {att_name}", "warning")
                        continue

                    # Upload attachment data to presigned URL
                    # Suppress SSL warnings if verification is disabled
                    if not self.dest.verify_ssl:
                        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
                        if not hasattr(self, '_ssl_warning_shown'):
                            self.log("SSL verification disabled for attachment uploads", "warning")
                            self._ssl_warning_shown = True

                    upload_response = requests.put(
                        presigned_url,
                        data=data,
                        headers={"Content-Type": mime_type},
                        verify=self.dest.verify_ssl,
                        timeout=300  # 5 minute timeout for large attachments
                    )
                    upload_response.raise_for_status()

                    self.log(f"Uploaded attachment {att_name} for example {example_id}", "success")

                except Exception as att_error:
                    self.log(f"Failed to upload attachment {att_name}: {att_error}", "warning")
                    # Continue with other attachments even if one fails

            return example_id

        except Exception as e:
            self.log(f"Individual example creation failed: {e}", "error")
            return None

    def _get_dest_info(self) -> Dict[str, Any]:
        """Fetch and cache the destination instance's /info payload.

        create_examples() only includes attachments in the multipart request
        when it can see instance_flags.dataset_examples_multipart_enabled, so
        the SDK client needs this. But /info isn't reachable on every
        destination topology (e.g. hitting the backend service directly
        instead of through the frontend route), and the SDK's own client
        constructor doesn't tolerate a malformed payload - so a failed fetch
        falls back to an empty dict (attachments then get silently stripped
        by the SDK, same as before this existed) instead of failing the whole
        batch, and is only attempted once per migrator instance rather than
        once per batch.
        """
        if not hasattr(self, '_dest_info'):
            try:
                self._dest_info = self.dest.get("/info") or {}
            except Exception as e:
                self.log(
                    f"Could not fetch destination /info ({e}); attachments may "
                    "be stripped by the SDK for this migration",
                    "warning"
                )
                self._dest_info = {}
        return self._dest_info

    def _sdk_client(self):
        """LangSmith SDK client for the current destination workspace, built once."""
        try:
            from langsmith import Client
        except ImportError:
            self.log("LangSmith SDK not installed. Install with: pip install langsmith", "error")
            raise

        dest_workspace_id = self.dest.session.headers.get("X-Tenant-Id")
        with self._lazy_lock:
            cached = self._sdk_clients.get(dest_workspace_id)
            if cached is not None:
                return cached

            # Self-hosted only has the prefixed (/api/v1) path
            sdk_url = self.dest.base_url.rstrip("/")
            if not sdk_url.endswith("/api/v1"):
                sdk_url = f"{sdk_url}/api/v1"
            api_key = self.dest.headers.get("X-API-Key") or self.dest.headers.get("x-api-key", "")

            # Hand the SDK the destination's /info payload rather than an empty dict:
            # create_examples() only sends attachments when it can see
            # instance_flags.dataset_examples_multipart_enabled, and silently strips
            # them otherwise. Fetching through our own client keeps SSL/CA/proxy
            # settings consistent.
            client_kwargs = {
                "api_url": sdk_url,
                "api_key": api_key,
                "info": self._get_dest_info(),
            }
            # Scope the SDK client to the destination workspace. Without X-Tenant-Id an
            # org-wide PAT posts into its default workspace, where the target dataset does
            # not exist, and every example in an attachment batch fails with
            # "404 dataset not found".
            # "" when unset, so LANGSMITH_WORKSPACE_ID / profile cannot pick one.
            client_kwargs["workspace_id"] = dest_workspace_id or ""

            # Add custom session with SSL verification disabled if needed
            if not self.config.destination.verify_ssl:
                urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

                # Create session with SSL verification disabled
                session = requests.Session()
                session.verify = False
                client_kwargs["session"] = session

                self.log("SSL verification disabled for LangSmith SDK client", "info")

            client = Client(**client_kwargs)
            self._sdk_clients[dest_workspace_id] = client
            return client

    def create_examples_with_attachments(
        self,
        dataset_id: str,
        examples_with_attachments: List[Tuple[str, Dict[str, Any], Dict[str, Tuple[str, str, str]]]]
    ) -> Dict[str, str]:
        """
        Create examples with attachments using LangSmith SDK.

        Args:
            dataset_id: Destination dataset ID
            examples_with_attachments: List of (original_id, example_data, attachments) tuples
                where attachments is Dict[key, (mime_type, temp_file_path, filename)]

        Returns:
            Dictionary mapping original_id to new example ID
        """
        try:
            from langsmith.schemas import Attachment
        except ImportError:
            self.log("LangSmith SDK not installed. Install with: pip install langsmith", "error")
            raise

        client = self._sdk_client()

        id_mapping = {}

        # Process examples one at a time due to SDK limitations
        for original_id, example_data, attachments in examples_with_attachments:
            temp_files_to_cleanup = []
            try:
                # Convert attachment tuples to SDK Attachment objects
                # Use the original filename to preserve the file extension
                sdk_attachments = {}
                for att_name, (mime_type, temp_path, original_filename) in attachments.items():
                    try:
                        temp_files_to_cleanup.append(temp_path)
                        with open(temp_path, "rb") as f:
                            data = f.read()

                        # Use the original filename which should include the extension
                        sdk_attachments[original_filename] = Attachment(
                            mime_type=mime_type,
                            data=data
                        )
                        self.log(f"Mapping attachment: {att_name} -> {original_filename} ({mime_type})", "info")
                    except Exception as e:
                        self.log(f"Failed to read attachment file {temp_path}: {e}", "error")
                        continue

                # Create example with attachments using SDK
                example_dict = {
                    "inputs": example_data.get("inputs", {}),
                    "outputs": example_data.get("outputs", {}),
                    "metadata": example_data.get("metadata", {}),
                    "attachments": sdk_attachments,
                }
                if example_data.get("id"):
                    example_dict["id"] = example_data["id"]
                # Experiments read the example version that existed when they ran, so
                # the first version must carry the source creation time, not now.
                if example_data.get("created_at"):
                    example_dict["created_at"] = example_data["created_at"]

                # Use SDK to create example
                self.log(f"Creating example with {len(sdk_attachments)} attachment(s)...", "info")
                created_examples = client.create_examples(
                    dataset_id=dataset_id,
                    examples=[example_dict]
                )

                self.log(f"SDK returned: {type(created_examples)} with value: {created_examples}", "info")

                # Handle both dict response and list response from SDK
                if isinstance(created_examples, dict):
                    # SDK returned dict format: {'example_ids': [...], 'count': N}
                    example_ids = created_examples.get('example_ids', [])
                    if example_ids:
                        new_id = example_ids[0]
                        id_mapping[original_id] = str(new_id)
                        self.log(f"Created example with attachments: {original_id} -> {new_id}", "success")
                    else:
                        self.log(f"SDK returned dict but no example_ids for {original_id}", "error")
                elif created_examples and len(created_examples) > 0:
                    # SDK returned list of objects
                    new_id = created_examples[0].id
                    id_mapping[original_id] = str(new_id)
                    self.log(f"Created example with attachments: {original_id} -> {new_id}", "success")
                else:
                    self.log(f"SDK returned empty or invalid response for {original_id}", "error")

            except Exception as e:
                import traceback
                error_str = str(e)

                # Check if it's a 405 error (endpoint not allowed)
                if "405" in error_str or "Not Allowed" in error_str:
                    self.log(f"Bulk endpoint not allowed, falling back to individual creation for {original_id}", "warning")

                    # Fall back to individual example creation
                    try:
                        # Convert SDK Attachment objects to (mime_type, data) tuples
                        attachment_tuples = {}
                        for att_name, attachment_obj in sdk_attachments.items():
                            attachment_tuples[att_name] = (attachment_obj.mime_type, attachment_obj.data)

                        new_id = self._create_example_individual_with_attachments(
                            dataset_id,
                            example_data,
                            attachment_tuples
                        )
                        if new_id:
                            id_mapping[original_id] = str(new_id)
                            self.log(f"Created example with attachments (fallback): {original_id} -> {new_id}", "success")
                    except Exception as fallback_error:
                        self.log(f"Fallback creation also failed for {original_id}: {fallback_error}", "error")
                        continue
                else:
                    self.log(f"Failed to create example {original_id} with attachments: {e}", "error")
                    self.log(f"Traceback: {traceback.format_exc()}", "error")
                    continue
            finally:
                # Clean up temp files for this example
                for path in temp_files_to_cleanup:
                    try:
                        if os.path.exists(path):
                            os.remove(path)
                    except Exception as e:
                        self.log(f"Failed to remove temp file {path}: {e}", "warning")

        return id_mapping

    def migrate_examples_streaming(
        self,
        source_dataset_id: str,
        dest_dataset_id: str,
        progress_callback=None,
        upsert: bool = True
    ) -> Dict[str, str]:
        """
        Migrate examples using streaming to avoid memory issues.

        Args:
            source_dataset_id: Source dataset ID
            dest_dataset_id: Destination dataset ID
            progress_callback: Optional callback for progress updates
            upsert: If True, update existing examples matched by ID when IDs are
                    preserved, otherwise by inputs hash. If False, always create
                    new examples.
        """
        if self.config.migration.dry_run:
            self.log("[DRY RUN] Would migrate examples")
            return {}

        id_mapping = {}
        batch = []
        batch_count = 0
        total_migrated = 0
        total_updated = 0
        total_unchanged = 0
        total_created = 0

        # If upserting, get existing examples from destination indexed by example key
        existing_examples = {}
        if upsert:
            self.log("Fetching existing examples from destination for upsert matching...")
            existing_examples = self.get_existing_examples(dest_dataset_id)
            if existing_examples:
                self.log(f"Found {len(existing_examples)} existing examples in destination", "info")

        for example in self.stream_examples(source_dataset_id):
            # Debug: log example data
            if self.config.migration.verbose:
                self.log(f"Example {example['id']} has outputs: {bool(example.get('outputs'))}", "info")
                if example.get("outputs"):
                    self.log(f"Outputs content: {example.get('outputs')}", "info")

            source_inputs = example.get("inputs", {})
            example_key = self._example_key(example) if upsert else None

            # Check if this example already exists in destination
            if upsert and example_key in existing_examples:
                existing = existing_examples[example_key]
                existing_id = existing.get("id")

                # Identical inputs, outputs and metadata: keep the mapping, skip the request. On a
                # re-run over a large workspace this is the difference between minutes and
                # days (one PATCH per existing example otherwise).
                if _example_unchanged(existing, example, compare_inputs=self._preserve_ids):
                    id_mapping[example["id"]] = existing_id
                    total_unchanged += 1
                    total_migrated += 1
                    if progress_callback:
                        progress_callback(total_migrated)
                    continue

                # Update the existing example
                try:
                    self.update_example(existing_id, {
                        "inputs": source_inputs,
                        "outputs": example.get("outputs", {}),
                        "metadata": example.get("metadata", {}),
                    })
                    id_mapping[example["id"]] = existing_id
                    total_updated += 1
                    total_migrated += 1
                    if self.config.migration.verbose:
                        self.log(f"Updated existing example: {example['id']} -> {existing_id}", "info")
                except Exception as e:
                    self.log(f"Failed to update example {existing_id}: {e}", "error")

                if progress_callback:
                    progress_callback(total_migrated)
                continue

            # Attachments are downloaded later, on the upload threads (only for new examples)
            attachment_urls = example.get("attachment_urls") or {}
            if attachment_urls:
                self.log(f"Found attachments in example {example['id']}: {list(attachment_urls.keys())}")

            # Prepare example for destination
            migrated_example = {
                "dataset_id": dest_dataset_id,
                "inputs": source_inputs,
                "outputs": example.get("outputs", {}),
                "metadata": example.get("metadata", {}),
                "created_at": example.get("created_at"),
                "split": ((example.get("metadata") or {}).get("dataset_split") or "base")
            }
            if self._preserve_ids:
                migrated_example["id"] = example["id"]

            batch.append((example["id"], migrated_example, attachment_urls))

            # Process batch when it reaches configured size
            if len(batch) >= self.config.migration.batch_size:
                batch_count += 1
                self.log(f"Processing batch {batch_count} ({len(batch)} new examples)")

                created = self._process_example_batch(dest_dataset_id, batch, id_mapping)
                total_created += created
                total_migrated += created

                if progress_callback:
                    progress_callback(total_migrated)

                batch.clear()

        # Process remaining examples
        if batch:
            created = self._process_example_batch(dest_dataset_id, batch, id_mapping)
            total_created += created
            total_migrated += created

            if progress_callback:
                progress_callback(total_migrated)

        self.log(
            f"Migration complete: {total_created} created, {total_updated} updated, "
            f"{total_unchanged} unchanged ({total_migrated} total)",
            "success",
        )
        return id_mapping

    def _process_example_batch(
        self,
        dest_dataset_id: str,
        batch: List[Tuple[str, Dict[str, Any], Dict[str, Any]]],
        id_mapping: Dict[str, str]
    ) -> int:
        """
        Process a batch of examples for creation.

        Examples without attachments go through the bulk endpoint. Examples with
        attachments need one SDK request each, so they are downloaded and
        uploaded on the shared attachment threads.

        Args:
            batch: (source_id, example_payload, source attachment_urls) tuples

        Returns:
            Number of examples successfully created
        """
        plain = [entry for entry in batch if not entry[2]]
        with_attachments = [entry for entry in batch if entry[2]]
        created_count = 0

        if plain:
            payloads = [ex[1] for ex in plain]
            responses = self.dest.post_batch(
                "/examples/bulk",
                payloads,
                batch_size=self.config.migration.batch_size
            )

            # Update ID mappings
            for i, (original_id, _, _) in enumerate(plain):
                if i < len(responses) and responses[i] and isinstance(responses[i], dict):
                    new_id = responses[i].get("id")
                    if new_id:
                        id_mapping[original_id] = new_id
                        created_count += 1

        if with_attachments:
            self.log(
                f"Using LangSmith SDK for {len(with_attachments)} example(s) with attachments"
            )
            executor = self._attachment_executor()
            futures = [
                executor.submit(self._migrate_attachment_example, dest_dataset_id, entry)
                for entry in with_attachments
            ]
            for future in futures:
                try:
                    example_mapping = future.result()
                except Exception as e:
                    self.log(f"SDK upload failed: {e}", "error")
                    continue
                id_mapping.update(example_mapping)
                created_count += len(example_mapping)

        return created_count

    def _migrate_attachment_example(
        self,
        dest_dataset_id: str,
        entry: Tuple[str, Dict[str, Any], Dict[str, Any]],
    ) -> Dict[str, str]:
        """Download one example's attachments and create it on the destination.

        Runs on an attachment thread. Temp files are removed even when the
        upload fails before create_examples_with_attachments cleans them up.
        """
        original_id, example_data, attachment_urls = entry
        downloaded = self.download_attachments(attachment_urls)
        if downloaded:
            self.log(f"Successfully downloaded {len(downloaded)} attachment(s)", "success")
        else:
            self.log("No attachments were downloaded", "warning")
        try:
            return self.create_examples_with_attachments(
                dest_dataset_id, [(original_id, example_data, downloaded)]
            )
        finally:
            for _mime_type, temp_path, _filename in downloaded.values():
                try:
                    if os.path.exists(temp_path):
                        os.remove(temp_path)
                except OSError as e:
                    self.log(f"Failed to remove temp file {temp_path}: {e}", "warning")

    def migrate_dataset(
        self,
        dataset_id: str,
        include_examples: bool = True
    ) -> Tuple[str, Dict[str, str]]:
        """
        Migrate a single dataset.

        Returns:
            Tuple of (new_dataset_id, example_id_mapping)
        """
        # Get dataset details
        dataset = self.get_dataset(dataset_id)

        # Check if already exists
        existing_id = self.find_existing_dataset(dataset["name"], dataset["id"])

        if existing_id:
            if self.config.migration.skip_existing:
                self.log(f"Dataset '{dataset['name']}' already exists, skipping", "warning")
                return existing_id, {}
            else:
                self.log(f"Dataset '{dataset['name']}' exists, updating...", "info")
                self.update_dataset(existing_id, dataset)
                new_dataset_id = existing_id
        else:
            # Create dataset
            new_dataset_id = self.create_dataset(dataset)
            self.log(f"Created dataset: {dataset['name']} -> {new_dataset_id}", "success")

        # Migrate examples if requested
        example_mapping = {}
        if include_examples:
            example_mapping = self.migrate_examples_streaming(dataset_id, new_dataset_id)

        return new_dataset_id, example_mapping
