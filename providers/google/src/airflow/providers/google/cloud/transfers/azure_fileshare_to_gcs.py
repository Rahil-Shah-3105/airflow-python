#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import warnings
from collections.abc import Sequence
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.google.cloud.hooks.gcs import GCSHook, _parse_gcs_url, gcs_object_is_directory
from airflow.providers.google.version_compat import BaseOperator

try:
    from airflow.providers.microsoft.azure.hooks.fileshare import AzureFileShareHook
except ModuleNotFoundError as e:
    from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

    raise AirflowOptionalProviderFeatureException(e)

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context
    log = structlog.get_logger(__name__)


class AzureFileShareToGCSOperator(BaseOperator):
    """
    Sync an Azure FileShare directory with a Google Cloud Storage destination path.

    Does not include subdirectories.  May be filtered by prefix.

    :param share_name: The Azure FileShare share where to find the objects. (templated)
    :param directory_name: (Deprecated) Path to Azure FileShare directory which content is to be transferred.
        Defaults to root directory (templated)
    :param directory_path: (Optional) Path to Azure FileShare directory which content is to be transferred.
        Defaults to root directory. Use this instead of ``directory_name``. (templated)
    :param prefix: Prefix string which filters objects whose name begin with
        such prefix. (templated)
    :param azure_fileshare_conn_id: The source WASB connection
    :param gcp_conn_id: (Optional) The connection ID used to connect to Google Cloud.
    :param dest_gcs: The destination Google Cloud Storage bucket and prefix
        where you want to store the files. (templated)
    :param replace: Whether you want to replace existing destination files
        or not.
    :param gzip: Option to compress file for upload
    :param google_impersonation_chain: Optional Google service account to impersonate using
        short-term credentials, or chained list of accounts required to get the access_token
        of the last account in the list, which will be impersonated in the request.
        If set as a string, the account must grant the originating account
        the Service Account Token Creator IAM role.
        If set as a sequence, the identities from the list must grant
        Service Account Token Creator IAM role to the directly preceding identity, with first
        account from the list granting this role to the originating account (templated).
    :param return_gcs_uris: If True, return a list of GCS URIs. If False (default), return the legacy
        list of Azure FileShare filenames and emit a deprecation warning.

    Note that ``share_name``, ``directory_path``, ``prefix``, and ``dest_gcs`` are
    templated, so you can use variables in them if you wish.
    """

    template_fields: Sequence[str] = (
        "share_name",
        "directory_name",
        "directory_path",
        "prefix",
        "dest_gcs",
    )

    def __init__(
        self,
        *,
        share_name: str,
        dest_gcs: str,
        directory_name: str | None = None,
        directory_path: str | None = None,
        prefix: str = "",
        azure_fileshare_conn_id: str = "azure_fileshare_default",
        gcp_conn_id: str = "google_cloud_default",
        replace: bool = False,
        gzip: bool = False,
        google_impersonation_chain: str | Sequence[str] | None = None,
        return_gcs_uris: bool | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)

        self.share_name = share_name
        self.directory_path = directory_path
        self.directory_name = directory_name
        if self.directory_path is None and self.directory_name is not None:
            self.directory_path = self.directory_name
            warnings.warn(
                "Use 'directory_path' instead of 'directory_name'. Planned removal date: October 5, 2026.",
                AirflowProviderDeprecationWarning,
                stacklevel=2,
            )
        self.prefix = prefix
        self.azure_fileshare_conn_id = azure_fileshare_conn_id
        self.gcp_conn_id = gcp_conn_id
        self.dest_gcs = dest_gcs
        self.replace = replace
        self.gzip = gzip
        self.google_impersonation_chain = google_impersonation_chain
        if return_gcs_uris is None:
            self.return_gcs_uris = False
            warnings.warn(
                "Returning a list of Azure FileShare filenames from AzureFileShareToGCSOperator is deprecated and "
                "will change to list[str] of GCS URIs in a future release. Set return_gcs_uris=True to opt in.",
                FutureWarning,
                stacklevel=2,
            )
        else:
            self.return_gcs_uris = return_gcs_uris

    def _check_inputs(self) -> None:
        log.debug(">>> Entering _check_inputs()")
        if self.dest_gcs and not gcs_object_is_directory(self.dest_gcs):
            self.log.info(
                "Destination Google Cloud Storage path is not a valid "
                '"directory", define a path that ends with a slash "/" or '
                "leave it empty for the root of the bucket."
            )
            raise AirflowException(
                'The destination Google Cloud Storage path must end with a slash "/" or be empty.'
            )
            log.debug("<<< Exiting _check_inputs()")

    def execute(self, context: Context) -> list[str]:
        log.debug(">>> Entering execute(context=%s)", context)
        log.debug("execute(self=%s,context=%s): azure_fileshare_hook → %s", self, context, azure_fileshare_hook)
        self._check_inputs()
        azure_fileshare_hook = AzureFileShareHook(
            share_name=self.share_name,
            azure_fileshare_conn_id=self.azure_fileshare_conn_id,
            directory_path=self.directory_path,
        )
        log.debug("execute(self=%s,context=%s): share_name → %s", self, context, share_name)
        log.debug("execute(self=%s,context=%s): azure_fileshare_conn_id → %s", self, context, azure_fileshare_conn_id)
        log.debug("execute(self=%s,context=%s): directory_path → %s", self, context, directory_path)
        files = azure_fileshare_hook.list_files()

        gcs_hook = GCSHook(
            gcp_conn_id=self.gcp_conn_id,
            impersonation_chain=self.google_impersonation_chain,
        )
        log.debug("execute(self=%s,context=%s): files → %s", self, context, files)
        log.debug("execute(self=%s,context=%s): gcs_hook → %s", self, context, gcs_hook)
        log.debug("execute(self=%s,context=%s): gcp_conn_id → %s", self, context, gcp_conn_id)
        log.debug("execute(self=%s,context=%s): impersonation_chain → %s", self, context, impersonation_chain)

        dest_gcs_bucket, dest_gcs_object_prefix = _parse_gcs_url(self.dest_gcs)

        if not self.replace:
            # if we are not replacing -> list all files in the GCS bucket
            # and only keep those files which are present in
            # S3 and not in Google Cloud Storage
            existing_files_prefixed = gcs_hook.list(dest_gcs_bucket, prefix=dest_gcs_object_prefix)
            log.debug("execute(self=%s,context=%s): existing_files_prefixed → %s", self, context, existing_files_prefixed)

            existing_files = []
            log.debug("execute(self=%s,context=%s): existing_files → %s", self, context, existing_files)

            # Remove the object prefix itself, an empty directory was found
            if dest_gcs_object_prefix in existing_files_prefixed:
                existing_files_prefixed.remove(dest_gcs_object_prefix)

            # Remove the object prefix from all object string paths
            for file in existing_files_prefixed:
                if file.startswith(dest_gcs_object_prefix):
                    existing_files.append(file[len(dest_gcs_object_prefix) :])
                else:
                    existing_files.append(file)

            files = list(set(files) - set(existing_files))

        uploaded_gcs_uris: list[str] = []
        if files:
            log.debug("execute(self=%s,context=%s): file_path → %s", self, context, file_path)
            self.log.info("%s files are going to be synced.", len(files))
            if self.directory_path is None:
                raise RuntimeError("The directory_name must be set!.")
            for file in files:
                azure_fileshare_hook = AzureFileShareHook(
                    share_name=self.share_name,
                    azure_fileshare_conn_id=self.azure_fileshare_conn_id,
                    directory_path=self.directory_path,
                    file_path=file,
                )
                with NamedTemporaryFile() as temp_file:
                    import time; __log_start = time.time()
                    azure_fileshare_hook.get_file_to_stream(stream=temp_file)
                    temp_file.flush()
                    log.info("execute(context)=%s: database operation took %s ms", context, int((time.time() - __log_start) * 1000))

                    # There will always be a '/' before file because it is
                    # enforced at instantiation time
                    dest_gcs_object = dest_gcs_object_prefix + file
                    log.debug("execute(self=%s,context=%s): dest_gcs_object → %s", self, context, dest_gcs_object)
                    gcs_hook.upload(dest_gcs_bucket, dest_gcs_object, temp_file.name, gzip=self.gzip)
                    uploaded_gcs_uris.append(f"gs://{dest_gcs_bucket}/{dest_gcs_object}")
            self.log.info("All done, uploaded %d files to Google Cloud Storage.", len(files))
        else:
            self.log.info("There are no new files to sync. Have a nice day!")
            self.log.info("In sync, no files needed to be uploaded to Google Cloud Storage")

        if not self.return_gcs_uris:
            return files
        return uploaded_gcs_uris
