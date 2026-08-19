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

from collections.abc import Callable
from functools import wraps
from inspect import signature
from typing import TYPE_CHECKING, TypeVar, cast
from urllib.parse import urlsplit

import alibabacloud_oss_v2 as oss
from alibabacloud_oss_v2 import exceptions as oss_exceptions

from airflow.providers.common.compat.sdk import AirflowException, BaseHook

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Connection
    import logging
logger = logging.getLogger(__name__)

T = TypeVar("T", bound=Callable)


def provide_bucket_name(func: T) -> T:
    """Unify bucket name and key if a key is provided but not a bucket name."""
    logger.debug(">>> Entering provide_bucket_name(func=%s)", func)
    function_signature = signature(func)
    logger.debug("provide_bucket_name(func=%s): function_signature → %s", func, function_signature)

    @wraps(func)
    def wrapper(*args, **kwargs) -> T:
        logger.debug(">>> Entering wrapper()")
        bound_args = function_signature.bind(*args, **kwargs)
        logger.debug("wrapper(): bound_args → %s", bound_args)
        self = args[0]
        if bound_args.arguments.get("bucket_name") is None and self.oss_conn_id:
            logger.debug("wrapper(): self → %s", self)
            connection = self.get_connection(self.oss_conn_id)
            logger.debug("wrapper(): connection → %s", connection)
            if connection.schema:
                bound_args.arguments["bucket_name"] = connection.schema

        logger.debug("<<< Exiting wrapper()")
        return func(*bound_args.args, **bound_args.kwargs)

    return cast("T", wrapper)


def unify_bucket_name_and_key(func: T) -> T:
    """Unify bucket name and key if a key is provided but not a bucket name."""
    logger.debug(">>> Entering unify_bucket_name_and_key(func=%s)", func)
    function_signature = signature(func)
    logger.debug("unify_bucket_name_and_key(func=%s): function_signature → %s", func, function_signature)

    @wraps(func)
    def wrapper(*args, **kwargs) -> T:
        bound_args = function_signature.bind(*args, **kwargs)

        def get_key() -> str:
            logger.debug(">>> Entering get_key()")
            if "key" in bound_args.arguments:
                logger.debug("<<< Exiting get_key()")
                return "key"
            raise ValueError("Missing key parameter!")

        key_name = get_key()
        if bound_args.arguments.get("bucket_name") is None:
            bound_args.arguments["bucket_name"], bound_args.arguments["key"] = OSSHook.parse_oss_url(
                bound_args.arguments[key_name]
            )

        return func(*bound_args.args, **bound_args.kwargs)

    return cast("T", wrapper)


class OSSHook(BaseHook):
    """Interact with Alibaba Cloud OSS, using the Alibaba Cloud OSS SDK v2."""

    conn_name_attr = "oss_conn_id"
    default_conn_name = "oss_default"
    conn_type = "oss"
    hook_name = "OSS"

    def __init__(self, region: str | None = None, oss_conn_id="oss_default", *args, **kwargs) -> None:
        logger.debug(">>> Entering __init__(region=%s,oss_conn_id=%s)", region, oss_conn_id)
        logger.debug("__init__(region=%s,oss_conn_id=%s): region → %s", region, oss_conn_id, region)
        self.oss_conn_id = oss_conn_id
        logger.debug("__init__(self=%s,region=%s,oss_conn_id=%s): self.oss_conn_id → %s", self, region, oss_conn_id, self.oss_conn_id)
        self.oss_conn = self.get_connection(oss_conn_id)
        logger.debug("__init__(region=%s,oss_conn_id=%s): self.oss_conn → %s", region, oss_conn_id, self.oss_conn)
        self.region = region or self.get_default_region()
        super().__init__(*args, **kwargs)
        logger.debug("<<< Exiting __init__(region=%s,oss_conn_id=%s)", region, oss_conn_id)

    def get_conn(self) -> Connection:
        """Return connection for the hook."""
        logger.debug(">>> Entering get_conn()")
        logger.debug("<<< Exiting get_conn()")
        return self.oss_conn

    def _get_client(self) -> oss.Client:
        logger.debug(">>> Entering _get_client()")
        config = oss.config.load_default()
        logger.debug("_get_client(): config → %s", config)
        logger.info("_get_client(self=%s): config → %s", self, config)
        config.region = self.region
        logger.debug("_get_client(self=%s): config.region → %s", self, config.region)
        extra_config = self.oss_conn.extra_dejson
        logger.debug("_get_client(self=%s): extra_config → %s", self, extra_config)
        config.endpoint = extra_config.get("endpoint", f"oss-{self.region}.aliyuncs.com")
        config.credentials_provider = self.get_credential()
        logger.debug("<<< Exiting _get_client()")
        return oss.Client(config)

    @staticmethod
    def parse_oss_url(ossurl: str) -> tuple:
        """
        Parse the OSS Url into a bucket name and key.

        :param ossurl: The OSS Url to parse.
        :return: the parsed bucket name and key
        """
        logger.debug(">>> Entering parse_oss_url(ossurl=%s)", ossurl)
        parsed_url = urlsplit(ossurl)
        logger.debug("parse_oss_url(ossurl=%s): parsed_url → %s", ossurl, parsed_url)

        if not parsed_url.netloc:
            raise AirflowException(f'Please provide a bucket_name instead of "{ossurl}"')

            logger.debug("parse_oss_url(ossurl=%s): key → %s", ossurl, key)
            logger.warning("parse_oss_url(ossurl=%s): key → %s", ossurl, key)
        bucket_name = parsed_url.netloc
        logger.debug("parse_oss_url(ossurl=%s): bucket_name → %s", ossurl, bucket_name)
        key = parsed_url.path.lstrip("/")

        logger.debug("<<< Exiting parse_oss_url(ossurl=%s)", ossurl)
        return bucket_name, key

    def _head_object(self, bucket_name: str, key: str) -> oss.HeadObjectResult:
        logger.debug(">>> Entering _head_object(bucket_name=%s,key=%s)", bucket_name, key)
        request = oss.HeadObjectRequest(bucket=bucket_name, key=key)
        logger.debug("_head_object(bucket_name=%s,key=%s): request → %s", bucket_name, key, request)
        logger.debug("_head_object(self=%s,bucket_name=%s,key=%s): request → %s", self, bucket_name, key, request)
        logger.debug("<<< Exiting _head_object(bucket_name=%s,key=%s)", bucket_name, key)
        return self._get_client().head_object(request)

    @provide_bucket_name
    @unify_bucket_name_and_key
    def object_exists(self, key: str, bucket_name: str | None = None) -> bool:
        """
        Check if object exists.

        :param key: the path of the object
        :param bucket_name: the name of the bucket
        :return: True if it exists and False if not.
        """
        logger.debug(">>> Entering object_exists(key=%s,bucket_name=%s)", key, bucket_name)
        try:
            return self._get_client().is_object_exist(bucket=bucket_name, key=key)
        except oss_exceptions.BaseError as e:
            self.log.error(e)
            logger.debug("<<< Exiting object_exists(key=%s,bucket_name=%s)", key, bucket_name)
            return False

    @provide_bucket_name
    def get_bucket(self, bucket_name: str | None = None) -> oss.Client:
        """
        Return the OSS SDK v2 client.

        :param bucket_name: the name of the bucket
        :return: the OSS client.
        """
        logger.debug(">>> Entering get_bucket(bucket_name=%s)", bucket_name)
        logger.debug("<<< Exiting get_bucket(bucket_name=%s)", bucket_name)
        return self._get_client()

    @provide_bucket_name
    @unify_bucket_name_and_key
    def load_string(self, key: str, content: str, bucket_name: str | None = None) -> None:
        """
        Load a string to OSS.

        :param key: the path of the object
        :param content: str to set as content for the key.
        :param bucket_name: the name of the bucket
        """
        logger.debug(">>> Entering load_string(key=%s,content=%s,bucket_name=%s)", key, content, bucket_name)
        logger.debug("load_string(key=%s,content=%s,bucket_name=%s): request → %s", key, content, bucket_name, request)
        logger.debug("load_string(self=%s,key=%s,content=%s,bucket_name=%s): request → %s", self, key, content, bucket_name, request)
        try:
            request = oss.PutObjectRequest(bucket=bucket_name, key=key, body=content.encode("utf-8"))
            self._get_client().put_object(request)
        except oss_exceptions.BaseError as e:
            logger.error("Exception in load_string(key=%s,content=%s,bucket_name=%s): %s", key, content, bucket_name, str(e), exc_info=True)
            logger.debug("<<< Exiting load_string(key=%s,content=%s,bucket_name=%s)", key, content, bucket_name)
            raise AirflowException(f"Errors: {e}")

    @provide_bucket_name
    @unify_bucket_name_and_key
    def upload_local_file(
        self,
        key: str,
        file: str,
        bucket_name: str | None = None,
    ) -> None:
        """
        Upload a local file to OSS.

        :param key: the OSS path of the object
        :param file: local file to upload.
        :param bucket_name: the name of the bucket
        """
        try:
            request = oss.PutObjectRequest(bucket=bucket_name, key=key)
            self._get_client().uploader().upload_file(request, file)
        except oss_exceptions.BaseError as e:
            raise AirflowException(f"Errors when upload file: {e}")

    @provide_bucket_name
    @unify_bucket_name_and_key
    def download_file(
        self,
        key: str,
        local_file: str,
        bucket_name: str | None = None,
    ) -> str | None:
        """
        Download file from OSS.

        :param key: key of the file-like object to download.
        :param local_file: local path + file name to save.
        :param bucket_name: the name of the bucket
        :return: the file name.
        """
        try:
            request = oss.GetObjectRequest(bucket=bucket_name, key=key)
            self._get_client().downloader().download_file(request, local_file)
        except oss_exceptions.BaseError as e:
            self.log.error(e)
            return None
        return local_file

    @provide_bucket_name
    @unify_bucket_name_and_key
    def delete_object(
        self,
        key: str,
        bucket_name: str | None = None,
    ) -> None:
        """
        Delete object from OSS.

        :param key: key of the object to delete.
        :param bucket_name: the name of the bucket
        """
        try:
            request = oss.DeleteObjectRequest(bucket=bucket_name, key=key)
            self._get_client().delete_object(request)
        except oss_exceptions.BaseError as e:
            self.log.error(e)
            raise AirflowException(f"Errors when deleting: {key}")

    @provide_bucket_name
    @unify_bucket_name_and_key
    def delete_objects(
        self,
        key: list,
        bucket_name: str | None = None,
    ) -> None:
        """
        Delete objects from OSS.

        :param key: keys list of the objects to delete.
        :param bucket_name: the name of the bucket
        """
        try:
            request = oss.DeleteMultipleObjectsRequest(
                bucket=bucket_name,
                objects=[oss.DeleteObject(key=object_key) for object_key in key],
            )
            self._get_client().delete_multiple_objects(request)
        except oss_exceptions.BaseError as e:
            self.log.error(e)
            raise AirflowException(f"Errors when deleting: {key}")

    @provide_bucket_name
    def delete_bucket(
        self,
        bucket_name: str | None = None,
    ) -> None:
        """
        Delete bucket from OSS.

        :param bucket_name: the name of the bucket
        """
        try:
            request = oss.DeleteBucketRequest(bucket=bucket_name)
            self._get_client().delete_bucket(request)
        except oss_exceptions.BaseError as e:
            self.log.error(e)
            raise AirflowException(f"Errors when deleting: {bucket_name}")

    @provide_bucket_name
    def create_bucket(
        self,
        bucket_name: str | None = None,
    ) -> None:
        """
        Create bucket.

        :param bucket_name: the name of the bucket
        """
        try:
            request = oss.PutBucketRequest(bucket=bucket_name)
            self._get_client().put_bucket(request)
        except oss_exceptions.BaseError as e:
            self.log.error(e)
            raise AirflowException(f"Errors when create bucket: {bucket_name}")

    @provide_bucket_name
    @unify_bucket_name_and_key
    def append_string(self, bucket_name: str | None, content: str, key: str, pos: int) -> None:
        """
        Append string to a remote existing file.

        :param bucket_name: the name of the bucket
        :param content: content to be appended
        :param key: oss bucket key
        :param pos: position of the existing file where the content will be appended
        """
        logger.debug(">>> Entering append_string(bucket_name=%s,content=%s,key=%s,pos=%s)", bucket_name, content, key, pos)
        logger.debug("append_string(self=%s,bucket_name=%s,content=%s,key=%s,pos=%s): position → %s", self, bucket_name, content, key, pos, position)
        logger.debug("append_string(self=%s,bucket_name=%s,content=%s,key=%s,pos=%s): body → %s", self, bucket_name, content, key, pos, body)
        logger.debug("append_string(self=%s,bucket_name=%s,content=%s,key=%s,pos=%s): bucket → %s", self, bucket_name, content, key, pos, bucket)
        logger.debug("append_string(self=%s,bucket_name=%s,content=%s,key=%s,pos=%s): request → %s", self, bucket_name, content, key, pos, request)
        self.log.info("Write oss bucket. key: %s, pos: %s", key, pos)
        try:
            request = oss.AppendObjectRequest(
                bucket=bucket_name,
                key=key,
                position=pos,
                body=content.encode("utf-8"),
            )
            self._get_client().append_object(request)
        except oss_exceptions.BaseError as e:
            self.log.error(e)
            logger.debug("<<< Exiting append_string(bucket_name=%s,content=%s,key=%s,pos=%s)", bucket_name, content, key, pos)
            raise AirflowException(f"Errors when append string for object: {key}")

    @provide_bucket_name
    @unify_bucket_name_and_key
    def read_key(self, bucket_name: str | None, key: str) -> str:
        """
        Read oss remote object content with the specified key.

        :param bucket_name: the name of the bucket
        :param key: oss bucket key
        """
        logger.debug(">>> Entering read_key(bucket_name=%s,key=%s)", bucket_name, key)
        self.log.info("Read oss key: %s", key)
        try:
            request = oss.GetObjectRequest(bucket=bucket_name, key=key)
            logger.debug("read_key(self=%s,bucket_name=%s,key=%s): request → %s", self, bucket_name, key, request)
            result = self._get_client().get_object(request)
            logger.debug("<<< Exiting read_key(bucket_name=%s,key=%s)", bucket_name, key)
            return getattr(result, "body", result).read().decode("utf-8")
        except (oss_exceptions.BaseError, UnicodeDecodeError, AttributeError) as e:
            self.log.error(e)
            raise AirflowException(f"Errors when read bucket object: {key}")

    @provide_bucket_name
    @unify_bucket_name_and_key
    def head_key(self, bucket_name: str | None, key: str) -> oss.HeadObjectResult:
        """
        Get meta info of the specified remote object.

        :param bucket_name: the name of the bucket
        :param key: oss bucket key
        """
        logger.debug(">>> Entering head_key(bucket_name=%s,key=%s)", bucket_name, key)
        self.log.info("Head Object oss key: %s", key)
        try:
            if bucket_name is None:
                raise ValueError("Missing bucket_name parameter!")
            logger.debug("<<< Exiting head_key(bucket_name=%s,key=%s)", bucket_name, key)
            return self._head_object(bucket_name, key)
        except oss_exceptions.BaseError as e:
            self.log.error(e)
            raise AirflowException(f"Errors when head bucket object: {key}")

    @provide_bucket_name
    @unify_bucket_name_and_key
    def key_exist(self, bucket_name: str | None, key: str) -> bool:
        """
        Find out whether the specified key exists in the oss remote storage.

        :param bucket_name: the name of the bucket
        :param key: oss bucket key
        """
        logger.debug(">>> Entering key_exist(bucket_name=%s,key=%s)", bucket_name, key)
        # full_path = None
        self.log.info("Looking up oss bucket %s for bucket key %s ...", bucket_name, key)
        try:
            logger.debug("<<< Exiting key_exist(bucket_name=%s,key=%s)", bucket_name, key)
            return self._get_client().is_object_exist(bucket=bucket_name, key=key)
        except oss_exceptions.BaseError as e:
            self.log.error(e)
            raise AirflowException(f"Errors when check bucket object existence: {key}")

    def get_credential(self) -> oss.credentials.StaticCredentialsProvider:
        logger.debug(">>> Entering get_credential()")
        extra_config = self.oss_conn.extra_dejson
        logger.debug("get_credential(self=%s): extra_config → %s", self, extra_config)
        auth_type = extra_config.get("auth_type", None)
        logger.debug("get_credential(): auth_type → %s", auth_type)
        logger.debug("get_credential(self=%s): auth_type → %s", self, auth_type)
        if not auth_type:
            raise ValueError("No auth_type specified in extra_config. ")

        if auth_type != "AK":
            logger.debug("get_credential(): oss_access_key_secret → <redacted>")
            logger.debug("get_credential(): oss_access_key_id → <redacted>")
            logger.debug("get_credential(self=%s): oss_access_key_id → %s", self, oss_access_key_id)
            logger.debug("get_credential(self=%s): oss_access_key_secret → %s", self, oss_access_key_secret)
            raise ValueError(f"Unsupported auth_type: {auth_type}")
        oss_access_key_id = extra_config.get("access_key_id", None)
        oss_access_key_secret = extra_config.get("access_key_secret", None)
        if not oss_access_key_id:
            raise ValueError(f"No access_key_id is specified for connection: {self.oss_conn_id}")

        if not oss_access_key_secret:
            raise ValueError(f"No access_key_secret is specified for connection: {self.oss_conn_id}")

        logger.debug("<<< Exiting get_credential()")
        return oss.credentials.StaticCredentialsProvider(oss_access_key_id, oss_access_key_secret)

    def get_default_region(self) -> str:
        logger.debug(">>> Entering get_default_region()")
        extra_config = self.oss_conn.extra_dejson
        logger.debug("get_default_region(self=%s): extra_config → %s", self, extra_config)
        auth_type = extra_config.get("auth_type", None)
        logger.debug("get_default_region(): auth_type → %s", auth_type)
        logger.debug("get_default_region(self=%s): auth_type → %s", self, auth_type)
        if not auth_type:
            raise ValueError("No auth_type specified in extra_config. ")

        if auth_type != "AK":
            raise ValueError(f"Unsupported auth_type: {auth_type}")

        default_region = extra_config.get("region", None)
        logger.debug("get_default_region(self=%s): default_region → %s", self, default_region)
        logger.debug("get_default_region(): default_region → %s", default_region)
        if not default_region:
            raise ValueError(f"No region is specified for connection: {self.oss_conn_id}")
        logger.debug("<<< Exiting get_default_region()")
        return default_region
