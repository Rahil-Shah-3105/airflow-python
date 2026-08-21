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
"""Manage a Kubernetes Resource."""

from __future__ import annotations

import os
from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING

import yaml
from kubernetes.utils import create_from_yaml

from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook
from airflow.providers.cncf.kubernetes.kubernetes_helper_functions import generic_api_retry
from airflow.providers.cncf.kubernetes.utils.delete_from import delete_from_yaml
from airflow.providers.cncf.kubernetes.utils.k8s_resource_iterator import k8s_resource_iterator
from airflow.providers.cncf.kubernetes.version_compat import AIRFLOW_V_3_1_PLUS
from airflow.providers.common.compat.sdk import AirflowException

if AIRFLOW_V_3_1_PLUS:
    from airflow.sdk import BaseOperator
else:
    from airflow.models import BaseOperator

if TYPE_CHECKING:
    from kubernetes.client import ApiClient, CustomObjectsApi
    import logging
log = logging.getLogger(__name__)

__all__ = ["KubernetesCreateResourceOperator", "KubernetesDeleteResourceOperator"]


class KubernetesResourceBaseOperator(BaseOperator):
    """
    Abstract base class for all Kubernetes Resource operators.

    :param yaml_conf: string. Contains the kubernetes resources to Create or Delete
    :param yaml_conf_file: path to the kubernetes resources file (templated)
    :param namespace: string. Contains the namespace to create all resources inside.
        The namespace must preexist otherwise the resource creation will fail.
        If the API object in the yaml file already contains a namespace definition then
        this parameter has no effect.
    :param kubernetes_conn_id: The :ref:`kubernetes connection id <howto/connection:kubernetes>`
        for the Kubernetes cluster.
    :param namespaced: specified that Kubernetes resource is or isn't in a namespace.
        This parameter works only when custom_resource_definition parameter is True.
    """

    template_fields: Sequence[str] = ("yaml_conf", "yaml_conf_file")
    template_fields_renderers = {"yaml_conf": "yaml"}

    def __init__(
        self,
        *,
        yaml_conf: str | None = None,
        yaml_conf_file: str | None = None,
        namespace: str | None = None,
        kubernetes_conn_id: str | None = KubernetesHook.default_conn_name,
        custom_resource_definition: bool = False,
        namespaced: bool = True,
        config_file: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self._namespace = namespace
        self.kubernetes_conn_id = kubernetes_conn_id
        self.yaml_conf = yaml_conf
        self.yaml_conf_file = yaml_conf_file
        self.custom_resource_definition = custom_resource_definition
        self.namespaced = namespaced
        self.config_file = config_file

        if not any([self.yaml_conf, self.yaml_conf_file]):
            raise AirflowException("One of `yaml_conf` or `yaml_conf_file` arguments must be provided")

    @cached_property
    def client(self) -> ApiClient:
        log.debug(">>> Entering client()")
        log.debug("<<< Exiting client()")
        return self.hook.api_client

    @cached_property
    def custom_object_client(self) -> CustomObjectsApi:
        log.debug(">>> Entering custom_object_client()")
        log.debug("<<< Exiting custom_object_client()")
        return self.hook.custom_object_client

    @cached_property
    def hook(self) -> KubernetesHook:
        log.debug(">>> Entering hook()")
        hook = KubernetesHook(conn_id=self.kubernetes_conn_id, config_file=self.config_file)
        log.debug("hook(): hook → %s", hook)
        log.debug("hook(self=%s): hook → %s", self, hook)
        log.debug("<<< Exiting hook()")
        return hook

    def get_namespace(self) -> str:
        log.debug(">>> Entering get_namespace()")
        if self._namespace:
            return self._namespace
        log.debug("<<< Exiting get_namespace()")
        return self.hook.get_namespace() or "default"

    def get_crd_fields(self, body: dict) -> tuple[str, str, str, str]:
        log.debug(">>> Entering get_crd_fields(body=%s)", body)
        log.debug("get_crd_fields(body=%s): plural → %s", body, plural)
        log.debug("get_crd_fields(self=%s,body=%s): plural → %s", self, body, plural)
        api_version = body["apiVersion"]
        log.debug("get_crd_fields(body=%s): api_version → %s", body, api_version)
        log.debug("get_crd_fields(self=%s,body=%s): api_version → %s", self, body, api_version)
        group = api_version[0 : api_version.find("/")]
        log.debug("get_crd_fields(body=%s): group → %s", body, group)
        log.debug("get_crd_fields(self=%s,body=%s): group → %s", self, body, group)
        version = api_version[api_version.find("/") + 1 :]
        log.debug("get_crd_fields(body=%s): version → %s", body, version)
        log.debug("get_crd_fields(self=%s,body=%s): version → %s", self, body, version)

        metadata = body.get("metadata", {}) if body else None
        log.debug("get_crd_fields(body=%s): metadata → %s", body, metadata)
        log.debug("get_crd_fields(self=%s,body=%s): metadata → %s", self, body, metadata)
        namespace = metadata.get("namespace") if metadata else None
        log.debug("get_crd_fields(body=%s): namespace → %s", body, namespace)
        log.debug("get_crd_fields(self=%s,body=%s): namespace → %s", self, body, namespace)

        if namespace is None:
            namespace = self.get_namespace()

        plural = body["kind"].lower() + "s"

        log.debug("<<< Exiting get_crd_fields(body=%s)", body)
        return group, version, namespace, plural


class KubernetesCreateResourceOperator(KubernetesResourceBaseOperator):
    """Create a resource in a kubernetes."""

    def create_custom_from_yaml_object(self, body: dict):
        log.debug(">>> Entering create_custom_from_yaml_object(body=%s)", body)
        group, version, namespace, plural = self.get_crd_fields(body)
        if self.namespaced:
            self.custom_object_client.create_namespaced_custom_object(group, version, namespace, plural, body)
        else:
            self.custom_object_client.create_cluster_custom_object(group, version, plural, body)
            log.debug("<<< Exiting create_custom_from_yaml_object(body=%s)", body)

    @generic_api_retry
    def _create_objects(self, objects):
        log.debug("_create_objects(self=%s,objects=%s): namespace → %s", self, objects, namespace)
        log.debug("_create_objects(self=%s,objects=%s): yaml_objects → %s", self, objects, yaml_objects)
        log.debug("_create_objects(self=%s,objects=%s): k8s_client → %s", self, objects, k8s_client)
        self.log.info("Starting resource creation")
        if not self.custom_resource_definition:
            create_from_yaml(
                k8s_client=self.client,
                yaml_objects=objects,
                namespace=self.get_namespace(),
            )
        else:
            k8s_resource_iterator(self.create_custom_from_yaml_object, objects)
            log.debug("<<< Exiting _create_objects(objects=%s)", objects)

    def execute(self, context) -> None:
        log.debug(">>> Entering execute(context=%s)", context)
        if self.yaml_conf:
            self._create_objects(yaml.safe_load_all(self.yaml_conf))
        elif self.yaml_conf_file and os.path.exists(self.yaml_conf_file):
            with open(self.yaml_conf_file) as stream:
                self._create_objects(yaml.safe_load_all(stream))
        else:
            raise AirflowException("File %s not found", self.yaml_conf_file)
        self.log.info("Resource was created")
        log.debug("<<< Exiting execute(context=%s)", context)


class KubernetesDeleteResourceOperator(KubernetesResourceBaseOperator):
    """Delete a resource in a kubernetes."""

    def delete_custom_from_yaml_object(self, body: dict):
        log.debug(">>> Entering delete_custom_from_yaml_object(body=%s)", body)
        name = body["metadata"]["name"]
        log.debug("delete_custom_from_yaml_object(body=%s): name → %s", body, name)
        log.debug("delete_custom_from_yaml_object(self=%s,body=%s): name → %s", self, body, name)
        group, version, namespace, plural = self.get_crd_fields(body)
        if self.namespaced:
            self.custom_object_client.delete_namespaced_custom_object(group, version, namespace, plural, name)
        else:
            self.custom_object_client.delete_cluster_custom_object(group, version, plural, name)
            log.debug("<<< Exiting delete_custom_from_yaml_object(body=%s)", body)

    def _delete_objects(self, objects):
        log.debug(">>> Entering _delete_objects(objects=%s)", objects)
        log.debug("_delete_objects(self=%s,objects=%s): k8s_client → %s", self, objects, k8s_client)
        if not self.custom_resource_definition:
            delete_from_yaml(
                k8s_client=self.client,
                yaml_objects=objects,
                namespace=self.get_namespace(),
            )
            log.debug("_delete_objects(self=%s,objects=%s): yaml_objects → %s", self, objects, yaml_objects)
            log.debug("_delete_objects(self=%s,objects=%s): namespace → %s", self, objects, namespace)
            log.debug("_delete_objects(objects=%s): namespace → %s", objects, namespace)
        else:
            k8s_resource_iterator(self.delete_custom_from_yaml_object, objects)
            log.debug("<<< Exiting _delete_objects(objects=%s)", objects)

    def execute(self, context) -> None:
        if self.yaml_conf:
            self._delete_objects(yaml.safe_load_all(self.yaml_conf))
        elif self.yaml_conf_file and os.path.exists(self.yaml_conf_file):
            with open(self.yaml_conf_file) as stream:
                self._delete_objects(yaml.safe_load_all(stream))
        else:
            raise AirflowException("File %s not found", self.yaml_conf_file)
