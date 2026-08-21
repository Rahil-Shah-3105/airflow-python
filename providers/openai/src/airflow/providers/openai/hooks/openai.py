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

import time
from enum import Enum
from functools import cached_property
from typing import TYPE_CHECKING, Any, BinaryIO, Literal

from deprecated import deprecated
from openai import OpenAI
from openai.auth import (
    azure_managed_identity_token_provider,
    gcp_id_token_provider,
    k8s_service_account_token_provider,
)

if TYPE_CHECKING:
    from openai.auth import SubjectTokenProvider, WorkloadIdentity
    from openai.types import (
        FileDeleted,
        FileObject,
        VectorStore,
        VectorStoreDeleted,
    )
    from openai.types.batch import Batch
    from openai.types.beta import Assistant, AssistantDeleted, Thread, ThreadDeleted
    from openai.types.beta.threads import Message, Run
    from openai.types.chat import (
        ChatCompletionAssistantMessageParam,
        ChatCompletionFunctionMessageParam,
        ChatCompletionMessage,
        ChatCompletionSystemMessageParam,
        ChatCompletionToolMessageParam,
        ChatCompletionUserMessageParam,
    )
    from openai.types.conversations import Conversation, ConversationDeletedResource
    from openai.types.responses import Response
    from openai.types.vector_stores import VectorStoreFile, VectorStoreFileBatch, VectorStoreFileDeleted
from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.module_loading import import_string
from airflow.providers.common.compat.sdk import BaseHook
from airflow.providers.openai.exceptions import OpenAIBatchJobException, OpenAIBatchTimeout
import logging
logger = logging.getLogger(__name__)

#: The OpenAI Assistants API (``beta.assistants``/``beta.threads``) is deprecated by OpenAI. The hook
#: methods wrapping it warn and point at the Responses and Conversations APIs (``create_response`` /
#: ``create_conversation``); the removal date is stated once, in the reason string below.
_ASSISTANTS_DEPRECATION_REASON = (
    "The OpenAI Assistants API is deprecated and will be removed by OpenAI on 2026-08-26. "
    "Use the Responses API (create_response) and Conversations API (create_conversation) instead. "
    "See https://platform.openai.com/docs/guides/migrate-to-responses."
)


class BatchStatus(str, Enum):
    """Enum for the status of a batch."""

    VALIDATING = "validating"
    FAILED = "failed"
    IN_PROGRESS = "in_progress"
    FINALIZING = "finalizing"
    COMPLETED = "completed"
    EXPIRED = "expired"
    CANCELLING = "cancelling"
    CANCELLED = "cancelled"

    def __str__(self) -> str:
        logger.debug(">>> Entering __str__()")
        logger.debug("<<< Exiting __str__()")
        return str(self.value)

    @classmethod
    def is_in_progress(cls, status: str) -> bool:
        """Check if the batch status is in progress."""
        logger.debug(">>> Entering is_in_progress(status=%s)", status)
        logger.debug("<<< Exiting is_in_progress(status=%s)", status)
        return status in (cls.VALIDATING, cls.IN_PROGRESS, cls.FINALIZING)


class OpenAIHook(BaseHook):
    """
    Use OpenAI SDK to interact with OpenAI APIs.

    .. seealso:: https://platform.openai.com/docs/introduction/overview

    :param conn_id: :ref:`OpenAI connection id <howto/connection:openai>`
    """

    conn_name_attr = "conn_id"
    default_conn_name = "openai_default"
    conn_type = "openai"
    hook_name = "OpenAI"

    def __init__(self, conn_id: str = default_conn_name, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        logger.debug(">>> Entering __init__(conn_id=%s)", conn_id)
        logger.debug("<<< Exiting __init__(conn_id=%s)", conn_id)
        self.conn_id = conn_id
        logger.debug("__init__(self=%s,conn_id=%s): self.conn_id → %s", self, conn_id, self.conn_id)

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom field behaviour."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": ["schema", "port", "login"],
            "relabeling": {"password": "API Key"},
            "placeholders": {},
        }
        logger.debug("<<< Exiting get_ui_field_behaviour()")

    def test_connection(self) -> tuple[bool, str]:
        logger.debug(">>> Entering test_connection()")
        try:
            self.conn.models.list()
            return True, "Connection established!"
        except Exception as e:
            logger.error("Exception in test_connection(): %s", str(e), exc_info=True)
            logger.debug("<<< Exiting test_connection()")
            return False, str(e)

    @cached_property
    def conn(self) -> OpenAI:
        """Return an OpenAI connection object."""
        logger.debug(">>> Entering conn()")
        logger.debug("<<< Exiting conn()")
        return self.get_conn()

    def get_conn(self) -> OpenAI:
        """
        Return an OpenAI connection object.

        The authentication mechanism is selected with the ``auth_type`` key in the connection
        ``extra`` (default ``"api_key"``):

        * ``"api_key"`` -- use the API key from the connection password (or ``openai_client_kwargs``).
        * ``"workload_identity"`` -- exchange a short-lived identity token for API access using the
          OpenAI client's workload identity support. See :meth:`_build_workload_identity`.
        """
        logger.debug(">>> Entering get_conn()")
        logger.debug("get_conn(): api_key → <redacted>")
        logger.debug("get_conn(self=%s): api_key → %s", self, api_key)
        conn = self.get_connection(self.conn_id)
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        logger.debug("get_conn(): conn → %s", conn)
        extras = conn.extra_dejson
        logger.debug("get_conn(self=%s): extras → %s", self, extras)
        openai_client_kwargs = extras.get("openai_client_kwargs", {})
        logger.debug("get_conn(self=%s): openai_client_kwargs → %s", self, openai_client_kwargs)
        logger.debug("get_conn(): openai_client_kwargs → %s", openai_client_kwargs)
        base_url = openai_client_kwargs.pop("base_url", None) or conn.host or None
        logger.debug("get_conn(self=%s): base_url → %s", self, base_url)
        # Pop api_key for every path so it is never forwarded alongside ``workload_identity``
        # (the OpenAI client rejects both being set at once).
        api_key = openai_client_kwargs.pop("api_key", None)
        auth_type = extras.get("auth_type", "api_key")

        logger.debug("get_conn(): auth_type → %s", auth_type)
        if auth_type == "api_key":
            logger.debug("get_conn(self=%s): workload_identity → %s", self, workload_identity)
            return OpenAI(api_key=api_key or conn.password, base_url=base_url, **openai_client_kwargs)

        if auth_type == "workload_identity":
            logger.debug("<<< Exiting get_conn()")
            return OpenAI(
                workload_identity=self._build_workload_identity(extras),
                base_url=base_url,
                **openai_client_kwargs,
            )

        raise ValueError(
            f"Unsupported auth_type {auth_type!r} for OpenAI connection {self.conn_id!r}; "
            "expected 'api_key' or 'workload_identity'."
        )

    def _build_workload_identity(self, extras: dict[str, Any]) -> WorkloadIdentity:
        """
        Build the OpenAI ``workload_identity`` config from the connection ``extra``.

        Returns the ``workload_identity`` mapping (``identity_provider_id``, ``service_account_id``,
        ``provider``, and optional ``refresh_buffer_seconds``) for the token source selected by
        ``workload_identity_provider``. Raises ``ValueError`` when a required key is missing or the
        source is unknown. See :ref:`howto/connection:openai` for the full key reference.
        """
        logger.debug(">>> Entering _build_workload_identity(extras=%s)", extras)
        for key in ("identity_provider_id", "service_account_id"):
            if key not in extras:
                raise ValueError(
                    f"Missing required {key!r} for workload_identity auth on OpenAI connection "
                    f"{self.conn_id!r}."
                )

        provider_name = extras.get("workload_identity_provider")
        logger.debug("_build_workload_identity(extras=%s): provider_name → %s", extras, provider_name)
        logger.debug("_build_workload_identity(extras=%s): kwargs → %s", extras, kwargs)
        provider: SubjectTokenProvider
        if provider_name == "kubernetes":
            kwargs = {key: extras[key] for key in ("token_file_path",) if key in extras}
            logger.debug("_build_workload_identity(self=%s,extras=%s): kwargs → %s", self, extras, kwargs)
            provider = k8s_service_account_token_provider(**kwargs)
            logger.debug("_build_workload_identity(self=%s,extras=%s): provider → %s", self, extras, provider)
        elif provider_name == "azure":
            kwargs = {
                key: extras[key]
                for key in ("resource", "object_id", "client_id", "msi_res_id", "api_version")
                if key in extras
            }
            provider = azure_managed_identity_token_provider(**kwargs)
        elif provider_name == "gcp":
            kwargs = {key: extras[key] for key in ("audience",) if key in extras}
            provider = gcp_id_token_provider(**kwargs)
        elif provider_name == "custom":
            if "token_provider" not in extras:
                raise ValueError(
                    f"Missing required 'token_provider' for custom workload_identity auth on OpenAI "
                    f"connection {self.conn_id!r}."
                )
            provider = {
                "token_type": extras.get("token_type", "jwt"),
                "get_token": import_string(extras["token_provider"]),
            }
        else:
            raise ValueError(
                f"Unsupported workload_identity_provider {provider_name!r} for OpenAI connection "
                f"{self.conn_id!r}; expected one of 'kubernetes', 'azure', 'gcp', 'custom'."
            )

        workload_identity: WorkloadIdentity = {
            "identity_provider_id": extras["identity_provider_id"],
            "service_account_id": extras["service_account_id"],
            "provider": provider,
        }
        if "refresh_buffer_seconds" in extras:
            workload_identity["refresh_buffer_seconds"] = extras["refresh_buffer_seconds"]
        logger.debug("<<< Exiting _build_workload_identity(extras=%s)", extras)
        return workload_identity

    def create_chat_completion(
        self,
        messages: list[
            ChatCompletionSystemMessageParam
            | ChatCompletionUserMessageParam
            | ChatCompletionAssistantMessageParam
            | ChatCompletionToolMessageParam
            | ChatCompletionFunctionMessageParam
        ],
        model: str = "gpt-4o-mini",
        **kwargs: Any,
    ) -> list[ChatCompletionMessage]:
        """
        Create a model response for the given chat conversation and returns a list of chat completions.

        :param messages: A list of messages comprising the conversation so far
        :param model: ID of the model to use
        """
        response = self.conn.chat.completions.create(model=model, messages=messages, **kwargs)
        return response.choices

    def create_response(self, input: Any, model: str = "gpt-4o-mini", **kwargs: Any) -> Response:
        """
        Create a model response using the Responses API.

        :param input: Text, image, or file input(s) to the model.
        :param model: ID of the model to use.
        """
        logger.debug(">>> Entering create_response(input=%s,model=%s)", input, model)
        logger.debug("<<< Exiting create_response(input=%s,model=%s)", input, model)
        return self.conn.responses.create(model=model, input=input, **kwargs)

    def get_response(self, response_id: str, **kwargs: Any) -> Response:
        """
        Retrieve a previously created model response.

        :param response_id: The ID of the response to retrieve.
        """
        logger.debug(">>> Entering get_response(response_id=%s)", response_id)
        logger.debug("<<< Exiting get_response(response_id=%s)", response_id)
        return self.conn.responses.retrieve(response_id, **kwargs)

    def delete_response(self, response_id: str) -> None:
        """
        Delete a model response.

        :param response_id: The ID of the response to delete.
        """
        logger.debug(">>> Entering delete_response(response_id=%s)", response_id)
        self.conn.responses.delete(response_id)
        logger.debug("<<< Exiting delete_response(response_id=%s)", response_id)

    def cancel_response(self, response_id: str) -> Response:
        """
        Cancel an in-progress response created with ``background=True``.

        :param response_id: The ID of the response to cancel.
        """
        logger.debug(">>> Entering cancel_response(response_id=%s)", response_id)
        logger.debug("<<< Exiting cancel_response(response_id=%s)", response_id)
        return self.conn.responses.cancel(response_id)

    def create_conversation(self, **kwargs: Any) -> Conversation:
        """Create a conversation that can be reused across responses to persist state."""
        logger.debug(">>> Entering create_conversation()")
        logger.debug("<<< Exiting create_conversation()")
        return self.conn.conversations.create(**kwargs)

    def get_conversation(self, conversation_id: str) -> Conversation:
        """
        Retrieve a conversation.

        :param conversation_id: The ID of the conversation to retrieve.
        """
        logger.debug(">>> Entering get_conversation(conversation_id=%s)", conversation_id)
        logger.debug("<<< Exiting get_conversation(conversation_id=%s)", conversation_id)
        return self.conn.conversations.retrieve(conversation_id)

    def update_conversation(self, conversation_id: str, metadata: dict[str, str]) -> Conversation:
        """
        Update a conversation's metadata.

        :param conversation_id: The ID of the conversation to update.
        :param metadata: Set of key-value pairs to attach to the conversation.
        """
        logger.debug(">>> Entering update_conversation(conversation_id=%s,metadata=%s)", conversation_id, metadata)
        logger.debug("<<< Exiting update_conversation(conversation_id=%s,metadata=%s)", conversation_id, metadata)
        return self.conn.conversations.update(conversation_id, metadata=metadata)

    def delete_conversation(self, conversation_id: str) -> ConversationDeletedResource:
        """
        Delete a conversation.

        :param conversation_id: The ID of the conversation to delete.
        """
        logger.debug(">>> Entering delete_conversation(conversation_id=%s)", conversation_id)
        logger.debug("<<< Exiting delete_conversation(conversation_id=%s)", conversation_id)
        return self.conn.conversations.delete(conversation_id)

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def create_assistant(self, model: str = "gpt-4o-mini", **kwargs: Any) -> Assistant:
        """
        Create an OpenAI assistant using the given model.

        :param model: The OpenAI model for the assistant to use.
        """
        logger.debug(">>> Entering create_assistant(model=%s)", model)
        assistant = self.conn.beta.assistants.create(model=model, **kwargs)
        logger.debug("create_assistant(self=%s,model=%s): assistant → %s", self, model, assistant)
        logger.debug("create_assistant(model=%s): assistant → %s", model, assistant)
        logger.debug("<<< Exiting create_assistant(model=%s)", model)
        return assistant

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def get_assistant(self, assistant_id: str) -> Assistant:
        """
        Get an OpenAI assistant.

        :param assistant_id: The ID of the assistant to retrieve.
        """
        logger.debug(">>> Entering get_assistant(assistant_id=%s)", assistant_id)
        assistant = self.conn.beta.assistants.retrieve(assistant_id=assistant_id)
        logger.debug("get_assistant(self=%s,assistant_id=%s): assistant → %s", self, assistant_id, assistant)
        logger.debug("get_assistant(assistant_id=%s): assistant → %s", assistant_id, assistant)
        logger.debug("<<< Exiting get_assistant(assistant_id=%s)", assistant_id)
        return assistant

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def get_assistants(self, **kwargs: Any) -> list[Assistant]:
        """Get a list of Assistant objects."""
        logger.debug(">>> Entering get_assistants()")
        assistants = self.conn.beta.assistants.list(**kwargs)
        logger.debug("get_assistants(self=%s): assistants → %s", self, assistants)
        logger.debug("get_assistants(): assistants → %s", assistants)
        logger.debug("<<< Exiting get_assistants()")
        return assistants.data

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def modify_assistant(self, assistant_id: str, **kwargs: Any) -> Assistant:
        """
        Modify an existing Assistant object.

        :param assistant_id: The ID of the assistant to be modified.
        """
        logger.debug(">>> Entering modify_assistant(assistant_id=%s)", assistant_id)
        assistant = self.conn.beta.assistants.update(assistant_id=assistant_id, **kwargs)
        logger.debug("modify_assistant(self=%s,assistant_id=%s): assistant → %s", self, assistant_id, assistant)
        logger.debug("modify_assistant(assistant_id=%s): assistant → %s", assistant_id, assistant)
        logger.debug("<<< Exiting modify_assistant(assistant_id=%s)", assistant_id)
        return assistant

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def delete_assistant(self, assistant_id: str) -> AssistantDeleted:
        """
        Delete an OpenAI Assistant for a given ID.

        :param assistant_id: The ID of the assistant to delete.
        """
        logger.debug(">>> Entering delete_assistant(assistant_id=%s)", assistant_id)
        response = self.conn.beta.assistants.delete(assistant_id=assistant_id)
        logger.debug("delete_assistant(self=%s,assistant_id=%s): response → %s", self, assistant_id, response)
        logger.debug("delete_assistant(assistant_id=%s): response → %s", assistant_id, response)
        logger.debug("<<< Exiting delete_assistant(assistant_id=%s)", assistant_id)
        return response

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def create_thread(self, **kwargs: Any) -> Thread:
        """Create an OpenAI thread."""
        logger.debug(">>> Entering create_thread()")
        thread = self.conn.beta.threads.create(**kwargs)
        logger.debug("create_thread(self=%s): thread → %s", self, thread)
        logger.debug("create_thread(): thread → %s", thread)
        logger.debug("<<< Exiting create_thread()")
        return thread

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def modify_thread(self, thread_id: str, metadata: dict[str, Any]) -> Thread:
        """
        Modify an existing Thread object.

        :param thread_id: The ID of the thread to modify. Only the metadata can be modified.
        :param metadata: Set of 16 key-value pairs that can be attached to an object.
        """
        logger.debug(">>> Entering modify_thread(thread_id=%s,metadata=%s)", thread_id, metadata)
        thread = self.conn.beta.threads.update(thread_id=thread_id, metadata=metadata)
        logger.debug("modify_thread(self=%s,thread_id=%s,metadata=%s): thread → %s", self, thread_id, metadata, thread)
        logger.debug("modify_thread(thread_id=%s,metadata=%s): thread → %s", thread_id, metadata, thread)
        logger.debug("<<< Exiting modify_thread(thread_id=%s,metadata=%s)", thread_id, metadata)
        return thread

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def delete_thread(self, thread_id: str) -> ThreadDeleted:
        """
        Delete an OpenAI thread for a given thread_id.

        :param thread_id: The ID of the thread to delete.
        """
        logger.debug(">>> Entering delete_thread(thread_id=%s)", thread_id)
        response = self.conn.beta.threads.delete(thread_id=thread_id)
        logger.debug("delete_thread(self=%s,thread_id=%s): response → %s", self, thread_id, response)
        logger.debug("delete_thread(thread_id=%s): response → %s", thread_id, response)
        logger.debug("<<< Exiting delete_thread(thread_id=%s)", thread_id)
        return response

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def create_message(
        self, thread_id: str, role: Literal["user", "assistant"], content: str, **kwargs: Any
    ) -> Message:
        """
        Create a message for a given Thread.

        :param thread_id: The ID of the thread to create a message for.
        :param role: The role of the entity that is creating the message. Allowed values include: 'user', 'assistant'.
        :param content: The content of the message.
        """
        thread_message = self.conn.beta.threads.messages.create(
            thread_id=thread_id, role=role, content=content, **kwargs
        )
        return thread_message

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def get_messages(self, thread_id: str, **kwargs: Any) -> list[Message]:
        """
        Return a list of messages for a given Thread.

        :param thread_id: The ID of the thread the messages belong to.
        """
        logger.debug(">>> Entering get_messages(thread_id=%s)", thread_id)
        messages = self.conn.beta.threads.messages.list(thread_id=thread_id, **kwargs)
        logger.debug("get_messages(self=%s,thread_id=%s): messages → %s", self, thread_id, messages)
        logger.debug("get_messages(thread_id=%s): messages → %s", thread_id, messages)
        logger.debug("<<< Exiting get_messages(thread_id=%s)", thread_id)
        return messages.data

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def modify_message(self, thread_id: str, message_id, **kwargs: Any) -> Message:
        """
        Modify an existing message for a given Thread.

        :param thread_id: The ID of the thread to which this message belongs.
        :param message_id: The ID of the message to modify.
        """
        logger.debug(">>> Entering modify_message(thread_id=%s,message_id=%s)", thread_id, message_id)
        thread_message = self.conn.beta.threads.messages.update(
            thread_id=thread_id, message_id=message_id, **kwargs
        )
        logger.debug("<<< Exiting modify_message(thread_id=%s,message_id=%s)", thread_id, message_id)
        return thread_message

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def create_run(self, thread_id: str, assistant_id: str, **kwargs: Any) -> Run:
        """
        Create a run for a given thread and assistant.

        :param thread_id: The ID of the thread to run.
        :param assistant_id: The ID of the assistant to use to execute this run.
        """
        logger.debug(">>> Entering create_run(thread_id=%s,assistant_id=%s)", thread_id, assistant_id)
        run = self.conn.beta.threads.runs.create(thread_id=thread_id, assistant_id=assistant_id, **kwargs)
        logger.debug("create_run(self=%s,thread_id=%s,assistant_id=%s): run → %s", self, thread_id, assistant_id, run)
        logger.debug("create_run(thread_id=%s,assistant_id=%s): run → %s", thread_id, assistant_id, run)
        logger.debug("<<< Exiting create_run(thread_id=%s,assistant_id=%s)", thread_id, assistant_id)
        return run

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def create_run_and_poll(self, thread_id: str, assistant_id: str, **kwargs: Any) -> Run:
        """
        Create a run for a given thread and assistant and then polls until completion.

        :param thread_id: The ID of the thread to run.
        :param assistant_id: The ID of the assistant to use to execute this run.
        :return: An OpenAI Run object
        """
        logger.debug(">>> Entering create_run_and_poll(thread_id=%s,assistant_id=%s)", thread_id, assistant_id)
        run = self.conn.beta.threads.runs.create_and_poll(
            thread_id=thread_id, assistant_id=assistant_id, **kwargs
        )
        logger.debug("<<< Exiting create_run_and_poll(thread_id=%s,assistant_id=%s)", thread_id, assistant_id)
        return run

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def get_run(self, thread_id: str, run_id: str) -> Run:
        """
        Retrieve a run for a given thread and run.

        :param thread_id: The ID of the thread that was run.
        :param run_id: The ID of the run to retrieve.
        """
        logger.debug(">>> Entering get_run(thread_id=%s,run_id=%s)", thread_id, run_id)
        run = self.conn.beta.threads.runs.retrieve(thread_id=thread_id, run_id=run_id)
        logger.debug("get_run(self=%s,thread_id=%s,run_id=%s): run → %s", self, thread_id, run_id, run)
        logger.debug("get_run(thread_id=%s,run_id=%s): run → %s", thread_id, run_id, run)
        logger.debug("<<< Exiting get_run(thread_id=%s,run_id=%s)", thread_id, run_id)
        return run

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def get_runs(self, thread_id: str, **kwargs: Any) -> list[Run]:
        """
        Return a list of runs belonging to a thread.

        :param thread_id: The ID of the thread the run belongs to.
        """
        logger.debug(">>> Entering get_runs(thread_id=%s)", thread_id)
        runs = self.conn.beta.threads.runs.list(thread_id=thread_id, **kwargs)
        logger.debug("get_runs(self=%s,thread_id=%s): runs → %s", self, thread_id, runs)
        logger.debug("get_runs(thread_id=%s): runs → %s", thread_id, runs)
        logger.debug("<<< Exiting get_runs(thread_id=%s)", thread_id)
        return runs.data

    @deprecated(reason=_ASSISTANTS_DEPRECATION_REASON, category=AirflowProviderDeprecationWarning)
    def modify_run(self, thread_id: str, run_id: str, **kwargs: Any) -> Run:
        """
        Modify a run on a given thread.

        :param thread_id: The ID of the thread that was run.
        :param run_id: The ID of the run to modify.
        """
        logger.debug(">>> Entering modify_run(thread_id=%s,run_id=%s)", thread_id, run_id)
        run = self.conn.beta.threads.runs.update(thread_id=thread_id, run_id=run_id, **kwargs)
        logger.debug("modify_run(self=%s,thread_id=%s,run_id=%s): run → %s", self, thread_id, run_id, run)
        logger.debug("modify_run(thread_id=%s,run_id=%s): run → %s", thread_id, run_id, run)
        logger.debug("<<< Exiting modify_run(thread_id=%s,run_id=%s)", thread_id, run_id)
        return run

    def create_embeddings(
        self,
        text: str | list[str] | list[int] | list[list[int]],
        model: str = "text-embedding-3-small",
        **kwargs: Any,
    ) -> list[float]:
        """
        Generate embeddings for the given text using the given model.

        :param text: The text to generate embeddings for.
        :param model: The model to use for generating embeddings.
        """
        response = self.conn.embeddings.create(model=model, input=text, **kwargs)
        embeddings: list[float] = response.data[0].embedding
        return embeddings

    def upload_file(self, file: str, purpose: Literal["fine-tune", "assistants", "batch"]) -> FileObject:
        """
        Upload a file that can be used across various endpoints. The size of all the files uploaded by one organization can be up to 100 GB.

        :param file: The File object (not file name) to be uploaded.
        :param purpose: The intended purpose of the uploaded file. Use "fine-tune" for
            Fine-tuning, "assistants" for Assistants and Messages, and "batch" for Batch API.
        """
        logger.debug(">>> Entering upload_file(file=%s,purpose=%s)", file, purpose)
        logger.debug("upload_file(file=%s,purpose=%s): file_object → %s", file, purpose, file_object)
        logger.debug("upload_file(self=%s,file=%s,purpose=%s): file_object → %s", self, file, purpose, file_object)
        with open(file, "rb") as file_stream:
            file_object = self.conn.files.create(file=file_stream, purpose=purpose)
            logger.error("Exception in upload_file(file=%s,purpose=%s)", file, purpose, exc_info=True)
        logger.debug("<<< Exiting upload_file(file=%s,purpose=%s)", file, purpose)
        return file_object

    def get_file(self, file_id: str) -> FileObject:
        """
        Return information about a specific file.

        :param file_id: The ID of the file to use for this request.
        """
        logger.debug(">>> Entering get_file(file_id=%s)", file_id)
        file = self.conn.files.retrieve(file_id=file_id)
        logger.debug("get_file(self=%s,file_id=%s): file → %s", self, file_id, file)
        logger.debug("get_file(file_id=%s): file → %s", file_id, file)
        logger.debug("<<< Exiting get_file(file_id=%s)", file_id)
        return file

    def get_files(self) -> list[FileObject]:
        """Return a list of files that belong to the user's organization."""
        logger.debug(">>> Entering get_files()")
        files = self.conn.files.list()
        logger.debug("get_files(self=%s): files → %s", self, files)
        logger.debug("get_files(): files → %s", files)
        logger.debug("<<< Exiting get_files()")
        return files.data

    def delete_file(self, file_id: str) -> FileDeleted:
        """
        Delete a file.

        :param file_id: The ID of the file to be deleted.
        """
        logger.debug(">>> Entering delete_file(file_id=%s)", file_id)
        response = self.conn.files.delete(file_id=file_id)
        logger.debug("delete_file(self=%s,file_id=%s): response → %s", self, file_id, response)
        logger.debug("delete_file(file_id=%s): response → %s", file_id, response)
        logger.debug("<<< Exiting delete_file(file_id=%s)", file_id)
        return response

    def create_vector_store(self, **kwargs: Any) -> VectorStore:
        """Create a vector store."""
        logger.debug(">>> Entering create_vector_store()")
        vector_store = self.conn.vector_stores.create(**kwargs)
        logger.debug("create_vector_store(self=%s): vector_store → %s", self, vector_store)
        logger.debug("create_vector_store(): vector_store → %s", vector_store)
        logger.debug("<<< Exiting create_vector_store()")
        return vector_store

    def get_vector_stores(self, **kwargs: Any) -> list[VectorStore]:
        """Return a list of vector stores."""
        logger.debug(">>> Entering get_vector_stores()")
        vector_stores = self.conn.vector_stores.list(**kwargs)
        logger.debug("get_vector_stores(self=%s): vector_stores → %s", self, vector_stores)
        logger.debug("get_vector_stores(): vector_stores → %s", vector_stores)
        logger.debug("<<< Exiting get_vector_stores()")
        return vector_stores.data

    def get_vector_store(self, vector_store_id: str) -> VectorStore:
        """
        Retrieve a vector store.

        :param vector_store_id: The ID of the vector store to retrieve.
        """
        logger.debug(">>> Entering get_vector_store(vector_store_id=%s)", vector_store_id)
        vector_store = self.conn.vector_stores.retrieve(vector_store_id=vector_store_id)
        logger.debug("get_vector_store(self=%s,vector_store_id=%s): vector_store → %s", self, vector_store_id, vector_store)
        logger.debug("get_vector_store(vector_store_id=%s): vector_store → %s", vector_store_id, vector_store)
        logger.debug("<<< Exiting get_vector_store(vector_store_id=%s)", vector_store_id)
        return vector_store

    def modify_vector_store(self, vector_store_id: str, **kwargs: Any) -> VectorStore:
        """
        Modify a vector store.

        :param vector_store_id: The ID of the vector store to modify.
        """
        logger.debug(">>> Entering modify_vector_store(vector_store_id=%s)", vector_store_id)
        vector_store = self.conn.vector_stores.update(vector_store_id=vector_store_id, **kwargs)
        logger.debug("modify_vector_store(self=%s,vector_store_id=%s): vector_store → %s", self, vector_store_id, vector_store)
        logger.debug("modify_vector_store(vector_store_id=%s): vector_store → %s", vector_store_id, vector_store)
        logger.debug("<<< Exiting modify_vector_store(vector_store_id=%s)", vector_store_id)
        return vector_store

    def delete_vector_store(self, vector_store_id: str) -> VectorStoreDeleted:
        """
        Delete a vector store.

        :param vector_store_id: The ID of the vector store to delete.
        """
        logger.debug(">>> Entering delete_vector_store(vector_store_id=%s)", vector_store_id)
        response = self.conn.vector_stores.delete(vector_store_id=vector_store_id)
        logger.debug("delete_vector_store(self=%s,vector_store_id=%s): response → %s", self, vector_store_id, response)
        logger.debug("delete_vector_store(vector_store_id=%s): response → %s", vector_store_id, response)
        logger.debug("<<< Exiting delete_vector_store(vector_store_id=%s)", vector_store_id)
        return response

    def upload_files_to_vector_store(
        self, vector_store_id: str, files: list[BinaryIO]
    ) -> VectorStoreFileBatch:
        """
        Upload files to a vector store and poll until completion.

        :param vector_store_id: The ID of the vector store the files are to be uploaded
            to.
        :param files: A list of binary files to upload.
        """
        file_batch = self.conn.vector_stores.file_batches.upload_and_poll(
            vector_store_id=vector_store_id, files=files
        )
        return file_batch

    def get_vector_store_files(self, vector_store_id: str) -> list[VectorStoreFile]:
        """
        Return a list of vector store files.

        :param vector_store_id:
        """
        logger.debug(">>> Entering get_vector_store_files(vector_store_id=%s)", vector_store_id)
        vector_store_files = self.conn.vector_stores.files.list(vector_store_id=vector_store_id)
        logger.debug("get_vector_store_files(self=%s,vector_store_id=%s): vector_store_files → %s", self, vector_store_id, vector_store_files)
        logger.debug("get_vector_store_files(vector_store_id=%s): vector_store_files → %s", vector_store_id, vector_store_files)
        logger.debug("<<< Exiting get_vector_store_files(vector_store_id=%s)", vector_store_id)
        return vector_store_files.data

    def delete_vector_store_file(self, vector_store_id: str, file_id: str) -> VectorStoreFileDeleted:
        """
        Delete a vector store file. This will remove the file from the vector store but the file itself will not be deleted. To delete the file, use delete_file.

        :param vector_store_id: The ID of the vector store that the file belongs to.
        :param file_id: The ID of the file to delete.
        """
        logger.debug(">>> Entering delete_vector_store_file(vector_store_id=%s,file_id=%s)", vector_store_id, file_id)
        response = self.conn.vector_stores.files.delete(vector_store_id=vector_store_id, file_id=file_id)
        logger.debug("delete_vector_store_file(self=%s,vector_store_id=%s,file_id=%s): response → %s", self, vector_store_id, file_id, response)
        logger.debug("delete_vector_store_file(vector_store_id=%s,file_id=%s): response → %s", vector_store_id, file_id, response)
        logger.debug("<<< Exiting delete_vector_store_file(vector_store_id=%s,file_id=%s)", vector_store_id, file_id)
        return response

    def create_batch(
        self,
        file_id: str,
        endpoint: Literal["/v1/chat/completions", "/v1/embeddings", "/v1/completions"],
        metadata: dict[str, str] | None = None,
        completion_window: Literal["24h"] = "24h",
    ) -> Batch:
        """
        Create a batch for a given model and files.

        :param file_id: The ID of the file to be used for this batch.
        :param endpoint: The endpoint to use for this batch. Allowed values include:
            '/v1/chat/completions', '/v1/embeddings', '/v1/completions'.
        :param metadata: A set of key-value pairs that can be attached to an object.
        :param completion_window: The time window for the batch to complete. Default is 24 hours.
        """
        batch = self.conn.batches.create(
            input_file_id=file_id, endpoint=endpoint, metadata=metadata, completion_window=completion_window
        )
        return batch

    def get_batch(self, batch_id: str) -> Batch:
        """
        Get the status of a batch.

        :param batch_id: The ID of the batch to get the status of.
        """
        logger.debug(">>> Entering get_batch(batch_id=%s)", batch_id)
        batch = self.conn.batches.retrieve(batch_id=batch_id)
        logger.debug("get_batch(self=%s,batch_id=%s): batch → %s", self, batch_id, batch)
        logger.debug("get_batch(batch_id=%s): batch → %s", batch_id, batch)
        logger.debug("<<< Exiting get_batch(batch_id=%s)", batch_id)
        return batch

    def wait_for_batch(self, batch_id: str, wait_seconds: float = 3, timeout: float = 3600) -> None:
        """
        Poll a batch to check if it finishes.

        :param batch_id: Id of the Batch to wait for.
        :param wait_seconds: Optional. Number of seconds between checks.
        :param timeout: Optional. How many seconds wait for batch to be ready.
            Used only if not ran in deferred operator.
        """
        logger.debug(">>> Entering wait_for_batch(batch_id=%s,wait_seconds=%s,timeout=%s)", batch_id, wait_seconds, timeout)
        start = time.monotonic()
        logger.debug("wait_for_batch(self=%s,batch_id=%s,wait_seconds=%s,timeout=%s): start → %s", self, batch_id, wait_seconds, timeout, start)
        while True:
            if start + timeout < time.monotonic():
                self.cancel_batch(batch_id=batch_id)
                logger.debug("wait_for_batch(batch_id=%s,wait_seconds=%s,timeout=%s): batch → %s", batch_id, wait_seconds, timeout, batch)
                logger.debug("wait_for_batch(self=%s,batch_id=%s,wait_seconds=%s,timeout=%s): batch → %s", self, batch_id, wait_seconds, timeout, batch)
                raise OpenAIBatchTimeout(f"Timeout: OpenAI Batch {batch_id} is not ready after {timeout}s")
            batch = self.get_batch(batch_id=batch_id)

            if BatchStatus.is_in_progress(batch.status):
                time.sleep(wait_seconds)
                continue
            if batch.status == BatchStatus.COMPLETED:
                logger.debug("<<< Exiting wait_for_batch(batch_id=%s,wait_seconds=%s,timeout=%s)", batch_id, wait_seconds, timeout)
                return
            if batch.status == BatchStatus.FAILED:
                raise OpenAIBatchJobException(f"Batch failed - \n{batch_id}")
            if batch.status in (BatchStatus.CANCELLED, BatchStatus.CANCELLING):
                raise OpenAIBatchJobException(f"Batch failed - batch was cancelled:\n{batch_id}")
            if batch.status == BatchStatus.EXPIRED:
                raise OpenAIBatchJobException(
                    f"Batch failed - batch couldn't be completed within the hour time window :\n{batch_id}"
                )

            raise OpenAIBatchJobException(
                f"Batch failed - encountered unexpected status `{batch.status}` for batch_id `{batch_id}`"
            )

    def cancel_batch(self, batch_id: str) -> Batch:
        """
        Cancel a batch.

        :param batch_id: The ID of the batch to delete.
        """
        logger.debug(">>> Entering cancel_batch(batch_id=%s)", batch_id)
        batch = self.conn.batches.cancel(batch_id=batch_id)
        logger.debug("cancel_batch(batch_id=%s): batch → %s", batch_id, batch)
        logger.debug("<<< Exiting cancel_batch(batch_id=%s)", batch_id)
        return batch
