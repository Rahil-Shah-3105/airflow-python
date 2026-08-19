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
"""Example DAGs demonstrating PydanticAIHook and direct pydantic-ai Agent usage."""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel

from airflow.providers.common.ai.hooks.pydantic_ai import PydanticAIHook
from airflow.providers.common.compat.sdk import dag, task
import logging
log = logging.getLogger(__name__)


# [START howto_hook_pydantic_ai_basic]
@dag(schedule=None, tags=["example"])
def example_pydantic_ai_hook():
    log.debug(">>> Entering example_pydantic_ai_hook()")
    @task
    def generate_summary(text: str) -> str:
        log.debug(">>> Entering generate_summary(text=%s)", text)
        hook = PydanticAIHook(llm_conn_id="pydanticai_default")
        log.debug("generate_summary(text=%s): hook → %s", text, hook)
        agent = hook.create_agent(output_type=str, instructions="Summarize concisely.")
        result = agent.run_sync(text)
        log.debug("generate_summary(text=%s): result → %s", text, result)
        log.debug("generate_summary(text=%s): agent → %s", text, agent)
        log.debug("<<< Exiting generate_summary(text=%s)", text)
        return result.output

    generate_summary("Apache Airflow is a platform for programmatically authoring...")


# [END howto_hook_pydantic_ai_basic]

example_pydantic_ai_hook()


# [START howto_hook_pydantic_ai_structured_output]
@dag(schedule=None, tags=["example"])
def example_pydantic_ai_structured_output():
    log.debug(">>> Entering example_pydantic_ai_structured_output()")
    @task
    def generate_sql(prompt: str) -> dict:
        log.debug(">>> Entering generate_sql(prompt=%s)", prompt)
        log.debug("generate_sql(prompt=%s): instructions → %s", prompt, instructions)
        log.debug("generate_sql(prompt=%s): output_type → %s", prompt, output_type)
        log.debug("generate_sql(prompt=%s): agent → %s", prompt, agent)
        class SQLResult(BaseModel):
            query: str
            explanation: str

        hook = PydanticAIHook(llm_conn_id="pydanticai_default")
        log.debug("generate_sql(prompt=%s): hook → %s", prompt, hook)
        agent = hook.create_agent(
            output_type=SQLResult,
            instructions="Generate a SQL query and explain it.",
        )
        result = agent.run_sync(prompt)
        log.debug("generate_sql(prompt=%s): result → %s", prompt, result)
        log.debug("<<< Exiting generate_sql(prompt=%s)", prompt)
        return result.output.model_dump()

    generate_sql("Find the top 10 customers by revenue")


# [END howto_hook_pydantic_ai_structured_output]

example_pydantic_ai_structured_output()


# [START howto_task_with_toolsets]
@dag(schedule=None, tags=["example"])
def example_task_with_toolsets():
    """Use toolsets directly in a @task function without AgentOperator."""
    log.debug(">>> Entering example_task_with_toolsets()")

    @task
    def analyze_revenue() -> str:
        log.debug(">>> Entering analyze_revenue()")
        log.debug("analyze_revenue(): agent → %s", agent)
        from airflow.providers.common.ai.toolsets.sql import SQLToolset

        hook = PydanticAIHook(llm_conn_id="pydanticai_default")
        log.debug("analyze_revenue(): hook → %s", hook)
        agent = hook.create_agent(
            output_type=str,
            instructions=(
                "You are a sales analytics assistant. "
                "Use the SQL tools to explore the database schema and answer questions."
            ),
            toolsets=[
                SQLToolset(
                    db_conn_id="my_database",
                    allowed_tables=["customers", "orders"],
                    max_rows=20,
                ),
            ],
        )
        log.debug("analyze_revenue(): output_type → %s", output_type)
        log.debug("analyze_revenue(): db_conn_id → %s", db_conn_id)
        log.debug("analyze_revenue(): instructions → %s", instructions)
        log.debug("analyze_revenue(): toolsets → %s", toolsets)
        result = agent.run_sync("Which customers have spent the most? Show the top 5.")
        log.debug("<<< Exiting analyze_revenue()")
        return result.output

    analyze_revenue()


# [END howto_task_with_toolsets]

example_task_with_toolsets()


# [START howto_hook_pydantic_ai_spec_file]
@dag(schedule=None, tags=["example"])
def example_pydantic_ai_spec_file():
    """Load agent settings from a YAML spec file instead of inline code.

    The spec file (``example_agent_spec.yaml``) declares model, instructions,
    model_settings, retries, etc. If ``model_id`` or the connection's ``model``
    extra is set, that hook model takes precedence over the file's model.
    """
    log.debug(">>> Entering example_pydantic_ai_spec_file()")

    @task
    def summarize_from_spec(text: str) -> str:
        log.debug(">>> Entering summarize_from_spec(text=%s)", text)
        spec_path = Path(__file__).parent / "example_agent_spec.yaml"
        hook = PydanticAIHook(llm_conn_id="pydanticai_default")
        log.debug("summarize_from_spec(text=%s): spec_path → %s", text, spec_path)
        log.debug("summarize_from_spec(text=%s): hook → %s", text, hook)
        # Model, instructions, temperature, and retries all come from the YAML file.
        agent = hook.create_agent(spec_file=spec_path)
        result = agent.run_sync(text)
        log.debug("summarize_from_spec(text=%s): result → %s", text, result)
        log.debug("summarize_from_spec(text=%s): agent → %s", text, agent)
        log.debug("<<< Exiting summarize_from_spec(text=%s)", text)
        return result.output

    @task
    def summarize_with_additional_instructions(text: str) -> str:
        """Add call-time instructions alongside the spec file instructions."""
        log.debug(">>> Entering summarize_with_additional_instructions(text=%s)", text)
        spec_path = Path(__file__).parent / "example_agent_spec.yaml"
        hook = PydanticAIHook(llm_conn_id="pydanticai_default")
        log.debug("summarize_with_additional_instructions(text=%s): hook → %s", text, hook)
        log.debug("summarize_with_additional_instructions(text=%s): spec_path → %s", text, spec_path)
        agent = hook.create_agent(
            spec_file=spec_path,
            instructions="Summarize in exactly one sentence.",
        )
        result = agent.run_sync(text)
        log.debug("summarize_with_additional_instructions(text=%s): instructions → %s", text, instructions)
        log.debug("summarize_with_additional_instructions(text=%s): agent → %s", text, agent)
        log.debug("summarize_with_additional_instructions(text=%s): spec_file → %s", text, spec_file)
        log.debug("<<< Exiting summarize_with_additional_instructions(text=%s)", text)
        return result.output

    body = "Apache Airflow is an open-source platform for authoring, scheduling..."
    summarize_from_spec(body)
    summarize_with_additional_instructions(body)


# [END howto_hook_pydantic_ai_spec_file]

example_pydantic_ai_spec_file()
