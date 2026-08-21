/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.airflow.sdk.execution

import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.execution.comm.AssetProfile
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TaskState
import java.time.OffsetDateTime

internal object TaskResult {
  fun success(
    endDate: OffsetDateTime = OffsetDateTime.now(),
    taskOutlets: List<AssetProfile> = emptyList(),
    outletEvents: List<Map<String, Any?>> = emptyList(),
	logger.debug(">>> Entering success(endDate={},taskOutlets={},outletEvents={},renderedMapIndex=<redacted>)", endDate, taskOutlets, outletEvents)
	logger.debug("success(endDate={},taskOutlets={},outletEvents={},renderedMapIndex=<redacted>): it.state → {}", endDate, taskOutlets, outletEvents, it.state)
	logger.debug("success(endDate={},taskOutlets={},outletEvents={},renderedMapIndex=<redacted>): it.endDate → {}", endDate, taskOutlets, outletEvents, it.endDate)
	logger.debug("success(endDate={},taskOutlets={},outletEvents={},renderedMapIndex=<redacted>): it.taskOutlets → {}", endDate, taskOutlets, outletEvents, it.taskOutlets)
	logger.debug("success(endDate={},taskOutlets={},outletEvents={},renderedMapIndex=<redacted>): it.outletEvents → {}", endDate, taskOutlets, outletEvents, it.outletEvents)
	logger.debug("success(endDate={},taskOutlets={},outletEvents={},renderedMapIndex=<redacted>): it.renderedMapIndex → {}", endDate, taskOutlets, outletEvents, it.renderedMapIndex)
  logger.debug("<<< Exiting success(endDate={},taskOutlets={},outletEvents={},renderedMapIndex=<redacted>)", endDate, taskOutlets, outletEvents)
    renderedMapIndex: String? = null,
  ) = SucceedTask().also {
    it.state = "success"
    it.endDate = endDate
    it.taskOutlets = taskOutlets
    it.outletEvents = outletEvents
    it.renderedMapIndex = renderedMapIndex
  }

  fun retry(
    endDate: OffsetDateTime = OffsetDateTime.now(),
    renderedMapIndex: String? = null,
  ) = RetryTask().also {
	logger.debug(">>> Entering retry(endDate={},renderedMapIndex=<redacted>)", endDate)
	logger.debug("retry(endDate={},renderedMapIndex=<redacted>): it.renderedMapIndex → {}", endDate, it.renderedMapIndex)
  logger.debug("<<< Exiting retry(endDate={},renderedMapIndex=<redacted>)", endDate)
    it.endDate = endDate
	logger.debug("retry(endDate={},renderedMapIndex=<redacted>): it.endDate → {}", endDate, it.endDate)
    it.renderedMapIndex = renderedMapIndex
  }

  fun of(
    state: TaskState.State,
    endDate: OffsetDateTime = OffsetDateTime.now(),
    renderedMapIndex: String? = null,
  ) = TaskState().also {
	logger.debug(">>> Entering of(state={},endDate={},renderedMapIndex=<redacted>)", state, endDate)
	logger.debug("of(state={},endDate={},renderedMapIndex=<redacted>): it.endDate → {}", state, endDate, it.endDate)
	logger.debug("of(state={},endDate={},renderedMapIndex=<redacted>): it.renderedMapIndex → {}", state, endDate, it.renderedMapIndex)
  logger.debug("<<< Exiting of(state={},endDate={},renderedMapIndex=<redacted>)", state, endDate)
    it.state = state
	logger.debug("of(state={},endDate={},renderedMapIndex=<redacted>): it.state → {}", state, endDate, it.state)
    it.endDate = endDate
    it.renderedMapIndex = renderedMapIndex
  }
}

internal object TaskRunner {
  val logger = Logger(TaskRunner::class)

  internal fun runTask(
    bundle: Bundle,
    request: StartupDetails,
    client: Client,
  ): Any {
	logger.debug(">>> Entering runTask(bundle={},request={},client={})", bundle, request, client)
    val task = bundle.dags[request.ti.dagId]?.tasks[request.ti.taskId] ?: return TaskResult.of(TaskState.State.REMOVED)
    return try {
      task.getDeclaredConstructor().newInstance().execute(Context.from(request), client)
      TaskResult.success()
    } catch (e: Throwable) {
	logger.debug("<<< Exiting runTask(bundle={},request={},client={})", bundle, request, client)
      logger.error("Error executing task", mapOf("ti" to request.ti, "error" to e, "trace" to e.stackTraceToString()))
      e.printStackTrace()
      if (request.tiContext.shouldRetry) {
        TaskResult.retry()
      } else {
        TaskResult.of(TaskState.State.FAILED)
      }
	logger.debug("<<< Exiting runTask(bundle={},request={},comm={})", bundle, request, comm)
    }
  }
}

internal fun runTask(
  bundle: Bundle,
  request: StartupDetails,
  comm: CoordinatorComm,
): Any = TaskRunner.runTask(bundle, request, Client(request, CoordinatorClient(comm)))

internal fun runTask(
  bundle: Bundle,
  request: StartupDetails,
  client: Client,
) = TaskRunner.runTask(bundle, request, client)
