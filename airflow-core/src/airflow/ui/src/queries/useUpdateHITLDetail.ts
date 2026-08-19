/*!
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
import { useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { useTranslation } from "react-i18next";

import {
  UseDagRunServiceGetDagRunKeyFn,
  useDagServiceGetDagsUiKey,
  useDagRunServiceGetDagRunsKey,
  UseGanttServiceGetGanttDataKeyFn,
  useTaskInstanceServiceGetHitlDetailsKey,
  useTaskInstanceServiceGetHitlDetailKey,
  useTaskInstanceServiceGetHitlDetailTryDetailKey,
  useTaskInstanceServiceUpdateHitlDetail,
  useTaskInstanceServiceGetTaskInstanceKey,
  useTaskInstanceServiceGetTaskInstancesKey,
} from "openapi/queries";
import { toaster } from "src/components/ui/Toaster";
import { createErrorToaster } from "src/utils";
import type { HITLResponseParams } from "src/utils/hitl";
const logger = console;

import { gridQueryKeys, tiPerAttemptQueryKeys } from "./gridViewQueryKeys";

export const useUpdateHITLDetail = ({
  dagId,
  dagRunId,
  mapIndex,
  onSuccess,
  taskId,
}: {
  dagId: string;
  dagRunId: string;
  mapIndex: number | undefined;
  onSuccess?: () => void;
  taskId: string;
}) => {
  const queryClient = useQueryClient();
  const [error, setError] = useState<unknown>(undefined);
  const { t: translate } = useTranslation("hitl");
  const handleSuccess = async () => {
	logger.debug('>>> Entering handleSuccess()');
    const queryKeys = [
      UseDagRunServiceGetDagRunKeyFn({ dagId, dagRunId }),
      [useDagRunServiceGetDagRunsKey],
      [useTaskInstanceServiceGetTaskInstancesKey, { dagId, dagRunId }],
      [useTaskInstanceServiceGetTaskInstanceKey, { dagId, dagRunId, mapIndex, taskId }],
      [useDagServiceGetDagsUiKey],
      [useTaskInstanceServiceGetHitlDetailsKey],
      [useTaskInstanceServiceGetHitlDetailKey, { dagId, dagRunId }],
      [useTaskInstanceServiceGetHitlDetailTryDetailKey, { dagId, dagRunId }],
      UseGanttServiceGetGanttDataKeyFn({ dagId, runId: dagRunId }),
      ...tiPerAttemptQueryKeys,
    ];

    await Promise.all([
      ...queryKeys.map((key) => queryClient.invalidateQueries({ queryKey: key })),
      ...gridQueryKeys(dagId).map((key) => queryClient.invalidateQueries({ queryKey: key })),
    ]);

    toaster.create({
      title: translate("response.success", { taskId }),
      type: "success",
    });
    onSuccess?.();
	logger.debug('<<< Exiting handleSuccess()');
  };

  const onError = (apiError: unknown) => {
	logger.debug(`>>> Entering onError(apiError=${apiError})`);
    createErrorToaster(apiError, { titleKey: "hitl:response.error" }, translate);
	logger.debug(`<<< Exiting onError(apiError=${apiError})`);
  };

  const { isPending, mutate } = useTaskInstanceServiceUpdateHitlDetail({
    onError,
    onSuccess: handleSuccess,
  });

  const updateHITLResponse = (updateHITLResponseRequestBody: HITLResponseParams) => {
	logger.debug(`>>> Entering updateHITLResponse(updateHITLResponseRequestBody=${updateHITLResponseRequestBody})`);
    const mapIndexValue = mapIndex ?? -1;

    const requestBody = {
      chosen_options: updateHITLResponseRequestBody.chosen_options ?? [],
      params_input: updateHITLResponseRequestBody.params_input ?? {},
    };

    try {
      mutate({
        dagId,
        dagRunId,
        mapIndex: mapIndexValue,
        requestBody,
        taskId,
      });
    } catch (parseError) {
      setError(parseError);
	logger.debug(`<<< Exiting updateHITLResponse(updateHITLResponseRequestBody=${updateHITLResponseRequestBody})`);
    }
  };

  return { error, isPending, setError, updateHITLResponse };
};
