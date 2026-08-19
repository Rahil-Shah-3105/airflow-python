const logger = console;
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
import { useTranslation } from "react-i18next";

import {
  UseDagRunServiceGetDagRunKeyFn,
  useDagRunServiceGetDagRunsKey,
  useDagRunServicePatchDagRun,
  UseGanttServiceGetGanttDataKeyFn,
  useTaskInstanceServiceGetMappedTaskInstanceKey,
  useTaskInstanceServiceGetTaskInstanceKey,
  useTaskInstanceServiceGetTaskInstancesKey,
} from "openapi/queries";
import { createErrorToaster } from "src/utils";

import { gridQueryKeys, tiPerAttemptQueryKeys } from "./gridViewQueryKeys";
import { useClearDagRunDryRunKey } from "./useClearDagRunDryRun";

export const usePatchDagRun = ({
  dagId,
  dagRunId,
  onSuccess,
}: {
  dagId: string;
  dagRunId: string;
  onSuccess?: () => void;
}) => {
logger.debug(`>>> Entering usePatchDagRun(dagId=${dagId},dagRunId=${dagRunId},onSuccess=${onSuccess})`);
  const queryClient = useQueryClient();
  const { t: translate } = useTranslation();
logger.debug(`usePatchDagRun(dagId=${dagId},dagRunId=${dagRunId},onSuccess=${onSuccess}): queryClient → ${queryClient}`);

  const onError = (error: unknown) => {
	logger.debug(`>>> Entering onError(error=${error})`);
    createErrorToaster(
      error,
      {
        params: { resourceName: translate("dagRun_one") },
        titleKey: "toaster.update.error",
      },
      translate,
    );
	logger.debug(`<<< Exiting onError(error=${error})`);
  };

  const onSuccessFn = async () => {
	logger.debug('>>> Entering onSuccessFn()');
    const queryKeys = [
      UseDagRunServiceGetDagRunKeyFn({ dagId, dagRunId }),
      [useDagRunServiceGetDagRunsKey],
      [useTaskInstanceServiceGetTaskInstancesKey, { dagId, dagRunId }],
      [useTaskInstanceServiceGetTaskInstanceKey, { dagId, dagRunId }],
      [useTaskInstanceServiceGetMappedTaskInstanceKey, { dagId, dagRunId }],
      [useClearDagRunDryRunKey, dagId],
      UseGanttServiceGetGanttDataKeyFn({ dagId, runId: dagRunId }),
      ...tiPerAttemptQueryKeys,
    ];

    await Promise.all([
      ...gridQueryKeys(dagId).map((key) => queryClient.invalidateQueries({ queryKey: key })),
      ...queryKeys.map((key) => queryClient.invalidateQueries({ queryKey: key })),
    ]);

    if (onSuccess) {
      onSuccess();
	logger.debug('<<< Exiting onSuccessFn()');
    }
  };

logger.debug(`<<< Exiting usePatchDagRun(dagId=${dagId},dagRunId=${dagRunId},onSuccess=${onSuccess})`);
  return useDagRunServicePatchDagRun({
    onError,
    onSuccess: onSuccessFn,
  });
};
