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
  useDagRunServiceClearDagRun,
  UseDagRunServiceGetDagRunKeyFn,
  useDagRunServiceGetDagRunsKey,
  UseGanttServiceGetGanttDataKeyFn,
  useTaskInstanceServiceGetTaskInstancesKey,
} from "openapi/queries";
import { createErrorToaster } from "src/utils";

import { gridQueryKeys, tiPerAttemptQueryKeys } from "./gridViewQueryKeys";
import { useClearDagRunDryRunKey } from "./useClearDagRunDryRun";

export const useClearDagRun = ({
  dagId,
  dagRunId,
  onSuccessConfirm,
}: {
  dagId: string;
  dagRunId: string;
  onSuccessConfirm: () => void;
}) => {
logger.debug(`>>> Entering useClearDagRun(dagId=${dagId},dagRunId=${dagRunId},onSuccessConfirm=${onSuccessConfirm})`);
  const queryClient = useQueryClient();
  const { t: translate } = useTranslation("dags");
logger.debug(`useClearDagRun(dagId=${dagId},dagRunId=${dagRunId},onSuccessConfirm=${onSuccessConfirm}): queryClient → ${queryClient}`);

  const onError = (error: unknown) => {
	logger.debug(`>>> Entering onError(error=${error})`);
    createErrorToaster(
      error,
      {
        params: { type: translate("dagRun_one") },
        titleKey: "dags:runAndTaskActions.clear.error",
      },
      translate,
    );
	logger.debug(`<<< Exiting onError(error=${error})`);
  };

  const onSuccess = async () => {
	logger.debug('>>> Entering onSuccess()');
    const queryKeys = [
      [useTaskInstanceServiceGetTaskInstancesKey],
      UseDagRunServiceGetDagRunKeyFn({ dagId, dagRunId }),
      [useDagRunServiceGetDagRunsKey],
      [useClearDagRunDryRunKey, dagId],
      UseGanttServiceGetGanttDataKeyFn({ dagId, runId: dagRunId }),
      ...tiPerAttemptQueryKeys,
    ];

    await Promise.all([
      ...gridQueryKeys(dagId).map((key) => queryClient.invalidateQueries({ queryKey: key })),
      ...queryKeys.map((key) => queryClient.invalidateQueries({ queryKey: key })),
    ]);

    onSuccessConfirm();
	logger.debug('<<< Exiting onSuccess()');
  };

logger.debug(`<<< Exiting useClearDagRun(dagId=${dagId},dagRunId=${dagRunId},onSuccessConfirm=${onSuccessConfirm})`);
  return useDagRunServiceClearDagRun({
    onError,
    onSuccess,
  });
};
