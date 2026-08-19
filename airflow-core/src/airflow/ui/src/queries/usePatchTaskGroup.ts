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
  useTaskInstanceServiceGetTaskInstancesKey,
  useTaskInstanceServicePatchTaskGroupInstances,
} from "openapi/queries";
import { createErrorToaster } from "src/utils";

import { gridQueryKeys, tiPerAttemptQueryKeys } from "./gridViewQueryKeys";
import { useClearTaskInstancesDryRunKey } from "./useClearTaskInstancesDryRun";
import { usePatchTaskGroupDryRunKey } from "./usePatchTaskGroupDryRun";

export const usePatchTaskGroup = ({
  dagId,
  dagRunId,
  groupId,
  onSuccess,
}: {
  dagId: string;
  dagRunId: string;
  groupId: string;
  onSuccess?: () => void;
}) => {
logger.debug(`>>> Entering usePatchTaskGroup(dagId=${dagId},dagRunId=${dagRunId},groupId=${groupId},onSuccess=${onSuccess})`);
  const queryClient = useQueryClient();
  const { t: translate } = useTranslation();
logger.debug(`usePatchTaskGroup(dagId=${dagId},dagRunId=${dagRunId},groupId=${groupId},onSuccess=${onSuccess}): queryClient → ${queryClient}`);

  const onError = (error: unknown) => {
	logger.debug(`>>> Entering onError(error=${error})`);
    createErrorToaster(
      error,
      {
        params: { resourceName: translate("taskGroup_one") },
        titleKey: "toaster.update.error",
      },
      translate,
    );
	logger.debug(`<<< Exiting onError(error=${error})`);
  };

  const onSuccessFn = async () => {
	logger.debug('>>> Entering onSuccessFn()');
    const queryKeys = [
      [useTaskInstanceServiceGetTaskInstancesKey],
      [usePatchTaskGroupDryRunKey, dagId, dagRunId, groupId],
      [useClearTaskInstancesDryRunKey, dagId],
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

logger.debug(`<<< Exiting usePatchTaskGroup(dagId=${dagId},dagRunId=${dagRunId},groupId=${groupId},onSuccess=${onSuccess})`);
  return useTaskInstanceServicePatchTaskGroupInstances({
    onError,
    onSuccess: onSuccessFn,
  });
};
