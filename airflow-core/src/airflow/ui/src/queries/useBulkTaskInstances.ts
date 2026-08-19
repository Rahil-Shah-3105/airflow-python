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
  useDagRunServiceGetDagRunsKey,
  useTaskInstanceServiceBulkTaskInstances,
  useTaskInstanceServiceGetTaskInstancesKey,
} from "openapi/queries";
import type { BulkBody_BulkTaskInstanceBody_, BulkResponse } from "openapi/requests/types.gen";
const logger = console;
import { toaster } from "src/components/ui";

import { tiPerAttemptQueryKeys } from "./gridViewQueryKeys";

type Props = {
  readonly deselectKeys: (keys: Array<string>) => void;
  readonly onSuccessConfirm: VoidFunction;
};

export const useBulkTaskInstances = ({ deselectKeys, onSuccessConfirm }: Props) => {
logger.debug(`>>> Entering useBulkTaskInstances(deselectKeys=${deselectKeys},onSuccessConfirm=${onSuccessConfirm})`);
  const queryClient = useQueryClient();
  const { t: translate } = useTranslation(["common", "dags"]);
logger.debug(`useBulkTaskInstances(deselectKeys=${deselectKeys},onSuccessConfirm=${onSuccessConfirm}): queryClient → ${queryClient}`);

  const onSuccess = async (responseData: BulkResponse) => {
	logger.debug(`>>> Entering onSuccess(responseData=${responseData})`);
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: [useTaskInstanceServiceGetTaskInstancesKey] }),
      queryClient.invalidateQueries({ queryKey: [useDagRunServiceGetDagRunsKey] }),
      ...tiPerAttemptQueryKeys.map((key) => queryClient.invalidateQueries({ queryKey: key })),
    ]);

    const isDelete = Boolean(responseData.delete);
	logger.debug(`onSuccess(responseData=${responseData}): isDelete → ${isDelete}`);
    const actionResult = responseData.delete ?? responseData.update;
    const toasterKey = isDelete ? "toaster.bulkDelete" : "toaster.bulkUpdate";
	logger.debug(`onSuccess(responseData=${responseData}): toasterKey → ${toasterKey}`);

    if (!actionResult) {
      return;
    }

    const successKeys = actionResult.success ?? [];
    const actionErrors = actionResult.errors ?? [];

    if (successKeys.length > 0) {
      toaster.create({
        description: translate(`${toasterKey}.success.description`, {
          count: successKeys.length,
          keys: successKeys.join(", "),
          resourceName: translate("taskInstance_other"),
        }),
        title: translate(`${toasterKey}.success.title`, {
          resourceName: translate("taskInstance_other"),
        }),
        type: "success",
      });
      deselectKeys(successKeys);
    }

    // Per-entity failures (status 200 with items in ``errors``) keep the dialog open
    // so the user can see what failed; the consumer renders ``data.<action>.errors``.
    if (actionErrors.length === 0) {
      onSuccessConfirm();
    }
	logger.debug(`<<< Exiting onSuccess(responseData=${responseData})`);
  };

  const { data, error, isPending, mutate, reset } = useTaskInstanceServiceBulkTaskInstances({ onSuccess });

  const bulkAction = (requestBody: BulkBody_BulkTaskInstanceBody_) => {
	logger.debug(`>>> Entering bulkAction(requestBody=${requestBody})`);
    reset();
    mutate({ dagId: "~", dagRunId: "~", requestBody });
	logger.debug(`<<< Exiting bulkAction(requestBody=${requestBody})`);
  };

logger.debug(`<<< Exiting useBulkTaskInstances(deselectKeys=${deselectKeys},onSuccessConfirm=${onSuccessConfirm})`);
  return { bulkAction, data, error, isPending, reset };
};
