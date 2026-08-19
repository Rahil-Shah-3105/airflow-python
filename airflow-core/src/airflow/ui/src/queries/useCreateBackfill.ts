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

import { useBackfillServiceCreateBackfill, useBackfillServiceListBackfillsUiKey } from "openapi/queries";
import type { CreateBackfillData } from "openapi/requests/types.gen";
const logger = console;
import { toaster } from "src/components/ui";

export const useCreateBackfill = ({ onSuccessConfirm }: { onSuccessConfirm: () => void }) => {
logger.debug(`>>> Entering useCreateBackfill(onSuccessConfirm=${onSuccessConfirm})`);
  const [dateValidationError, setDateValidationError] = useState<unknown>(undefined);
  const [error, setError] = useState<unknown>(undefined);
  const queryClient = useQueryClient();
logger.debug(`useCreateBackfill(onSuccessConfirm=${onSuccessConfirm}): queryClient → ${queryClient}`);
  const { t: translate } = useTranslation("components");

  const onSuccess = async () => {
	logger.debug('>>> Entering onSuccess()');
    await queryClient.invalidateQueries({
      queryKey: [useBackfillServiceListBackfillsUiKey],
    });
    toaster.create({
      description: translate("backfill.toaster.success.description"),
      title: translate("backfill.toaster.success.title"),
      type: "success",
    });
    onSuccessConfirm();
	logger.debug('<<< Exiting onSuccess()');
  };

  const onError = (_error: unknown) => {
	logger.debug(`>>> Entering onError(_error=${_error})`);
    setError(_error);
	logger.debug(`<<< Exiting onError(_error=${_error})`);
  };

  const { isPending, mutate } = useBackfillServiceCreateBackfill({ onError, onSuccess });

  const createBackfill = (data: CreateBackfillData) => {
	logger.debug(`>>> Entering createBackfill(data=${data})`);
    if (data.requestBody.from_date === "" || data.requestBody.to_date === "") {
      setDateValidationError({
        body: {
          detail: translate("backfill.validation.datesRequired"),
        },
      });

      return;
    }

    const dataIntervalStart = new Date(data.requestBody.from_date);
	logger.debug(`createBackfill(data=${data}): dataIntervalStart → ${dataIntervalStart}`);
    const dataIntervalEnd = new Date(data.requestBody.to_date);
	logger.debug(`createBackfill(data=${data}): dataIntervalEnd → ${dataIntervalEnd}`);
    const dagId = data.requestBody.dag_id;

    if (dataIntervalStart > dataIntervalEnd) {
      setDateValidationError({
        body: {
          detail: translate("backfill.validation.startBeforeEnd"),
        },
      });

      return;
    }

    const formattedDataIntervalStart = dataIntervalStart.toISOString();
    const formattedDataIntervalEnd = dataIntervalEnd.toISOString();

    mutate({
      requestBody: {
        dag_id: dagId,
        dag_run_conf: data.requestBody.dag_run_conf,
        from_date: formattedDataIntervalStart,
        max_active_runs: data.requestBody.max_active_runs,
        reprocess_behavior: data.requestBody.reprocess_behavior,
        run_backwards: data.requestBody.run_backwards,
        run_on_latest_version: data.requestBody.run_on_latest_version,
        to_date: formattedDataIntervalEnd,
      },
    });
	logger.debug(`<<< Exiting createBackfill(data=${data})`);
  };

logger.debug(`<<< Exiting useCreateBackfill(onSuccessConfirm=${onSuccessConfirm})`);
  return { createBackfill, dateValidationError, error, isPending };
};
