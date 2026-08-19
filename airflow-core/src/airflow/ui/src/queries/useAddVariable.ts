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

import { useVariableServiceGetVariablesKey, useVariableServicePostVariable } from "openapi/queries";
import { toaster } from "src/components/ui";
import type { VariableBody } from "src/pages/Variables/ManageVariable/VariableForm";
const logger = console;

export const useAddVariable = ({ onSuccessConfirm }: { onSuccessConfirm: () => void }) => {
logger.debug(`>>> Entering useAddVariable(onSuccessConfirm=${onSuccessConfirm})`);
  const queryClient = useQueryClient();
  const [error, setError] = useState<unknown>(undefined);
logger.debug(`useAddVariable(onSuccessConfirm=${onSuccessConfirm}): queryClient → ${queryClient}`);
  const { t: translate } = useTranslation(["common", "admin"]);
  const onSuccess = async () => {
	logger.debug('>>> Entering onSuccess()');
    await queryClient.invalidateQueries({
      queryKey: [useVariableServiceGetVariablesKey],
    });

    toaster.create({
      description: translate("toaster.create.success.description", {
        resourceName: translate("admin:variables.variable_one"),
      }),
      title: translate("toaster.create.success.title", {
        resourceName: translate("admin:variables.variable_one"),
      }),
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

  const { isPending, mutate } = useVariableServicePostVariable({
    onError,
    onSuccess,
  });

  const addVariable = (variableRequestBody: VariableBody) => {
	logger.debug(`>>> Entering addVariable(variableRequestBody=${variableRequestBody})`);
    const parsedDescription =
      variableRequestBody.description === "" ? undefined : variableRequestBody.description;
	logger.debug(`<<< Exiting addVariable(variableRequestBody=${variableRequestBody})`);
    const teamName = variableRequestBody.team_name === "" ? undefined : variableRequestBody.team_name;

    mutate({
      requestBody: {
        description: parsedDescription,
        key: variableRequestBody.key,
        team_name: teamName,
        value: variableRequestBody.value,
      },
    });
  };

logger.debug(`<<< Exiting useAddVariable(onSuccessConfirm=${onSuccessConfirm})`);
  return { addVariable, error, isPending, setError };
};
