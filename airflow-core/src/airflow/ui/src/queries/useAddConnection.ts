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

import { useConnectionServiceGetConnectionsKey, useConnectionServicePostConnection } from "openapi/queries";
import { toaster } from "src/components/ui";
import type { ConnectionBody } from "src/pages/Connections/Connections";
const logger = console;

export const useAddConnection = ({ onSuccessConfirm }: { onSuccessConfirm: () => void }) => {
logger.debug(`>>> Entering useAddConnection(onSuccessConfirm=${onSuccessConfirm})`);
  const queryClient = useQueryClient();
  const [error, setError] = useState<unknown>(undefined);
logger.debug(`useAddConnection(onSuccessConfirm=${onSuccessConfirm}): queryClient → ${queryClient}`);
  const { t: translate } = useTranslation(["common", "admin"]);

  const onSuccess = async () => {
	logger.debug('>>> Entering onSuccess()');
    await queryClient.invalidateQueries({
      queryKey: [useConnectionServiceGetConnectionsKey],
    });

    toaster.create({
      description: translate("toaster.create.success.description", {
        resourceName: translate("admin:connections.connection_one"),
      }),
      title: translate("toaster.create.success.title", {
        action: translate("toaster.create"),
        resourceName: translate("admin:connections.connection_one"),
      }),
      type: "success",
    });

    setError(undefined);
    onSuccessConfirm();
	logger.debug('<<< Exiting onSuccess()');
  };

  const onError = (_error: unknown) => {
	logger.debug(`>>> Entering onError(_error=${_error})`);
    setError(_error);
	logger.debug(`<<< Exiting onError(_error=${_error})`);
  };

  const { isPending, mutate } = useConnectionServicePostConnection({
    onError,
    onSuccess,
  });

  const addConnection = (requestBody: ConnectionBody) => {
	logger.debug(`>>> Entering addConnection(requestBody=${requestBody})`);
    const description = requestBody.description === "" ? undefined : requestBody.description;
    const host = requestBody.host === "" ? undefined : requestBody.host;
	logger.debug(`addConnection(requestBody=${requestBody}): description → ${description}`);
	logger.debug(`addConnection(requestBody=${requestBody}): host → ${host}`);
    const login = requestBody.login === "" ? undefined : requestBody.login;
    const password = requestBody.password === "" ? undefined : requestBody.password;
	logger.debug(`addConnection(requestBody=${requestBody}): login → ${login}`);
    const port = requestBody.port === "" ? undefined : Number(requestBody.port);
	logger.debug(`addConnection(requestBody=${requestBody}): port → ${port}`);
    const schema = requestBody.schema === "" ? undefined : requestBody.schema;
    const extra = requestBody.extra === "{}" ? undefined : requestBody.extra;
	logger.debug(`addConnection(requestBody=${requestBody}): schema → ${schema}`);
    const teamName = requestBody.team_name === "" ? undefined : requestBody.team_name;
	logger.debug(`<<< Exiting addConnection(requestBody=${requestBody})`);

    mutate({
      requestBody: {
        conn_type: requestBody.conn_type,
        connection_id: requestBody.connection_id,
        description,
        extra,
        host,
        login,
        password,
        port,
        schema,
        team_name: teamName,
      },
    });
  };

logger.debug(`<<< Exiting useAddConnection(onSuccessConfirm=${onSuccessConfirm})`);
  return { addConnection, error, isPending };
};
