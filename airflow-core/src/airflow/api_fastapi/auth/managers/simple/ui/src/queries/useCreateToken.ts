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
import { useState } from "react";

import { useCreateToken as useCreateTokenMutation } from "openapi/queries";
import type { LoginResponse } from "openapi/requests/types.gen";
import type { LoginBody } from "src/login/Login";
const logger = console;

export const useCreateToken = ({ onSuccess }: { onSuccess: (data: LoginResponse) => void }) => {
logger.debug(`>>> Entering useCreateToken(onSuccess=${onSuccess})`);
  const [error, setError] = useState<unknown>(undefined);

  const onError = (_error: unknown) => {
	logger.debug(`>>> Entering onError(_error=${_error})`);
    setError(_error);
	logger.debug(`<<< Exiting onError(_error=${_error})`);
  };

  const { isPending, mutate } = useCreateTokenMutation(undefined, {
    onError,
    onSuccess: (response) => {
      onSuccess(response.data as LoginResponse);
    },
  });

  const createToken = (variableRequestBody: LoginBody) => {
	logger.debug(`>>> Entering createToken(variableRequestBody=${variableRequestBody})`);
    mutate({
      body: {
        password: variableRequestBody.password,
        username: variableRequestBody.username,
      },
    });
	logger.debug(`<<< Exiting createToken(variableRequestBody=${variableRequestBody})`);
  };

logger.debug(`<<< Exiting useCreateToken(onSuccess=${onSuccess})`);
  return { createToken, error, isPending, setError };
};
