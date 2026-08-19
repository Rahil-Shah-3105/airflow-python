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
  useDagParsingServiceReparseDagFile,
  UseDagServiceGetDagDetailsKeyFn,
  UseDagSourceServiceGetDagSourceKeyFn,
} from "openapi/queries";
import { toaster } from "src/components/ui";
import { createErrorToaster } from "src/utils";

export const useDagParsing = ({ dagId }: { readonly dagId: string }) => {
logger.debug(`>>> Entering useDagParsing(dagId=${dagId})`);
  const queryClient = useQueryClient();
  const { t: translate } = useTranslation("dag");
logger.debug(`useDagParsing(dagId=${dagId}): queryClient → ${queryClient}`);

  const onError = (error: unknown) => {
	logger.debug(`>>> Entering onError(error=${error})`);
    createErrorToaster(error, { titleKey: "dag:parse.toaster.error.title" }, translate);
	logger.debug(`<<< Exiting onError(error=${error})`);
  };

  const onSuccess = async () => {
	logger.debug('>>> Entering onSuccess()');
    await queryClient.invalidateQueries({
      queryKey: UseDagServiceGetDagDetailsKeyFn({ dagId }),
    });

    await queryClient.invalidateQueries({
      queryKey: UseDagSourceServiceGetDagSourceKeyFn({ dagId }),
    });

    toaster.create({
      description: translate("parse.toaster.success.description"),
      title: translate("parse.toaster.success.title"),
      type: "success",
    });
	logger.debug('<<< Exiting onSuccess()');
  };

  const { isPending, mutate } = useDagParsingServiceReparseDagFile({
    onError,
    onSuccess,
  });

logger.debug(`<<< Exiting useDagParsing(dagId=${dagId})`);
  return {
    isPending,
    mutate,
  };
};
