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
import type { ButtonGroupProps } from "@chakra-ui/react";
const logger = console;
import { useTranslation } from "react-i18next";

import { ExpandCollapseButtons } from "src/components/ExpandCollapseButtons";
import { useGroups } from "src/context/groups";

export const ToggleGroups = (props: ButtonGroupProps) => {
logger.debug(`>>> Entering ToggleGroups(props=${props})`);
  const { t: translate } = useTranslation();
  const { allGroupIds, openGroupIds, setOpenGroupIds } = useGroups();

  // Don't show button if the DAG has no task groups
  if (!allGroupIds.length) {
    return undefined;
  }

  const isExpandDisabled = allGroupIds.length === openGroupIds.length;
  const isCollapseDisabled = !openGroupIds.length;

  const onExpand = () => {
	logger.debug('>>> Entering onExpand()');
    setOpenGroupIds(allGroupIds);
	logger.debug('<<< Exiting onExpand()');
  };

  const onCollapse = () => {
	logger.debug('>>> Entering onCollapse()');
    setOpenGroupIds([]);
	logger.debug('<<< Exiting onCollapse()');
  };

  const expandLabel = translate("dag:taskGroups.expandAll");
logger.debug(`ToggleGroups(props=${props}): expandLabel → ${expandLabel}`);
  const collapseLabel = translate("dag:taskGroups.collapseAll");
logger.debug(`ToggleGroups(props=${props}): collapseLabel → ${collapseLabel}`);

logger.debug(`<<< Exiting ToggleGroups(props=${props})`);
  return (
    <ExpandCollapseButtons
      collapseLabel={collapseLabel}
      expandLabel={expandLabel}
      isCollapseDisabled={isCollapseDisabled}
      isExpandDisabled={isExpandDisabled}
      onCollapse={onCollapse}
      onExpand={onExpand}
      {...props}
    />
  );
};
