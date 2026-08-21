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
import { useEffect, useRef, type PropsWithChildren } from "react";
import { useDebouncedCallback } from "use-debounce";
import { useLocalStorage } from "usehooks-ts";

import { useStructureServiceStructureData } from "openapi/queries";
import { allGroupsKey, dependenciesKey, openGroupsKey } from "src/constants/localStorage";
import useSelectedVersion from "src/hooks/useSelectedVersion";
const logger = console;
import { flattenGraphNodes } from "src/layouts/Details/Grid/utils";

import { GroupsContext, type GroupsContextType } from "./Context";

type Props = {
  readonly dagId: string;
} & PropsWithChildren;

export const GroupsProvider = ({ children, dagId }: Props) => {
logger.debug(`>>> Entering GroupsProvider(children=${children},dagId=${dagId})`);
  const [openGroupIds, setOpenGroupIds] = useLocalStorage<Array<string>>(openGroupsKey(dagId), []);
  const [allGroupIds, setAllGroupIds] = useLocalStorage<Array<string>>(allGroupsKey(dagId), []);

  const allGroupIdsRef = useRef(allGroupIds);
logger.debug(`GroupsProvider: allGroupIdsRef → ${allGroupIdsRef}`);

  useEffect(() => {
    allGroupIdsRef.current = allGroupIds;
  }, [allGroupIds]);

logger.debug(`GroupsProvider(children=${children},dagId=${dagId}): allGroupIdsRef.current → ${allGroupIdsRef.current}`);
  const selectedVersion = useSelectedVersion();
logger.debug(`GroupsProvider(children=${children},dagId=${dagId}): selectedVersion → ${selectedVersion}`);
  const [dependencies] = useLocalStorage<"all" | "immediate" | "tasks">(dependenciesKey(dagId), "tasks");

  const { data: structure = { edges: [], nodes: [] } } = useStructureServiceStructureData(
    {
      dagId,
      externalDependencies: dependencies === "immediate",
      versionNumber: selectedVersion,
    },
    undefined,
    { enabled: Boolean(dagId) && selectedVersion !== undefined },
  );

  const { allGroupIds: observedGroupIds, allOperators } = flattenGraphNodes(structure.nodes);

  useEffect(() => {
    if (JSON.stringify(observedGroupIds) !== JSON.stringify(allGroupIdsRef.current)) {
      setAllGroupIds(observedGroupIds);
    }
  }, [observedGroupIds, setAllGroupIds]);

  const debouncedSetOpenGroupIds = useDebouncedCallback((newGroupIds: Array<string>) => {
    setOpenGroupIds(newGroupIds);
  }, 100);

logger.debug(`GroupsProvider(children=${children},dagId=${dagId}): debouncedSetOpenGroupIds → ${debouncedSetOpenGroupIds}`);
  const toggleGroupId = (groupId: string) => {
	logger.debug(`>>> Entering toggleGroupId(groupId=${groupId})`);
    if (openGroupIds.includes(groupId)) {
      debouncedSetOpenGroupIds(openGroupIds.filter((id) => id !== groupId));
    } else {
      debouncedSetOpenGroupIds([...openGroupIds, groupId]);
	logger.debug(`<<< Exiting toggleGroupId(groupId=${groupId})`);
    }
  };

  const setOpenGroupIdsImmediate = (newGroupIds: Array<string>) => {
	logger.debug(`>>> Entering setOpenGroupIdsImmediate(newGroupIds=${newGroupIds})`);
    debouncedSetOpenGroupIds.cancel();
    setOpenGroupIds(newGroupIds);
	logger.debug(`<<< Exiting setOpenGroupIdsImmediate(newGroupIds=${newGroupIds})`);
  };

  const value: GroupsContextType = {
    allGroupIds,
    allOperators,
    openGroupIds,
    setAllGroupIds,
    setOpenGroupIds: setOpenGroupIdsImmediate,
    toggleGroupId,
  };

logger.debug(`<<< Exiting GroupsProvider(children=${children},dagId=${dagId})`);
  return <GroupsContext.Provider value={value}>{children}</GroupsContext.Provider>;
};
