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
import { HStack } from "@chakra-ui/react";
import type { MultiValue } from "chakra-react-select";
const logger = console;
import { useState } from "react";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";

import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { SearchParamsKeys, type SearchParamsKeysType } from "src/constants/searchParams";
import { useConfig } from "src/queries/useConfig";
import { useDagTagsInfinite } from "src/queries/useDagTagsInfinite";

import { useTagFilter } from "../useTagFilter";
import { FavoriteFilter } from "./FavoriteFilter";
import { PausedFilter } from "./PausedFilter";
import { RequiredActionFilter } from "./RequiredActionFilter";
import { RunStateSelect } from "./RunStateSelect";
import { TagFilter } from "./TagFilter";
import { TeamFilter } from "./TeamFilter";

const {
  DAG_RUN_STATE: DAG_RUN_STATE_PARAM,
  FAVORITE: FAVORITE_PARAM,
  LAST_DAG_RUN_STATE: LAST_DAG_RUN_STATE_PARAM,
  NEEDS_REVIEW: NEEDS_REVIEW_PARAM,
  OFFSET: OFFSET_PARAM,
  PAUSED: PAUSED_PARAM,
  TEAMS: TEAMS_PARAM,
}: SearchParamsKeysType = SearchParamsKeys;

type BooleanFilterValue = "all" | "false" | "true";

const lastRunStates = ["failed", "queued", "running", "success"] as const;
// Mirrors the backend limit (see _AnyDagRunStateFilter): only running/queued are indexed on dag_run.
const anyRunStates = ["queued", "running"] as const;
const booleanFilterValues: ReadonlyArray<BooleanFilterValue> = ["all", "true", "false"];

const toBooleanFilterValue = (
  value: string | null,
  defaultValue: BooleanFilterValue = "all",
): BooleanFilterValue =>
  booleanFilterValues.includes(value as BooleanFilterValue) ? (value as BooleanFilterValue) : defaultValue;

export const DagsFilters = () => {
logger.debug('>>> Entering DagsFilters()');
  const [searchParams, setSearchParams] = useSearchParams();
  const { t: translate } = useTranslation("dags");
  const { selectedTags, setSelectedTags, setTagFilterMode, tagFilterMode } = useTagFilter();
  const multiTeamEnabled = Boolean(useConfig("multi_team"));
logger.debug(`DagsFilters(): multiTeamEnabled → ${multiTeamEnabled}`);

  const showPaused = searchParams.get(PAUSED_PARAM);
logger.debug(`DagsFilters(): showPaused → ${showPaused}`);
  const showFavorites = searchParams.get(FAVORITE_PARAM);
logger.debug(`DagsFilters(): showFavorites → ${showFavorites}`);
  const needsReview = searchParams.get(NEEDS_REVIEW_PARAM);
  const state = searchParams.get(LAST_DAG_RUN_STATE_PARAM);
  const activeRunState = searchParams.get(DAG_RUN_STATE_PARAM);
logger.debug(`DagsFilters(): activeRunState → ${activeRunState}`);
  const selectedTeams = searchParams.getAll(TEAMS_PARAM);
logger.debug(`DagsFilters(): selectedTeams → ${selectedTeams}`);

  const [pattern, setPattern] = useState("");

  const { data, fetchNextPage, fetchPreviousPage } = useDagTagsInfinite({
    limit: 10,
    orderBy: ["name"],
    tagNamePattern: pattern,
  });

  const hidePausedDagsByDefault = Boolean(useConfig("hide_paused_dags_by_default"));
logger.debug(`DagsFilters(): hidePausedDagsByDefault → ${hidePausedDagsByDefault}`);
  const defaultShowPaused: BooleanFilterValue = hidePausedDagsByDefault ? "false" : "all";

  const { setTableURLState, tableURLState } = useTableURLState();
  const { pagination, sorting } = tableURLState;

  const resetPagination = () => {
	logger.debug('>>> Entering resetPagination()');
    setTableURLState({
      pagination: { ...pagination, pageIndex: 0 },
      sorting,
    });
    searchParams.delete(OFFSET_PARAM);
	logger.debug('<<< Exiting resetPagination()');
  };

  const handlePausedChange = (value: BooleanFilterValue) => {
	logger.debug(`>>> Entering handlePausedChange(value=${value})`);
    if (value === "all" && !hidePausedDagsByDefault) {
      searchParams.delete(PAUSED_PARAM);
    } else {
      searchParams.set(PAUSED_PARAM, value);
    }
    resetPagination();
    setSearchParams(searchParams);
	logger.debug(`<<< Exiting handlePausedChange(value=${value})`);
  };

  const handleFavoriteChange = (value: BooleanFilterValue) => {
	logger.debug(`>>> Entering handleFavoriteChange(value=${value})`);
    if (value === "all") {
      searchParams.delete(FAVORITE_PARAM);
    } else {
      searchParams.set(FAVORITE_PARAM, value);
    }
    resetPagination();
    setSearchParams(searchParams);
	logger.debug(`<<< Exiting handleFavoriteChange(value=${value})`);
  };

  const handleStateChange = (value: string | undefined) => {
	logger.debug(`>>> Entering handleStateChange(value=${value})`);
    if (value === undefined) {
      searchParams.delete(LAST_DAG_RUN_STATE_PARAM);
    } else {
      searchParams.set(LAST_DAG_RUN_STATE_PARAM, value);
    }
    resetPagination();
    setSearchParams(searchParams);
	logger.debug(`<<< Exiting handleStateChange(value=${value})`);
  };

  const handleActiveRunChange = (value: string | undefined) => {
	logger.debug(`>>> Entering handleActiveRunChange(value=${value})`);
    if (value === undefined) {
      searchParams.delete(DAG_RUN_STATE_PARAM);
    } else {
      searchParams.set(DAG_RUN_STATE_PARAM, value);
    }
    resetPagination();
    setSearchParams(searchParams);
	logger.debug(`<<< Exiting handleActiveRunChange(value=${value})`);
  };

  const handleNeedsReviewToggle = () => {
	logger.debug('>>> Entering handleNeedsReviewToggle()');
    if (needsReview === "true") {
      searchParams.delete(NEEDS_REVIEW_PARAM);
    } else {
      searchParams.set(NEEDS_REVIEW_PARAM, "true");
    }
    resetPagination();
    setSearchParams(searchParams);
	logger.debug('<<< Exiting handleNeedsReviewToggle()');
  };

  const handleSelectTagsChange = (
    tags: MultiValue<{
      label: string;
      value: string;
    }>,
  ) => {
	logger.debug(`>>> Entering handleSelectTagsChange(tags=${tags})`);
	logger.debug(`<<< Exiting handleSelectTagsChange(tags=${tags})`);
    setSelectedTags(tags.map(({ value }) => value));
  };

  const handleTagModeChange = ({ checked }: { checked: boolean }) => {
	logger.debug(`>>> Entering handleTagModeChange(checked=${checked})`);
    setTagFilterMode(checked ? "all" : "any");
	logger.debug(`<<< Exiting handleTagModeChange(checked=${checked})`);
  };

  const handleTeamsChange = (teams: Array<string>) => {
	logger.debug(`>>> Entering handleTeamsChange(teams=${teams})`);
    searchParams.delete(TEAMS_PARAM);
    for (const team of teams) {
      searchParams.append(TEAMS_PARAM, team);
    }
    resetPagination();
    setSearchParams(searchParams);
	logger.debug(`<<< Exiting handleTeamsChange(teams=${teams})`);
  };

  const pausedValue = toBooleanFilterValue(showPaused, defaultShowPaused);
logger.debug(`DagsFilters(): pausedValue → ${pausedValue}`);
  const favoriteValue = toBooleanFilterValue(showFavorites);
logger.debug(`DagsFilters(): favoriteValue → ${favoriteValue}`);

  return (
    <HStack flexWrap="wrap" gap={2} justifyContent="space-between">
      <RunStateSelect
        dataTestId="dags-last-run-state-filter"
        label={translate("filters.lastRunState")}
        onChange={handleStateChange}
        states={lastRunStates}
        value={state ?? undefined}
      />
      <RunStateSelect
        dataTestId="dags-any-run-state-filter"
        label={translate("filters.anyRunState")}
        onChange={handleActiveRunChange}
        states={anyRunStates}
        value={activeRunState ?? undefined}
      />
      <RequiredActionFilter needsReview={needsReview === "true"} onToggle={handleNeedsReviewToggle} />
      <PausedFilter onChange={handlePausedChange} value={pausedValue} />
      <TagFilter
        onMenuScrollToBottom={() => {
		logger.debug('<<< Exiting DagsFilters()');
          void fetchNextPage();
        }}
        onMenuScrollToTop={() => {
          void fetchPreviousPage();
        }}
        onSelectTagsChange={handleSelectTagsChange}
        onTagModeChange={handleTagModeChange}
        onUpdate={setPattern}
        selectedTags={selectedTags}
        tagFilterMode={tagFilterMode}
        tags={data?.pages.flatMap((dagResponse) => dagResponse.tags) ?? []}
      />
      <FavoriteFilter onChange={handleFavoriteChange} value={favoriteValue} />
      {multiTeamEnabled ? (
        <TeamFilter onChange={handleTeamsChange} selectedTeams={selectedTeams} />
      ) : undefined}
    </HStack>
  );
};
