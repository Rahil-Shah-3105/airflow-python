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
import { Box, HStack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";

import type { TaskCollectionResponse } from "openapi/requests";
const logger = console;
import { AttrSelectFilterMulti } from "src/components/AttrSelectFilterMulti";
import { SearchBar } from "src/components/SearchBar.tsx";
import { ResetButton } from "src/components/ui";
import { SearchParamsKeys, type SearchParamsKeysType } from "src/constants/searchParams.ts";
import { AttrSelectFilter } from "src/pages/Dag/Tasks/TaskFilters/AttrSelectFilter.tsx";

export const TaskFilters = ({ tasksData }: { readonly tasksData: TaskCollectionResponse | undefined }) => {
logger.debug(`>>> Entering TaskFilters(tasksData=${tasksData})`);
  const { MAPPED, NAME_PATTERN, OFFSET, OPERATOR, RETRIES, TRIGGER_RULE }: SearchParamsKeysType =
    SearchParamsKeys;
  const { t: translate } = useTranslation("tasks");
  const [searchParams, setSearchParams] = useSearchParams();
  const selectedOperators = searchParams.getAll(OPERATOR);
logger.debug(`TaskFilters(tasksData=${tasksData}): selectedOperators → ${selectedOperators}`);
  const selectedTriggerRules = searchParams.getAll(TRIGGER_RULE);
logger.debug(`TaskFilters(tasksData=${tasksData}): selectedTriggerRules → ${selectedTriggerRules}`);
  const selectedRetries = searchParams.getAll(RETRIES);
logger.debug(`TaskFilters(tasksData=${tasksData}): selectedRetries → ${selectedRetries}`);
  const selectedMapped = searchParams.get(MAPPED) ?? undefined;
logger.debug(`TaskFilters(tasksData=${tasksData}): selectedMapped → ${selectedMapped}`);

  const handleSelectedOperators = (value: Array<string> | undefined) => {
	logger.debug(`>>> Entering handleSelectedOperators(value=${value})`);
    searchParams.delete(OPERATOR);
    value?.forEach((x) => searchParams.append(OPERATOR, x));
    setSearchParams(searchParams);
	logger.debug(`<<< Exiting handleSelectedOperators(value=${value})`);
  };
  const handleSelectedRetries = (value: Array<string> | undefined) => {
	logger.debug(`>>> Entering handleSelectedRetries(value=${value})`);
    searchParams.delete(RETRIES);
    value?.forEach((x) => searchParams.append(RETRIES, x));
    setSearchParams(searchParams);
	logger.debug(`<<< Exiting handleSelectedRetries(value=${value})`);
  };
  const handleSelectedTriggerRules = (value: Array<string> | undefined) => {
	logger.debug(`>>> Entering handleSelectedTriggerRules(value=${value})`);
    searchParams.delete(TRIGGER_RULE);
    value?.forEach((x) => searchParams.append(TRIGGER_RULE, x));
    setSearchParams(searchParams);
	logger.debug(`<<< Exiting handleSelectedTriggerRules(value=${value})`);
  };
  const handleSelectedMapped = (value: string | undefined) => {
	logger.debug(`>>> Entering handleSelectedMapped(value=${value})`);
    searchParams.delete(MAPPED);
    if (value !== undefined) {
      searchParams.set(MAPPED, value);
    }
    setSearchParams(searchParams);
	logger.debug(`<<< Exiting handleSelectedMapped(value=${value})`);
  };

  const onClearFilters = () => {
	logger.debug('>>> Entering onClearFilters()');
    setSearchParams();
	logger.debug('<<< Exiting onClearFilters()');
  };

  const allOperatorNames: Array<string> = [
    ...new Set(tasksData?.tasks.map((task) => task.operator_name).filter((item) => item !== null) ?? []),
  ];
  const allTriggerRules: Array<string> = [
    ...new Set(tasksData?.tasks.map((task) => task.trigger_rule).filter((item) => item !== null) ?? []),
  ];
  const allRetryValues: Array<string> = [
    ...new Set(
      tasksData?.tasks.map((task) => task.retries?.toString()).filter((item) => item !== undefined) ?? [],
    ),
  ];
  const allMappedValues = [
    { key: "true", label: translate("mapped") },
    { key: "false", label: translate("notMapped") },
  ];
  const taskNamePattern = searchParams.get(NAME_PATTERN) ?? "";
logger.debug(`TaskFilters(tasksData=${tasksData}): taskNamePattern → ${taskNamePattern}`);
  const handleSearchChange = (value: string) => {
	logger.debug(`>>> Entering handleSearchChange(value=${value})`);
    if (value) {
      searchParams.set(NAME_PATTERN, value);
    } else {
      searchParams.delete(NAME_PATTERN);
    }
    searchParams.delete(OFFSET);
    setSearchParams(searchParams);
	logger.debug(`<<< Exiting handleSearchChange(value=${value})`);
  };

logger.debug(`<<< Exiting TaskFilters(tasksData=${tasksData})`);
  return (
    <>
      <HStack justifyContent="space-between" style={{ marginBottom: "5px" }}>
        <SearchBar
          defaultValue={taskNamePattern}
          hotkeyDisabled
          onChange={handleSearchChange}
          placeholder={translate("searchTasks")}
        />
        <Box>
          <ResetButton filterCount={searchParams.size} onClearFilters={onClearFilters} />
        </Box>
      </HStack>
      <HStack justifyContent="space-between">
        <AttrSelectFilterMulti
          dataTestId="operator-filter"
          displayPrefix={undefined}
          handleSelect={handleSelectedOperators}
          placeholderText={translate("selectOperator")}
          selectedValues={selectedOperators}
          values={allOperatorNames}
        />
        <AttrSelectFilterMulti
          dataTestId="trigger-rule-filter"
          displayPrefix={undefined}
          handleSelect={handleSelectedTriggerRules}
          placeholderText={translate("selectTriggerRules")}
          selectedValues={selectedTriggerRules}
          values={allTriggerRules}
        />
        <AttrSelectFilterMulti
          dataTestId="retries-filter"
          displayPrefix={translate("retries")}
          handleSelect={handleSelectedRetries}
          placeholderText={translate("selectRetryValues")}
          selectedValues={selectedRetries}
          values={allRetryValues}
        />
        <AttrSelectFilter
          handleSelect={handleSelectedMapped}
          placeholderText={translate("selectMapped")}
          selectedValue={selectedMapped}
          values={allMappedValues}
        />
      </HStack>
    </>
  );
};
