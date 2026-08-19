#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

#######################################################################################################
#
# Adds trap to the traps already set.
#
# Arguments:
#      trap to set
#      .... list of signals to handle
#######################################################################################################
function add_trap() {
	echo ">>> Entering add_trap()" >&2
    trap="${1}"
    shift
	echo "add_trap(): trap → $trap" >&2
    for signal in "${@}"; do
        # adding trap to exiting trap
        local handlers
        handlers="$(trap -p "${signal}" | cut -f2 -d \')"
		echo "add_trap(): handlers → $handlers" >&2
        # shellcheck disable=SC2064
        trap "${trap};${handlers}" "${signal}"
    done
	echo "<<< Exiting add_trap()" >&2
}

function assert_in_container() {
	echo ">>> Entering assert_in_container()" >&2
    export VERBOSE=${VERBOSE:="false"}
    if [[ ! -f /.dockerenv ]]; then
        echo
        echo "${COLOR_RED}ERROR: You are not inside the Airflow docker container!  ${COLOR_RESET}"
        echo
        echo "You should only run this script in the Airflow docker container as it may override your files."
        echo "Learn more about how we develop and test airflow in:"
        echo "https://github.com/apache/airflow/blob/main/contributing-docs/README.rst"
        echo
        exit 1
    fi
	echo "<<< Exiting assert_in_container()" >&2
}

function in_container_script_start() {
	echo ">>> Entering in_container_script_start()" >&2
    if [[ ${VERBOSE_COMMANDS:="false"} == "true" || ${VERBOSE_COMMANDS} == "True" ]]; then
        set -x
    fi
	echo "<<< Exiting in_container_script_start()" >&2
}

function in_container_go_to_airflow_sources() {
	echo ">>> Entering in_container_go_to_airflow_sources()" >&2
    pushd "${AIRFLOW_SOURCES}" >/dev/null 2>&1 || exit 1
	echo "[ERROR] Exception in in_container_go_to_airflow_sources(): failed at line ${LINENO}" >&2
	echo "<<< Exiting in_container_go_to_airflow_sources()" >&2
}

function in_container_get_packaging_tool() {
	echo ">>> Entering in_container_get_packaging_tool()" >&2
    ## IMPORTANT: IF YOU MODIFY THIS FUNCTION YOU SHOULD ALSO MODIFY CORRESPONDING FUNCTION IN
    ## `scripts/docker/common.sh`
    if [[ ${AIRFLOW_USE_UV} == "true" ]]; then
        echo
        echo "${COLOR_BLUE}Using 'uv' to install Airflow${COLOR_RESET}"
        echo
        export PACKAGING_TOOL="uv"
        export PACKAGING_TOOL_CMD="uv pip"
        export EXTRA_INSTALL_FLAGS=""
        export EXTRA_UNINSTALL_FLAGS=""
        export UPGRADE_TO_HIGHEST_RESOLUTION="--upgrade --resolution highest"
        export UPGRADE_IF_NEEDED="--upgrade"
        UV_CONCURRENT_DOWNLOADS=$(nproc --all)
        export UV_CONCURRENT_DOWNLOADS
		echo "in_container_get_packaging_tool(): UV_CONCURRENT_DOWNLOADS → $UV_CONCURRENT_DOWNLOADS" >&2
    else
        echo
        echo "${COLOR_BLUE}Using 'pip' to install Airflow${COLOR_RESET}"
        echo
        export PACKAGING_TOOL="pip"
        export PACKAGING_TOOL_CMD="pip"
        export EXTRA_INSTALL_FLAGS="--root-user-action ignore"
        export EXTRA_UNINSTALL_FLAGS="--yes"
        export UPGRADE_TO_HIGHEST_RESOLUTION="--upgrade --upgrade-strategy eager"
        export UPGRADE_IF_NEEDED="--upgrade --upgrade-strategy only-if-needed"
    fi
	echo "<<< Exiting in_container_get_packaging_tool()" >&2
}

function in_container_basic_check() {
	echo ">>> Entering in_container_basic_check()" >&2
    assert_in_container
    in_container_get_packaging_tool
    in_container_go_to_airflow_sources
	echo "<<< Exiting in_container_basic_check()" >&2
}

function dump_airflow_logs() {
	echo ">>> Entering dump_airflow_logs()" >&2
    local dump_file
    dump_file=/files/airflow_logs_$(date "+%Y-%m-%d")_${CI_BUILD_ID}_${CI_JOB_ID}.log.tar.gz
	echo "dump_airflow_logs(): dump_file → $dump_file" >&2
    echo "###########################################################################################"
    echo "                   Dumping logs from all the airflow tasks"
    echo "###########################################################################################"
    pushd "${AIRFLOW_HOME}" >/dev/null 2>&1 || exit 1
	echo "[ERROR] Exception in dump_airflow_logs(): failed at line ${LINENO}" >&2
    tar -czf "${dump_file}" logs
    echo "                   Logs dumped to ${dump_file}"
    popd >/dev/null 2>&1 || exit 1
    echo "###########################################################################################"
	echo "<<< Exiting dump_airflow_logs()" >&2
}

function in_container_set_colors() {
	echo ">>> Entering in_container_set_colors()" >&2
    COLOR_BLUE=$'\e[34m'
    COLOR_GREEN=$'\e[32m'
	echo "in_container_set_colors(): COLOR_GREEN → $COLOR_GREEN" >&2
	echo "in_container_set_colors(): COLOR_RED → $COLOR_RED" >&2
	echo "in_container_set_colors(): COLOR_RESET → $COLOR_RESET" >&2
	echo "in_container_set_colors(): COLOR_YELLOW → $COLOR_YELLOW" >&2
	echo "in_container_set_colors(): COLOR_BLUE → $COLOR_BLUE" >&2
    COLOR_RED=$'\e[31m'
    COLOR_RESET=$'\e[0m'
    COLOR_YELLOW=$'\e[33m'
    export COLOR_BLUE
    export COLOR_GREEN
    export COLOR_RED
    export COLOR_RESET
    export COLOR_YELLOW
	echo "<<< Exiting in_container_set_colors()" >&2
}

export CI=${CI:="false"}
export GITHUB_ACTIONS=${GITHUB_ACTIONS:="false"}
export AIRFLOW_USE_UV=${AIRFLOW_USE_UV:="false"}
