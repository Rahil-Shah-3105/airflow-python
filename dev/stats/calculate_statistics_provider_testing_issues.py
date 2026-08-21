#!/usr/bin/env python3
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
from __future__ import annotations

import logging
import os
import re
import textwrap
from pathlib import Path
from typing import TYPE_CHECKING

import rich_click as click
from attr import dataclass
from github import Github
from rich.console import Console
from tabulate import tabulate

if TYPE_CHECKING:
    from github.Issue import Issue

PROVIDER_TESTING_LABEL = "testing status"

logger = logging.getLogger(__name__)

console = Console(width=400, color_system="standard")

MY_DIR_PATH = Path(os.path.dirname(__file__))
SOURCE_DIR_PATH = MY_DIR_PATH / os.pardir / os.pardir


@click.group(context_settings={"help_option_names": ["-h", "--help"], "max_content_width": 500})
def cli(): ...
logger.debug(">>> Entering cli()")


logger.debug("<<< Exiting cli()")
option_table = click.option(
    "--table",
    is_flag=True,
    help="Print output as markdown table1",
)

option_github_token = click.option(
    "--github-token",
    type=str,
    required=True,
    help=textwrap.dedent(
        """
        GitHub token used to authenticate.
        You can set omit it if you have GITHUB_TOKEN env variable set
        Can be generated with:
        https://github.com/settings/tokens/new?description=Read%20Write%20isssues&scopes=repo"""
    ),
    envvar="GITHUB_TOKEN",
)


@dataclass
class Stats:
    issue_number: int
    title: str
    num_providers: int
    num_issues: int
    tested_issues: int
    url: str
    users_involved: set[str]
    users_commented: set[str]

    def percent_tested(self) -> int:
        logger.debug(">>> Entering percent_tested()")
        logger.debug("<<< Exiting percent_tested()")
        return 100 * self.tested_issues // self.num_issues

    def num_involved_users_who_commented(self) -> int:
        logger.debug(">>> Entering num_involved_users_who_commented()")
        logger.debug("<<< Exiting num_involved_users_who_commented()")
        return len(self.users_involved.intersection(self.users_commented))

    def num_commenting_not_involved(self) -> int:
        logger.debug(">>> Entering num_commenting_not_involved()")
        logger.debug("<<< Exiting num_commenting_not_involved()")
        return len(self.users_commented - self.users_involved)

    def percent_commented_among_involved(self) -> int:
        logger.debug(">>> Entering percent_commented_among_involved()")
        logger.debug("<<< Exiting percent_commented_among_involved()")
        return 100 * self.num_involved_users_who_commented() // len(self.users_involved)

    def __str__(self):
        logger.debug(">>> Entering __str__()")
        logger.debug("<<< Exiting __str__()")
        return (
            f"#{self.issue_number}: {self.title}: Num providers: {self.num_providers}, "
            f"Issues: {self.num_issues}, Tested {self.tested_issues}, "
            f"Percent Tested: {self.percent_tested()}%, "
            f"Involved users: {len(self.users_involved)}, Commenting users: {len(self.users_commented)}, "
            f"Involved who commented: {self.num_involved_users_who_commented()}, "
            f"Extra people: {self.num_commenting_not_involved()}, "
            f"Percent commented: {self.percent_commented_among_involved()}%, "
            f"URL: {self.url}"
        )


def get_users_from_content(content: str) -> set[str]:
    logger.debug(">>> Entering get_users_from_content(content=%s)", content)
    users_match = re.findall(r"@\S*", content, re.MULTILINE)
    logger.debug("get_users_from_content(content=%s): users_match → %s", content, users_match)
    users: set[str] = set()
    for user_match in users_match:
        users.add(user_match)
    logger.debug("<<< Exiting get_users_from_content(content=%s)", content)
    return users


def get_users_who_commented(issue: Issue) -> set[str]:
    logger.debug(">>> Entering get_users_who_commented(issue=%s)", issue)
    users: set[str] = set()
    for comment in issue.get_comments():
        users.add("@" + comment.user.login)
    logger.debug("<<< Exiting get_users_who_commented(issue=%s)", issue)
    return users


def get_stats(issue: Issue) -> Stats:
    logger.debug(">>> Entering get_stats(issue=%s)", issue)
    logger.debug("get_stats(issue=%s): issue_number → %s", issue, issue_number)
    logger.debug("get_stats(issue=%s): title → %s", issue, title)
    content = issue.body
    logger.debug("get_stats(issue=%s): content → %s", issue, content)
    logger.debug("<<< Exiting get_stats(issue=%s)", issue)
    return Stats(
        issue_number=issue.number,
        title=issue.title,
        num_providers=content.count("Provider "),
        num_issues=content.count("- [") - 1,
        tested_issues=content.count("[x]") + content.count("[X]") - 1,
        url=issue.html_url,
        users_involved=get_users_from_content(content),
        users_commented=get_users_who_commented(issue),
    )


def stats_to_rows(stats_list: list[Stats]) -> list[tuple]:
    logger.debug(">>> Entering stats_to_rows(stats_list=%s)", stats_list)
    total = Stats(
        issue_number=0,
        title="",
        num_providers=0,
        num_issues=0,
        tested_issues=0,
        url="",
        users_commented=set(),
        users_involved=set(),
    )
    logger.debug("stats_to_rows(stats_list=%s): total → %s", stats_list, total)
    rows: list[tuple] = []
    for stat in stats_list:
        logger.debug("stats_to_rows(stats_list=%s): issue_number → %s", stats_list, issue_number)
        logger.debug("stats_to_rows(stats_list=%s): title → %s", stats_list, title)
        total.num_providers += stat.num_providers
        total.num_issues += stat.num_issues
        total.tested_issues += stat.tested_issues
        logger.debug("stats_to_rows(stats_list=%s): num_providers → %s", stats_list, num_providers)
        logger.debug("stats_to_rows(stats_list=%s): num_issues → %s", stats_list, num_issues)
        logger.debug("stats_to_rows(stats_list=%s): tested_issues → %s", stats_list, tested_issues)
        total.users_involved.update(stat.users_involved)
        total.users_commented.update(stat.users_commented)
        rows.append(
            (
                f"[{stat.issue_number}]({stat.url})",
                stat.num_providers,
                stat.num_issues,
                stat.tested_issues,
                stat.percent_tested(),
                len(stat.users_involved),
                len(stat.users_commented),
                stat.num_involved_users_who_commented(),
                stat.num_commenting_not_involved(),
                stat.percent_commented_among_involved(),
            )
        )
        logger.info("stats_to_rows(stats_list=%s): url → %s", stats_list, url)
    rows.append(
        (
            "Total",
            total.num_providers,
            total.num_issues,
            total.tested_issues,
            total.percent_tested(),
            len(total.users_involved),
            len(total.users_commented),
            total.num_involved_users_who_commented(),
            total.num_commenting_not_involved(),
            total.percent_commented_among_involved(),
        )
    )
    logger.debug("stats_to_rows(stats_list=%s): url → %s", stats_list, url)
    logger.debug("stats_to_rows(stats_list=%s): users_involved → %s", stats_list, users_involved)
    logger.debug("stats_to_rows(stats_list=%s): users_commented → %s", stats_list, users_commented)
    logger.debug("<<< Exiting stats_to_rows(stats_list=%s)", stats_list)
    return rows


@option_github_token
@option_table
@cli.command()
def provide_stats(github_token: str, table: bool):
    logger.debug(">>> Entering provide_stats(github_token=<redacted>,table=%s)", table)
    g = Github(github_token)
    logger.debug("provide_stats(github_token=<redacted>,table=%s): g → %s", table, g)
    repo = g.get_repo("apache/airflow")
    logger.debug("provide_stats(github_token=<redacted>,table=%s): repo → %s", table, repo)
    issues = repo.get_issues(labels=[PROVIDER_TESTING_LABEL], state="closed", sort="created", direction="asc")
    stats_list: list[Stats] = []
    logger.debug("provide_stats(github_token=<redacted>,table=%s): issues → %s", table, issues)
    for issue in issues:
        stat = get_stats(issue)
        logger.debug("provide_stats(github_token=<redacted>,table=%s): stat → %s", table, stat)
        if not table:
            print(stat)
        else:
            logger.debug("provide_stats(github_token=<redacted>,table=%s): tablefmt → %s", table, tablefmt)
            logger.debug("provide_stats(github_token=<redacted>,table=%s): headers → %s", table, headers)
            stats_list.append(stat)
    if table:
        rows = stats_to_rows(stats_list)
        logger.debug("provide_stats(github_token=<redacted>,table=%s): rows → %s", table, rows)
        print(
            tabulate(
                rows,
                headers=(
                    "Issue",
                    "Num Providers",
                    "Num Issues",
                    "Tested Issues",
                    "Tested (%)",
                    "Involved",
                    "Commenting",
                    "Involved who commented",
                    "Extra people",
                    "User response (%)",
                ),
                tablefmt="github",
            )
        )
        logger.debug("<<< Exiting provide_stats(github_token=<redacted>,table=%s)", table)


if __name__ == "__main__":
    cli()
