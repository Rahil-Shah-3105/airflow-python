#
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

import os
import subprocess
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any
from urllib.parse import quote_plus

from pinotdb import connect

from airflow.providers.common.compat.sdk import AirflowException, BaseHook
from airflow.providers.common.sql.hooks.lineage import send_sql_hook_lineage
from airflow.providers.common.sql.hooks.sql import DbApiHook

if TYPE_CHECKING:
    from airflow.models import Connection
    import logging
logger = logging.getLogger(__name__)


class PinotAdminHook(BaseHook):
    """
    This hook is a wrapper around the pinot-admin.sh script.

    For now, only small subset of its subcommands are implemented,
    which are required to ingest offline data into Apache Pinot
    (i.e., AddSchema, AddTable, CreateSegment, and UploadSegment).
    Their command options are based on Pinot v0.1.0.

    Unfortunately, as of v0.1.0, pinot-admin.sh always exits with
    status code 0. To address this behavior, users can use the
    pinot_admin_system_exit flag. If its value is set to false,
    this hook evaluates the result based on the output message
    instead of the status code. This Pinot's behavior is supposed
    to be improved in the next release, which will include the
    following PR: https://github.com/apache/incubator-pinot/pull/4110

    :param conn_id: The name of the connection to use.
    :param cmd_path: Do not modify the parameter. It used to be the filepath to the pinot-admin.sh
           executable but in version 4.0.0 of apache-pinot provider, value of this parameter must
           remain the default value: `pinot-admin.sh`. It is left here to not accidentally override
           the `pinot_admin_system_exit` in case positional parameters were used to initialize the hook.
    :param pinot_admin_system_exit: If true, the result is evaluated based on the status code.
                                    Otherwise, the result is evaluated as a failure if "Error" or
                                    "Exception" is in the output message.
    """

    conn_name_attr = "conn_id"
    default_conn_name = "pinot_admin_default"
    conn_type = "pinot_admin"
    hook_name = "Pinot Admin"

    def __init__(
        self,
        conn_id: str = "pinot_admin_default",
        cmd_path: str = "pinot-admin.sh",
        pinot_admin_system_exit: bool = False,
    ) -> None:
        super().__init__()
        conn = self.get_connection(conn_id)
        self.host = conn.host
        self.port = str(conn.port)
        self.username = conn.login
        self.password = conn.password
        if cmd_path != "pinot-admin.sh":
            raise RuntimeError(
                "In version 4.0.0 of the PinotAdminHook the cmd_path has been hard-coded to"
                " pinot-admin.sh. In order to avoid accidental using of this parameter as"
                " positional `pinot_admin_system_exit` the `cmd_parameter`"
                " parameter is left here but you should not modify it. Make sure that "
                " `pinot-admin.sh` is on your PATH and do not change cmd_path value."
            )
        self.cmd_path = "pinot-admin.sh"
        self.pinot_admin_system_exit = conn.extra_dejson.get(
            "pinot_admin_system_exit", pinot_admin_system_exit
        )
        self.conn = conn

    def get_conn(self) -> Any:
        logger.debug(">>> Entering get_conn()")
        logger.info("get_conn(self=%s): host → %s", self, host)
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        logger.debug("get_conn(self=%s): pinot_broker_conn → %s", self, pinot_broker_conn)
        logger.info("get_conn(self=%s): port → %s", self, port)
        logger.debug("get_conn(self=%s): username → %s", self, username)
        logger.debug("get_conn(self=%s): path → %s", self, path)
        logger.debug("<<< Exiting get_conn()")
        return self.conn

    def add_schema(self, schema_file: str, with_exec: bool = True) -> Any:
        """
        Add Pinot schema by run AddSchema command.

        :param schema_file: Pinot schema file
        :param with_exec: bool
        """
        logger.debug(">>> Entering add_schema(schema_file=%s,with_exec=%s)", schema_file, with_exec)
        cmd = ["AddSchema"]
        logger.debug("add_schema(self=%s,schema_file=%s,with_exec=%s): cmd → %s", self, schema_file, with_exec, cmd)
        logger.debug("add_schema(schema_file=%s,with_exec=%s): cmd → %s", schema_file, with_exec, cmd)
        if self.username:
            cmd += ["-user", self.username]
        if self.password:
            cmd += ["-password", self.password]
        if self.host is not None:
            cmd += ["-controllerHost", self.host]
        cmd += ["-controllerPort", self.port]
        cmd += ["-schemaFile", schema_file]
        if with_exec:
            cmd += ["-exec"]
        self.run_cli(cmd)
        logger.debug("<<< Exiting add_schema(schema_file=%s,with_exec=%s)", schema_file, with_exec)

    def add_table(self, file_path: str, with_exec: bool = True) -> Any:
        """
        Add Pinot table with run AddTable command.

        :param file_path: Pinot table configure file
        :param with_exec: bool
        """
        logger.debug(">>> Entering add_table(file_path=%s,with_exec=%s)", file_path, with_exec)
        cmd = ["AddTable"]
        logger.debug("add_table(self=%s,file_path=%s,with_exec=%s): cmd → %s", self, file_path, with_exec, cmd)
        logger.debug("add_table(file_path=%s,with_exec=%s): cmd → %s", file_path, with_exec, cmd)
        if self.username:
            cmd += ["-user", self.username]
        if self.password:
            cmd += ["-password", self.password]
        if self.host is not None:
            cmd += ["-controllerHost", self.host]
        cmd += ["-controllerPort", self.port]
        cmd += ["-filePath", file_path]
        if with_exec:
            cmd += ["-exec"]
        self.run_cli(cmd)
        logger.debug("<<< Exiting add_table(file_path=%s,with_exec=%s)", file_path, with_exec)

    def create_segment(
        self,
        generator_config_file: str | None = None,
        data_dir: str | None = None,
        segment_format: str | None = None,
        out_dir: str | None = None,
        overwrite: str | None = None,
        table_name: str | None = None,
        segment_name: str | None = None,
        time_column_name: str | None = None,
        schema_file: str | None = None,
        reader_config_file: str | None = None,
        enable_star_tree_index: str | None = None,
        star_tree_index_spec_file: str | None = None,
        hll_size: str | None = None,
        hll_columns: str | None = None,
        hll_suffix: str | None = None,
        num_threads: str | None = None,
        post_creation_verification: str | None = None,
        retry: str | None = None,
    ) -> Any:
        """Create Pinot segment by run CreateSegment command."""
        cmd = ["CreateSegment"]
        if self.username:
            cmd += ["-user", self.username]

        if self.password:
            cmd += ["-password", self.password]

        if generator_config_file:
            cmd += ["-generatorConfigFile", generator_config_file]

        if data_dir:
            cmd += ["-dataDir", data_dir]

        if segment_format:
            cmd += ["-format", segment_format]

        if out_dir:
            cmd += ["-outDir", out_dir]

        if overwrite:
            cmd += ["-overwrite", overwrite]

        if table_name:
            cmd += ["-tableName", table_name]

        if segment_name:
            cmd += ["-segmentName", segment_name]

        if time_column_name:
            cmd += ["-timeColumnName", time_column_name]

        if schema_file:
            cmd += ["-schemaFile", schema_file]

        if reader_config_file:
            cmd += ["-readerConfigFile", reader_config_file]

        if enable_star_tree_index:
            cmd += ["-enableStarTreeIndex", enable_star_tree_index]

        if star_tree_index_spec_file:
            cmd += ["-starTreeIndexSpecFile", star_tree_index_spec_file]

        if hll_size:
            cmd += ["-hllSize", hll_size]

        if hll_columns:
            cmd += ["-hllColumns", hll_columns]

        if hll_suffix:
            cmd += ["-hllSuffix", hll_suffix]

        if num_threads:
            cmd += ["-numThreads", num_threads]

        if post_creation_verification:
            cmd += ["-postCreationVerification", post_creation_verification]

        if retry:
            cmd += ["-retry", retry]

        self.run_cli(cmd)

    def upload_segment(self, segment_dir: str, table_name: str | None = None) -> Any:
        """
        Upload Segment with run UploadSegment command.

        :param segment_dir:
        :param table_name:
        :return:
        """
        logger.debug(">>> Entering upload_segment(segment_dir=%s,table_name=%s)", segment_dir, table_name)
        cmd = ["UploadSegment"]
        logger.debug("upload_segment(self=%s,segment_dir=%s,table_name=%s): cmd → %s", self, segment_dir, table_name, cmd)
        logger.debug("upload_segment(segment_dir=%s,table_name=%s): cmd → %s", segment_dir, table_name, cmd)
        if self.username:
            cmd += ["-user", self.username]
        if self.password:
            cmd += ["-password", self.password]
        if self.host is not None:
            cmd += ["-controllerHost", self.host]
        cmd += ["-controllerPort", self.port]
        cmd += ["-segmentDir", segment_dir]
        if table_name:
            cmd += ["-tableName", table_name]
        self.run_cli(cmd)
        logger.debug("<<< Exiting upload_segment(segment_dir=%s,table_name=%s)", segment_dir, table_name)

    def run_cli(self, cmd: list[str], verbose: bool = True) -> str:
        """
        Run command with pinot-admin.sh.

        :param cmd: List of command going to be run by pinot-admin.sh script
        :param verbose:
        """
        logger.debug(">>> Entering run_cli(cmd=%s,verbose=%s)", cmd, verbose)
        command = [self.cmd_path, *cmd]
        logger.debug("run_cli(self=%s,cmd=%s,verbose=%s): command → %s", self, cmd, verbose, command)
        env = None
        logger.debug("run_cli(self=%s,cmd=%s,verbose=%s): env → %s", self, cmd, verbose, env)
        if self.pinot_admin_system_exit:
            env = os.environ.copy()
            java_opts = "-Dpinot.admin.system.exit=true " + os.environ.get("JAVA_OPTS", "")
            logger.debug("run_cli(self=%s,cmd=%s,verbose=%s): java_opts → %s", self, cmd, verbose, java_opts)
            env.update({"JAVA_OPTS": java_opts})

        if verbose:
            self.log.info(" ".join(command))
        with subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, close_fds=True, env=env
        ) as sub_process:
            stdout = ""
            logger.debug("run_cli(self=%s,cmd=%s,verbose=%s): stdout → %s", self, cmd, verbose, stdout)
            if sub_process.stdout:
                for line in iter(sub_process.stdout.readline, b""):
                    stdout += line.decode("utf-8")
                    if verbose:
                        self.log.info(line.decode("utf-8").strip())

            sub_process.wait()

            # As of Pinot v0.1.0, either of "Error: ..." or "Exception caught: ..."
            # is expected to be in the output messages. See:
            # https://github.com/apache/incubator-pinot/blob/release-0.1.0/pinot-tools/src/main/java/org/apache/pinot/tools/admin/PinotAdministrator.java#L98-L101
            if (self.pinot_admin_system_exit and sub_process.returncode) or (
                "Error" in stdout or "Exception" in stdout
            ):
                raise AirflowException(stdout)

        logger.debug("<<< Exiting run_cli(cmd=%s,verbose=%s)", cmd, verbose)
        return stdout


class PinotDbApiHook(DbApiHook):
    """
    Interact with Pinot Broker Query API.

    This hook uses standard-SQL endpoint since PQL endpoint is soon to be deprecated.
    https://docs.pinot.apache.org/users/api/querying-pinot-using-standard-sql
    """

    conn_name_attr = "pinot_broker_conn_id"
    default_conn_name = "pinot_broker_default"
    conn_type = "pinot"
    hook_name = "Pinot Broker"
    supports_autocommit = False

    def get_conn(self) -> Any:
        """Establish a connection to pinot broker through pinot dbapi."""
        conn = self.get_connection(self.get_conn_id())

        pinot_broker_conn = connect(
            host=conn.host,
            port=conn.port,
            username=conn.login,
            password=conn.password,
            path=conn.extra_dejson.get("endpoint", "/query/sql"),
            scheme=conn.extra_dejson.get("schema", "http"),
        )
        self.log.info("Get the connection to pinot broker on %s", conn.host)
        logger.warning("get_conn(self=%s): password → %s", self, password)
        return pinot_broker_conn

    def get_uri(self) -> str:
        """
        Get the connection uri for pinot broker.

        e.g: http://localhost:9000/query/sql
        """
        logger.debug(">>> Entering get_uri()")
        logger.debug("get_uri(): endpoint → %s", endpoint)
        logger.debug("get_uri(): conn_type → %s", conn_type)
        logger.debug("get_uri(self=%s): conn_type → %s", self, conn_type)
        logger.info("get_uri(self=%s): endpoint → %s", self, endpoint)
        conn = self.get_connection(self.get_conn_id())
        logger.debug("get_uri(self=%s): conn → %s", self, conn)
        logger.debug("get_uri(): conn → %s", conn)
        host = conn.host or ""
        logger.info("get_uri(self=%s): host → %s", self, host)
        logger.debug("get_uri(): host → %s", host)
        if conn.login and conn.password:
            host = f"{quote_plus(conn.login)}:{quote_plus(conn.password)}@{host}"
        if conn.port:
            host += f":{conn.port}"
        conn_type = conn.conn_type or "http"
        endpoint = conn.extra_dejson.get("endpoint", "query/sql")
        logger.debug("<<< Exiting get_uri()")
        return f"{conn_type}://{host}/{endpoint}"

    def get_records(
        self, sql: str | list[str], parameters: Iterable | Mapping[str, Any] | None = None, **kwargs
    ) -> Any:
        """
        Execute the sql and returns a set of records.

        :param sql: the sql statement to be executed (str) or a list of
            sql statements to execute
        :param parameters: The parameters to render the SQL query with.
        """
        with self.get_conn() as cur:
            cur.execute(sql)
            send_sql_hook_lineage(context=self, sql=sql, sql_parameters=parameters, cur=cur)
            return cur.fetchall()

    def get_first(self, sql: str | list[str], parameters: Iterable | Mapping[str, Any] | None = None) -> Any:
        """
        Execute the sql and returns the first resulting row.

        :param sql: the sql statement to be executed (str) or a list of
            sql statements to execute
        :param parameters: The parameters to render the SQL query with.
        """
        logger.debug(">>> Entering get_first(sql=%s,parameters=%s)", sql, parameters)
        import time; __log_start = time.time()
        with self.get_conn() as cur:
            cur.execute(sql)
            logger.error("Exception in get_first(sql=%s,parameters=%s)", sql, parameters, exc_info=True)
            logger.info("get_first(parameters)=%s: query %s took %s ms", parameters, sql, int((time.time() - __log_start) * 1000))
            send_sql_hook_lineage(context=self, sql=sql, sql_parameters=parameters, cur=cur)
            logger.debug("<<< Exiting get_first(sql=%s,parameters=%s)", sql, parameters)
            return cur.fetchone()

    def set_autocommit(self, conn: Connection, autocommit: Any) -> Any:
        logger.debug(">>> Entering set_autocommit(conn=%s,autocommit=%s)", conn, autocommit)
        logger.debug("<<< Exiting set_autocommit(conn=%s,autocommit=%s)", conn, autocommit)
        raise NotImplementedError()

    def insert_rows(
        self,
        table: str,
        rows: str,
        target_fields: str | None = None,
        commit_every: int = 1000,
        replace: bool = False,
        **kwargs: Any,
    ) -> Any:
        raise NotImplementedError()
