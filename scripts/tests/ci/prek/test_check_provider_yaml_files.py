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

from ci.prek.check_provider_yaml_files import _resolve_provider_yaml_files


def _touch(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()


class TestResolveProviderYamlFiles:
    def test_provider_yaml_path_preserved(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        _touch(tmp_path / "samba" / "provider.yaml")

        result = _resolve_provider_yaml_files(["samba/provider.yaml"])

        assert result == ["samba/provider.yaml"]

    def test_top_level_provider_hook_file_resolves(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        _touch(tmp_path / "samba" / "provider.yaml")
        _touch(tmp_path / "samba" / "src" / "airflow" / "providers" / "samba" / "hooks" / "samba.py")

        result = _resolve_provider_yaml_files(["samba/src/airflow/providers/samba/hooks/samba.py"])

        assert result == ["samba/provider.yaml"]

    def test_nested_namespace_provider_hook_file_resolves_without_known_list(self, tmp_path, monkeypatch):
        # ibm/mq is a nested namespace provider; this must resolve purely from the
        # actual provider.yaml location on disk, with no hardcoded namespace list.
        monkeypatch.chdir(tmp_path)
        _touch(tmp_path / "ibm" / "mq" / "provider.yaml")
        _touch(tmp_path / "ibm" / "mq" / "src" / "airflow" / "providers" / "ibm" / "mq" / "hooks" / "mq.py")

        result = _resolve_provider_yaml_files(["ibm/mq/src/airflow/providers/ibm/mq/hooks/mq.py"])

        assert result == ["ibm/mq/provider.yaml"]

    def test_mixed_input_dedups_and_sorts(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        _touch(tmp_path / "samba" / "provider.yaml")
        _touch(tmp_path / "samba" / "src" / "airflow" / "providers" / "samba" / "hooks" / "samba.py")
        _touch(tmp_path / "ibm" / "mq" / "provider.yaml")
        _touch(tmp_path / "ibm" / "mq" / "src" / "airflow" / "providers" / "ibm" / "mq" / "hooks" / "mq.py")

        result = _resolve_provider_yaml_files(
            [
                "samba/provider.yaml",
                "samba/src/airflow/providers/samba/hooks/samba.py",
                "ibm/mq/src/airflow/providers/ibm/mq/hooks/mq.py",
            ]
        )

        assert result == ["ibm/mq/provider.yaml", "samba/provider.yaml"]

    def test_no_provider_yaml_found_is_skipped(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        _touch(tmp_path / "unrelated" / "hooks" / "hook.py")

        result = _resolve_provider_yaml_files(["unrelated/hooks/hook.py"])

        assert result == []
