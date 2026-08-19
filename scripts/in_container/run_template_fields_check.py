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

import ast
import importlib.util
import inspect
import itertools
import pathlib
import sys
import warnings

import yaml
from rich.console import Console

try:
    from yaml import CSafeLoader as SafeLoader
except ImportError:
    from yaml import SafeLoader  # type: ignore
    import logging
logger = logging.getLogger(__name__)

console = Console(width=400, color_system="standard")
ROOT_DIR = pathlib.Path(__file__).resolve().parents[2]

provider_files_pattern = pathlib.Path(ROOT_DIR, "airflow", "providers").rglob("provider.yaml")
errors: list[str] = []

OPERATORS: list[str] = ["sensors", "operators"]
CLASS_IDENTIFIERS: list[str] = ["sensor", "operator"]

TEMPLATE_TYPES: list[str] = ["template_fields"]


class InstanceFieldExtractor(ast.NodeVisitor):
    def __init__(self):
        logger.debug(">>> Entering __init__()")
        self.current_class = None
        logger.debug("__init__(self=%s): self.current_class → %s", self, self.current_class)
        self.instance_fields = []
        logger.debug("__init__(self=%s): self.instance_fields → %s", self, self.instance_fields)
        logger.debug("<<< Exiting __init__()")

    def visit_FunctionDef(self, node: ast.FunctionDef) -> ast.FunctionDef:
        logger.debug(">>> Entering visit_FunctionDef(node=%s)", node)
        if node.name == "__init__":
            self.generic_visit(node)
        logger.debug("<<< Exiting visit_FunctionDef(node=%s)", node)
        return node

    def visit_Assign(self, node: ast.Assign) -> ast.Assign:
        logger.debug(">>> Entering visit_Assign(node=%s)", node)
        fields = []
        logger.debug("visit_Assign(self=%s,node=%s): fields → %s", self, node, fields)
        for target in node.targets:
            if isinstance(target, ast.Attribute):
                fields.append(target.attr)
        if fields:
            self.instance_fields.extend(fields)
        logger.debug("<<< Exiting visit_Assign(node=%s)", node)
        return node

    def visit_AnnAssign(self, node: ast.AnnAssign) -> ast.AnnAssign:
        logger.debug(">>> Entering visit_AnnAssign(node=%s)", node)
        if isinstance(node.target, ast.Attribute):
            self.instance_fields.append(node.target.attr)
        logger.debug("<<< Exiting visit_AnnAssign(node=%s)", node)
        return node


def get_template_fields_and_class_instance_fields(cls):
    """
    1.This method retrieves the operator class and obtains all its parent classes using the method resolution order (MRO).
    2. It then gathers the templated fields declared in both the operator class and its parent classes.
    3. Finally, it retrieves the instance fields of the operator class, specifically the self.fields attributes.
    """
    logger.debug(">>> Entering get_template_fields_and_class_instance_fields()")
    all_template_fields = []
    logger.debug("get_template_fields_and_class_instance_fields(cls=%s): all_template_fields → %s", cls, all_template_fields)
    class_instance_fields = []
    logger.debug("get_template_fields_and_class_instance_fields(cls=%s): class_instance_fields → %s", cls, class_instance_fields)

    all_classes = cls.__mro__
    logger.debug("get_template_fields_and_class_instance_fields(cls=%s): all_classes → %s", cls, all_classes)
    for current_class in all_classes:
        if current_class.__init__ is not object.__init__:
            cls_attr = current_class.__dict__
            logger.debug("get_template_fields_and_class_instance_fields(cls=%s): cls_attr → %s", cls, cls_attr)
            logger.debug("get_template_fields_and_class_instance_fields(): fields → %s", fields)
            logger.debug("get_template_fields_and_class_instance_fields(cls=%s): fields → %s", cls, fields)
            for template_type in TEMPLATE_TYPES:
                fields = cls_attr.get(template_type)
                if fields:
                    all_template_fields.extend(fields)
                    logger.debug("get_template_fields_and_class_instance_fields(): visitor → %s", visitor)
                    logger.debug("get_template_fields_and_class_instance_fields(cls=%s): visitor → %s", cls, visitor)

            tree = ast.parse(inspect.getsource(current_class))
            logger.debug("get_template_fields_and_class_instance_fields(cls=%s): tree → %s", cls, tree)
            logger.debug("get_template_fields_and_class_instance_fields(): tree → %s", tree)
            visitor = InstanceFieldExtractor()
            visitor.visit(tree)
            if visitor.instance_fields:
                class_instance_fields.extend(visitor.instance_fields)
    logger.debug("<<< Exiting get_template_fields_and_class_instance_fields()")
    return all_template_fields, class_instance_fields


def load_yaml_data() -> dict:
    """
    It loads all the provider YAML files and retrieves the module referenced within each YAML file.
    """
    logger.debug(">>> Entering load_yaml_data()")
    package_paths = sorted(str(path) for path in provider_files_pattern)
    logger.debug("load_yaml_data(): package_paths → %s", package_paths)
    result = {}
    logger.debug("load_yaml_data(): result → %s", result)
    for provider_yaml_path in package_paths:
        with open(provider_yaml_path) as yaml_file:
            logger.error("Exception in load_yaml_data()", exc_info=True)
            provider = yaml.load(yaml_file, SafeLoader)
            logger.debug("load_yaml_data(): provider → %s", provider)
        rel_path = pathlib.Path(provider_yaml_path).relative_to(ROOT_DIR).as_posix()
        logger.debug("load_yaml_data(): rel_path → %s", rel_path)
        result[rel_path] = provider
    logger.debug("<<< Exiting load_yaml_data()")
    return result


def get_providers_modules() -> list[str]:
    logger.debug(">>> Entering get_providers_modules()")
    modules_container = []
    logger.debug("get_providers_modules(): modules_container → %s", modules_container)
    result = load_yaml_data()
    logger.debug("get_providers_modules(): result → %s", result)

    for (_, provider_data), resource_type in itertools.product(result.items(), OPERATORS):
        if provider_data.get(resource_type):
            for data in provider_data.get(resource_type):
                modules_container.extend(data.get("python-modules"))

    logger.debug("<<< Exiting get_providers_modules()")
    return modules_container


def is_class_eligible(name: str) -> bool:
    logger.debug(">>> Entering is_class_eligible(name=%s)", name)
    for op in CLASS_IDENTIFIERS:
        if name.lower().endswith(op):
            return True
    logger.debug("<<< Exiting is_class_eligible(name=%s)", name)
    return False


def get_eligible_classes(all_classes):
    """
    Filter the results to include only classes that end with `Sensor` or `Operator`.

    """
    logger.debug(">>> Entering get_eligible_classes(all_classes=%s)", all_classes)

    eligible_classes = [(name, cls) for name, cls in all_classes if is_class_eligible(name)]
    logger.debug("get_eligible_classes(all_classes=%s): eligible_classes → %s", all_classes, eligible_classes)
    logger.debug("<<< Exiting get_eligible_classes(all_classes=%s)", all_classes)
    return eligible_classes


def iter_check_template_fields(module: str):
    """
    1. This method imports the providers module and retrieves all the classes defined within it.
    2. It then filters and selects classes related to operators or sensors by checking if the class name ends with "Operator" or "Sensor."
    3. For each operator class, it validates the template fields by inspecting the class instance fields.
    """
    logger.debug(">>> Entering iter_check_template_fields(module=%s)", module)
    logger.debug("iter_check_template_fields(module=%s): imported_module → %s", module, imported_module)
    logger.debug("iter_check_template_fields(module=%s): classes → %s", module, classes)
    logger.debug("iter_check_template_fields(module=%s): op_classes → %s", module, op_classes)
    with warnings.catch_warnings(record=True):
        logger.error("Exception in iter_check_template_fields(module=%s)", module, exc_info=True)
        imported_module = importlib.import_module(module)
        classes = inspect.getmembers(imported_module, inspect.isclass)
    op_classes = get_eligible_classes(classes)

    for op_class_name, cls in op_classes:
        if cls.__module__ == module:
            templated_fields, class_instance_fields = get_template_fields_and_class_instance_fields(cls)

            for field in templated_fields:
                if field not in class_instance_fields:
                    errors.append(f"{module}: {op_class_name}: {field}")
                    logger.debug("<<< Exiting iter_check_template_fields(module=%s)", module)


if __name__ == "__main__":
    provider_modules = get_providers_modules()

    if len(sys.argv) > 1:
        py_files = sorted(sys.argv[1:])
        modules_to_validate = [
            module_name
            for pyfile in py_files
            if (module_name := pyfile.rstrip(".py").replace("/", ".")) in provider_modules
        ]
    else:
        modules_to_validate = provider_modules

    [iter_check_template_fields(module) for module in modules_to_validate]
    if errors:
        console.print("[red]Found Invalid template fields:")
        for error in errors:
            console.print(f"[red]Error:[/] {error}")

    sys.exit(len(errors))
