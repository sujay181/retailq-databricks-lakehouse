"""Static checks on the Asset Bundle and the pipeline sources.

The pipeline files only run inside Databricks, so unit tests never execute them.
These checks catch the mistakes that would otherwise surface only on deploy:
an undeclared variable, a wrong path, or an import of a retailq name that does not exist.
"""

import ast
import importlib
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
RESOURCE_FILES = sorted((ROOT / "resources").glob("*.yml"))
PIPELINE_FILES = sorted((ROOT / "src/pipelines").rglob("*.py"))


def _bundle_text() -> str:
    return "\n".join(p.read_text() for p in [ROOT / "databricks.yml", *RESOURCE_FILES])


def test_every_variable_used_is_declared():
    declared = set(yaml.safe_load((ROOT / "databricks.yml").read_text())["variables"])
    used = set(re.findall(r"\$\{var\.(\w+)\}", _bundle_text()))
    assert used <= declared, f"undeclared: {used - declared}"


def test_every_declared_variable_is_used():
    declared = set(yaml.safe_load((ROOT / "databricks.yml").read_text())["variables"])
    used = set(re.findall(r"\$\{var\.(\w+)\}", _bundle_text()))
    assert declared <= used, f"unused: {declared - used}"


@pytest.mark.parametrize("resource_file", RESOURCE_FILES, ids=lambda p: p.name)
def test_relative_paths_exist(resource_file):
    for rel in re.findall(r"(\.\./[\w./-]+)", resource_file.read_text()):
        target = (resource_file.parent / rel.rstrip("*").rstrip("/")).resolve()
        assert target.exists(), f"{resource_file.name}: {rel} does not exist"


def test_job_notebooks_are_databricks_notebooks():
    job = yaml.safe_load((ROOT / "resources/retailq_end_to_end.job.yml").read_text())
    tasks = job["resources"]["jobs"]["retailq_end_to_end"]["tasks"]
    paths = [t["notebook_task"]["notebook_path"] for t in tasks if "notebook_task" in t]
    assert paths
    for rel in paths:
        text = (ROOT / "resources" / rel).resolve().read_text()
        assert text.startswith("# Databricks notebook source")


def test_job_dependencies_point_at_real_tasks():
    job = yaml.safe_load((ROOT / "resources/retailq_end_to_end.job.yml").read_text())
    tasks = job["resources"]["jobs"]["retailq_end_to_end"]["tasks"]
    keys = {t["task_key"] for t in tasks}
    for t in tasks:
        for dep in t.get("depends_on", []):
            assert dep["task_key"] in keys


def test_pipeline_glob_covers_every_pipeline_file():
    pipeline = yaml.safe_load((ROOT / "resources/retailq_lakehouse.pipeline.yml").read_text())
    spec = pipeline["resources"]["pipelines"]["retailq_lakehouse"]
    includes = [lib["glob"]["include"] for lib in spec["libraries"]]
    assert includes == ["../src/pipelines/**"]
    assert spec["root_path"] == "../src"
    assert PIPELINE_FILES


@pytest.mark.parametrize("path", PIPELINE_FILES, ids=lambda p: str(p.relative_to(ROOT)))
def test_pipeline_imports_resolve(path):
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("retailq"):
            module = importlib.import_module(node.module)
            for alias in node.names:
                assert hasattr(module, alias.name), f"{node.module}.{alias.name} does not exist"


def test_pipeline_table_names_are_unique():
    names = []
    for path in PIPELINE_FILES:
        names += re.findall(r'name=(T\.\w+\("[^"]+"\)|"[^"]+")', path.read_text())
    assert len(names) == len(set(names)), names
