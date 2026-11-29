"""Vérifications STRUCTURELLES du notebook (rapides, sans lancer Spark).

L'exécution complète est faite par la CI (job « notebook ») ou à la main :
    jupyter nbconvert --to notebook --execute notebooks/adia11_pipeline_demo.ipynb
"""
from __future__ import annotations

import ast
from pathlib import Path

import pytest

nbformat = pytest.importorskip("nbformat")

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "notebooks" / "adia11_pipeline_demo.ipynb"
PROJECT_MODULES = ["job_generator", "transforms", "data_catalog", "ml_pipeline", "tracking"]


@pytest.fixture(scope="module")
def nb():
    return nbformat.read(NOTEBOOK, as_version=4)


def test_notebook_is_valid_nbformat(nb):
    nbformat.validate(nb)
    assert nb.metadata.kernelspec.name == "python3"


def test_notebook_mixes_explanations_and_code(nb):
    kinds = [c.cell_type for c in nb.cells]
    assert kinds.count("markdown") >= 6 and kinds.count("code") >= 10


def test_every_code_cell_is_valid_python(nb):
    for index, cell in enumerate(nb.cells):
        if cell.cell_type == "code":
            ast.parse(cell.source, filename=f"cellule {index}")  # lève SyntaxError si la cellule est invalide


def test_notebook_reuses_project_modules_instead_of_copying_code(nb):
    code = "\n".join(c.source for c in nb.cells if c.cell_type == "code")
    for module in PROJECT_MODULES:
        assert f"import {module}" in code or f"from {module} import" in code, f"module {module} non utilisé"


def test_saved_outputs_have_no_errors(nb):
    for cell in nb.cells:
        if cell.cell_type == "code":
            assert all(o.output_type != "error" for o in cell.outputs)
