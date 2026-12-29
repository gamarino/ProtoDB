"""Shared fixtures of the unit tests: the ERP database of the agent experiment (spec section 9).

``erp_db`` is a fresh database built by ``docs/kit/semantic/erp_experiment.build`` in the test's ``tmp_path``
(function-scoped: later tests mutate it), and ``erp_cells`` the cells its questions start from.
"""
import pytest

from docs.kit.semantic import erp_experiment
from proto_db import FileStorage, ObjectSpace


@pytest.fixture
def erp_db(tmp_path):
    """The ERP database, built afresh in ``tmp_path``; the space is closed after the test."""
    path = str(tmp_path / "erp-space")
    erp_experiment.build(path)
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=erp_experiment.MAPPING)
    try:
        yield space.open_database(erp_experiment.DATABASE)
    finally:
        space.close()


@pytest.fixture
def erp_cells(erp_db):
    """The starting cells of the ERP questions, by role (``erp_experiment.starting_cells``), and the refs of the
    versions the questions on evolution read (``erp_experiment.version_refs``)."""
    return erp_experiment.question_cells(erp_db)
