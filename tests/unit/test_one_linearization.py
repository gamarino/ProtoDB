"""One C3 merge for the semantic layer and the runtime (spec section 15, ruling Q3).

The supertypes of the composed semantic model and the parents of the runtime registry linearize with the
same merge, ``resolution.c3_merge``; where both layers see the same graph they give the same order.
"""
import pytest

from proto_db import resolution
from proto_db.registry import Registry, using
from proto_db.semantic import compose
from tests.unit.semantic_modules import MAPPING


def test_both_layers_share_one_merge():
    assert compose._c3.__globals__["c3_merge"] is resolution.c3_merge


@pytest.mark.parametrize("modules,type_name,build_args", [
    (("acme_diamond",), "acme.diamond.D", {"z": True}),
    (("acme_sales", "acme_rush"), "acme.sales.RushOrder", {"number": 1, "priority": 2})])
def test_the_semantic_and_runtime_orders_agree(modules, type_name, build_args):
    """Ruling Q3: the order of the model's supertypes is the order the runtime resolves attributes in."""
    from tests.unit.semantic_modules.acme_diamond import D
    from tests.unit.semantic_modules.acme_rush import RushOrder
    cls = {"acme.diamond.D": D, "acme.sales.RushOrder": RushOrder}[type_name]
    registry = Registry.build(("base",) + modules, mapping=MAPPING)
    model = compose.compose(registry)
    with using(registry):
        record = cls(**build_args)
        runtime = [n for n in resolution.linearize(record, registry)
                   if type(n) is str and n in model["entities"]]
    assert runtime == compose.linearization(model, type_name)


def test_a_failed_merge_raises_what_the_caller_names():
    with pytest.raises(KeyError):
        resolution.c3_merge([["a", "b"], ["b", "a"]], fail=lambda heads: KeyError(heads))
