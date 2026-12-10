import inspect

import pytest

from testframework.dataquality import tests as dq_tests


@pytest.mark.parametrize("name", dq_tests.__all__)
def test_default_name_is_class_name(name):
    cls = getattr(dq_tests, name)
    default = inspect.signature(cls.__init__).parameters["name"].default
    assert default == name
