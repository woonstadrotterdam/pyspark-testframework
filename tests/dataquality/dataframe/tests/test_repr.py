import pytest

from testframework.dataquality import tests as dq_tests
from testframework.dataquality._base import DataQualityTest


@pytest.mark.parametrize("name", dq_tests.__all__)
def test_test_class_uses_base_repr(name):
    assert getattr(dq_tests, name).__repr__ is DataQualityTest.__repr__
