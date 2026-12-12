import pytest

from spindle.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark("spindle-tests")
    yield session
    session.stop()
