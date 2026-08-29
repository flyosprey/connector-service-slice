import importlib.util


def test_ops_api_module_is_not_part_of_the_application():
    assert importlib.util.find_spec("invoice_sync.services.ops_api") is None
