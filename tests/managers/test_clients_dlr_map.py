from unittest.mock import Mock

from twisted.trial.unittest import TestCase

from jasmin.managers.clients import _STORE_DLR_MAP_SCRIPT, _store_dlr_map


class StoreDlrMapTestCase(TestCase):
    def test_stores_fields_and_expiry_in_one_eval(self):
        redis_client = Mock()
        deferred = object()
        redis_client.eval.return_value = deferred

        result = _store_dlr_map(
            redis_client, "dlr:message-id", {"sc": "smppsapi", "system_id": "customer"}, 86400)

        self.assertIs(result, deferred)
        redis_client.eval.assert_called_once_with(
            _STORE_DLR_MAP_SCRIPT,
            keys=["dlr:message-id"],
            args=["sc", "smppsapi", "system_id", "customer", 86400])
