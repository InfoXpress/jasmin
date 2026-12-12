import os
import pickle
import tempfile
from unittest.mock import Mock, patch

from twisted.internet import defer
from twisted.trial.unittest import TestCase

from jasmin.managers.clients import SMPPClientManagerPB, _positive_int_env
from smpp.twisted.protocol import SMPPSessionStates


class ConnectorLifecycleTestCase(TestCase):
    def test_positive_int_env_rejects_non_positive_values(self):
        with patch.dict(os.environ, {'SMPP_CLIENT_PREFETCH': '0'}):
            self.assertRaises(ValueError, _positive_int_env, 'SMPP_CLIENT_PREFETCH', 200)

    def test_profile_load_restores_later_definitions_while_start_is_pending(self):
        manager = SMPPClientManagerPB.__new__(SMPPClientManagerPB)
        manager.config = Mock(store_path=tempfile.mkdtemp())
        manager.log = Mock()
        manager.connectors = []
        manager.pickleProtocol = pickle.HIGHEST_PROTOCOL
        manager.persisted = False
        manager.perspective_connector_add = Mock(side_effect=lambda unused: defer.succeed(True))
        manager.perspective_connector_start = Mock(return_value=defer.Deferred())

        path = os.path.join(manager.config.store_path, 'profile.smppccs')
        with open(path, 'wb') as profile:
            profile.write(b'Persisted on test [Jasmin test]\nignored')

        loaded = [
            {'id': 'first', 'config': {'id': 'first'}, 'service_status': 1},
            {'id': 'second', 'config': {'id': 'second'}, 'service_status': 1},
        ]
        migrator = Mock()
        migrator.getMigratedData.return_value = loaded
        with patch('jasmin.managers.clients.ConfigurationMigrator', return_value=migrator):
            result = manager.perspective_load('profile')

        self.assertTrue(self.successResultOf(result), manager.log.method_calls)
        self.assertEqual(2, manager.perspective_connector_add.call_count)
        self.assertEqual(['first', 'second'], [call.args[0] for call in manager.perspective_connector_start.call_args_list])

    def test_connector_start_waits_for_service_before_consuming(self):
        manager = SMPPClientManagerPB.__new__(SMPPClientManagerPB)
        manager.log = Mock()
        manager.persisted = True
        service_started = defer.Deferred()
        service = Mock(running=0)
        service.startService.return_value = service_started
        service.SMPPClientFactory.getSessionState.return_value = SMPPSessionStates.NONE
        service.SMPPClientFactory.config.submit_sm_throughput = 0
        listener = Mock()
        connector = {
            'id': 'connector',
            'service': service,
            'consumer_tag': None,
            'submit_sm_q': None,
            'sm_listener': listener,
        }
        manager.getConnector = Mock(return_value=connector)
        queue = Mock()
        queue.get.side_effect = lambda: defer.Deferred()
        channel = Mock()
        channel.basic_qos.return_value = defer.succeed(None)
        channel.basic_consume.return_value = defer.succeed(None)
        client = Mock()
        client.queue.return_value = defer.succeed(queue)
        manager.amqpBroker = Mock(connected=True, chan=channel, client=client)

        with patch.dict(os.environ, {
                'SMPP_CLIENT_PREFETCH': '4',
                'SMPP_CLIENT_INFLIGHT': '2'}):
            result = manager.perspective_connector_start('connector')
            channel.basic_consume.assert_not_called()
            service_started.callback(None)

        self.assertTrue(self.successResultOf(result))
        channel.basic_qos.assert_called_once_with(prefetch_count=4)
        self.assertEqual(2, queue.get.call_count)
        self.assertIs(queue, connector['submit_sm_q'])
