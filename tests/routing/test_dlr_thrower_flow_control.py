import logging
import os
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from twisted.internet import defer

from jasmin.routing.configs import DLRThrowerConfig
from jasmin.routing.throwers import DLRThrower


class FakeQueue:
    def __init__(self):
        self.waiters = []

    def get(self):
        waiter = defer.Deferred()
        self.waiters.append(waiter)
        return waiter


class FakeChannel:
    def __init__(self, events):
        self.events = events

    def exchange_declare(self, **unused):
        self.events.append('exchange')
        return defer.succeed(None)

    def queue_bind(self, **unused):
        self.events.append('bind')
        return defer.succeed(None)

    def basic_qos(self, **kwargs):
        self.events.append(('qos', kwargs['prefetch_count']))
        return defer.succeed(None)

    def basic_consume(self, **unused):
        self.events.append('consume')
        return defer.succeed(None)

    def basic_ack(self, unused):
        return defer.succeed(None)

    def basic_reject(self, **unused):
        return defer.succeed(None)


class FakeBroker:
    connected = True

    def __init__(self):
        self.events = []
        self.queue = FakeQueue()
        self.chan = FakeChannel(self.events)
        self.client = SimpleNamespace(queue=lambda unused: defer.succeed(self.queue))

    def named_queue_declare(self, **unused):
        self.events.append('declare')
        return defer.succeed(None)


def config(prefetch_count=7):
    return SimpleNamespace(
        timeout=30,
        retry_delay=30,
        max_retries=3,
        prefetch_count=prefetch_count,
        metrics_interval=0,
        dlr_pdu='deliver_sm',
        log_level=logging.CRITICAL,
        log_file='stdout',
        log_rotate='W6',
        log_format='%(message)s',
        log_date_format='%Y-%m-%d %H:%M:%S')


def message():
    return SimpleNamespace(
        routing_key='dlr_thrower.smpps',
        delivery_tag=1,
        content=SimpleNamespace(properties={
            'message-id': 'message-1',
            'headers': {
                'system_id': 'customer',
                'message_status': 'DELIVRD',
                'err': '000',
                'source_addr': '111',
                'destination_addr': '222',
                'sub_date': '2026-12-14 21:00:00',
                'source_addr_ton': 'UNKNOWN',
                'source_addr_npi': 'UNKNOWN',
                'dest_addr_ton': 'UNKNOWN',
                'dest_addr_npi': 'UNKNOWN',
            },
        }))


class DLRThrowerFlowControlTest(TestCase):
    def test_prefetch_is_applied_before_consuming(self):
        broker = FakeBroker()
        thrower = DLRThrower(config())

        result = thrower.addAmqpBroker(broker)

        self.assertTrue(result.called)
        self.assertEqual(
            ['exchange', 'declare', 'bind', ('qos', 7), 'consume'],
            broker.events)
        self.assertEqual(1, len(broker.queue.waiters))

    def test_flow_metrics_track_unacked_active_and_pb_inflight(self):
        broker = FakeBroker()
        thrower = DLRThrower(config())
        thrower.amqpBroker = broker
        thrower.thrower_q = broker.queue
        thrower.opFactory.getReceipt = Mock(return_value=object())
        delivery = defer.Deferred()
        thrower.smpps_access = 'perspectivebroker'
        thrower.smpps = SimpleNamespace(
            list_bound_systemids=lambda: defer.succeed(['customer']),
            deliverer_send_request=lambda unused_system_id, unused_pdu: delivery)

        result = thrower.dlr_throwing_callback(message())

        self.assertEqual(1, thrower._flow_unacked)
        self.assertEqual(1, thrower._flow_active)
        self.assertEqual(1, thrower._pb_inflight)
        self.assertFalse(result.called)

        delivery.callback(True)

        self.assertTrue(result.called)
        self.assertEqual(0, thrower._flow_unacked)
        self.assertEqual(0, thrower._flow_active)
        self.assertEqual(0, thrower._pb_inflight)
        self.assertEqual(1, thrower._flow_acked)
        self.assertEqual(1, thrower._flow_completed)
        self.assertEqual(1, thrower._flow_unacked_high)
        self.assertEqual(1, thrower._flow_active_high)
        self.assertEqual(1, thrower._pb_inflight_high)

    def test_config_rejects_non_positive_prefetch(self):
        with patch.dict(os.environ, {'DLR_THROWER_PREFETCH_COUNT': '0'}):
            with self.assertRaisesRegex(ValueError, 'prefetch_count must be positive'):
                DLRThrowerConfig()

    def test_metrics_count_only_active_retry_timers(self):
        thrower = DLRThrower(config())
        thrower.log = Mock()
        thrower.requeueTimers = {
            'active': SimpleNamespace(active=lambda: True),
            'expired': SimpleNamespace(active=lambda: False),
        }

        thrower._log_flow_metrics()

        self.assertEqual(1, thrower.log.info.call_args.args[-1])
