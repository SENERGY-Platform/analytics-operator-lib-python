"""
   Copyright 2026 InfAI (CC SES)

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
"""

import datetime
import json
import unittest
from unittest import mock

import operator_lib.util as util
from operator_lib.util import DELETE, Correction, CorrectionResult, OperatorBase
from operator_lib.util.helpers import kafka as kafka_helpers
from operator_lib.util.model import InputTopic, Selector

UTC = datetime.timezone.utc
T = datetime.datetime(2026, 3, 31, 22, 0, tzinfo=UTC)
T_MS = int(T.timestamp() * 1000)
SERVICE_TOPIC = "urn_infai_ses_service_1a2b3c4d"


def device_topic():
    return InputTopic({
        "name": SERVICE_TOPIC, "filterType": "DeviceId", "filterValue": "dev-1",
        "mappings": [{"dest": "reading", "source": "value.value"}, {"dest": "unit", "source": "value.unit"}],
    })


def operator_topic():
    return InputTopic({
        "name": "analytics-op", "filterType": "OperatorId", "filterValue": "op-1:pipe-1",
        "mappings": [{"dest": "reading", "source": "result"}],
    })


class Recorder(OperatorBase):
    selectors = [Selector({"name": "sel", "args": ["reading", "unit"]}), Selector({"name": "op_sel", "args": ["reading"]})]

    def __init__(self, correct_ret=None):
        self.runs = []
        self.corrections = []
        self.correct_ret = correct_ret

    def run(self, data, selector, device_id, timestamp):
        self.runs.append((data, selector, device_id, timestamp))
        return {"out": data["reading"]}

    def correct(self, data, selector, device_id, timestamp, correction):
        self.corrections.append((data, selector, device_id, timestamp, correction))
        return self.correct_ret


class Msg:
    def __init__(self, payload, ts_ms=T_MS, topic=SERVICE_TOPIC):
        self._payload, self._ts, self._topic = payload, ts_ms, topic

    def error(self):
        return None

    def timestamp(self):
        return (1, self._ts)

    def value(self):
        return json.dumps(self._payload)

    def topic(self):
        return self._topic


def wire(operator, topics):
    selectors = operator.selectors
    consumer = mock.Mock()
    producer = mock.MagicMock()
    producer.__len__.return_value = 0
    operator.set_topics(topics)
    handler = util.create_filter_handler(topics, "pipe-1", selectors)
    with mock.patch("operator_lib.util.op_base.import_filter"):
        operator.init(
            kafka_consumer=consumer, kafka_producer=producer, filter_handler=handler,
            output_topic="out-topic", pipeline_id="pipe-1", operator_id="op-9", config=util.Config({}),
        )
    return consumer, producer


def route(operator, consumer, payload, ts_ms=T_MS):
    consumer.poll.return_value = Msg(payload, ts_ms)
    operator._OperatorBase__route()


def produced(producer):
    calls = producer.produce.call_args_list
    return [(json.loads(c.args[1]), c.kwargs.get("timestamp")) for c in calls]


def device_msg(value, **extra):
    msg = {"device_id": "dev-1", "service_id": "urn:infai:ses:service:1a2b3c4d", "value": value}
    msg.update(extra)
    return msg


class TestRouting(unittest.TestCase):
    def test_a_normal_value_goes_to_run_and_a_correction_does_not(self):
        op = Recorder()
        consumer, producer = wire(op, [device_topic()])
        route(op, consumer, device_msg({"value": 5, "unit": "kWh"}))
        self.assertEqual(1, len(op.runs))
        self.assertEqual([], op.corrections)
        route(op, consumer, device_msg({"value": 6, "unit": "kWh"}, correction={"source": "s"}))
        self.assertEqual(1, len(op.runs), "a correction must never reach run()")
        self.assertEqual(1, len(op.corrections))

    def test_a_null_correction_field_is_a_normal_value(self):
        op = Recorder()
        consumer, _ = wire(op, [device_topic()])
        route(op, consumer, device_msg({"value": 5, "unit": "kWh"}, correction=None))
        self.assertEqual(1, len(op.runs))

    def test_correct_gets_data_time_and_correction(self):
        op = Recorder()
        consumer, _ = wire(op, [device_topic()])
        route(op, consumer, device_msg(
            {"value": 6, "unit": "kWh"},
            correction={"previous": {"value": {"value": 5, "unit": "kWh"}}, "source": "meter-extractor/jobs/1"}))
        data, selector, device_id, timestamp, correction = op.corrections[0]
        self.assertEqual({"reading": 6, "unit": "kWh"}, data)
        self.assertEqual("sel", selector)
        self.assertEqual("dev-1", device_id)
        self.assertEqual(T, timestamp)
        self.assertEqual(Correction(previous={"reading": 5, "unit": "kWh"}, source="meter-extractor/jobs/1", deletion=False), correction)

    def test_without_previous_it_is_none(self):
        op = Recorder()
        consumer, _ = wire(op, [device_topic()])
        route(op, consumer, device_msg({"value": 6, "unit": "kWh"}, correction={}))
        self.assertIsNone(op.corrections[0][4].previous)
        self.assertIsNone(op.corrections[0][4].source)

    def test_a_previous_that_lacks_a_field_is_none(self):
        op = Recorder()
        consumer, _ = wire(op, [device_topic()])
        route(op, consumer, device_msg({"value": 6, "unit": "kWh"}, correction={"previous": {"value": {"value": 5}}}))
        self.assertIsNone(op.corrections[0][4].previous)
        self.assertEqual({"reading": 6, "unit": "kWh"}, op.corrections[0][0])

    def test_the_former_previous_form_yields_no_previous(self):
        # previous used to be the bare value, without the envelope's `value` level
        op = Recorder()
        consumer, _ = wire(op, [device_topic()])
        for previous in ({"value": 5, "unit": "kWh"}, {"value": 5}, {"unit": "kWh"}):
            route(op, consumer, device_msg({"value": 6, "unit": "kWh"}, correction={"previous": previous}))
        self.assertEqual(3, len(op.corrections))
        for correction in op.corrections:
            self.assertIsNone(correction[4].previous)
            self.assertEqual({"reading": 6, "unit": "kWh"}, correction[0])

    def test_a_previous_without_a_value_or_with_a_null_value_is_none(self):
        op = Recorder()
        consumer, _ = wire(op, [device_topic()])
        for previous in ({}, None, {"value": None}, {"value": 5}, {"value": "x"}):
            route(op, consumer, device_msg({"value": 6, "unit": "kWh"}, correction={"previous": previous}))
        self.assertEqual(5, len(op.corrections))
        for correction in op.corrections:
            self.assertIsNone(correction[4].previous)

    def test_a_nested_previous_is_read_through_the_selector_paths(self):
        topic = InputTopic({
            "name": SERVICE_TOPIC, "filterType": "DeviceId", "filterValue": "dev-1",
            "mappings": [{"dest": "reading", "source": "value.reading.value"}, {"dest": "unit", "source": "value.reading.unit"}],
        })
        op = Recorder()
        consumer, _ = wire(op, [topic])
        route(op, consumer, device_msg(
            {"reading": {"value": 12350.0, "unit": "kWh"}},
            correction={"previous": {"value": {"reading": {"value": 12345.6, "unit": "kWh"}}}, "source": "meter-extractor/jobs/1"}))
        data, _, _, _, correction = op.corrections[0]
        self.assertEqual({"reading": 12350.0, "unit": "kWh"}, data)
        self.assertEqual({"reading": 12345.6, "unit": "kWh"}, correction.previous)

    def test_previous_path_of_device_and_operator_topics(self):
        self.assertEqual("correction.previous.value", util.previous_path("value"))
        self.assertEqual("correction.previous.value.x.y", util.previous_path("value.x.y"))
        self.assertIsNone(util.previous_path("analytics.x"))
        self.assertIsNone(util.previous_path("valuex"))
        self.assertEqual("correction.previous.analytics", util.previous_path("analytics", operator_topic=True))
        self.assertEqual("correction.previous.analytics.x", util.previous_path("analytics.x", operator_topic=True))
        self.assertIsNone(util.previous_path("value.x", operator_topic=True))

    def test_a_deletion_has_no_data(self):
        op = Recorder()
        consumer, producer = wire(op, [device_topic()])
        route(op, consumer, device_msg(None, correction={"previous": {"value": {"value": 5, "unit": "kWh"}}}))
        data, selector, _, _, correction = op.corrections[0]
        self.assertIsNone(data)
        self.assertEqual("sel", selector)
        self.assertTrue(correction.deletion)
        self.assertEqual({"reading": 5, "unit": "kWh"}, correction.previous)
        self.assertEqual([], op.runs)
        self.assertEqual([], produced(producer))

    def test_an_operator_without_override_drops_the_correction(self):
        class Plain(OperatorBase):
            selectors = Recorder.selectors

            def __init__(self):
                self.runs = 0

            def run(self, data, selector, device_id, timestamp):
                self.runs += 1
                return {"x": 1}

        op = Plain()
        consumer, producer = wire(op, [device_topic()])
        route(op, consumer, device_msg({"value": 6, "unit": "kWh"}, correction={}))
        self.assertEqual(0, op.runs)
        self.assertEqual([], produced(producer))

    def test_a_failing_correct_does_not_stop_the_operator(self):
        class Broken(Recorder):
            def correct(self, *args, **kwargs):
                raise RuntimeError("boom")

        op = Broken()
        consumer, producer = wire(op, [device_topic()])
        route(op, consumer, device_msg({"value": 6, "unit": "kWh"}, correction={}))
        self.assertEqual([], produced(producer))


class TestOutput(unittest.TestCase):
    def run_correction(self, ret, topics=None, payload=None, ts_ms=T_MS):
        op = Recorder(ret)
        topics = topics or [device_topic()]
        consumer, producer = wire(op, topics)
        route(op, consumer, payload or device_msg({"value": 6, "unit": "kWh"}, correction={"source": "src"}), ts_ms)
        return produced(producer)

    def test_a_returned_value_is_a_correction_at_the_input_time(self):
        out = self.run_correction({"out": 6})
        self.assertEqual(1, len(out))
        msg, ts = out[0]
        self.assertEqual({"pipeline_id": "pipe-1", "operator_id": "op-9", "analytics": {"out": 6},
                          "time": "2026-03-31T22:00:00Z", "correction": {"source": "src"}}, msg)
        self.assertEqual(T_MS, ts)

    def test_none_produces_nothing(self):
        self.assertEqual([], self.run_correction(None))

    def test_delete_sends_null_analytics(self):
        msg, _ = self.run_correction(DELETE)[0]
        self.assertIsNone(msg["analytics"])
        self.assertIn("analytics", msg)
        self.assertEqual({"source": "src"}, msg["correction"])

    def test_correction_result_names_time_and_previous(self):
        at = datetime.datetime(2026, 4, 1, 0, 0, 0, 500000, tzinfo=UTC)
        msg, ts = self.run_correction(CorrectionResult({"out": 6}, time=at, previous={"out": 5}))[0]
        self.assertEqual("2026-04-01T00:00:00.500000Z", msg["time"])
        self.assertEqual({"source": "src", "previous": {"analytics": {"out": 5}}}, msg["correction"])
        self.assertEqual(int(at.timestamp() * 1000), ts)

    def test_correction_result_with_delete_and_previous(self):
        msg, _ = self.run_correction(CorrectionResult(DELETE, previous={"out": 5}))[0]
        self.assertIsNone(msg["analytics"])
        self.assertEqual({"analytics": {"out": 5}}, msg["correction"]["previous"])

    def test_a_time_value_tuple_like_run(self):
        at = datetime.datetime(2026, 4, 1, tzinfo=UTC)
        msg, _ = self.run_correction((at, {"out": 6}))[0]
        self.assertEqual("2026-04-01T00:00:00Z", msg["time"])

    def test_a_list_gives_one_correction_each(self):
        out = self.run_correction([{"a": 1}, DELETE, CorrectionResult({"b": 2}, previous={"b": 1})])
        self.assertEqual([{"a": 1}, None, {"b": 2}], [m["analytics"] for m, _ in out])

    def test_no_source_means_no_source_key(self):
        msg, _ = self.run_correction({"out": 6}, payload=device_msg({"value": 6, "unit": "kWh"}, correction={}))[0]
        self.assertEqual({}, msg["correction"])

    def test_an_operator_topic_correction_uses_its_time(self):
        payload = {"pipeline_id": "pipe-1", "operator_id": "op-1", "analytics": {"result": 7},
                   "time": "2026-03-31T22:00:00.123456789Z", "correction": {"previous": {"analytics": {"result": 3}}, "source": "s"}}
        op = Recorder({"out": 7})
        consumer, producer = wire(op, [operator_topic()])
        route(op, consumer, payload, ts_ms=1)
        data, selector, _, timestamp, correction = op.corrections[0]
        self.assertEqual({"reading": 7}, data)
        self.assertEqual("op_sel", selector)
        self.assertEqual({"reading": 3}, correction.previous)
        self.assertEqual(datetime.datetime(2026, 3, 31, 22, 0, 0, 123456, tzinfo=UTC), timestamp)
        msg, ts = produced(producer)[0]
        self.assertEqual("2026-03-31T22:00:00.123456Z", msg["time"])
        self.assertEqual(int(timestamp.timestamp() * 1000), ts)

    def test_an_operator_topic_previous_without_analytics_is_none(self):
        # the former form, the analytics themselves as previous, names no previous value in the new one
        for previous in ({"result": 3}, {}, None, {"analytics": None}, {"value": {"result": 3}}):
            payload = {"pipeline_id": "pipe-1", "operator_id": "op-1", "analytics": {"result": 7},
                       "time": "2026-03-31T22:00:00Z", "correction": {"previous": previous, "source": "s"}}
            op = Recorder({"out": 7})
            consumer, _ = wire(op, [operator_topic()])
            route(op, consumer, payload)
            self.assertEqual(1, len(op.corrections), previous)
            self.assertIsNone(op.corrections[0][4].previous, previous)

    def test_an_operator_topic_deletion(self):
        payload = {"pipeline_id": "pipe-1", "operator_id": "op-1", "analytics": None,
                   "time": "2026-03-31T22:00:00Z", "correction": {}}
        op = Recorder(DELETE)
        consumer, producer = wire(op, [operator_topic()])
        route(op, consumer, payload)
        self.assertTrue(op.corrections[0][4].deletion)
        self.assertIsNone(op.corrections[0][0])
        self.assertIsNone(produced(producer)[0][0]["analytics"])


class TestMLOperator(unittest.TestCase):
    def test_an_ml_operator_keeps_its_model_and_buffers_out_of_a_correction(self):
        # MLOperator.run() feeds infer() and the retraining check; correct() is the inherited no-op.
        self.assertIs(OperatorBase.correct, util.MLOperator.correct)


class TestHistory(unittest.TestCase):
    def test_a_correction_adds_no_row_to_a_kafka_history(self):
        import pandas as pd
        payloads = [
            {"device_id": "d", "value": {"v": 1}},
            {"device_id": "d", "value": {"v": 2}, "correction": {"source": "s"}},
            {"device_id": "d", "value": None, "correction": {}},
            {"device_id": "d", "value": {"v": 3}},
        ]
        batch = pd.DataFrame({"timestamp": [1000, 2000, 3000, 4000], "value": [json.dumps(p).encode() for p in payloads]})
        mapping = util.model.Mapping({"dest": "v", "source": "value.v"})
        frame = getattr(kafka_helpers, "__map_kafka_batch")(batch, [mapping])
        self.assertEqual([1, 3], list(frame["v"]))
        no_mapping = getattr(kafka_helpers, "__map_kafka_batch")(batch, [])
        self.assertEqual(2, len(no_mapping))


if __name__ == "__main__":
    unittest.main()
