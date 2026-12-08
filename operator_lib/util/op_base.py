"""
   Copyright 2022 InfAI (CC SES)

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

__all__ = ("OperatorBase",)

from .logger import logger
from .model import Config, InputTopic, Selector
from .declaration import ImportFilter, Outputs, is_declaration
from .helpers import import_filter
from .helpers.import_filter import ResolvedImportFilter
from .correction import DELETE, Correction, CorrectionResult, is_correction, correction_time
from . import clock
import confluent_kafka
import mf_lib
import json
import typing
import datetime
import typing


def log_kafka_sub_action(action: str, partitions: typing.List):
    for partition in partitions:
        logger.info(
            f"subscription event: action={action} topic={partition.topic} partition={partition.partition} offset={partition.offset}"
        )


def on_assign(_, p):
    log_kafka_sub_action("assign", p)


def on_revoke(_, p):
    log_kafka_sub_action("revoke", p)


def on_lost(_, p):
    log_kafka_sub_action("lost", p)


class OperatorBase:
    configType = Config # Subclasses may override this with a subclass of Config.
    config = configType({})
    selectors: typing.List[Selector] = [] # Subclasses should fill these.
    # Optional declarations: subclasses of Inputs and Outputs. They feed the manifest
    # generator; at runtime only the output names are checked, by a warning.
    inputs: typing.Optional[typing.Type] = None
    outputs: typing.Optional[typing.Type[Outputs]] = None
    # Optional: narrow shared import inputs to one place, live and in the history.
    # One filter for every import input, or a list of filters bound to inputs by name.
    import_filter: typing.Optional[ImportFilter] = None
    import_filters: typing.Sequence[ImportFilter] = ()
    # Set by OperatorLib before init(); the filters resolve against them. Not an init()
    # argument, so an operator that overrides init() with its own signature keeps working.
    _input_topics: typing.Sequence[InputTopic] = ()
    _training_topics: typing.Sequence[InputTopic] = ()

    def __new__(cls, *args, **kwargs):
        obj = super(OperatorBase, cls).__new__(cls)
        setattr(obj, f"_{OperatorBase.__name__}__kafka_consumer", None)
        setattr(obj, f"_{OperatorBase.__name__}__kafka_producer", None)
        setattr(obj, f"_{OperatorBase.__name__}__filter_handler", None)
        setattr(obj, f"_{OperatorBase.__name__}__previous_filter_handler", None)
        setattr(obj, f"_{OperatorBase.__name__}__output_topic", None)
        setattr(obj, f"_{OperatorBase.__name__}__pipeline_id", None)
        setattr(obj, f"_{OperatorBase.__name__}__operator_id", None)
        setattr(obj, f"_{OperatorBase.__name__}__poll_timeout", None)
        setattr(obj, f"_{OperatorBase.__name__}__stop", False)
        setattr(obj, f"_{OperatorBase.__name__}__stopped", False)
        setattr(obj, f"_{OperatorBase.__name__}__undeclared_outputs", set())
        return obj

    def __warn_undeclared_outputs(self, result):
        # An instance attribute named `outputs` that is not an Outputs class is the operator's own.
        if not is_declaration(self.outputs, Outputs) or not isinstance(result, dict):
            return
        declared = self.outputs.names()
        for key in result:
            if key not in declared and key not in self.__undeclared_outputs:
                self.__undeclared_outputs.add(key)
                logger.warning(f"operator returned output '{key}' that {self.outputs.__name__} does not declare")

    def __call_run(self, message, device_id, timestamp: datetime.datetime) -> typing.Tuple[typing.List[typing.Optional[datetime.datetime]], typing.List[typing.Any]]:
        run_results = list()
        dt_results = list()
        try:
            for result in self.__filter_handler.get_results(message=message):
                if not result.ex:
                    for f_id in result.filter_ids:
                        ret = self.run(
                            selector=self.__filter_handler.get_filter_args(id=f_id)["selector"],
                            data=result.data,
                            device_id=device_id,
                            timestamp=timestamp,
                        )
                        if isinstance(ret, (list, tuple)) and len(ret) == 2 and (
                            isinstance(ret[0], datetime.datetime) or ret[0] is None
                        ):
                            dt_result, run_result = ret
                        else:
                            dt_result = None
                            run_result = ret
                        if run_result is not None:
                            for single in (run_result if isinstance(run_result, list) else [run_result]):
                                self.__warn_undeclared_outputs(single)
                            # one timestamp per result, which __route pairs them by
                            if isinstance(run_result, list):
                                run_results += run_result
                                dt_results += [dt_result] * len(run_result)
                            else:
                                run_results.append(run_result)
                                dt_results.append(dt_result)
                else:
                    logger.error(result.ex)
                    self.__handle_result_error(result.ex, message, self.produce, device_id)

        except mf_lib.exceptions.NoFilterError:
            pass
        except mf_lib.exceptions.MessageIdentificationError as ex:
            logger.error(ex)
        return dt_results, run_results

    def __passes_import_filter(self, topic: str, message) -> bool:
        # Only messages of an import input that has a resolved filter are looked at;
        # device and operator topics, and imports without a filter, pass untouched.
        if not isinstance(message, dict):
            return True
        value_filter = import_filter.filter_for_message(topic, message.get("import_id"))
        return value_filter is None or import_filter.passes(value_filter, message)

    def __previous_by_filter_id(self, message) -> typing.Dict[str, typing.Any]:
        # The data of a correction's `previous`, read with the same selectors as the data of the new value.
        # `previous` mirrors the envelope, `{"value": ...}` on a device topic and `{"analytics": ...}` on an
        # operator topic; a `previous` without that key (also the former form, the bare data) yields nothing.
        previous = dict()
        raw = message["correction"].get("previous") if isinstance(message["correction"], dict) else None
        if raw is None or self.__previous_filter_handler is None:
            return previous
        try:
            for result in self.__previous_filter_handler.get_results(message=message):
                if result.ex:
                    logger.warning(f"previous of a correction could not be read: {result.ex}")
                    continue
                for f_id in result.filter_ids:
                    previous[f_id] = result.data
        except mf_lib.exceptions.NoFilterError:
            pass
        except mf_lib.exceptions.MessageIdentificationError as ex:
            logger.error(ex)
        return previous

    def __call_correct(self, message, device_id, timestamp: datetime.datetime) -> typing.List[typing.Tuple[datetime.datetime, typing.Any, typing.Optional[typing.Dict], typing.Optional[str]]]:
        """
        Calls correct() for every filter the message matches. `timestamp` is the time T the correction
        refers to. Returns (time, value or DELETE, previous output, source) per correction to produce.
        """
        raw = message["correction"]
        if not isinstance(raw, dict):
            raw = dict()
        source = raw.get("source")
        if not isinstance(source, str):
            source = None
        value_key = "analytics" if "analytics" in message or "operator_id" in message else "value"
        deletion = message.get(value_key) is None
        extract_from = message
        if deletion:
            # Nothing to read from a deleted value; the filters are still matched, with empty data.
            extract_from = dict(message)
            extract_from[value_key] = dict()
        previous_by_id = self.__previous_by_filter_id(message)
        outputs = list()
        try:
            for result in self.__filter_handler.get_results(message=extract_from, data_ignore_missing_keys=deletion):
                if result.ex:
                    logger.error(f"correction could not be read: {result.ex}")
                    continue
                for f_id in result.filter_ids:
                    correction = Correction(previous=previous_by_id.get(f_id), source=source, deletion=deletion)
                    try:
                        ret = self.correct(
                            selector=self.__filter_handler.get_filter_args(id=f_id)["selector"],
                            data=None if deletion else result.data,
                            device_id=device_id,
                            timestamp=timestamp,
                            correction=correction,
                        )
                    except Exception as ex:
                        # A faulty correction handler must not stop the operator's regular work.
                        logger.exception(ex)
                        continue
                    for out_time, out_value, out_previous in self.__normalize_correction_result(ret, timestamp):
                        outputs.append((out_time, out_value, out_previous, source))
        except mf_lib.exceptions.NoFilterError:
            pass
        except mf_lib.exceptions.MessageIdentificationError as ex:
            logger.error(ex)
        return outputs

    def __normalize_correction_result(self, ret, default_time: datetime.datetime):
        time = None
        body = ret
        if isinstance(ret, tuple) and len(ret) == 2 and (isinstance(ret[0], datetime.datetime) or ret[0] is None):
            time, body = ret
        if body is None:
            return
        for item in (body if isinstance(body, list) else [body]):
            previous = None
            item_time = time
            if isinstance(item, CorrectionResult):
                item_time = item.time if item.time is not None else time
                previous = item.previous
                item = item.value
            if item is None:
                continue
            if item is not DELETE:
                self.__warn_undeclared_outputs(item)
            yield (item_time if item_time is not None else default_time), item, previous

    def __route_correction(self, message, timestamp: datetime.datetime):
        time = correction_time(message, timestamp)
        device_id = message.get('device_id')
        for out_time, out_value, out_previous, source in self.__call_correct(message, device_id, time):
            self.produce_correction(out_value, out_time, previous=out_previous, source=source)

    def produce_correction(self, value, time: datetime.datetime, previous=None, source: typing.Optional[str] = None):
        """
        Produces a correction of the output at `time`: the output message replaces the output the operator
        produced for that time. Called by the library with what correct() returns; an operator may call it
        itself.
        :param value: The corrected output, or DELETE to delete the output at `time`.
        :param time: Time of the output being corrected. A naive datetime is read as UTC.
        :param previous: The output as it was, or None if unknown. Sent as `{"analytics": previous}`,
            mirroring the envelope.
        :param source: Where the correction comes from, or None.
        """
        if time.tzinfo is None:
            time = time.replace(tzinfo=datetime.timezone.utc)
        else:
            time = time.astimezone(datetime.timezone.utc)
        correction = dict()
        if source is not None:
            correction["source"] = source
        if previous is not None:
            correction["previous"] = {"analytics": previous}
        self.__kafka_producer.produce(
            self.__output_topic,
            json.dumps({
                "pipeline_id": self.__pipeline_id,
                "operator_id": self.__operator_id,
                "analytics": None if value is DELETE else value,
                "time": "{}Z".format(time.replace(tzinfo=None).isoformat()),
                "correction": correction
            }),
            self.__operator_id,
            timestamp=int(time.timestamp() * 1000)
        )

    def __route(self):
        msg_obj = self.__kafka_consumer.poll(timeout=self.__poll_timeout)
        if msg_obj:
            if not msg_obj.error():
                ts_data = msg_obj.timestamp()
                if ts_data[0] != confluent_kafka.TIMESTAMP_NOT_AVAILABLE:
                    timestamp = datetime.datetime.fromtimestamp(ts_data[1]/1000,tz=datetime.timezone.utc)
                else:
                    logger.error("Kafka Broker does not support timestamps, using now() as substitute")
                    timestamp = datetime.datetime.now(datetime.timezone.utc)
                message = json.loads(msg_obj.value())
                if not self.__passes_import_filter(msg_obj.topic(), message):
                    return
                if is_correction(message):
                    # Never reaches run() and never the library's own state; only correct() sees it.
                    self.__route_correction(message, timestamp)
                    return
                dt_results, results = self.__call_run(message, message.get('device_id'), timestamp)
                i = 0
                for result in results:
                    result_timestamp = 0
                    if dt_results[i] is not None:
                        result_datetime = dt_results[i]
                        if result_datetime.tzinfo is None:
                            result_datetime = result_datetime.replace(tzinfo=datetime.timezone.utc)
                        else:
                            result_datetime = result_datetime.astimezone(datetime.timezone.utc)
                        result_timestamp = int(result_datetime.timestamp() * 1000)
                    self.__kafka_producer.produce(
                        self.__output_topic,
                        json.dumps(
                            {
                                "pipeline_id": self.__pipeline_id,
                                "operator_id": self.__operator_id,
                                "analytics": result,
                                "time": "{}Z".format(datetime.datetime.utcnow().isoformat())
                            }
                        ),
                        self.__operator_id,
                        timestamp=result_timestamp
                    )
                    i += 1
            else:
                raise confluent_kafka.KafkaException(msg_obj.error())

    def __loop(self):
        q = 0
        i = 0
        while not self.__stop:
            try:
                self.__route()
            except Exception as ex:
                logger.exception(ex)
                self.__stop = True
            if len(self.__kafka_producer) > 0:
                if q == len(self.__kafka_producer):
                    i = i+1
                else: 
                    i = 0
                    q = len(self.__kafka_producer)
                if q > 10 or i == 3: # 10 msgs queued or waited for 3 cycles without new msgs
                    self.__kafka_producer.flush()
                    i = 0
                    q = 0
            else:
                q = 0
                i = 0
        self.__stopped = True

    def init(
        self, 
        kafka_consumer: confluent_kafka.Consumer, 
        kafka_producer: confluent_kafka.Producer, 
        filter_handler: mf_lib.FilterHandler, 
        output_topic: str, 
        pipeline_id: str, 
        operator_id: str, 
        poll_timeout: float = 1.0, 
        config: Config = Config({}),
        result_error_handler = None
    ):
        self.__kafka_consumer = kafka_consumer
        self.__kafka_producer = kafka_producer
        self.__filter_handler = filter_handler
        self.__previous_filter_handler = self.__build_previous_filter_handler(pipeline_id)
        self.__output_topic = output_topic
        self.__pipeline_id = pipeline_id
        self.__operator_id = operator_id
        self.__poll_timeout = poll_timeout
        self.__handle_result_error = result_error_handler
        self.config = config
        # The one place the bound enters, below the operator's own code: a
        # config carrying training_end (an Operator Development Environment
        # launch with a data split) fixes the clock there; otherwise the clock
        # runs on the wall clock, which is what every deployed operator sees.
        if config.training_end:
            clock.set_fixed(clock.parse_time(config.training_end))
        else:
            clock.set_fixed(None)
        # Before the first training and before consuming, so neither sees an unfiltered import.
        import_filter.clear()
        declared = import_filter.declared_import_filters(self)
        if declared:
            from .config import DeploymentConfig
            import_filter.resolve_import_filters(
                declared, config, DeploymentConfig(), self._input_topics, self._training_topics)

    def __build_previous_filter_handler(self, pipeline_id: str):
        if not self._input_topics:
            return None
        # Lazy import: operator_lib.util is still being initialised when this module is imported.
        from . import create_previous_filter_handler
        try:
            return create_previous_filter_handler(self._input_topics, pipeline_id, self.selectors)
        except Exception as ex:
            logger.warning(f"corrections will carry no previous value: {ex}")
            return None

    def set_topics(self, input_topics: typing.Sequence[InputTopic], training_topics: typing.Sequence[InputTopic] = ()):
        self._input_topics = list(input_topics)
        self._training_topics = list(training_topics)

    def resolved_import_filters(self) -> typing.List[ResolvedImportFilter]:
        """
        One entry per declared import filter, in declaration order, once init() has run:
        the value, how it was found ("config", "near" or "none" when nothing was set) and,
        for "near", the distance in km and the coordinates of the chosen place.
        """
        return import_filter.resolved()

    def get_pipeline_id(self) -> str:
        return self.__pipeline_id

    def get_operator_id(self) -> str:
        return self.__operator_id

    def start(self):
        sources = self.__filter_handler.get_sources()
        if sources:
            self.__kafka_consumer.subscribe(
                sources,
                on_assign=on_assign,
                on_revoke=on_revoke,
                on_lost=on_lost
            )
        else:
            raise RuntimeError("no sources")
        self.__loop()

    def stop(self):
        self.__stop = True

    def is_alive(self) -> bool:
        return not self.__stopped

    def produce(self, value):
        self.__kafka_producer.produce(
            self.__output_topic,
            json.dumps({
                "pipeline_id": self.__pipeline_id,
                "operator_id": self.__operator_id,
                "analytics": value,
                "time": "{}Z".format(datetime.datetime.utcnow().isoformat())
            }),
            self.__operator_id
        )

    def run(self, data: typing.Dict[str, typing.Any], selector: str, device_id: str, timestamp: datetime.datetime) -> typing.Tuple[typing.Optional[datetime.datetime], typing.Any]:
        """
        Subclasses must override this method.
        :param data: Dictionary containing data extracted from a message.
        :param selector: Name of a selector identifying the extracted data.
        :param device_id: ID of the device the message originates from
        :param timestamp: Kafka stored message timestamp.
        :return: Result timestamp and data or None.
        """
        pass

    def correct(self, data: typing.Optional[typing.Dict[str, typing.Any]], selector: str, device_id: str, timestamp: datetime.datetime, correction: Correction) -> typing.Union[None, CorrectionResult, typing.Tuple[typing.Optional[datetime.datetime], typing.Any]]:
        """
        Subclasses may override this method. It is called instead of run() for a message that corrects an
        earlier value; run() never receives one, so state built in run() stays as it was unless this method
        changes it. The default does nothing.
        :param data: Dictionary containing the new data, extracted like the data of run(). None if the point is deleted (correction.deletion).
        :param selector: Name of a selector identifying the extracted data.
        :param device_id: ID of the device the message originates from.
        :param timestamp: The time T of the corrected point: the Kafka record time of a device message, `time` of an operator message.
        :param correction: previous (the data before, in the form of `data`, or None), source and deletion.
        :return: None to produce nothing. Otherwise the corrected output (a dict, or a list of them), optionally
            as (time, output), or as CorrectionResult(value, time, previous) to also name the output as it was.
            DELETE as the output deletes the operator's output at that time. The time is T of the input unless given.
        """
        logger.debug(f"ignoring correction of {device_id} at {timestamp.isoformat()}: {self.__class__.__name__} does not override correct()")
        return None
