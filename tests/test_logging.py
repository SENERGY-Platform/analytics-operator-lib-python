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

import inspect
import io
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest

from operator_lib.util.logger import JsonLineStream, format_ray_output

# operator_lib.util exports the logger object under the module's name, so the module comes from sys.modules.
logger_module = sys.modules["operator_lib.util.logger"]


def _lines(text):
    return [line for line in text.split("\n") if line != ""]


def _parse_all(test, text):
    """Every line of 'text' is one JSON object; returns them."""
    records = []
    for line in _lines(text):
        try:
            obj = json.loads(line)
        except ValueError:
            test.fail(f"not a JSON line: {line!r}")
        test.assertIsInstance(obj, dict, line)
        records.append(obj)
    return records


class TestJsonLineStream(unittest.TestCase):
    def setUp(self):
        self.target = io.StringIO()
        self.stream = JsonLineStream(self.target, "WARNING", "stderr")

    def test_a_plain_line_becomes_a_record(self):
        print("Could not load saved data", file=self.stream)
        [obj] = _parse_all(self, self.target.getvalue())
        self.assertEqual("WARNING", obj["level"])
        self.assertEqual("stderr", obj["stream"])
        self.assertEqual("Could not load saved data", obj["msg"])

    def test_a_json_line_passes(self):
        print('{"level":"INFO","msg":"m","organization":"o","project":"p"}', file=self.stream)
        [obj] = _parse_all(self, self.target.getvalue())
        self.assertEqual({"level": "INFO", "msg": "m", "organization": "o", "project": "p"}, obj)

    def test_a_line_is_written_once_complete(self):
        self.stream.write("no messages ")
        self.stream.write("yet")
        self.assertEqual("", self.target.getvalue())
        self.stream.write("\n")
        [obj] = _parse_all(self, self.target.getvalue())
        self.assertEqual("no messages yet", obj["msg"])

    def test_flush_partial_writes_the_rest(self):
        self.stream.write("last words")
        self.stream.flush_partial()
        [obj] = _parse_all(self, self.target.getvalue())
        self.assertEqual("last words", obj["msg"])

    def test_blank_lines_are_dropped(self):
        self.stream.write("\n\n   \n")
        self.assertEqual("", self.target.getvalue())

    def test_a_redrawn_line_keeps_its_last_state(self):
        self.stream.write("10%\r50%\r100%\n")
        [obj] = _parse_all(self, self.target.getvalue())
        self.assertEqual("100%", obj["msg"])

    def test_several_lines_in_one_write(self):
        self.stream.write("a\nb\n")
        self.assertEqual(["a", "b"], [o["msg"] for o in _parse_all(self, self.target.getvalue())])


class TestFormatRayOutput(unittest.TestCase):
    # As ray._private.worker.print_worker_logs writes them, colours included.
    def test_a_json_line_of_a_task_gains_the_prefix_as_fields(self):
        msg = '\x1b[36m(train_remote pid=812, ip=10.42.3.17)\x1b[0m {"time":"t","level":"INFO","msg":"Data read"}\n'
        [obj] = _parse_all(self, format_ray_output(msg, False))
        self.assertEqual("Data read", obj["msg"])
        self.assertEqual("INFO", obj["level"])
        self.assertEqual("train_remote", obj["ray_task"])
        self.assertEqual("812", obj["ray_pid"])
        self.assertEqual("10.42.3.17", obj["ray_ip"])

    def test_a_plain_line_on_stderr_is_a_warning(self):
        msg = '\x1b[36m(pid=77, ip=10.42.3.17)\x1b[0m /opt/venv/lib/python3.11/site-packages/x.py:3: UserWarning: w\n'
        [obj] = _parse_all(self, format_ray_output(msg, True))
        self.assertEqual("WARNING", obj["level"])
        self.assertEqual("stderr", obj["stream"])
        self.assertEqual("/opt/venv/lib/python3.11/site-packages/x.py:3: UserWarning: w", obj["msg"])
        self.assertEqual("77", obj["ray_pid"])
        self.assertNotIn("ray_task", obj)

    def test_a_raylet_line(self):
        msg = '\x1b[33m(raylet, ip=10.42.3.17)\x1b[0m Creating virtual environment at: .venv\n'
        [obj] = _parse_all(self, format_ray_output(msg, False))
        self.assertEqual("raylet", obj["ray_pid"])
        self.assertEqual("Creating virtual environment at: .venv", obj["msg"])

    def test_the_local_node_has_no_ip(self):
        [obj] = _parse_all(self, format_ray_output("(f pid=5) hello\n", False))
        self.assertEqual("hello", obj["msg"])
        self.assertNotIn("ray_ip", obj)

    def test_a_deduplicated_line(self):
        msg = ('(f pid=5, ip=1.2.3.4) {"level":"INFO","msg":"x"}\x1b[2m [repeated 3x across cluster] '
               '(Ray deduplicates logs by default. Set RAY_DEDUP_LOGS=0 to disable log deduplication.)\x1b[0m\n')
        [obj] = _parse_all(self, format_ray_output(msg, False))
        self.assertEqual("x", obj["msg"])
        self.assertEqual(3, obj["ray_repeated"])

    def test_several_lines_in_one_message(self):
        msg = "(f pid=5) a\n(f pid=5) b\n\n"
        self.assertEqual(["a", "b"], [o["msg"] for o in _parse_all(self, format_ray_output(msg, False))])

    def test_a_line_without_prefix(self):
        [obj] = _parse_all(self, format_ray_output("just text\n", False))
        self.assertEqual("just text", obj["msg"])


class TestRayClientHook(unittest.TestCase):
    def test_the_overridden_method_keeps_its_signature(self):
        # The override replaces LogstreamClient.stdstream of the pinned Ray version. Should Ray change how it
        # calls the method, this fails here instead of losing the output of every worker in production.
        from ray.util.client.logsclient import LogstreamClient
        logger_module._install_ray_formatting()
        self.assertTrue(getattr(LogstreamClient.stdstream, "_operator_lib", False))
        source = inspect.getsource(LogstreamClient._log_main)
        self.assertIn("self.stdstream(level=record.level, msg=record.msg)", source)

    def test_the_override_prints_json(self):
        from ray.util.client.logsclient import LogstreamClient
        logger_module._install_ray_formatting()
        out = io.StringIO()
        old = sys.stdout
        sys.stdout = out
        try:
            LogstreamClient.stdstream(None, level=-1, msg="(f pid=5, ip=1.2.3.4) plain\n")
        finally:
            sys.stdout = old
        [obj] = _parse_all(self, out.getvalue())
        self.assertEqual("plain", obj["msg"])
        self.assertEqual("f", obj["ray_task"])


# Run in a process of its own: init_logger replaces sys.stdout, sys.stderr and the excepthooks of the
# whole process, which must not leak into the test runner.
_PROCESS = textwrap.dedent("""
    import logging, sys, threading, warnings
    from operator_lib import util

    # A dependency that gave its logger a handler with a format of its own before init_logger, as mlflow
    # does on import; and one that logs to a file, which is not the pod log.
    dependency = logging.getLogger("dependency")
    own = logging.StreamHandler(sys.stderr)
    own.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    dependency.addHandler(own)
    dependency.propagate = False
    to_file = logging.FileHandler(sys.argv[2])
    to_file.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
    logging.getLogger("filed").addHandler(to_file)
    logging.getLogger("filed").propagate = False

    util.init_logger("warning", "test-operator", {"pipeline_id": "p1", "level": "ignored"})
    util.print_init("test-operator", sys.argv[1])
    print("a plain print")
    print("to stderr", file=sys.stderr)
    warnings.warn("a warning", UserWarning)
    logging.getLogger("thirdparty").warning("third party warning")
    logging.getLogger("mlflow.store").warning("Sharding is not supported")
    dependency.warning("dependency warning")
    logging.getLogger("filed").warning("to the file")
    # What every ray.init does to the handlers of Ray's logger.
    from ray._private.ray_logging import setup_logger
    setup_logger(logging.INFO, "%(asctime)s %(levelname)s %(filename)s:%(lineno)s -- %(message)s")
    logging.getLogger("ray.client_builder").info("ray logger line")
    util.logger.info("filtered out at level warning")
    try:
        raise ValueError("handled")
    except ValueError:
        util.logger.exception("logged with traceback")
    t = threading.Thread(target=lambda: 1 / 0, name="worker")
    t.start(); t.join()
    sys.stdout.write("no newline at exit")
    raise RuntimeError("uncaught")
""")


class TestProcessOutput(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with tempfile.TemporaryDirectory() as tmp:
            git_info = os.path.join(tmp, "git_commit")
            with open(git_info, "w") as f:
                f.write("commit=effab12\ndate=Fri Dec 19 10:00:00 2026 +0100\n")
            log_file = os.path.join(tmp, "dependency.log")
            proc = subprocess.run([sys.executable, "-c", _PROCESS, git_info, log_file], capture_output=True,
                                  text=True, timeout=300)
            with open(log_file) as f:
                cls.log_file = f.read()
        cls.stdout, cls.stderr, cls.returncode = proc.stdout, proc.stderr, proc.returncode

    def setUp(self):
        self.records = _parse_all(self, self.stdout) + _parse_all(self, self.stderr)

    def _one(self, msg):
        found = [r for r in self.records if msg in r["msg"]]
        self.assertEqual(1, len(found), f"{msg!r} in {self.records}")
        return found[0]

    def test_the_process_failed(self):
        self.assertEqual(1, self.returncode)

    def test_every_record_carries_the_static_fields_and_the_baggage(self):
        for record in self.records:
            self.assertEqual("github.com/SENERGY-Platform", record["organization"], record)
            self.assertEqual("test-operator", record["project"], record)
            self.assertEqual("p1", record["pipeline_id"], record)
            self.assertIn(record["level"], {"INFO", "WARNING", "ERROR", "CRITICAL"}, record)

    def test_the_start_line_is_one_record_written_at_level_warning(self):
        record = self._one("starting test-operator")
        self.assertEqual("INFO", record["level"])
        self.assertEqual("effab12", record["commit"])
        self.assertEqual("Fri Dec 19 10:00:00 2026 +0100", record["date"])

    def test_prints(self):
        self.assertEqual(("INFO", "stdout"), tuple(self._one("a plain print")[k] for k in ("level", "stream")))
        self.assertEqual(("WARNING", "stderr"), tuple(self._one("to stderr")[k] for k in ("level", "stream")))
        self.assertEqual("INFO", self._one("no newline at exit")["level"])

    def test_a_warning_is_one_record(self):
        record = self._one("a warning")
        self.assertEqual("WARNING", record["level"])
        self.assertEqual("py.warnings", record["logger_name"])
        self.assertIn("UserWarning", record["msg"])
        # The source line Python prints below a warning stays in the same record.
        self.assertEqual([], [r for r in self.records if r["msg"].strip().startswith("warnings.warn(")])

    def test_a_third_party_logger(self):
        record = self._one("third party warning")
        self.assertEqual("thirdparty", record["logger_name"])

    def test_a_dependency_with_a_handler_of_its_own(self):
        for msg, name in (("Sharding is not supported", "mlflow.store"), ("dependency warning", "dependency")):
            with self.subTest(name=name):
                record = self._one(msg)
                self.assertEqual(msg, record["msg"])
                self.assertEqual("WARNING", record["level"])
                self.assertEqual(name, record["logger_name"])
                self.assertNotIn("stream", record)

    def test_a_file_handler_keeps_its_format(self):
        # The message itself is JSON because the library sets structlog.Logger as the logger class before
        # "filed" is created; the format around it stays the handler's, and JsonFormatter adds nothing.
        prefix = "WARNING filed: "
        self.assertTrue(self.log_file.startswith(prefix), self.log_file)
        line = json.loads(self.log_file[len(prefix):])
        self.assertEqual("to the file", line["msg"])
        self.assertNotIn("organization", line)

    def test_rays_logger_after_ray_init(self):
        record = self._one("ray logger line")
        self.assertEqual("INFO", record["level"])
        self.assertEqual("ray.client_builder", record["logger_name"])

    def test_the_level_still_filters(self):
        self.assertEqual([], [r for r in self.records if "filtered out" in r["msg"]])

    def test_tracebacks_are_fields(self):
        self.assertIn("ValueError: handled", self._one("logged with traceback")["stack_trace"])
        thread = self._one("uncaught exception in thread worker")
        self.assertEqual("ERROR", thread["level"])
        self.assertIn("ZeroDivisionError", thread["stack_trace"])
        uncaught = self._one("uncaught exception: RuntimeError")
        self.assertEqual("CRITICAL", uncaught["level"])
        self.assertIn("RuntimeError: uncaught", uncaught["stack_trace"])


if __name__ == "__main__":
    unittest.main()
