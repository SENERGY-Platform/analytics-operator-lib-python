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

Every line an operator process writes is one JSON object.

The library's own logger is a python-structlog Logger, whose message already is
the JSON line. That covers only the library's calls. Everything else reaches the
pod log by other routes, and each one needs its own catch:

- loggers created before this module set the logger class (mlflow, pandas,
  urllib3): python-structlog's JsonFormatter on the root handler;
- a dependency's logger with a handler of its own (mlflow): JsonFormatter on
  that handler, see _format_existing_handlers;
- Ray's own logger, which has a handler of its own whose formatter every
  ray.init resets: replaced by _RayHandler;
- a traceback of logger.exception, which a plain formatter appends as text after
  the message: JsonFormatter puts it into 'stack_trace', the field name the Java
  operator library uses;
- Python warnings: captured into the logging system;
- an uncaught exception: sys.excepthook and threading.excepthook;
- print() in the operator's code or in a dependency: sys.stdout and sys.stderr
  are wrapped by JsonLineStream;
- the output of Ray workers, which the Ray client prints in the operator's
  process with a '(task pid=..., ip=...)' prefix: see format_ray_output.

What runs before the Python process (the shell, uv in the image's entry point)
or writes to the file descriptors directly (librdkafka, C extensions) is out of
reach here.
"""

__all__ = ("logger", "init_logger", "log_always", "JsonLineStream", "format_ray_output")

import logging
import re
import sys
import threading
import structlog

logging_levels = {
    'info': logging.INFO,
    'warning': logging.WARNING,
    'error': logging.ERROR,
    'critical': logging.CRITICAL,
    'debug': logging.DEBUG
}

_ORGANIZATION = 'github.com/SENERGY-Platform'


class LoggerError(Exception):
    def __init__(self, arg):
        super().__init__(f"unknown log level '{arg}'")


# Formats the records of every handler this module sets up, and builds the lines
# of everything that does not go through logging. init_logger configures it with
# the project and the baggage. No project before that: a Ray worker never calls
# init_logger, and a project set there would keep the operator process from
# adding the real one to the worker's lines.
_json_formatter = structlog.JsonFormatter(organization_name=_ORGANIZATION, time_utc=True)


class JsonLineStream:
    """
    Stands in for sys.stdout or sys.stderr. A line that already is a JSON object
    passes with only the static fields it lacks added, any other line becomes a
    record at 'level', with the name of the stream in 'stream'. Blank lines are
    dropped. A line is written once it is complete, so a print() that ends
    without a newline waits for the next one, or for flush_partial at exit.
    """

    def __init__(self, target, level, name):
        self._target = target
        self._level = level
        self._name = name
        self._buffer = ''
        self._lock = threading.RLock()

    @property
    def target(self):
        return self._target

    def write(self, text):
        if not isinstance(text, str):
            raise TypeError(f"write() argument must be str, not {type(text).__name__}")
        with self._lock:
            self._buffer += text
            *lines, self._buffer = self._buffer.split('\n')
            for line in lines:
                self._emit(line)
        return len(text)

    def writelines(self, lines):
        for line in lines:
            self.write(line)

    def _emit(self, line):
        # A progress bar redraws its line after a carriage return; the last state is the one to keep.
        line = line.rstrip('\r').rsplit('\r', 1)[-1]
        if not line.strip():
            return
        obj = structlog.parse_line(line)
        if obj is None:
            out = _json_formatter.render(_json_formatter.build(self._level, line, stream=self._name))
        else:
            out = _json_formatter.render(_json_formatter.complete(obj))
        self._target.write(out + '\n')

    def flush_partial(self):
        """Writes what is left of an unfinished line, at exit. A stream closed by then is left alone."""
        with self._lock:
            line, self._buffer = self._buffer, ''
            try:
                if line:
                    self._emit(line)
                self._target.flush()
            except (ValueError, OSError):
                pass

    def flush(self):
        with self._lock:
            self._target.flush()

    def isatty(self):
        return False

    def writable(self):
        return True

    def readable(self):
        return False

    def seekable(self):
        return False

    def fileno(self):
        return self._target.fileno()

    @property
    def encoding(self):
        return getattr(self._target, 'encoding', 'utf-8')

    @property
    def errors(self):
        return getattr(self._target, 'errors', 'strict')

    def __getattr__(self, name):
        return getattr(self._target, name)


# '(train_remote pid=123, ip=10.0.0.1) ', '(pid=123) ', '(raylet, ip=10.0.0.1) ' or
# '(autoscaler +1s) ', the prefix ray._private.worker.print_worker_logs puts in
# front of every line of a worker. The ip part is missing for the local node.
_RAY_PREFIX = re.compile(r'^\((?P<source>[^()]*?)(?:, ip=(?P<ip>[^()]*))?\) ?(?P<line>.*)$', re.DOTALL)
_ANSI = re.compile(r'\x1b\[[0-9;]*m')
# The suffix of Ray's log deduplication, followed once per process by a hint on how to switch it off.
_RAY_REPEATED = re.compile(r' \[repeated (?P<count>\d+)x across cluster\](?: \(Ray deduplicates.*\))?\s*$')


def _ray_line(line, is_err):
    line = _ANSI.sub('', line).rstrip('\r')
    if not line.strip():
        return None
    fields = {}
    match = _RAY_PREFIX.match(line)
    if match:
        source = match.group('source').strip()
        task, _, pid = source.rpartition('pid=')
        if pid:
            fields['ray_task'] = task.strip() or None
            fields['ray_pid'] = pid.strip()
        else:
            fields['ray_pid'] = source
        fields['ray_ip'] = match.group('ip')
        line = match.group('line')
    repeated = _RAY_REPEATED.search(line)
    if repeated:
        fields['ray_repeated'] = int(repeated.group('count'))
        line = line[:repeated.start()]
    if not line.strip():
        return None
    obj = structlog.parse_line(line)
    if obj is None:
        obj = _json_formatter.build('WARNING' if is_err else 'INFO', line, stream='stderr' if is_err else 'stdout',
                                    **fields)
    else:
        _json_formatter.complete(obj)
        for key, value in fields.items():
            if value is not None:
                obj.setdefault(key, value)
    return _json_formatter.render(obj)


def format_ray_output(msg, is_err):
    """
    The JSON lines for one message of the Ray client's log stream, which holds one
    or more worker lines, each with its prefix. The prefix becomes the fields
    'ray_task', 'ray_pid' and 'ray_ip'. A line that already is a JSON object keeps
    its fields; any other line becomes a record at INFO for stdout and WARNING for
    stderr.
    """
    out = []
    for line in msg.split('\n'):
        formatted = _ray_line(line, is_err)
        if formatted is not None:
            out.append(formatted + '\n')
    return ''.join(out)


def _install_ray_formatting():
    """
    Ray documents LogstreamClient.stdstream as the method to override for the
    worker output a client prints. Should a Ray release change how it calls it,
    the library falls back to Ray's own output rather than failing; a test pins
    the signature of the version this library depends on.
    """
    try:
        from ray.util.client.logsclient import LogstreamClient
    except ImportError:
        return
    original = LogstreamClient.stdstream
    if getattr(original, '_operator_lib', False):
        return

    def stdstream(self, level, msg):
        try:
            out = format_ray_output(msg, level == -2)
        except Exception:
            return original(self, level, msg)
        print(out, file=sys.stderr if level == -2 else sys.stdout, end='')

    stdstream._operator_lib = True
    LogstreamClient.stdstream = stdstream


class _RayHandler(logging.StreamHandler):
    """
    The handler of Ray's 'ray' logger in the operator process. Every ray.init
    sets a plain formatter on each handler of that logger
    (ray._private.ray_logging.setup_logger); this one keeps JsonFormatter. Like
    Ray's own handler it writes to whatever sys.stderr is at the time.
    """

    def __init__(self):
        super().__init__()
        super().setFormatter(_json_formatter)

    @property
    def stream(self):
        return sys.stderr

    @stream.setter
    def stream(self, value):
        pass

    def setFormatter(self, fmt):
        pass


def _install_ray_handler():
    ray_logger = logging.getLogger("ray")
    if any(isinstance(h, _RayHandler) for h in ray_logger.handlers):
        return
    for h in ray_logger.handlers[:]:
        ray_logger.removeHandler(h)
    ray_logger.addHandler(_RayHandler())


def _format_existing_handlers():
    """
    A dependency imported before init_logger may have given its logger a handler
    with a format of its own; mlflow does on import
    (mlflow.utils.logging_utils._configure_mlflow_loggers). Every logger created
    so far is in logging's registry. Each of their handlers that writes to a
    stream gets JsonFormatter, which builds the line from the record: level,
    logger name and message stay the dependency's, only its format goes. A file
    handler keeps its format, it does not write to the pod log. A handler a
    dependency adds after init_logger is not reached; its lines still end up as
    JSON through JsonLineStream, with the level guessed from the stream.
    """
    for existing in list(logging.root.manager.loggerDict.values()):
        for h in getattr(existing, 'handlers', ()):
            if isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler):
                h.setFormatter(_json_formatter)


def _excepthook(exc_type, exc, tb):
    if issubclass(exc_type, KeyboardInterrupt):
        sys.__excepthook__(exc_type, exc, tb)
        return
    logger.critical(f"uncaught exception: {exc_type.__name__}: {exc}", exc_info=(exc_type, exc, tb))


def _threading_excepthook(args):
    if args.exc_type is SystemExit:
        return
    name = args.thread.name if args.thread is not None else "unknown"
    logger.error(f"uncaught exception in thread {name}: {args.exc_type.__name__}: {args.exc_value}",
                 exc_info=(args.exc_type, args.exc_value, args.exc_traceback))


_streams_installed = False


def _install_streams():
    global _streams_installed
    if _streams_installed:
        return
    _streams_installed = True
    sys.stdout = JsonLineStream(sys.stdout, 'INFO', 'stdout')
    sys.stderr = JsonLineStream(sys.stderr, 'WARNING', 'stderr')
    import atexit
    atexit.register(sys.stdout.flush_partial)
    atexit.register(sys.stderr.flush_partial)
    sys.excepthook = _excepthook
    threading.excepthook = _threading_excepthook


logging.setLoggerClass(structlog.Logger)
logger = logging.getLogger("operator")
logger.propagate = False

_handler = logging.StreamHandler()
_handler.setFormatter(_json_formatter)
logger.addHandler(_handler)


def log_always(msg, **fields):
    """
    One INFO record that is written whatever the log level, for the start line of
    an operator, which print() made visible at every level before.
    """
    print(_json_formatter.render(_json_formatter.build('INFO', msg, logger_name=logger.name, **fields)),
          file=sys.stdout, flush=True)


def init_logger(level, project_name="OperatorLib", baggage=None):
    """
    'baggage' is the OpenTelemetry context of the request that started this
    pipeline, parsed out of the BAGGAGE environment variable. Its entries become
    static fields on every log record, which is what makes a line from this
    operator findable by, for example, the smart service instance it belongs to.

    Also makes every other line the process writes a JSON object, see the module
    docstring.
    """
    if level == "":
        level = "warning"
    if level not in logging_levels.keys():
        raise LoggerError(level)
    logger.configure(organization_name=_ORGANIZATION, project_name=project_name, time_utc=True,
                     logger_name=True, extra=baggage)
    _json_formatter.configure(project_name=project_name, organization_name=_ORGANIZATION, time_utc=True,
                              extra=baggage)
    log_level = logging_levels[level]
    logger.setLevel(log_level)
    root = logging.getLogger()
    root.setLevel(log_level)
    if not root.handlers:
        h = logging.StreamHandler(sys.stdout)
        h.setFormatter(_json_formatter)
        root.addHandler(h)
    else:
        for h in root.handlers:
            h.setFormatter(_json_formatter)
    _install_ray_handler()
    _format_existing_handlers()
    logging.captureWarnings(True)
    _install_ray_formatting()
    _install_streams()
