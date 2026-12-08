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

__all__ = ("DELETE", "Correction", "CorrectionResult", "is_correction", "correction_time")

import dataclasses
import datetime
import re
import typing


class _Delete:
    """Type of the DELETE sentinel."""
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self):
        return "DELETE"


DELETE = _Delete()
"""
Return it from OperatorBase.correct() (alone or as CorrectionResult.value) to delete the operator's
output at the correction's time: the output message carries `analytics: null`.
"""


@dataclasses.dataclass(frozen=True)
class Correction:
    """
    What an input message says about the correction it carries.

    :param previous: The value the corrected point had before, read with the same selectors as `data`
        and in the same form. None if the sender did not name it, or if it could not be read with the
        selector's mappings. The message's `correction.previous` mirrors the envelope: `{"value": <previous
        value>}` on a device topic, `{"analytics": <previous analytics>}` on an operator topic; without that
        key there is no previous.
    :param source: Where the correction comes from, e.g. "meter-extractor/jobs/<id>". None if not named.
    :param deletion: True if the point is deleted and nothing replaces it. `data` is then None.
    """
    previous: typing.Optional[typing.Dict[str, typing.Any]] = None
    source: typing.Optional[str] = None
    deletion: bool = False


@dataclasses.dataclass(frozen=True)
class CorrectionResult:
    """
    The output of correct(), when more than the value is to be said.

    :param value: The corrected output, or DELETE to delete the output at `time`. None produces nothing.
    :param time: The output time the correction applies to. None means the time of the input correction.
    :param previous: The output the operator had produced for the old input, or None if unknown.
    """
    value: typing.Any
    time: typing.Optional[datetime.datetime] = None
    previous: typing.Optional[typing.Dict[str, typing.Any]] = None


def is_correction(message: typing.Any) -> bool:
    """A message is a correction if it has a `correction` field that is not null."""
    return isinstance(message, dict) and message.get("correction") is not None


_ISO_FRACTION = re.compile(r"\.(\d+)")


def _parse_iso(text: str) -> typing.Optional[datetime.datetime]:
    # Normalised by hand: fromisoformat before Python 3.11 rejects "Z" and fractions
    # that are not exactly 3 or 6 digits, which a Go time.Time marshals.
    if not isinstance(text, str):
        return None
    text = text.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    text = _ISO_FRACTION.sub(lambda m: "." + (m.group(1) + "000000")[:6], text, count=1)
    try:
        parsed = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed.astimezone(datetime.timezone.utc)


def correction_time(message: typing.Dict[str, typing.Any], kafka_timestamp: datetime.datetime) -> datetime.datetime:
    """
    The point in time T a correction message refers to. A device message carries it as the Kafka record
    time. The envelope of an operator output carries it as `time`; if that is missing or unreadable,
    the Kafka record time is used.
    """
    if "analytics" in message or "operator_id" in message:
        parsed = _parse_iso(message.get("time"))
        if parsed is not None:
            return parsed
    return kafka_timestamp
