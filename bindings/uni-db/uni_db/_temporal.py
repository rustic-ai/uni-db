# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Dates, times and durations as exact as the database's.

The database counts nanoseconds, keeps the days of a duration apart from its
hours, and has months and years past 9999. A value Python's own type holds
exactly is of that type. One that needs more is of a subclass of it, so that a
``datetime`` is a ``datetime`` whatever its value: :class:`DateTime`,
:class:`Time` and :class:`Duration`. Only what no ``timedelta`` or ``date`` can
stand for is a type of its own: :class:`CalendarDuration` and
:class:`WideDate`.

Text of durations is read and written by the engine, which has the one parser.
"""

from __future__ import annotations

import operator
import re
from collections.abc import Callable
from datetime import date, datetime, time, timedelta, tzinfo
from typing import Any, NamedTuple

_MICRO = 1_000
_SECOND = 1_000_000_000
_DAY = 86_400 * _SECOND

# A count in the database is a signed integer of 64 bits.
_MIN_COUNT = -(2**63)
_MAX_COUNT = 2**63 - 1

# The Gregorian calendar repeats after this many years, of this many days.
_CYCLE_YEARS = 400
_CYCLE_DAYS = 146_097

# The first and the last day of a DATE, whose days count from 1970 in 32 bits.
_EPOCH_ORDINAL = 719_163
_MIN_ORDINAL = _EPOCH_ORDINAL - 2**31
_MAX_ORDINAL = _EPOCH_ORDINAL + 2**31 - 1

# A fraction of a second finer than microseconds.
_FINER = re.compile(r"([.,]\d{6})(\d+)")

_WIDE_DATE = re.compile(r"([+-]?\d{4,9})-(\d{2})-(\d{2})")


class DurationParts(NamedTuple):
    """The counts a duration was written with, each on its own.

    ``seconds`` and ``nanoseconds`` have one sign: together they are the part
    of the duration below a day, which may be longer than one.
    """

    months: int
    days: int
    seconds: int
    nanoseconds: int


def _parts(months: int, days: int, nanos: int) -> DurationParts:
    seconds, rest = divmod(abs(nanos), _SECOND)
    sign = -1 if nanos < 0 else 1
    return DurationParts(months, days, sign * seconds, sign * rest)


def _count(value: int, what: str) -> int:
    """``value``, if a count in the database holds it."""
    if not _MIN_COUNT <= value <= _MAX_COUNT:
        raise OverflowError(f"the {what} of a duration do not fit 64 bits: {value}")
    return value


def _divide(dividend: int, divisor: int) -> int:
    """The nearest integer to a quotient, the even one of two, as Python rounds."""
    if divisor < 0:
        dividend, divisor = -dividend, -divisor
    quotient, rest = divmod(dividend, divisor)
    if 2 * rest > divisor or (2 * rest == divisor and quotient % 2):
        quotient += 1
    return quotient


def _scaled(value: float, unit: int) -> int:
    """``value`` times ``unit``, to the nearest integer."""
    if isinstance(value, float):
        numerator, denominator = value.as_integer_ratio()
        return _divide(numerator * unit, denominator)
    return operator.index(value) * unit


def _length(delta: timedelta) -> int:
    """The nanoseconds of a ``timedelta``, with 24 hours to a day."""
    if isinstance(delta, Duration):
        return delta._length()
    # The durations of data frame libraries are subclasses with this attribute.
    finer = getattr(delta, "nanoseconds", 0)
    seconds = delta.days * 86_400 + delta.seconds
    return seconds * _SECOND + delta.microseconds * _MICRO + finer


def _split(length: int) -> tuple[int, int]:
    """A length as whole days and the rest, both of its sign."""
    days, rest = divmod(abs(length), _DAY)
    return (-days, -rest) if length < 0 else (days, rest)


def _counts(delta: timedelta) -> tuple[int, int]:
    """The days and the nanoseconds the database stores for a ``timedelta``."""
    if isinstance(delta, Duration):
        return delta._days, delta._nanos
    return _split(_length(delta))


def _to_text(months: int, days: int, nanos: int) -> str:
    from ._uni_db import _duration_to_text

    return _duration_to_text(months, days, nanos)


def _from_text(text: str) -> tuple[int, int, int]:
    from ._uni_db import _duration_from_text

    return _duration_from_text(text)


def _wrong_type(cls: type, expected: str, value: object) -> TypeError:
    return TypeError(f"{cls.__name__}.of takes {expected}, not {type(value).__name__}")


def _pydantic_schema(cls: Any) -> Any:
    """The schema of a model field annotated with ``cls``.

    Pydantic asks for it, so its core is installed when this runs.
    """
    from pydantic_core import core_schema

    def validate(value: Any) -> Any:
        try:
            return cls.of(value)
        except (TypeError, OverflowError) as e:
            # Pydantic reports these two as crashes, not as invalid input.
            raise ValueError(str(e)) from e

    return core_schema.no_info_plain_validator_function(
        validate,
        serialization=core_schema.plain_serializer_function_ser_schema(
            lambda value: value.isoformat(), when_used="json"
        ),
    )


class Duration(timedelta):
    """A ``timedelta`` that keeps nanoseconds, and its days apart from its hours.

    A query returns a plain ``timedelta`` for a duration that one holds as it
    was written, and a ``Duration`` for one it would change: ``PT24H``, which is
    not ``P1D`` to the database, ``P1DT-1H``, or a part of a microsecond.

    It compares, hashes and calculates by its length, like any ``timedelta``:
    ``PT24H`` equals ``timedelta(days=1)``. ``parts`` has the counts as they
    were written, and those are what the database gets back. ``days``,
    ``seconds`` and ``microseconds`` are those of the ``timedelta``;
    ``nanoseconds`` (0 to 999) is what lies past the microseconds.

    A duration with months has no length: see :class:`CalendarDuration`.
    """

    __slots__ = ("_days", "_nanos")
    _days: int
    _nanos: int

    def __new__(
        cls,
        days: float = 0,
        seconds: float = 0,
        microseconds: float = 0,
        milliseconds: float = 0,
        minutes: float = 0,
        hours: float = 0,
        weeks: float = 0,
        *,
        nanoseconds: float = 0,
    ) -> Duration:
        whole_days, rest = 0, 0
        for value, unit in ((days, _DAY), (weeks, 7 * _DAY)):
            if isinstance(value, float):
                part_days, part = _split(_scaled(value, unit))
                whole_days, rest = whole_days + part_days, rest + part
            else:
                whole_days += operator.index(value) * (unit // _DAY)
        for value, unit in (
            (hours, 3_600 * _SECOND),
            (minutes, 60 * _SECOND),
            (seconds, _SECOND),
            (milliseconds, 1_000 * _MICRO),
            (microseconds, _MICRO),
            (nanoseconds, 1),
        ):
            rest += _scaled(value, unit)
        return cls._of_counts(whole_days, rest)

    @classmethod
    def _of_counts(cls, days: int, nanos: int) -> Duration:
        # Rounded down, as a `timedelta` counts forward from its days.
        micros = (days * _DAY + nanos) // _MICRO
        self = timedelta.__new__(cls, 0, 0, micros)
        self._days = _count(days, "days")
        self._nanos = _count(nanos, "nanoseconds")
        return self

    @classmethod
    def of(cls, value: str | timedelta) -> Duration:
        """The duration of a ``timedelta`` or of ISO 8601 text."""
        if isinstance(value, cls):
            return value
        if isinstance(value, str):
            return cls.fromisoformat(value)
        if isinstance(value, timedelta):
            return cls._of_counts(*_counts(value))
        raise _wrong_type(cls, "a timedelta or a str", value)

    @classmethod
    def fromisoformat(cls, duration_string: str, /) -> Duration:
        """Read ISO 8601 text, like ``"P1DT2H"``.

        Raises ``ValueError`` for a duration with months.
        """
        months, days, nanos = _from_text(duration_string)
        if months:
            raise ValueError(
                f"{duration_string!r} has months, which have no fixed length; "
                "read it with CalendarDuration.fromisoformat"
            )
        return cls._of_counts(days, nanos)

    def isoformat(self) -> str:
        """The ISO 8601 text of the counts as they were written."""
        return _to_text(0, self._days, self._nanos)

    @property
    def parts(self) -> DurationParts:
        """The months (0), days, seconds and nanoseconds as they were written."""
        return _parts(0, self._days, self._nanos)

    @property
    def nanoseconds(self) -> int:
        """The nanoseconds past the microseconds, 0 to 999."""
        return self._length() % _MICRO

    def _counts(self) -> tuple[int, int, int]:
        return 0, self._days, self._nanos

    def _length(self) -> int:
        return self._days * _DAY + self._nanos

    @staticmethod
    def _of_length(length: int) -> Duration:
        return Duration._of_counts(*_split(length))

    def total_seconds(self) -> float:
        """The length in seconds, with 24 hours to a day."""
        return self._length() / _SECOND

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, timedelta):
            return NotImplemented
        return self._length() == _length(other)

    # `timedelta` has its own, to the microsecond.
    def __ne__(self, other: object) -> bool:
        if not isinstance(other, timedelta):
            return NotImplemented
        return self._length() != _length(other)

    def __lt__(self, other: timedelta) -> bool:
        if not isinstance(other, timedelta):
            return NotImplemented
        return self._length() < _length(other)

    def __le__(self, other: timedelta) -> bool:
        if not isinstance(other, timedelta):
            return NotImplemented
        return self._length() <= _length(other)

    def __gt__(self, other: timedelta) -> bool:
        if not isinstance(other, timedelta):
            return NotImplemented
        return self._length() > _length(other)

    def __ge__(self, other: timedelta) -> bool:
        if not isinstance(other, timedelta):
            return NotImplemented
        return self._length() >= _length(other)

    def __hash__(self) -> int:
        # That of the `timedelta` it equals, if there is one.
        micros, finer = divmod(self._length(), _MICRO)
        return hash((micros, finer)) if finer else hash(timedelta(0, 0, micros))

    def __bool__(self) -> bool:
        return self._length() != 0

    def __pos__(self) -> Duration:
        return self

    def __neg__(self) -> Duration:
        return Duration._of_counts(-self._days, -self._nanos)

    def __abs__(self) -> Duration:
        return -self if self._length() < 0 else self

    def __add__(self, other: Any) -> Any:
        if isinstance(other, timedelta):
            days, nanos = _counts(other)
            return Duration._of_counts(self._days + days, self._nanos + nanos)
        if isinstance(other, datetime):
            # Its own `__radd__` would drop the nanoseconds.
            return DateTime.of(other) + self
        return NotImplemented

    __radd__ = __add__

    def __sub__(self, other: Any) -> Any:
        if not isinstance(other, timedelta):
            return NotImplemented
        days, nanos = _counts(other)
        return Duration._of_counts(self._days - days, self._nanos - nanos)

    def __rsub__(self, other: Any) -> Any:
        if not isinstance(other, timedelta):
            return NotImplemented
        days, nanos = _counts(other)
        return Duration._of_counts(days - self._days, nanos - self._nanos)

    def __mul__(self, other: Any) -> Any:
        if isinstance(other, int):
            return Duration._of_counts(self._days * other, self._nanos * other)
        if isinstance(other, float):
            numerator, denominator = other.as_integer_ratio()
            return Duration._of_length(_divide(self._length() * numerator, denominator))
        return NotImplemented

    __rmul__ = __mul__

    def __truediv__(self, other: Any) -> Any:
        if isinstance(other, timedelta):
            return self._length() / _length(other)
        if isinstance(other, int):
            return Duration._of_length(_divide(self._length(), other))
        if isinstance(other, float):
            numerator, denominator = other.as_integer_ratio()
            return Duration._of_length(_divide(self._length() * denominator, numerator))
        return NotImplemented

    def __rtruediv__(self, other: Any) -> Any:
        if not isinstance(other, timedelta):
            return NotImplemented
        return _length(other) / self._length()

    def __floordiv__(self, other: Any) -> Any:
        if isinstance(other, timedelta):
            return self._length() // _length(other)
        if isinstance(other, int):
            return Duration._of_length(self._length() // other)
        return NotImplemented

    def __rfloordiv__(self, other: Any) -> Any:
        if not isinstance(other, timedelta):
            return NotImplemented
        return _length(other) // self._length()

    def __mod__(self, other: Any) -> Any:
        if not isinstance(other, timedelta):
            return NotImplemented
        return Duration._of_length(self._length() % _length(other))

    def __rmod__(self, other: Any) -> Any:
        if not isinstance(other, timedelta):
            return NotImplemented
        return Duration._of_length(_length(other) % self._length())

    def __divmod__(self, other: Any) -> Any:
        if not isinstance(other, timedelta):
            return NotImplemented
        return self // other, self % other

    def __rdivmod__(self, other: Any) -> Any:
        if not isinstance(other, timedelta):
            return NotImplemented
        return other // self, other % self

    def __repr__(self) -> str:
        _, days, seconds, nanoseconds = self.parts
        return (
            f"uni_db.Duration(days={days}, seconds={seconds}, "
            f"nanoseconds={nanoseconds})"
        )

    def __str__(self) -> str:
        text = timedelta.__str__(self)
        if not self.nanoseconds:
            return text
        if not self.microseconds:
            text += ".000000"
        return f"{text}{self.nanoseconds:03}"

    def __reduce__(self) -> tuple[Any, ...]:
        return type(self)._of_counts, (self._days, self._nanos)

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any:
        return _pydantic_schema(cls)

    @classmethod
    def __get_pydantic_json_schema__(cls, schema: Any, handler: Any) -> dict[str, Any]:
        return {"type": "string", "format": "duration"}


class CalendarDuration:
    """A duration with months, or one too long for a ``timedelta``.

    A month has no fixed number of days, so this is no ``timedelta``: it has no
    length, and no order. Two are equal when all their counts are. Use it to
    pass a duration with months to a query, which can add it to a date.
    """

    __slots__ = ("_days", "_months", "_nanos")
    _months: int
    _days: int
    _nanos: int

    def __new__(
        cls,
        *,
        years: int = 0,
        months: int = 0,
        weeks: int = 0,
        days: int = 0,
        hours: int = 0,
        minutes: int = 0,
        seconds: int = 0,
        nanoseconds: int = 0,
    ) -> CalendarDuration:
        index = operator.index
        return cls._of_counts(
            index(years) * 12 + index(months),
            index(weeks) * 7 + index(days),
            ((index(hours) * 60 + index(minutes)) * 60 + index(seconds)) * _SECOND
            + index(nanoseconds),
        )

    @classmethod
    def _of_counts(cls, months: int, days: int, nanos: int) -> CalendarDuration:
        self = object.__new__(cls)
        object.__setattr__(self, "_months", _count(months, "months"))
        object.__setattr__(self, "_days", _count(days, "days"))
        object.__setattr__(self, "_nanos", _count(nanos, "nanoseconds"))
        return self

    @classmethod
    def of(cls, value: str | timedelta | CalendarDuration) -> CalendarDuration:
        """The duration of ISO 8601 text or of a ``timedelta``."""
        if isinstance(value, cls):
            return value
        if isinstance(value, str):
            return cls.fromisoformat(value)
        if isinstance(value, timedelta):
            return cls._of_counts(0, *_counts(value))
        raise _wrong_type(cls, "a str, a timedelta or a CalendarDuration", value)

    @classmethod
    def fromisoformat(cls, duration_string: str, /) -> CalendarDuration:
        """Read ISO 8601 text, like ``"P1Y2M3DT4H"``."""
        return cls._of_counts(*_from_text(duration_string))

    def isoformat(self) -> str:
        """The ISO 8601 text."""
        return _to_text(self._months, self._days, self._nanos)

    @property
    def months(self) -> int:
        """The months, 12 to a year."""
        return self._months

    @property
    def days(self) -> int:
        """The days, beside the months."""
        return self._days

    @property
    def seconds(self) -> int:
        """The whole seconds, beside the days."""
        return self.parts.seconds

    @property
    def nanoseconds(self) -> int:
        """The nanoseconds past the seconds, of the same sign."""
        return self.parts.nanoseconds

    @property
    def parts(self) -> DurationParts:
        """The months, days, seconds and nanoseconds."""
        return _parts(self._months, self._days, self._nanos)

    def _counts(self) -> tuple[int, int, int]:
        return self._months, self._days, self._nanos

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError(f"a {type(self).__name__} cannot be changed")

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"a {type(self).__name__} cannot be changed")

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CalendarDuration):
            return NotImplemented
        return self._counts() == other._counts()

    def __hash__(self) -> int:
        return hash(self._counts())

    def __bool__(self) -> bool:
        return any(self._counts())

    def __pos__(self) -> CalendarDuration:
        return self

    def __neg__(self) -> CalendarDuration:
        return self * -1

    def __add__(self, other: Any) -> Any:
        if not isinstance(other, (CalendarDuration, timedelta)):
            return NotImplemented
        added = CalendarDuration.of(other)._counts()
        return CalendarDuration._of_counts(*map(operator.add, self._counts(), added))

    __radd__ = __add__

    def __sub__(self, other: Any) -> Any:
        if not isinstance(other, (CalendarDuration, timedelta)):
            return NotImplemented
        return self + -CalendarDuration.of(other)

    def __rsub__(self, other: Any) -> Any:
        if not isinstance(other, timedelta):
            return NotImplemented
        return CalendarDuration.of(other) + -self

    def __mul__(self, other: Any) -> Any:
        if not isinstance(other, int):
            return NotImplemented
        months, days, nanos = self._counts()
        return CalendarDuration._of_counts(months * other, days * other, nanos * other)

    __rmul__ = __mul__

    def __repr__(self) -> str:
        shown = (f"{name}={value}" for name, value in self.parts._asdict().items())
        return f"uni_db.CalendarDuration({', '.join(shown)})"

    def __str__(self) -> str:
        return self.isoformat()

    def __reduce__(self) -> tuple[Any, ...]:
        return type(self)._of_counts, self._counts()

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any:
        return _pydantic_schema(cls)

    @classmethod
    def __get_pydantic_json_schema__(cls, schema: Any, handler: Any) -> dict[str, Any]:
        return {"type": "string", "format": "duration"}


def _nanosecond(value: Any) -> int:
    """The nanoseconds a ``time`` or ``datetime`` counts past its microseconds.

    The timestamps of data frame libraries have the attribute too.
    """
    return getattr(value, "nanosecond", 0)


def _checked_nanosecond(value: int) -> int:
    value = operator.index(value)
    if not 0 <= value < _MICRO:
        raise ValueError(f"nanosecond must be in 0..999, not {value}")
    return value


def _cut(text: str) -> tuple[str, int]:
    """ISO 8601 text to the microsecond, and the nanoseconds past it."""
    # Python reads a "Z" from version 3.11 on.
    if text[-1:] in ("Z", "z"):
        text = f"{text[:-1]}+00:00"
    found = _FINER.search(text)
    if found is None:
        return text, 0
    digits = found[2]
    if len(digits) > 3:
        raise ValueError(f"{text!r} is finer than a nanosecond")
    return text[: found.end(1)] + text[found.end() :], int(digits.ljust(3, "0"))


class _Finer:
    """What a ``time`` and a ``datetime`` with nanoseconds have in common."""

    __slots__ = ()

    _nanosecond: int
    _base: type

    def _plain(self) -> Any:
        """The value to the microsecond, as Python's own type."""
        raise NotImplementedError

    @property
    def nanosecond(self) -> int:
        """The nanoseconds past the microseconds, 0 to 999."""
        return self._nanosecond

    def _ordered(self, other: object, order: Callable[[Any, Any], bool]) -> bool:
        if not isinstance(other, self._base):
            return NotImplemented
        mine = self._plain()
        theirs = other._plain() if isinstance(other, _Finer) else other
        # Python decides how two zones compare; nanoseconds break a tie.
        if mine == theirs:
            return order(self._nanosecond, _nanosecond(other))
        return order(mine, theirs)

    def __eq__(self, other: object) -> bool:
        return self._ordered(other, operator.eq)

    # Python's own types have theirs, to the microsecond.
    def __ne__(self, other: object) -> bool:
        return self._ordered(other, operator.ne)

    def __lt__(self, other: Any) -> bool:
        return self._ordered(other, operator.lt)

    def __le__(self, other: Any) -> bool:
        return self._ordered(other, operator.le)

    def __gt__(self, other: Any) -> bool:
        return self._ordered(other, operator.gt)

    def __ge__(self, other: Any) -> bool:
        return self._ordered(other, operator.ge)

    def __hash__(self) -> int:
        # That of the plain value it equals, if there is one.
        plain = hash(self._plain())
        return hash((plain, self._nanosecond)) if self._nanosecond else plain

    def _iso(self, micros: Callable[[str], str], timespec: str, clock_end: int) -> str:
        """The text of ``micros``, with the nanoseconds put in after the clock."""
        if timespec == "nanoseconds" or (timespec == "auto" and self._nanosecond):
            text = micros("microseconds")
            return f"{text[:clock_end]}{self._nanosecond:03}{text[clock_end:]}"
        return micros(timespec)

    def _show(self, fields: tuple[int, ...]) -> str:
        shown = [str(field) for field in fields]
        value: Any = self
        if value.tzinfo is not None:
            shown.append(f"tzinfo={value.tzinfo!r}")
        shown.append(f"nanosecond={self._nanosecond}")
        if value.fold:
            shown.append(f"fold={value.fold}")
        return f"uni_db.{type(self).__name__}({', '.join(shown)})"


class Time(_Finer, time):
    """A ``datetime.time`` with nanoseconds.

    A query returns a plain ``time`` for a value of whole microseconds, and
    this for any other. ``nanosecond`` is what lies past ``microsecond``, so
    0 to 999. It equals, and hashes like, a plain ``time`` when it is 0.
    """

    __slots__ = ("_nanosecond",)
    _base = time

    def __new__(
        cls,
        hour: int = 0,
        minute: int = 0,
        second: int = 0,
        microsecond: int = 0,
        tzinfo: tzinfo | None = None,
        *,
        nanosecond: int = 0,
        fold: int = 0,
    ) -> Time:
        self = time.__new__(cls, hour, minute, second, microsecond, tzinfo, fold=fold)
        self._nanosecond = _checked_nanosecond(nanosecond)
        return self

    @classmethod
    def _with(cls, plain: time, nanosecond: int, fold: int | None = None) -> Time:
        return cls(
            plain.hour,
            plain.minute,
            plain.second,
            plain.microsecond,
            plain.tzinfo,
            nanosecond=nanosecond,
            fold=plain.fold if fold is None else fold,
        )

    def _plain(self) -> time:
        return time(
            self.hour,
            self.minute,
            self.second,
            self.microsecond,
            self.tzinfo,
            fold=self.fold,
        )

    @classmethod
    def of(cls, value: str | time) -> Time:
        """The time of a ``time`` or of ISO 8601 text."""
        if isinstance(value, cls):
            return value
        if isinstance(value, str):
            return cls.fromisoformat(value)
        if isinstance(value, time):
            return cls._with(value, _nanosecond(value))
        raise _wrong_type(cls, "a time or a str", value)

    @classmethod
    def fromisoformat(cls, time_string: str, /) -> Time:
        """Read ISO 8601 text with up to nine digits of a second."""
        text, nanosecond = _cut(time_string)
        return cls._with(time.fromisoformat(text), nanosecond)

    def isoformat(self, timespec: str = "auto") -> str:
        """The ISO 8601 text; ``timespec`` may also be ``"nanoseconds"``."""
        # "HH:MM:SS.ffffff"
        return self._iso(self._plain().isoformat, timespec, 15)

    def replace(
        self, *args: Any, nanosecond: int | None = None, **changes: Any
    ) -> Time:
        """The time with some of its fields changed."""
        if nanosecond is None:
            nanosecond = self._nanosecond
        return self._with(self._plain().replace(*args, **changes), nanosecond)

    __replace__ = replace

    def __repr__(self) -> str:
        return self._show((self.hour, self.minute, self.second, self.microsecond))

    def __str__(self) -> str:
        return self.isoformat()

    def __reduce_ex__(self, protocol: Any, /) -> tuple[Any, ...]:
        # Python pickles the fold of its own types from protocol 4 on only.
        return type(self)._with, (self._plain(), self._nanosecond, self.fold)

    def __reduce__(self) -> tuple[Any, ...]:
        return self.__reduce_ex__(2)

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any:
        return _pydantic_schema(cls)

    @classmethod
    def __get_pydantic_json_schema__(cls, schema: Any, handler: Any) -> dict[str, Any]:
        return {"type": "string", "format": "time"}


class DateTime(_Finer, datetime):
    """A ``datetime.datetime`` with nanoseconds.

    A query returns a plain ``datetime`` for a value of whole microseconds, and
    this for any other. ``nanosecond`` is what lies past ``microsecond``, so
    0 to 999. It equals, and hashes like, a plain ``datetime`` when it is 0.

    Adding a :class:`Duration` keeps its nanoseconds, and the difference of two
    is a ``Duration``. Python itself adds to a *plain* ``datetime`` and rounds
    to microseconds: write ``duration + at`` or ``DateTime.of(at) + duration``.
    """

    __slots__ = ("_nanosecond",)
    _base = datetime

    def __new__(
        cls,
        year: int,
        month: int,
        day: int,
        hour: int = 0,
        minute: int = 0,
        second: int = 0,
        microsecond: int = 0,
        tzinfo: tzinfo | None = None,
        *,
        nanosecond: int = 0,
        fold: int = 0,
    ) -> DateTime:
        self = datetime.__new__(
            cls, year, month, day, hour, minute, second, microsecond, tzinfo, fold=fold
        )
        self._nanosecond = _checked_nanosecond(nanosecond)
        return self

    @classmethod
    def _with(
        cls, plain: datetime, nanosecond: int, fold: int | None = None
    ) -> DateTime:
        return cls(
            plain.year,
            plain.month,
            plain.day,
            plain.hour,
            plain.minute,
            plain.second,
            plain.microsecond,
            plain.tzinfo,
            nanosecond=nanosecond,
            fold=plain.fold if fold is None else fold,
        )

    def _plain(self) -> datetime:
        return datetime(
            self.year,
            self.month,
            self.day,
            self.hour,
            self.minute,
            self.second,
            self.microsecond,
            self.tzinfo,
            fold=self.fold,
        )

    @classmethod
    def of(cls, value: str | datetime) -> DateTime:
        """The datetime of a ``datetime`` or of ISO 8601 text."""
        if isinstance(value, cls):
            return value
        if isinstance(value, str):
            return cls.fromisoformat(value)
        if isinstance(value, datetime):
            return cls._with(value, _nanosecond(value))
        raise _wrong_type(cls, "a datetime or a str", value)

    @classmethod
    def fromisoformat(cls, date_string: str, /) -> DateTime:
        """Read ISO 8601 text with up to nine digits of a second."""
        text, nanosecond = _cut(date_string)
        return cls._with(datetime.fromisoformat(text), nanosecond)

    @classmethod
    def combine(cls, date: date, time: time, tzinfo: Any = True) -> DateTime:
        """The datetime of a ``date`` and a ``time``, nanoseconds included."""
        plain = time._plain() if isinstance(time, Time) else time
        zone = time.tzinfo if tzinfo is True else tzinfo
        return cls._with(datetime.combine(date, plain, zone), _nanosecond(time))

    def isoformat(self, sep: str = "T", timespec: str = "auto") -> str:
        """The ISO 8601 text; ``timespec`` may also be ``"nanoseconds"``."""
        plain = self._plain()
        # "YYYY-MM-DDTHH:MM:SS.ffffff"
        return self._iso(lambda spec: plain.isoformat(sep, spec), timespec, 26)

    def replace(
        self, *args: Any, nanosecond: int | None = None, **changes: Any
    ) -> DateTime:
        """The datetime with some of its fields changed."""
        if nanosecond is None:
            nanosecond = self._nanosecond
        return self._with(self._plain().replace(*args, **changes), nanosecond)

    __replace__ = replace

    def astimezone(self, tz: tzinfo | None = None) -> DateTime:
        """The same instant on the clock of another zone."""
        return self._with(self._plain().astimezone(tz), self._nanosecond)

    def time(self) -> Time:
        """The time of day without a zone."""
        return Time._with(self._plain().time(), self._nanosecond)

    def timetz(self) -> Time:
        """The time of day with the zone."""
        return Time._with(self._plain().timetz(), self._nanosecond)

    def timestamp(self) -> float:
        """The seconds since 1970, as near as a ``float`` comes."""
        return self._plain().timestamp() + self._nanosecond / _SECOND

    def _moved(self, nanos: int) -> DateTime:
        micros, nanosecond = divmod(self._nanosecond + nanos, _MICRO)
        return self._with(self._plain() + timedelta(0, 0, micros), nanosecond)

    def __add__(self, other: Any) -> Any:
        if not isinstance(other, timedelta):
            return NotImplemented
        return self._moved(_length(other))

    __radd__ = __add__

    def __sub__(self, other: Any) -> Any:
        if isinstance(other, timedelta):
            return self._moved(-_length(other))
        if isinstance(other, datetime):
            theirs = DateTime.of(other)
            apart = _length(self._plain() - theirs._plain())
            return Duration._of_length(apart + self._nanosecond - theirs._nanosecond)
        return NotImplemented

    def __rsub__(self, other: Any) -> Any:
        if not isinstance(other, datetime):
            return NotImplemented
        return DateTime.of(other) - self

    def __repr__(self) -> str:
        return self._show(
            (
                self.year,
                self.month,
                self.day,
                self.hour,
                self.minute,
                self.second,
                self.microsecond,
            )
        )

    def __str__(self) -> str:
        return self.isoformat(" ")

    def __reduce_ex__(self, protocol: Any, /) -> tuple[Any, ...]:
        # Python pickles the fold of its own types from protocol 4 on only.
        return type(self)._with, (self._plain(), self._nanosecond, self.fold)

    def __reduce__(self) -> tuple[Any, ...]:
        return self.__reduce_ex__(2)

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any:
        return _pydantic_schema(cls)

    @classmethod
    def __get_pydantic_json_schema__(cls, schema: Any, handler: Any) -> dict[str, Any]:
        return {"type": "string", "format": "date-time"}


class WideDate:
    """A date whose year no ``datetime.date`` has: before 1 or after 9999.

    It holds every date of the database, and equals and orders with a ``date``
    by the day it stands for.
    """

    __slots__ = ("_day", "_month", "_ordinal", "_year")
    _year: int
    _month: int
    _day: int
    _ordinal: int

    def __new__(cls, year: int, month: int, day: int) -> WideDate:
        cycles, within = divmod(operator.index(year), _CYCLE_YEARS)
        # Python has no year 0, so any other year of the cycle's kind.
        near = date(within + _CYCLE_YEARS, month, day)
        ordinal = near.toordinal() + (cycles - 1) * _CYCLE_DAYS
        if not _MIN_ORDINAL <= ordinal <= _MAX_ORDINAL:
            raise OverflowError(f"year {year} is out of the range of a DATE")
        self = object.__new__(cls)
        for name, value in (
            ("_year", operator.index(year)),
            ("_month", near.month),
            ("_day", near.day),
            ("_ordinal", ordinal),
        ):
            object.__setattr__(self, name, value)
        return self

    @classmethod
    def of(cls, value: str | date | WideDate) -> WideDate:
        """The date of a ``date`` or of ISO 8601 text."""
        if isinstance(value, cls):
            return value
        if isinstance(value, str):
            return cls.fromisoformat(value)
        if isinstance(value, date) and not isinstance(value, datetime):
            return cls(value.year, value.month, value.day)
        raise _wrong_type(cls, "a date, a str or a WideDate", value)

    @classmethod
    def fromisoformat(cls, date_string: str, /) -> WideDate:
        """Read ``"+12024-01-31"``."""
        found = _WIDE_DATE.fullmatch(date_string)
        if found is None:
            raise ValueError(f"Invalid isoformat string: {date_string!r}")
        return cls(int(found[1]), int(found[2]), int(found[3]))

    @classmethod
    def fromordinal(cls, ordinal: int, /) -> WideDate:
        """The date that many days after the last day before year 1."""
        cycles, within = divmod(operator.index(ordinal) - 1, _CYCLE_DAYS)
        near = date.fromordinal(within + 1)
        return cls(near.year + cycles * _CYCLE_YEARS, near.month, near.day)

    @property
    def year(self) -> int:
        """The year; 0 is the one before 1."""
        return self._year

    @property
    def month(self) -> int:
        """The month, 1 to 12."""
        return self._month

    @property
    def day(self) -> int:
        """The day of the month."""
        return self._day

    def toordinal(self) -> int:
        """The day's number, which is 1 on the first day of year 1."""
        return self._ordinal

    def isoformat(self) -> str:
        """The ISO 8601 text, with a sign before a year of five digits."""
        year = f"{self._year:04}" if 0 <= self._year <= 9999 else f"{self._year:+05}"
        return f"{year}-{self._month:02}-{self._day:02}"

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError(f"a {type(self).__name__} cannot be changed")

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"a {type(self).__name__} cannot be changed")

    def _ordered(self, other: object, order: Callable[[int, int], bool]) -> bool:
        # To Python a `datetime` is a `date`, but never equal to one.
        if isinstance(other, datetime) or not isinstance(other, (WideDate, date)):
            return NotImplemented
        return order(self._ordinal, other.toordinal())

    def __eq__(self, other: object) -> bool:
        return self._ordered(other, operator.eq)

    def __lt__(self, other: date | WideDate) -> bool:
        return self._ordered(other, operator.lt)

    def __le__(self, other: date | WideDate) -> bool:
        return self._ordered(other, operator.le)

    def __gt__(self, other: date | WideDate) -> bool:
        return self._ordered(other, operator.gt)

    def __ge__(self, other: date | WideDate) -> bool:
        return self._ordered(other, operator.ge)

    def __hash__(self) -> int:
        # That of the `date` it equals, if there is one.
        if 1 <= self._year <= 9999:
            return hash(date(self._year, self._month, self._day))
        return hash(self._ordinal)

    def __repr__(self) -> str:
        return f"uni_db.WideDate({self._year}, {self._month}, {self._day})"

    def __str__(self) -> str:
        return self.isoformat()

    def __reduce__(self) -> tuple[Any, ...]:
        return type(self), (self._year, self._month, self._day)

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any:
        return _pydantic_schema(cls)

    @classmethod
    def __get_pydantic_json_schema__(cls, schema: Any, handler: Any) -> dict[str, Any]:
        return {"type": "string"}


class ZoneOffset(tzinfo):
    """The offset of a named zone, where this Python has no rules for it.

    A query returns a ``datetime`` with this ``tzinfo`` when ``zoneinfo`` does
    not know the zone, or gives it another offset at that instant than the
    database has stored. ``key`` is the name, as of a ``zoneinfo.ZoneInfo``;
    the offset is that of the one value, not of the zone at other times.
    """

    __slots__ = ("_key", "_offset")

    def __init__(self, key: str, offset: timedelta) -> None:
        self._key = key
        self._offset = offset

    @property
    def key(self) -> str:
        """The name of the zone."""
        return self._key

    def utcoffset(self, dt: datetime | None, /) -> timedelta:
        """The offset, east of UTC."""
        return self._offset

    def dst(self, dt: datetime | None, /) -> None:
        """Unknown."""
        return None

    def tzname(self, dt: datetime | None, /) -> str:
        """The name of the zone."""
        return self._key

    def fromutc(self, dt: datetime, /) -> datetime:
        """The clock of the zone at a time in UTC."""
        return dt + self._offset

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ZoneOffset):
            return NotImplemented
        return (self._key, self._offset) == (other._key, other._offset)

    def __hash__(self) -> int:
        return hash((self._key, self._offset))

    def __repr__(self) -> str:
        return f"uni_db.ZoneOffset({self._key!r}, {self._offset!r})"

    def __str__(self) -> str:
        return self._key

    def __reduce__(self) -> tuple[Any, ...]:
        return type(self), (self._key, self._offset)


# They are known, and pickled, by the package's name.
for _class in (
    CalendarDuration,
    DateTime,
    Duration,
    DurationParts,
    Time,
    WideDate,
    ZoneOffset,
):
    _class.__module__ = "uni_db"
del _class

Duration.resolution = Duration._of_counts(0, 1)
Time.resolution = Duration.resolution
DateTime.resolution = Duration.resolution
