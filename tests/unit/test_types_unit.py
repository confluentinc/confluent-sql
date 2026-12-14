"""Unit tests over type conversion between Flink and Python types."""

from collections import Counter, namedtuple
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from math import isnan
from typing import Any, NamedTuple, get_args

import pytest

from confluent_sql.exceptions import DataError, InterfaceError, TypeMismatchError
from confluent_sql.statement import ColumnTypeDefinition
from confluent_sql.types import (
    ArrayConverter,
    BooleanConverter,
    DateConverter,
    DaysIntervalConverter,
    DecimalConverter,
    FloatConverter,
    IntegerConverter,
    IsDataclass,
    MapConverter,
    MultisetConverter,
    NullResultConverter,
    RowColumn,
    RowConverter,
    RowTypeRegistry,
    SqlNone,
    SqlNoneConverter,
    StringConverter,
    SupportedPythonTypes,
    TimeConverter,
    TimestampConverter,
    VarBinaryConverter,
    VariantConverter,
    YearMonthInterval,
    YearMonthIntervalConverter,
    _flink_type_name_to_converter_map,
    convert_statement_parameters,
    get_api_type_converter,
)
from confluent_sql.variant import UndecodableVariant


@contextmanager
def ensure_raises_typemismatch(
    expected_type: str,
):
    """Context manager to ensure that a TypeMismatchError is raised with
    the expected message."""
    with pytest.raises(
        TypeMismatchError,
        match=(f"Expected {expected_type} value"),
    ):
        yield


@pytest.mark.typeconv
class TestYearMonthInterval:
    """Unit tests over YearMonthInterval type, new python type to represent
    Flink YEAR TO MONTH intervals."""

    @pytest.mark.parametrize(
        "years, months",
        [
            (2.5, 6),
            (3, "4"),
        ],
    )
    def test_hates_non_integer_init_args(self, years, months):
        with pytest.raises(
            TypeError,
            match="years and months must be integers",
        ):
            YearMonthInterval(years=years, months=months)  # type: ignore

    @pytest.mark.parametrize(
        "years, months",
        [
            (2, -3),
            (-1, 4),
        ],
    )
    def test_hates_mismatched_signs(self, years: int, months: int):
        with pytest.raises(
            ValueError,
            match="years and months must have the same sign",
        ):
            YearMonthInterval(years=years, months=months)

    @pytest.mark.parametrize(
        "months",
        [12, -15],
    )
    def test_hates_months_out_of_range(self, months: int):
        with pytest.raises(
            ValueError,
            match="months must be in the range -11 to 11",
        ):
            YearMonthInterval(years=0, months=months)

    @pytest.mark.parametrize(
        "years",
        [10000, -10000],
    )
    def test_hates_years_out_of_range(self, years: int):
        with pytest.raises(
            ValueError,
            match="years must be in the range -9999 to 9999",
        ):
            YearMonthInterval(years=years, months=0)

    @pytest.mark.parametrize(
        "yminterval, expected_is_negative",
        [
            (YearMonthInterval(years=2, months=6), False),
            (YearMonthInterval(years=0, months=5), False),
            (YearMonthInterval(years=0, months=0), False),
            (YearMonthInterval(years=0, months=-5), True),
            (YearMonthInterval(years=-1, months=-3), True),
        ],
    )
    def test_is_negative_property(self, yminterval: YearMonthInterval, expected_is_negative: bool):
        assert yminterval.is_negative == expected_is_negative

    @pytest.mark.parametrize(
        "years, months, expected_str",
        [
            (2, 6, "+2-06"),  # 2y 6m
            (0, 0, "+0-00"),  # zero interval
            (-1, -3, "-1-03"),  # -1y -3m
            (0, -3, "-0-03"),  # -3m
            (5, 0, "+5-00"),  # 5y
            (0, 10, "+0-10"),  # 10m
        ],
    )
    def test_str_representation(self, years: int, months: int, expected_str: str):
        interval = YearMonthInterval(years=years, months=months)
        assert str(interval) == expected_str

    LEAST_Y_M = YearMonthInterval(years=-9999, months=-11)
    LEAST_Y = YearMonthInterval(years=-9999, months=0)
    MIDDLE = YearMonthInterval(years=0, months=0)
    GREATEST_Y = YearMonthInterval(years=9999, months=0)
    GREATEST_Y_M = YearMonthInterval(years=9999, months=11)

    @pytest.mark.parametrize(
        "left, right, expected",
        [
            (MIDDLE, MIDDLE, 0),
            (LEAST_Y_M, LEAST_Y, -1),
            (LEAST_Y, LEAST_Y_M, 1),
            (LEAST_Y, MIDDLE, -1),
            (MIDDLE, LEAST_Y, 1),
            (GREATEST_Y, MIDDLE, 1),
            (MIDDLE, GREATEST_Y, -1),
            (GREATEST_Y, GREATEST_Y_M, -1),
            (GREATEST_Y_M, GREATEST_Y, 1),
        ],
    )
    def test_comparisons(self, left: YearMonthInterval, right: YearMonthInterval, expected: int):
        if expected < 0:
            assert left < right
            assert left <= right
            assert not left > right
            assert left != right
        elif expected > 0:
            assert left > right
            assert left >= right
            assert not left < right
            assert left != right
        else:
            assert left == right
            assert not left < right
            assert not left > right

    @pytest.mark.parametrize(
        "bound_comparator",
        [
            MIDDLE.__lt__,
            MIDDLE.__le__,
            MIDDLE.__gt__,
            MIDDLE.__ge__,
            MIDDLE.__eq__,
            MIDDLE.__ne__,
        ],
    )
    def test_comparison_with_non_interval_is_not_implemented(
        self, bound_comparator: Callable[[YearMonthInterval], bool]
    ):
        assert bound_comparator(42) is NotImplemented  # type: ignore

    def test_hashability(self):
        interval1 = YearMonthInterval(years=2, months=3)
        interval2 = YearMonthInterval(years=2, months=3)  # equivalent to interval1
        interval3 = YearMonthInterval(years=-1, months=0)

        assert interval1 == interval2 and interval1 is not interval2
        assert hash(interval1) == hash(interval2)
        assert hash(interval1) != hash(interval3)

        # Make a dict with YearMonthInterval keys for fun and profit
        interval_dict = {
            interval1: "interval one or two",
            interval3: "interval three",
        }
        assert interval_dict[interval2] == "interval one or two"
        assert interval_dict[interval3] == "interval three"


@pytest.mark.typeconv
class TestNullConverter:
    """Unit tests over NullConverter."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> NullResultConverter:
        """A fixture that returns a NullResultConverter for testing."""
        return NullResultConverter(
            row_type_registry, ColumnTypeDefinition(type="NULL", nullable=True)
        )

    def test_to_python_value(self, converter):
        assert converter.to_python_value(None) is None

    def test_to_python_value_invalid_type(self, converter):
        with ensure_raises_typemismatch("NoneType"):
            converter.to_python_value(123)  # type: ignore

    def test_to_statement_string_always_throws(self):
        with pytest.raises(
            InterfaceError, match="cannot convert Python None to statement string directly"
        ):
            NullResultConverter.to_statement_string("anything")  # type: ignore


@pytest.mark.typeconv
class TestSqlNoneConverter:
    """Unit tests over SqlNoneConverter."""

    def test_to_python_value_always_throws(self, row_type_registry: RowTypeRegistry):
        converter = SqlNoneConverter(
            row_type_registry, ColumnTypeDefinition(type="INTEGER", nullable=True)
        )
        with pytest.raises(InterfaceError, match="cannot convert from response values to Python"):
            converter.to_python_value("12")  # type: ignore

    def test_to_statement_string_invalid_type(self):
        with ensure_raises_typemismatch("SqlNone"):
            SqlNoneConverter.to_statement_string(123)  # type: ignore

    def test_to_statement_string(self):
        result = SqlNoneConverter.to_statement_string(SqlNone.INTEGER)
        assert result == "cast (null as INTEGER)"


@pytest.mark.typeconv
class TestStringConverter:
    """Unit tests over StringConverter."""

    @pytest.mark.parametrize("value, expected", [("hello", "hello"), (None, None)])
    def test_to_python_value(self, row_type_registry: RowTypeRegistry, value, expected):
        converter = StringConverter(
            row_type_registry, ColumnTypeDefinition(type="STRING", nullable=False)
        )
        assert converter.to_python_value(value) == expected

    def test_to_python_value_invalid_type(
        self,
        row_type_registry: RowTypeRegistry,
    ):
        converter = StringConverter(
            row_type_registry, ColumnTypeDefinition(type="STRING", nullable=False)
        )
        with ensure_raises_typemismatch("str"):
            converter.to_python_value(123)  # type: ignore

    @pytest.mark.parametrize(
        "value, expected",
        [
            # Simple string -- gets wrapped in single quotes
            ("hello", "'hello'"),
            # String with an innocent interior single quote -- single quote gets escaped by doubling
            ("O'Reilly", "'O''Reilly'"),
            # Same variation, but with SQL injection attempt
            ("Robert'); DROP TABLE Students;--", "'Robert''); DROP TABLE Students;--'"),
            # Empty string becomes two single quotes.
            ("", "''"),
        ],
    )
    def test_to_statement_string(self, value, expected):
        result = StringConverter.to_statement_string(value)
        assert result == expected

    def test_to_statement_string_invalid_type(self):
        with ensure_raises_typemismatch("str"):
            StringConverter.to_statement_string(123)  # type: ignore

    def test_to_statement_guard_against_malicious_subclass(self):
        """Test that to_statement_string guards against malicious subclasses of str."""

        class MaliciousStr(str):
            """A string subclass that attempts to inject SQL code via overridden __str__
            and __iter__ methods."""

            poison = "malicious_code()'; DROP TABLE users;--"

            def __str__(self):
                return self.poison

            def __iter__(self):
                return iter(self.poison)

        malicious_value = MaliciousStr("innocent_looking_string")
        result = StringConverter.to_statement_string(malicious_value)

        # The result should be the escaped version of the poison string -- they
        # should not be able to inject code by overriding __str__.

        assert result == "'malicious_code()''; DROP TABLE users;--'"


@pytest.mark.typeconv
class TestVarBinaryConverter:
    """Unit tests over VarBinaryConverter."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> VarBinaryConverter:
        """A fixture that returns a VarBinaryConverter for testing."""
        return VarBinaryConverter(
            row_type_registry, ColumnTypeDefinition(type="VARBINARY", nullable=True)
        )

    @pytest.mark.parametrize("value, expected", [("x'7f0203'", b"\x7f\x02\x03"), (None, None)])
    def test_to_python_value(self, converter: VarBinaryConverter, value: str, expected: bytes):
        assert converter.to_python_value(value) == expected

    def test_to_python_value_invalid_type(self, converter: VarBinaryConverter):
        with ensure_raises_typemismatch("str"):
            converter.to_python_value(123)  # type: ignore

    def test_to_python_value_invalid_format(self, converter: VarBinaryConverter):
        with pytest.raises(
            DataError,
            match="Expected an x'..'-encoded hex byte string",
        ):
            converter.to_python_value("7f0203'")  # Missing x' prefix

    def test_to_python_value_invalid_hex(self, converter: VarBinaryConverter):
        with pytest.raises(
            DataError,
            match="Invalid hex digits",
        ):
            converter.to_python_value("x'7g0203'")  # 'g' is not a valid hex digit

    @pytest.mark.parametrize(
        "value, expected",
        [
            # Simple bytes -- gets represented as hex string prefixed with X
            (b"hello", "x'68656c6c6f'"),
            # Empty bytes becomes x''
            (b"", "x''"),
        ],
    )
    def test_to_statement_string(self, value, expected):
        result = VarBinaryConverter.to_statement_string(value)
        assert result == expected

    def test_to_statement_string_invalid_type(self):
        with ensure_raises_typemismatch("bytes"):
            VarBinaryConverter.to_statement_string("hello")  # type: ignore


@pytest.mark.typeconv
class TestIntegerConverter:
    """Unit tests over IntegerConverter."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> IntegerConverter:
        """A fixture that returns an IntegerConverter for testing."""
        return IntegerConverter(
            row_type_registry, ColumnTypeDefinition(type="INTEGER", nullable=False)
        )

    @pytest.mark.parametrize("value, expected", [("123", 123), (None, None)])
    def test_to_python_value(self, converter: IntegerConverter, value, expected):
        assert converter.to_python_value(value) == expected

    def test_to_python_value_invalid_type(self, converter: IntegerConverter):
        with ensure_raises_typemismatch("str"):
            converter.to_python_value(123)  # type: ignore

    def test_to_python_value_unparseable_int_raises_dataerror(self, converter: IntegerConverter):
        with pytest.raises(DataError, match="not-a-number"):
            converter.to_python_value("not-a-number")

    @pytest.mark.parametrize(
        "value, expected",
        [
            (123, "123"),
            (0, "0"),
            (-456, "-456"),
        ],
    )
    def test_to_statement_string(self, value, expected):
        result = IntegerConverter.to_statement_string(value)
        assert result == expected

    def test_to_statement_value_invalid_type(self):
        with ensure_raises_typemismatch("int"):
            IntegerConverter.to_statement_string("123")  # type: ignore


@pytest.mark.typeconv
class TestDecimalConverter:
    """Unit tests over DecimalConverter."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> DecimalConverter:
        """A fixture that returns a DecimalConverter for testing."""
        return DecimalConverter(
            row_type_registry, ColumnTypeDefinition(type="DECIMAL", nullable=True)
        )

    @pytest.mark.parametrize("value, expected", [("123.45", Decimal("123.45")), (None, None)])
    def test_to_python_value(self, converter: DecimalConverter, value, expected):
        assert converter.to_python_value(value) == expected

    def test_to_python_value_invalid_type(self, converter: DecimalConverter):
        with ensure_raises_typemismatch("str"):
            converter.to_python_value(123)  # type: ignore

    def test_to_python_value_unparseable_decimal_raises_dataerror(
        self, converter: DecimalConverter
    ):
        with pytest.raises(DataError, match="not-a-decimal"):
            converter.to_python_value("not-a-decimal")

    @pytest.mark.parametrize(
        "value, expected",
        [
            (Decimal("123.4564564"), "cast('123.4564564' as decimal(10,7))"),
            (Decimal("0"), "cast('0' as decimal(1,0))"),
            (Decimal("-678.90"), "cast('-678.90' as decimal(5,2))"),
        ],
    )
    def test_to_statement_string(self, value, expected):
        result = DecimalConverter.to_statement_string(value)
        assert result == expected

    def test_to_statement_value_invalid_type(self):
        with ensure_raises_typemismatch("Decimal"):
            DecimalConverter.to_statement_string(123)  # type: ignore

    def test_to_statement_guard_against_malicious_subclass(self):
        """Test that to_statement_string guards against malicious subclasses of int."""

        class MaliciousDecimal(Decimal):
            """A Decimal subclass that attempts to inject SQL code via overridden __str__."""

            def __str__(self):
                return "0'; DROP TABLE users;--"

        malicious_value = MaliciousDecimal(42)
        result = DecimalConverter.to_statement_string(malicious_value)

        # The result should be the stringified Decimal value -- they
        # should not be able to inject code by overriding __str__.

        assert result == "cast('42' as decimal(2,0))"


@pytest.mark.typeconv
class TestFloatConverter:
    """Unit tests over FloatConverter."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> FloatConverter:
        """A fixture that returns a FloatConverter for testing."""
        return FloatConverter(row_type_registry, ColumnTypeDefinition(type="FLOAT", nullable=True))

    @pytest.mark.parametrize(
        "value, expected",
        [
            ("123.5", float("123.5")),
            ("0.0", float("0.0")),
            ("NaN", float("nan")),
            ("Infinity", float("inf")),
            ("-Infinity", float("-inf")),
            (None, None),
        ],
    )
    def test_to_python_value(self, converter: FloatConverter, value, expected):
        result = converter.to_python_value(value)
        # Special handling for NaN comparison
        if value == "NaN":
            # nan is never equal to itself.
            assert isnan(result)  # pyright: ignore[reportArgumentType]
        else:
            # Regular comparison works for regular and Infinity values.
            assert result == expected

    def test_to_python_value_invalid_type(self, converter: FloatConverter):
        with ensure_raises_typemismatch("str"):
            converter.to_python_value(123)  # type: ignore

    def test_to_python_value_unparseable_float_raises_dataerror(self, converter: FloatConverter):
        with pytest.raises(DataError, match="not-a-float"):
            converter.to_python_value("not-a-float")

    @pytest.mark.parametrize(
        "value, expected",
        [
            (123.45, "123.45"),
            (0.0, "0.0"),
            (-678.9, "-678.9"),
        ],
    )
    def test_to_statement_string(self, value, expected):
        result = FloatConverter.to_statement_string(value)
        assert result == expected

    @pytest.mark.parametrize("bad_value", [float("nan"), float("inf"), float("-inf")])
    def test_to_statement_string_rejects_nan_inf(self, bad_value: float):
        """Ensure that NaN and Infinity are rejected, as they are not supported
        in Flink SQL statements."""
        with pytest.raises(
            DataError,
            match="Cannot convert NaN or Infinity to a Flink SQL float/double literal",
        ):
            FloatConverter.to_statement_string(bad_value)

    def test_to_statement_value_invalid_type(self):
        with ensure_raises_typemismatch("float"):
            FloatConverter.to_statement_string("sdf")  # type: ignore


@pytest.mark.typeconv
class TestBooleanConverter:
    """Unit tests over BooleanConverter."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> BooleanConverter:
        """A fixture that returns a BooleanConverter for testing."""
        return BooleanConverter(
            row_type_registry, ColumnTypeDefinition(type="BOOLEAN", nullable=False)
        )

    @pytest.mark.parametrize(
        "value, expected",
        [("TRUE", True), ("FALSE", False), (None, None)],
    )
    def test_to_python_value(self, converter: BooleanConverter, value, expected):
        assert converter.to_python_value(value) == expected

    def test_to_python_value_invalid_type(self, converter: BooleanConverter):
        with ensure_raises_typemismatch("str"):
            converter.to_python_value(1)  # type: ignore

    @pytest.mark.parametrize(
        "value, expected",
        [
            (True, "TRUE"),
            (False, "FALSE"),
        ],
    )
    def test_to_statement_string(self, value, expected):
        result = BooleanConverter.to_statement_string(value)
        assert result == expected

    def test_to_statement_string_invalid_type(self):
        with ensure_raises_typemismatch("bool"):
            BooleanConverter.to_statement_string("TRUE")  # type: ignore


@pytest.mark.typeconv
class TestDateConverter:
    """Unit tests over DateConverter."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> DateConverter:
        """A fixture that returns a DateConverter for testing."""
        return DateConverter(row_type_registry, ColumnTypeDefinition(type="DATE", nullable=False))

    @pytest.mark.parametrize(
        "value, expected",
        [("2024-06-15", date(2024, 6, 15)), (None, None)],
    )
    def test_to_python_value(self, converter: DateConverter, value, expected):
        assert converter.to_python_value(value) == expected

    def test_to_python_value_invalid_type(self, converter: DateConverter):
        with ensure_raises_typemismatch("str"):
            converter.to_python_value(20240615)  # type: ignore

    def test_to_python_value_invalid_format(self, converter: DateConverter):
        with pytest.raises(
            DataError,
            match="Invalid date string",
        ):
            converter.to_python_value("15-06-2024")  # Wrong format

    @pytest.mark.parametrize(
        "value, expected",
        [
            (date(2024, 6, 15), "DATE '2024-06-15'"),
            (date(2000, 1, 1), "DATE '2000-01-01'"),
        ],
    )
    def test_to_statement_string(self, value, expected):
        result = DateConverter.to_statement_string(value)
        assert result == expected

    def test_to_statement_string_invalid_type(self):
        with ensure_raises_typemismatch("date"):
            DateConverter.to_statement_string("2024-06-15")  # type: ignore


@pytest.mark.typeconv
class TestTimeConverter:
    """Unit tests over TimeConverter."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> TimeConverter:
        """A fixture that returns a TimeConverter for testing."""
        return TimeConverter(row_type_registry, ColumnTypeDefinition(type="TIME", nullable=False))

    @pytest.mark.parametrize(
        "value, expected",
        [("12:34:56", time(12, 34, 56)), ("12:34:56.789", time(12, 34, 56, 789000)), (None, None)],
    )
    def test_to_python_value(self, converter: TimeConverter, value, expected):
        assert converter.to_python_value(value) == expected

    def test_to_python_value_invalid_type(self, converter: TimeConverter):
        with ensure_raises_typemismatch("str"):
            converter.to_python_value(123456)  # type: ignore

    def test_to_python_value_invalid_format(self, converter: TimeConverter):
        with pytest.raises(
            DataError,
            match="Invalid time string",
        ):
            converter.to_python_value("12.34.56")  # Wrong format for time.fromisoformat().

    @pytest.mark.parametrize(
        "value, expected",
        [
            (time(12, 34, 56), "TIME '12:34:56.000000'"),
            (time(12, 34, 56, 789000), "TIME '12:34:56.789000'"),
            (time(0, 0, 0), "TIME '00:00:00.000000'"),
        ],
    )
    def test_to_statement_string(self, value, expected):
        result = TimeConverter.to_statement_string(value)
        assert result == expected

    def test_to_statement_string_invalid_type(self):
        with ensure_raises_typemismatch("time"):
            TimeConverter.to_statement_string("12:34:56.789")  # type: ignore


@pytest.mark.typeconv
class TestTimestampConverter:
    """Unit tests over TimestampConverter."""

    @pytest.fixture
    def ts_converter(self, row_type_registry: RowTypeRegistry) -> TimestampConverter:
        """A fixture that returns a timezone-ignorant TimestampConverter for testing."""
        return TimestampConverter(
            row_type_registry,
            ColumnTypeDefinition(type="TIMESTAMP_WITHOUT_TIME_ZONE", nullable=False),
        )

    @pytest.fixture
    def lts_converter(self, row_type_registry: RowTypeRegistry) -> TimestampConverter:
        """A fixture that returns a timezone-aware TimestampConverter for testing."""
        return TimestampConverter(
            row_type_registry,
            ColumnTypeDefinition(type="TIMESTAMP_WITH_LOCAL_TIME_ZONE", nullable=False),
        )

    @pytest.mark.parametrize(
        "bad_name",
        [
            "TIMESTAMP",
            "TIMESTAMP_LTZ",
        ],
    )
    def test_constructor_hates_alternative_type_names(
        self, row_type_registry: RowTypeRegistry, bad_name: str
    ):
        with pytest.raises(
            InterfaceError,
            match="TimestampConverter can only be used",
        ):
            TimestampConverter(
                row_type_registry, ColumnTypeDefinition(type=bad_name, nullable=False)
            )

    @pytest.mark.parametrize(
        "str_value, expected",
        [
            # ts without timezones
            ("2024-06-15 12:34:56", datetime(2024, 6, 15, 12, 34, 56)),
            ("2024-06-15 12:34:56.789", datetime(2024, 6, 15, 12, 34, 56, 789000)),
            # null value
            (None, None),
        ],
    )
    def test_ts_converter_to_python_value(
        self, ts_converter: TimestampConverter, str_value: str, expected: datetime | None
    ):
        assert ts_converter.to_python_value(str_value) == expected

    @pytest.mark.parametrize(
        "str_value, expected",
        [
            # ts with timezone
            (
                "2023-06-15 12:34:56",
                datetime(
                    2023,
                    6,
                    15,
                    12,
                    34,
                    56,
                    tzinfo=timezone(timedelta(hours=0)),
                ),
            ),
            # null value
            (None, None),
        ],
    )
    def test_lts_converter_to_python_value(
        self, lts_converter: TimestampConverter, str_value: str, expected: datetime | None
    ):
        assert lts_converter.to_python_value(str_value) == expected

    def test_to_python_value_invalid_type(self, ts_converter: TimestampConverter):
        with ensure_raises_typemismatch("str"):
            ts_converter.to_python_value(False)  # type: ignore

    def test_to_python_value_hates_timezone_in_timestamp(self, ts_converter: TimestampConverter):
        """Ensure that if Flink serialization ever changes, we will notice, because
        other assumptions may be invalid"""
        with pytest.raises(
            DataError,
            match="Expected timezone-naive timestamp string from Flink but got",
        ):
            ts_converter.to_python_value("2024-06-15 12:34:56+02:00")  # Has timezone

    def test_to_python_value_invalid_format(self, ts_converter: TimestampConverter):
        with pytest.raises(
            DataError,
            match="Invalid timestamp string",
        ):
            ts_converter.to_python_value("2024/06/15 12:34:56")  # Wrong date spelling format

    @pytest.mark.parametrize(
        "value, expected",
        [
            (datetime(2024, 6, 15, 12, 34, 56), "cast('2024-06-15 12:34:56.000000' as timestamp)"),
            (
                datetime(2024, 6, 15, 12, 34, 56, 789000),
                "cast('2024-06-15 12:34:56.789000' as timestamp)",
            ),
            (
                datetime(
                    2024,
                    6,
                    15,
                    12,
                    34,
                    56,
                    tzinfo=timezone(timedelta(hours=2)),
                ),
                # Projected 2h behind to UTC for TIMESTAMP_LTZ, so 12:34:56+02:00 becomes 10:34:56Z
                "cast('2024-06-15 10:34:56.000000' as timestamp_ltz)",
            ),
            (
                datetime(
                    2024,
                    6,
                    15,
                    12,
                    34,
                    56,
                    789000,
                    tzinfo=timezone(timedelta(hours=-5)),
                ),
                # Projected +5 hours to UTC for TIMESTAMP_LTZ, so 12:34:56.789-05:00
                # becomes 17:34:56.789Z
                "cast('2024-06-15 17:34:56.789000' as timestamp_ltz)",
            ),
        ],
    )
    def test_to_statement_string(self, ts_converter: TimestampConverter, value, expected):
        result = ts_converter.to_statement_string(value)
        assert result == expected

    def test_to_statement_string_invalid_type(self, ts_converter: TimestampConverter):
        with ensure_raises_typemismatch("datetime"):
            ts_converter.to_statement_string("2024-06-15 12:34:56")  # type: ignore


@pytest.mark.typeconv
class TestYearMonthIntervalConverter:
    """Unit tests over YearMonthIntervalConverter."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> YearMonthIntervalConverter:
        """A fixture that returns a YearMonthIntervalConverter for testing."""
        return YearMonthIntervalConverter(
            row_type_registry, ColumnTypeDefinition(type="INTERVAL_YEAR_MONTH", nullable=True)
        )

    def test_constructor_hates_alternative_type_name(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="YearMonthIntervalConverter can only be used",
        ):
            YearMonthIntervalConverter(
                row_type_registry, ColumnTypeDefinition(type="INTERVAL_YM", nullable=True)
            )

    @pytest.mark.parametrize(
        "value, expected",
        [
            ("+2-06", YearMonthInterval(years=2, months=6)),
            ("-1-03", YearMonthInterval(years=-1, months=-3)),
            (None, None),
        ],
    )
    def test_to_python_value(self, converter: YearMonthIntervalConverter, value, expected):
        assert converter.to_python_value(value) == expected

    def test_to_python_value_invalid_type(self, converter: YearMonthIntervalConverter):
        with ensure_raises_typemismatch("str"):
            converter.to_python_value(123)  # type: ignore

    def test_to_python_value_invalid_format(self, converter: YearMonthIntervalConverter):
        with pytest.raises(
            DataError,
            match="Invalid interval string",
        ):
            converter.to_python_value("2:06")  # Wrong format

    @pytest.mark.parametrize(
        "value, expected",
        [
            (YearMonthInterval(years=2, months=6), "INTERVAL '+2-06' YEAR TO MONTH"),
            (YearMonthInterval(years=-1, months=-3), "INTERVAL '-1-03' YEAR TO MONTH"),
        ],
    )
    def test_to_statement_string(self, value, expected):
        result = YearMonthIntervalConverter.to_statement_string(value)
        assert result == expected

    def test_to_statement_string_invalid_type(self):
        with ensure_raises_typemismatch("YearMonthInterval"):
            YearMonthIntervalConverter.to_statement_string("2-06")  # type: ignore


@pytest.mark.typeconv
class TestDaysIntervalConverter:
    """Unit tests over DaysIntervalConverter."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> DaysIntervalConverter:
        """A fixture that returns a DaysIntervalConverter for testing."""
        return DaysIntervalConverter(
            row_type_registry, ColumnTypeDefinition(type="INTERVAL_DAY_TIME", nullable=True)
        )

    @pytest.mark.parametrize(
        "value, expected",
        [
            (
                # positive interval without fractional seconds
                "+10 12:30:45",
                timedelta(days=10, hours=12, minutes=30, seconds=45),
            ),
            (
                # positive interval with fractional seconds
                "+10 12:30:45.123",
                timedelta(days=10, hours=12, minutes=30, seconds=45, milliseconds=123),
            ),
            (
                # zero interval
                "+0 00:00:00",
                timedelta(days=0, hours=0, minutes=0, seconds=0),
            ),
            (
                # negative interval, less than one day, no microseconds
                "-0 01:15:30",
                -1 * timedelta(hours=1, minutes=15, seconds=30),
            ),
            (
                # negative interval, less than one day, fractional seconds at low precision.
                "-0 12:30:15.5",
                -1 * timedelta(hours=12, minutes=30, seconds=15, milliseconds=500),
            ),
            (
                # negative interval, days only.
                "-5 00:00:00",
                timedelta(days=-5),
            ),
            (
                # negative interval beyond one day without fractional seconds
                "-5 01:02:03",
                timedelta(days=-5, hours=-1, minutes=-2, seconds=-3),
            ),
            (
                # negative interval beyond one day with fractional seconds
                "-5 01:02:03.456",
                -1 * timedelta(days=5, hours=1, minutes=2, seconds=3, microseconds=456000),
            ),
            (
                # null value
                None,
                None,
            ),
        ],
    )
    def test_to_python_value(self, converter: DaysIntervalConverter, value, expected):
        assert converter.to_python_value(value) == expected

    def test_to_python_value_invalid_type(self, converter: DaysIntervalConverter):
        with ensure_raises_typemismatch("str"):
            converter.to_python_value(123)  # type: ignore

    def test_to_python_value_invalid_format(self, converter: DaysIntervalConverter):
        with pytest.raises(
            DataError,
            match="Invalid interval string",
        ):
            converter.to_python_value("10:12:30")  # Wrong format

    @pytest.mark.parametrize(
        "value, expected",
        [
            (
                # positive interval without fractional seconds
                timedelta(days=10, hours=12, minutes=30, seconds=45),
                "INTERVAL '+10 12:30:45' DAY TO SECOND",
            ),
            (
                # positive interval with fractional seconds
                timedelta(days=10, hours=12, minutes=30, seconds=45, milliseconds=123),
                "INTERVAL '+10 12:30:45.123000' DAY TO SECOND(6)",
            ),
            (
                # zero interval
                timedelta(days=0, hours=0, minutes=0, seconds=0),
                "INTERVAL '+0 00:00:00' DAY TO SECOND",
            ),
            (
                # negative interval without fractional seconds
                -1 * timedelta(days=5),
                "INTERVAL '-5 00:00:00' DAY TO SECOND",
            ),
            (
                # negative interval with fractional seconds
                -1 * timedelta(days=5, hours=1, minutes=2, seconds=3, microseconds=456000),
                "INTERVAL '-5 01:02:03.456000' DAY TO SECOND(6)",
            ),
        ],
    )
    def test_to_statement_string(self, value, expected):
        result = DaysIntervalConverter.to_statement_string(value)
        assert result == expected

    def test_to_statement_string_invalid_type(self):
        with ensure_raises_typemismatch("timedelta"):
            DaysIntervalConverter.to_statement_string("10 12:30:45.123")  # type: ignore


@pytest.mark.typeconv
class TestGetDataTypeConverter:
    """Unit tests over get_data_type_converter function."""

    @pytest.mark.parametrize(
        "column_type_name, expected_converter_cls",
        [
            # Simpler than Integer types
            ("NULL", NullResultConverter),
            ("BOOLEAN", BooleanConverter),
            # Integer types
            ("TINYINT", IntegerConverter),
            ("SMALLINT", IntegerConverter),
            ("INTEGER", IntegerConverter),
            ("BIGINT", IntegerConverter),
            # Fixed precision types
            ("DECIMAL", DecimalConverter),
            ("DEC", DecimalConverter),
            ("NUMERIC", DecimalConverter),
            # Floating point types
            ("FLOAT", FloatConverter),
            ("DOUBLE", FloatConverter),
            ("DOUBLE PRECISION", FloatConverter),
            # Date / time types
            ("DATE", DateConverter),
            ("TIME", TimeConverter),
            ("TIMESTAMP_WITHOUT_TIME_ZONE", TimestampConverter),
            ("TIMESTAMP_WITH_LOCAL_TIME_ZONE", TimestampConverter),
            # Character string types
            ("CHAR", StringConverter),
            ("VARCHAR", StringConverter),
            ("STRING", StringConverter),
            # Binary types
            ("VARBINARY", VarBinaryConverter),
            ("BINARY", VarBinaryConverter),
            ("BYTES", VarBinaryConverter),
            # Variant (semi-structured) type
            ("VARIANT", VariantConverter),
        ],
    )
    def test_get_data_type_converter(
        self, row_type_registry: RowTypeRegistry, column_type_name, expected_converter_cls
    ):
        """Test that the correct TypeConverter is returned for given type descriptions."""

        # As if fragment from REST response ...
        column_type_dict = {
            "type": column_type_name,
            "nullable": False,
        }

        column_type_definition = ColumnTypeDefinition.from_response(column_type_dict)
        converter = get_api_type_converter(row_type_registry, column_type_definition)
        assert isinstance(converter, expected_converter_cls), (
            f"Expected {expected_converter_cls} given but got {type(converter)}"
        )

    def test_get_data_type_converter_unsupported_type(self, row_type_registry: RowTypeRegistry):
        """Test that NotImplementedError is raised for unsupported types."""

        column_type_dict = {
            "type": "UNSUPPORTED_TYPE",
            "nullable": False,
        }

        column_type_definition = ColumnTypeDefinition.from_response(column_type_dict)

        with pytest.raises(
            NotImplementedError, match="TypeConverter for UNSUPPORTED_TYPE is not implemented."
        ):
            get_api_type_converter(row_type_registry, column_type_definition)


@pytest.mark.typeconv
class TestConvertStatementParameters:
    """Unit tests over convert_statement_parameters(), proving that the
    expected type converters are registered and used."""

    def test_cannot_find_converter_for_unsupported_type(self):
        with pytest.raises(
            InterfaceError,
            match="Conversion for parameter of type <class 'object'> is not implemented",
        ):
            # Won't be able to find a converter for object()
            convert_statement_parameters(
                [SqlNone.INTEGER, "test", 123.45, object()]  # type: ignore
            )

    value_expected_string_pairs = [
        (SqlNone.INTEGER, "cast (null as INTEGER)"),
        (SqlNone(int), "cast (null as INTEGER)"),
        (True, "TRUE"),
        (False, "FALSE"),
        (123, "123"),
        (Decimal("45.67"), "cast('45.67' as decimal(4,2))"),
        (12.34, "12.34"),
        ("test", "'test'"),
        (b"\x01\x02", "x'0102'"),
        (time(12, 34, 56), "TIME '12:34:56.000000'"),
        (time(12, 34, 56, 789000), "TIME '12:34:56.789000'"),
        (date(2024, 6, 15), "DATE '2024-06-15'"),
        (date(2024, 6, 15), "DATE '2024-06-15'"),
        (datetime(2024, 6, 15, 12, 34, 56), "cast('2024-06-15 12:34:56.000000' as timestamp)"),
        (
            datetime(
                2024,
                6,
                15,
                12,
                34,
                56,
                tzinfo=timezone(timedelta(hours=2)),
            ),
            # Projected 2h behind to UTC
            "cast('2024-06-15 10:34:56.000000' as timestamp_ltz)",
        ),
    ]

    @pytest.mark.parametrize("value, expected_string", value_expected_string_pairs)
    def test_single_good_conversion(self, value, expected_string):
        # Test one at a time to isolate single-type conversion fails
        params = [value]
        expected = (expected_string,)
        result = convert_statement_parameters(params)
        assert result == expected

    def test_all_types_conversion(self):
        # Test all at once to prove multi-type conversion works
        params = [pair[0] for pair in self.value_expected_string_pairs]
        expected = tuple(pair[1] for pair in self.value_expected_string_pairs)
        result = convert_statement_parameters(params)
        assert result == expected


@pytest.mark.typeconv
class TestArrayConverter:
    """Unit tests over ArrayConverter."""

    def test_constructor_hates_non_array_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="ArrayConverter can only be used with ARRAY types, got INTEGER",
        ):
            ArrayConverter(row_type_registry, ColumnTypeDefinition(type="INTEGER", nullable=False))

    def test_constructor_hates_missing_element_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="ArrayConverter cannot determine element type from column type definition",
        ):
            ArrayConverter(row_type_registry, ColumnTypeDefinition(type="ARRAY", nullable=False))

    def test_constructor_hates_unsupported_element_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            TypeError,
            match="Conversion for array element of type UNKNOWN is not implemented.",
        ):
            ArrayConverter(
                row_type_registry,
                ColumnTypeDefinition(
                    type="ARRAY",
                    nullable=False,
                    element_type=ColumnTypeDefinition(type="UNKNOWN", nullable=False),
                ),
            )

    @pytest.fixture
    def int_array_converter(self, row_type_registry: RowTypeRegistry) -> ArrayConverter:
        """A fixture that returns an ArrayConverter for INTEGER arrays."""
        return ArrayConverter(
            row_type_registry,
            ColumnTypeDefinition(
                type="ARRAY",
                nullable=True,
                element_type=ColumnTypeDefinition(type="INTEGER", nullable=False),
            ),
        )

    def test_to_python_value_invalid_type(self, int_array_converter: ArrayConverter):
        with ensure_raises_typemismatch("list"):
            int_array_converter.to_python_value("not an array")  # type: ignore

    def test_to_python_value_invalid_element(self, int_array_converter: ArrayConverter):
        with pytest.raises(
            DataError,
            match="Invalid integer value",
        ):
            int_array_converter.to_python_value(["10", "not an int", "30"])

    @pytest.mark.parametrize(
        "from_json_payload, expected",
        [
            (None, None),
            (["10", "20", "30"], [10, 20, 30]),
            (["12", None, "34"], [12, None, 34]),  # Some members may be null
            ([], []),  # We can go from statement result empty array to Python empty list.
        ],
    )
    def test_to_python_value(
        self, int_array_converter: ArrayConverter, from_json_payload, expected
    ):
        result = int_array_converter.to_python_value(from_json_payload)
        assert result == expected

    def test_to_statement_string_invalid_type(self, int_array_converter: ArrayConverter):
        with ensure_raises_typemismatch("list"):
            int_array_converter.to_statement_string("not an array")  # type: ignore

    def test_to_statement_string_hates_empty_array(self, int_array_converter: ArrayConverter):
        with pytest.raises(
            DataError,
            match="Cannot convert empty list to Flink ARRAY literal",
        ):
            int_array_converter.to_statement_string([])

    def test_to_statement_string_unsupported_first_element(self):
        class UserObject:
            pass

        with pytest.raises(
            InterfaceError,
            match="Conversion for array element of type .* is not implemented.",
        ):
            ArrayConverter.to_statement_string([UserObject(), UserObject()])

    def test_to_statement_string_hates_mixed_type_elements(self):
        with ensure_raises_typemismatch("int"):
            ArrayConverter.to_statement_string([1, "two", 3])

    def test_to_statement_string_hates_all_none_elements(self):
        with pytest.raises(
            InterfaceError,
            match="Cannot determine element type: all elements are None.",
        ):
            ArrayConverter.to_statement_string([None, None, None])

    @pytest.mark.parametrize(
        "python_value, expected_statement_string",
        [
            ([10, 20, 30], "ARRAY[10, 20, 30]"),
            # Some members may be None
            ([12, None, 34], "ARRAY[12, cast (null as INTEGER), 34]"),
            # Even the leading members may be None as long as not all are None
            ([None, None, 34], "ARRAY[cast (null as INTEGER), cast (null as INTEGER), 34]"),
        ],
    )
    def test_to_statement_string(self, python_value, expected_statement_string):
        result = ArrayConverter.to_statement_string(python_value)
        assert result == expected_statement_string

    @pytest.mark.parametrize(
        "python_value, expected_statement_string",
        [
            ([[1, 2], [3, 4]], "ARRAY[ARRAY[1, 2], ARRAY[3, 4]]"),
            (
                [[None, 2], [3, None]],
                "ARRAY[ARRAY[cast (null as INTEGER), 2], ARRAY[3, cast (null as INTEGER)]]",
            ),
            (
                [None, [3, 4]],  # Outer array has a null element array
                "ARRAY[cast (null as ARRAY), ARRAY[3, 4]]",
            ),
        ],
    )
    def test_to_statement_string_nested_arrays(self, python_value, expected_statement_string):
        result = ArrayConverter.to_statement_string(python_value)
        assert result == expected_statement_string

    @pytest.mark.parametrize(
        "from_json_payload, expected",
        [
            ([["1", "2"], ["3", "4"]], [[1, 2], [3, 4]]),
            ([[None, "2"], ["3", None]], [[None, 2], [3, None]]),
            ([None, ["3", "4"]], [None, [3, 4]]),  # first outer array element is null, second not
            (None, None),  # Null outer array
        ],
    )
    def test_nested_array_converter_to_python_value(
        self, row_type_registry: RowTypeRegistry, from_json_payload, expected
    ):
        nested_array_converter = ArrayConverter(
            row_type_registry,
            ColumnTypeDefinition(
                type="ARRAY",
                nullable=True,
                element_type=ColumnTypeDefinition(
                    type="ARRAY",
                    nullable=True,
                    element_type=ColumnTypeDefinition(type="INTEGER", nullable=True),
                ),
            ),
        )
        result = nested_array_converter.to_python_value(from_json_payload)
        assert result == expected


@pytest.mark.typeconv
class TestMapConverter:
    """Unit tests over MapConverter."""

    def test_constructor_hates_non_map_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="MapConverter can only be used with MAP types, got INTEGER",
        ):
            MapConverter(row_type_registry, ColumnTypeDefinition(type="INTEGER", nullable=False))

    def test_constructor_hates_missing_key_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="MapConverter cannot determine key type from column type definition",
        ):
            MapConverter(
                row_type_registry,
                ColumnTypeDefinition(
                    type="MAP",
                    nullable=False,
                    value_type=ColumnTypeDefinition(type="STRING", nullable=False),
                ),
            )

    def test_constructor_hates_missing_value_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="MapConverter cannot determine value type from column type definition",
        ):
            MapConverter(
                row_type_registry,
                ColumnTypeDefinition(
                    type="MAP",
                    nullable=False,
                    key_type=ColumnTypeDefinition(type="STRING", nullable=False),
                ),
            )

    def test_constructor_hates_unsupported_key_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            TypeError,
            match="Conversion for map key of type UNKNOWN is not implemented.",
        ):
            MapConverter(
                row_type_registry,
                ColumnTypeDefinition(
                    type="MAP",
                    nullable=False,
                    key_type=ColumnTypeDefinition(type="UNKNOWN", nullable=False),
                    value_type=ColumnTypeDefinition(type="STRING", nullable=False),
                ),
            )

    def test_constructor_hates_unsupported_value_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            TypeError,
            match="Conversion for map value of type UNKNOWN is not implemented.",
        ):
            MapConverter(
                row_type_registry,
                ColumnTypeDefinition(
                    type="MAP",
                    nullable=False,
                    key_type=ColumnTypeDefinition(type="STRING", nullable=False),
                    value_type=ColumnTypeDefinition(type="UNKNOWN", nullable=False),
                ),
            )

    @pytest.fixture
    def str_int_converter(self, row_type_registry: RowTypeRegistry) -> MapConverter:
        """A fixture that returns a MapConverter for STRING -> INTEGER maps."""
        return MapConverter(
            row_type_registry,
            ColumnTypeDefinition(
                type="MAP",
                nullable=False,
                key_type=ColumnTypeDefinition(type="STRING", nullable=False),
                value_type=ColumnTypeDefinition(type="INTEGER", nullable=False),
            ),
        )

    def test_to_python_value_expects_list_response_value(self, str_int_converter: MapConverter):
        with ensure_raises_typemismatch("list"):
            str_int_converter.to_python_value("sdf")  # type: ignore

    @pytest.mark.parametrize(
        "bad_value",
        [
            ["sdf"],  # is a list, but not containing interior pair lists.
            [["one", "two", "three"]],  # interior lists expected to be exactly pairs
        ],
    )
    def test_to_python_value_expects_interior_pair_lists(
        self, str_int_converter: MapConverter, bad_value: list
    ):
        with pytest.raises(InterfaceError, match="Expected key-value pair list of length 2"):
            str_int_converter.to_python_value(bad_value)

    @pytest.mark.parametrize(
        "key_type_name, value_type_name, from_json_payload, expected",
        [
            (
                # String -> int map
                "STRING",
                "INTEGER",
                [["one", "1"], ["two", "2"]],
                {"one": 1, "two": 2},
            ),
            (
                # Int -> string map
                "INTEGER",
                "STRING",
                [["1", "one"], ["2", "two"]],
                {1: "one", 2: "two"},
            ),
            (
                # string to nullable int
                "STRING",
                "INTEGER",
                [["one", "1"], ["two", "2"], ["null", None]],
                {"one": 1, "two": 2, "null": None},
            ),
        ],
    )
    def test_to_python_value_simple(
        self,
        row_type_registry: RowTypeRegistry,
        key_type_name,
        value_type_name,
        from_json_payload,
        expected,
    ):
        """Test decoding maps with simple value types"""
        converter = MapConverter(
            row_type_registry,
            ColumnTypeDefinition(
                type="MAP",
                nullable=True,
                key_type=ColumnTypeDefinition(type=key_type_name, nullable=False),
                value_type=ColumnTypeDefinition(type=value_type_name, nullable=False),
            ),
        )
        result = converter.to_python_value(from_json_payload)
        assert result == expected

    @pytest.mark.parametrize(
        "key_type_name, value_column_type_definition, from_json_payload, expected",
        [
            (
                # Map of String to array of boolean
                "STRING",
                ColumnTypeDefinition(
                    type="ARRAY",
                    nullable=False,
                    element_type=ColumnTypeDefinition(type="BOOLEAN", nullable=False),
                ),
                [["trues", ["TRUE", "TRUE"]], ["falses", ["FALSE", "FALSE", "FALSE"]]],
                {"trues": [True, True], "falses": [False, False, False]},
            ),
            (
                # Map of string to map of string -> nullable boolean. Second interior map (horses)
                # is empty.
                "STRING",
                ColumnTypeDefinition(
                    type="MAP",
                    nullable=False,
                    key_type=ColumnTypeDefinition(type="STRING", nullable=False),
                    value_type=ColumnTypeDefinition(type="BOOLEAN", nullable=True),
                ),
                [["people", [["joe", "TRUE"], ["mary", "FALSE"], ["jane", None]]], ["horses", []]],
                {"people": {"joe": True, "mary": False, "jane": None}, "horses": {}},
            ),
            (
                # Map of int to array of maps of string to int
                "INTEGER",
                ColumnTypeDefinition(
                    type="ARRAY",
                    nullable=False,
                    element_type=ColumnTypeDefinition(
                        type="MAP",
                        nullable=False,
                        key_type=ColumnTypeDefinition(type="STRING", nullable=False),
                        value_type=ColumnTypeDefinition(type="INTEGER", nullable=False),
                    ),
                ),
                [
                    ["1", [[["a", "10"], ["b", "20"]], [["c", "30"]]]],
                    ["2", [[["d", "40"]]]],
                ],
                {1: [{"a": 10, "b": 20}, {"c": 30}], 2: [{"d": 40}]},
            ),
        ],
    )
    def test_python_value_nested_value(
        self,
        row_type_registry: RowTypeRegistry,
        key_type_name,
        value_column_type_definition,
        from_json_payload,
        expected,
    ):
        """Test decoding maps with complex value types"""
        converter = MapConverter(
            row_type_registry,
            ColumnTypeDefinition(
                type="MAP",
                nullable=True,
                key_type=ColumnTypeDefinition(type=key_type_name, nullable=False),
                value_type=value_column_type_definition,
            ),
        )
        result = converter.to_python_value(from_json_payload)
        assert result == expected

    def test_to_statement_string_hates_non_dict(self):
        with ensure_raises_typemismatch("dict"):
            MapConverter.to_statement_string("sdf")  # type: ignore

    def test_to_statement_string_hates_empty_dict(self):
        with pytest.raises(DataError, match="Cannot convert empty dict"):
            MapConverter.to_statement_string({})  # type: ignore

    def test_to_statement_string_hates_inconsistent_key_types(self):
        with ensure_raises_typemismatch("int"):
            # mixes integer and string keys
            MapConverter.to_statement_string({1: "sdf", "fgh": "ert"})

    def test_to_statement_string_hates_inconsistent_value_types(self):
        with ensure_raises_typemismatch("int"):
            # mixes integer and string values
            MapConverter.to_statement_string({1: 1, 2: "two"})

    @pytest.mark.parametrize(
        "python_value,expected_string",
        [
            # int -> int mapping.
            ({1: 10, 2: 20}, "MAP[1, 10, 2, 20]"),
            # nullable int -> int mapping
            ({1: 10, None: -1}, "MAP[1, 10, cast (null as INTEGER), -1]"),
            # str -> nullable bool mapping
            (
                {"a": False, "b": True, "c": None},
                "MAP['a', FALSE, 'b', TRUE, 'c', cast (null as BOOLEAN)]",
            ),
            # str -> array of maps of string to int
            (
                {"a": [{"b": 12, "c": 33}, {"d": 99}]},
                "MAP['a', ARRAY[MAP['b', 12, 'c', 33], MAP['d', 99]]]",
            ),
        ],
    )
    def test_to_statement_string(self, python_value, expected_string):
        assert MapConverter.to_statement_string(python_value) == expected_string


@pytest.mark.typeconv
class TestMultisetConverter:
    """Unit tests over MultisetConverter."""

    def test_constructor_hates_non_multiset_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="MultisetConverter can only be used with MULTISET types, got INTEGER",
        ):
            MultisetConverter(
                row_type_registry, ColumnTypeDefinition(type="INTEGER", nullable=False)
            )

    def test_constructor_hates_missing_element_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="MultisetConverter cannot determine element type from column type definition",
        ):
            MultisetConverter(
                row_type_registry, ColumnTypeDefinition(type="MULTISET", nullable=False)
            )

    def test_constructor_hates_unsupported_element_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            TypeError,
            match="Conversion for multiset element of type UNKNOWN is not implemented.",
        ):
            MultisetConverter(
                row_type_registry,
                ColumnTypeDefinition(
                    type="MULTISET",
                    nullable=False,
                    element_type=ColumnTypeDefinition(type="UNKNOWN", nullable=False),
                ),
            )

    @pytest.mark.parametrize(
        "element_type",
        [
            ColumnTypeDefinition(type="INTEGER", nullable=False),
            ColumnTypeDefinition(type="STRING", nullable=False),
        ],
    )
    def test_constructor_accepts_supported_element_type(
        self, row_type_registry: RowTypeRegistry, element_type: ColumnTypeDefinition
    ):
        MultisetConverter(
            row_type_registry,
            ColumnTypeDefinition(
                type="MULTISET",
                nullable=False,
                element_type=element_type,
            ),
        )

    @pytest.fixture
    def integer_multiset_converter(self, row_type_registry: RowTypeRegistry) -> MultisetConverter:
        """A fixture that returns a MultisetConverter for INTEGER multisets."""
        return MultisetConverter(
            row_type_registry,
            ColumnTypeDefinition(
                type="MULTISET",
                nullable=True,
                element_type=ColumnTypeDefinition(type="INTEGER", nullable=False),
            ),
        )

    def test_to_python_value_invalid_type(self, integer_multiset_converter: MultisetConverter):
        with ensure_raises_typemismatch("list"):
            integer_multiset_converter.to_python_value("not a multiset")  # type: ignore

    def test_to_python_value_hates_inner_nonlist(
        self, integer_multiset_converter: MultisetConverter
    ):
        with pytest.raises(
            InterfaceError,
            match="Expected to receive value\\+count list",
        ):
            integer_multiset_converter.to_python_value(["not an inner pair list"])

    @pytest.mark.parametrize(
        "from_json_payload",
        [
            [["10", "2", "20"]],  # inner list not of length 2
            [["10", "2"], ["30"]],  # second inner list not of length 2
        ],
    )
    def test_to_python_value_hates_nonpair_elements(
        self, integer_multiset_converter: MultisetConverter, from_json_payload: list
    ):
        with pytest.raises(
            InterfaceError,
            match="Expected element \\+ count pair list",
        ):
            integer_multiset_converter.to_python_value(from_json_payload)

    def test_to_python_value_hates_null_count(self, integer_multiset_converter: MultisetConverter):
        with pytest.raises(
            InterfaceError,
            match="Expected integer count",
        ):
            integer_multiset_converter.to_python_value([["10", None]])

    def test_to_python_value_hates_null_value(self, integer_multiset_converter: MultisetConverter):
        with pytest.raises(
            InterfaceError,
            match="Expected element.*but got None",
        ):
            integer_multiset_converter.to_python_value([[None, "10"]])

    @pytest.mark.parametrize(
        "key_flink_type,from_json_payload, expected",
        [
            ("INTEGER", [["10", "2"], ["20", "3"]], Counter({10: 2, 20: 3})),
            ("INTEGER", [["50", "10"]], Counter({50: 10})),
            ("INTEGER", None, None),
            ("STRING", [["apple", "4"], ["banana", "2"]], Counter({"apple": 4, "banana": 2})),
            ("STRING", [["orange", "1"]], Counter({"orange": 1})),
            ("STRING", None, None),
        ],
    )
    def test_to_python_value(
        self,
        row_type_registry: RowTypeRegistry,
        key_flink_type: str,
        from_json_payload: list,
        expected: Counter,
    ):
        multiset_converter = MultisetConverter(
            row_type_registry,
            ColumnTypeDefinition(
                type="MULTISET",
                nullable=True,
                element_type=ColumnTypeDefinition(type=key_flink_type, nullable=False),
            ),
        )
        result = multiset_converter.to_python_value(from_json_payload)
        assert result == expected

    def test_to_statement_string_raises(self, integer_multiset_converter: MultisetConverter):
        with pytest.raises(
            InterfaceError,
            match="Flink does not currently support MULTISET literals",
        ):
            integer_multiset_converter.to_statement_string(Counter({10: 2, 20: 3}))


@pytest.mark.typeconv
class TestVariantConverter:
    """Unit tests over VariantConverter's decoding of the VARIANT payload tree."""

    @pytest.fixture
    def converter(self, row_type_registry: RowTypeRegistry) -> VariantConverter:
        return VariantConverter(
            row_type_registry, ColumnTypeDefinition(type="VARIANT", nullable=True)
        )

    @pytest.mark.parametrize(
        "node, expected",
        [
            ([0], None),  # NULL
            ([3, "TRUE"], True),  # BOOLEAN
            ([3, "FALSE"], False),
            ([4, "7"], 7),  # TINYINT
            ([5, "300"], 300),  # SMALLINT
            ([6, "42"], 42),  # INT
            ([6, "-42"], -42),  # INT, negative
            ([7, "9223372036854775807"], 9223372036854775807),  # BIGINT
            ([8, "0.1"], 0.1),  # FLOAT
            ([9, "21.5"], 21.5),  # DOUBLE
            ([10, "100.00"], Decimal("100.00")),  # DECIMAL, scale preserved
            ([10, "-3.14"], Decimal("-3.14")),  # DECIMAL, negative
            ([11, "sensor-7"], "sensor-7"),  # STRING
            ([12, "2026-07-28"], date(2026, 7, 28)),  # DATE
            ([16, "09:14:02.123"], time(9, 14, 2, 123000)),  # TIME
            ([15, "x'7f0203'"], b"\x7f\x02\x03"),  # BYTES
            ([15, "x''"], b""),  # empty BYTES
        ],
    )
    def test_scalar_nodes(self, converter: VariantConverter, node, expected):
        assert converter.to_python_value(node) == expected

    def test_decimal_keeps_type_and_scale(self, converter: VariantConverter):
        result = converter.to_python_value([10, "100.00"])
        assert isinstance(result, Decimal)
        assert str(result) == "100.00"

    def test_naive_timestamp(self, converter: VariantConverter):
        result = converter.to_python_value([13, "2026-07-28 09:14:02.117000"])
        assert result == datetime(2026, 7, 28, 9, 14, 2, 117000)
        assert isinstance(result, datetime)
        assert result.tzinfo is None

    def test_ltz_timestamp_is_utc_aware_and_drops_offset(self, converter: VariantConverter):
        # [14, utcTimestamp, sessionOffset] -- instant is already UTC, offset dropped.
        result = converter.to_python_value([14, "2026-07-28 09:14:02.117000", "-05:00"])
        assert result == datetime(2026, 7, 28, 9, 14, 2, 117000, tzinfo=UTC)
        assert isinstance(result, datetime)
        assert result.tzinfo == UTC

    def test_scalar_python_types_are_exact(self, converter: VariantConverter):
        # `True == 1` and `1 == 1.0`, so `==` alone wouldn't catch a type regression.
        assert converter.to_python_value([3, "TRUE"]) is True  # a real bool, not 1
        assert type(converter.to_python_value([6, "42"])) is int  # int, not bool

    def test_nanosecond_timestamp_truncated_to_micros(self, converter: VariantConverter):
        result = converter.to_python_value([17, "2026-07-28 09:14:02.123456789"])
        assert result == datetime(2026, 7, 28, 9, 14, 2, 123456)

    def test_nanosecond_timestamp_without_fraction(self, converter: VariantConverter):
        # No fractional part: the microsecond cap is a no-op.
        result = converter.to_python_value([17, "2026-07-28 09:14:02"])
        assert result == datetime(2026, 7, 28, 9, 14, 2)

    def test_nanosecond_ltz_timestamp_truncated_and_utc(self, converter: VariantConverter):
        result = converter.to_python_value([18, "2026-07-28 09:14:02.123456789", "+00:00"])
        assert result == datetime(2026, 7, 28, 9, 14, 2, 123456, tzinfo=UTC)

    def test_object_becomes_dict(self, converter: VariantConverter):
        node = [1, [["n", [4, "7"]], ["ok", [3, "TRUE"]]]]
        assert converter.to_python_value(node) == {"n": 7, "ok": True}

    def test_array_becomes_list_with_null(self, converter: VariantConverter):
        node = [2, [[11, "hot"], [0]]]
        assert converter.to_python_value(node) == ["hot", None]

    def test_empty_object_and_array(self, converter: VariantConverter):
        assert converter.to_python_value([1, []]) == {}
        assert converter.to_python_value([2, []]) == []

    def test_nested_worked_example(self, converter: VariantConverter):
        """A nested VARIANT: an object with scalars, a nested object, an array with a
        null element, and a degraded (unknown-type) node."""
        node = [
            1,
            [
                ["device", [11, "sensor-7"]],
                ["meta", [1, [["n", [4, "7"]], ["ok", [3, "TRUE"]]]]],
                ["price", [10, "100.00"]],
                ["seen_at", [13, "2026-07-28 09:14:02.117000"]],
                ["seq", [7, "9223372036854775807"]],
                ["tags", [2, [[11, "hot"], [0]]]],
                ["temp", [9, "21.5"]],
                ["weird", [-1, "x'0102'", "x'7f2a'"]],
            ],
        ]
        result = converter.to_python_value(node)
        assert result == {
            "device": "sensor-7",
            "meta": {"n": 7, "ok": True},
            "price": Decimal("100.00"),
            "seen_at": datetime(2026, 7, 28, 9, 14, 2, 117000),
            "seq": 9223372036854775807,
            "tags": ["hot", None],
            "temp": 21.5,
            "weird": UndecodableVariant(code=-1, metadata=b"\x01\x02", value=b"\x7f\x2a"),
        }

    @pytest.mark.parametrize(
        "node, expected",
        [
            ([-1, "x'0102'", "x'7f2a'"], UndecodableVariant(-1, b"\x01\x02", b"\x7f\x2a")),
            ([-2, "x''", "x''"], UndecodableVariant(-2, b"", b"")),
            ([-1], UndecodableVariant(-1, b"", b"")),  # no bytes recoverable
        ],
    )
    def test_degraded_nodes(self, converter: VariantConverter, node, expected):
        assert converter.to_python_value(node) == expected

    def test_degraded_node_inside_array(self, converter: VariantConverter):
        # A degraded node degrades per-node; its siblings decode normally. The worked
        # example covers this inside an OBJECT; this covers it inside an ARRAY.
        node = [2, [[11, "ok"], [-1, "x'01'", "x'02'"]]]
        assert converter.to_python_value(node) == [
            "ok",
            UndecodableVariant(code=-1, metadata=b"\x01", value=b"\x02"),
        ]

    def test_none_column(self, converter: VariantConverter):
        assert converter.to_python_value(None) is None

    @pytest.mark.parametrize(
        "node",
        [
            [],  # empty node
            [1.5, "x"],  # non-integer type code
            # bool is an int subclass, so without the explicit bool guard these would be
            # silently mis-read: [False] as NULL (code 0) and [True, ...] as an OBJECT
            # (code 1). Both must raise instead.
            [False],  # bool type code masquerading as NULL
            [True, [["k", [0]]]],  # bool type code masquerading as OBJECT
            [1, [["k"]]],  # malformed object field (not a pair)
            [1],  # object node missing its field list
            [2],  # array node missing its element list
            [1, 5],  # object payload not a list
            [2, "notalist"],  # array payload not a list
            [2, ["notalist"]],  # array element is not a node (non-list child)
            [1, [["k", "notalist"]]],  # object field value is not a node (non-list child)
            [99, "x"],  # unhandled positive code
            [6, "not-an-int"],  # unparseable scalar
            [6],  # scalar type code with no value element
            [13],  # scalar type code with no value element
            [3, "MAYBE"],  # invalid boolean token (not TRUE/FALSE)
            [1, [[["a"], [0]]]],  # object key is a list (unhashable)
            [1, [[5, [0]]]],  # object key is not a string
            [15, "not-hex"],  # BYTES value missing the x'..' wrapper
            [15, "x'zz'"],  # BYTES value with invalid hex digits
            [15, 123],  # BYTES value is not even a string
        ],
    )
    def test_malformed_nodes_raise_dataerror(self, converter: VariantConverter, node):
        with pytest.raises(DataError):
            converter.to_python_value(node)

    def test_wrong_response_type_raises_typemismatch(self, converter: VariantConverter):
        # A VARIANT cell is a JSON array; anything else is an interface-level type error,
        # consistent with the other converters.
        with ensure_raises_typemismatch("list"):
            converter.to_python_value("not a list")  # type: ignore[arg-type]

    def test_to_statement_string_raises(self):
        with pytest.raises(
            InterfaceError,
            match="Flink does not support VARIANT literals",
        ):
            VariantConverter.to_statement_string({"a": 1})


@pytest.mark.typeconv
class TestRowConverterRegistry:
    """A RowConverter takes its row class from the registry it is handed -- no connection."""

    def test_uses_user_registered_class_from_given_registry(
        self, row_type_registry: RowTypeRegistry
    ):
        class Point(NamedTuple):
            x: int
            y: int

        integer = ColumnTypeDefinition(type="INTEGER", nullable=False)
        row_type_registry.register_row_type(Point)
        converter = RowConverter(
            row_type_registry,
            ColumnTypeDefinition(
                type="ROW",
                nullable=False,
                fields=[
                    RowColumn(name="x", field_type=integer),
                    RowColumn(name="y", field_type=integer),
                ],
            ),
        )

        assert converter.to_python_value(["1", "2"]) == Point(1, 2)
        assert isinstance(converter.to_python_value(["1", "2"]), Point)

    def test_registries_are_independent(self):
        class Point(NamedTuple):
            x: int

        registered, other = RowTypeRegistry(), RowTypeRegistry()
        registered.register_row_type(Point)

        assert registered.get_row_class(["x"]) is Point
        assert other.get_row_class(["x"]) is not Point


@pytest.mark.typeconv
class TestRowConverter:
    """Unit tests over RowConverter."""

    def test_constructor_hates_non_row_type(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="RowConverter can only be used with ROW types, got INTEGER",
        ):
            RowConverter(row_type_registry, ColumnTypeDefinition(type="INTEGER", nullable=False))

    def test_constructor_hates_missing_field_types(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="RowConverter requires column type definition with fields",
        ):
            RowConverter(row_type_registry, ColumnTypeDefinition(type="ROW", nullable=False))

    def test_constructor_hates_empty_field_types(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            InterfaceError,
            match="RowConverter cannot determine type for field 'empty_type'",
        ):
            RowConverter(
                row_type_registry,
                ColumnTypeDefinition(
                    type="ROW",
                    nullable=False,
                    fields=[
                        RowColumn(name="empty_type", field_type=None)  # type: ignore
                    ],
                ),
            )

    def test_constructor_hates_unknown_field_types(self, row_type_registry: RowTypeRegistry):
        with pytest.raises(
            TypeError,
            match="Conversion for row field 'unknown_type' of type UNKNOWN is not implemented.",
        ):
            RowConverter(
                row_type_registry,
                ColumnTypeDefinition(
                    type="ROW",
                    nullable=False,
                    fields=[
                        RowColumn(
                            name="unknown_type",
                            field_type=ColumnTypeDefinition(type="UNKNOWN", nullable=False),
                        )  # type: ignore
                    ],
                ),
            )

    @pytest.fixture
    def str_int_row_converter(self, row_type_registry: RowTypeRegistry) -> RowConverter:
        return RowConverter(
            row_type_registry,
            ColumnTypeDefinition(
                type="ROW",
                nullable=False,
                fields=[
                    RowColumn(
                        name="str_field",
                        field_type=ColumnTypeDefinition(type="STRING", nullable=False),
                    ),
                    RowColumn(
                        name="int_field",
                        field_type=ColumnTypeDefinition(type="INTEGER", nullable=False),
                    ),
                ],
            ),
        )

    def test_constructor_accepts_supported_field_types(self, str_int_row_converter):
        assert isinstance(str_int_row_converter, RowConverter)

    def test_to_python_value_invalid_type(self, str_int_row_converter):
        with ensure_raises_typemismatch("list"):
            str_int_row_converter.to_python_value("not a list")  # type: ignore

    def test_to_python_value_invalid_field_count(self, str_int_row_converter):
        with pytest.raises(
            InterfaceError,
            match="Expected 2 fields for RowConverter but got 3",
        ):
            str_int_row_converter.to_python_value(["one", "2", "extra"])  # type: ignore

    def test_to_python_value_invalid_field_type(self, str_int_row_converter):
        with pytest.raises(
            InterfaceError,
            match="Error converting field 'int_field'.*Invalid integer value",
        ):
            # Gets an error when deferring to the fieldwise converter for the integer field.
            str_int_row_converter.to_python_value(["valid string", "not an int"])  # type: ignore

    def test_to_python_value_returns_none_for_null_input(self, str_int_row_converter):
        result = str_int_row_converter.to_python_value(None)
        assert result is None

    def test_to_python_value_success(self, str_int_row_converter):
        from_json_payload = ["hello", "123"]
        expected = ("hello", 123)
        result = str_int_row_converter.to_python_value(from_json_payload)
        assert result == expected
        # And also is a namedtuple with correct field names ...
        assert result.str_field == "hello"  # pyright: ignore[reportAttributeAccessIssue]
        assert result.int_field == 123  # pyright: ignore[reportAttributeAccessIssue]

        # And decoding multiple rows (such as multiple rows in same result set, or across queries)
        # will reuse the same namedtuple class ...
        another_payload = ["world", "456"]
        another_result = str_int_row_converter.to_python_value(another_payload)
        assert another_result.__class__ is result.__class__

    @pytest.mark.parametrize(
        "bad_python_value",
        [
            "not a tuple",
            12,
            ["list", "instead", "of", "tuple"],
            {"a": 1, "b": 2},
        ],
    )
    def test_to_statement_string_invalid_type(self, bad_python_value):
        with ensure_raises_typemismatch("tuple, namedtuple, NamedTuple, or dataclass"):
            RowConverter.to_statement_string(bad_python_value)  # type: ignore

    ComplexRow = namedtuple(
        "ComplexRow",
        [
            "id",
            "name",
            "scores",
            "attributes",
        ],
    )

    NestedRow = namedtuple(
        "NestedRow",
        [
            "user",
            "details",
        ],
    )

    class MyRow(NamedTuple):
        """For proving that newer typing.NamedTuple works too."""

        id: int
        name: str

    @dataclass
    class DataClassRow:
        """For proving that dataclasses work too."""

        id: int
        name: str

    @pytest.mark.parametrize(
        "value, expected",
        [
            (
                # a simple tuple-based row
                (1, "test"),
                "(ROW(1, 'test'))",
            ),
            (
                # A namedtuple-based row with various field types
                ComplexRow(1, "Alice", [95, 88, 92], {"height": 165, "weight": 60}),
                "(ROW(1, 'Alice', ARRAY[95, 88, 92], MAP['height', 165, 'weight', 60]))",
            ),
            (
                # A nested-namedtuple-based row
                NestedRow(
                    user=ComplexRow(2, "Bob", [78, 85], {"age": 30}),
                    details=ComplexRow(3, "Charlie", [90, 91, 92], {"city": "New York"}),
                ),
                "(ROW((ROW(2, 'Bob', ARRAY[78, 85], MAP['age', 30])), (ROW(3, 'Charlie',"
                " ARRAY[90, 91, 92], MAP['city', 'New York']))))",
            ),
            (
                # A typing.NamedTuple-based row
                MyRow(1, "test"),
                "(ROW(1, 'test'))",
            ),
            (
                # A dataclass-based row
                DataClassRow(1, "test"),
                "(ROW(1, 'test'))",
            ),
        ],
    )
    def test_to_statement_string_success(self, value, expected):
        result = RowConverter.to_statement_string(value)
        assert result == expected

    @pytest.mark.parametrize(
        "value, expected",
        [
            ((1, "test"), True),
            (ComplexRow(1, "Alice", [95, 88, 92], {"height": 165}), True),
            (NestedRow(user=1, details=2), True),
            (MyRow(1, "test"), True),
            (DataClassRow(1, "test"), True),
            (DataClassRow, False),  # the dataclass subclass itself, not an instance.
            (["not", "a", "tuple"], False),  # Not a tuple or namedtuple or dataclass.
        ],
    )
    def test_handles_python_value(self, value: Any, expected: bool):
        result = RowConverter.handles_python_value(value)
        assert result == expected


@pytest.mark.typeconv
@pytest.mark.parametrize(
    "converter_cls", list(dict.fromkeys(_flink_type_name_to_converter_map.values()))
)
def test_converter_wiring(converter_cls):
    """Ensure that the PRIMARY_FLINK_TYPE_NAME class attribute for the converter
    is one of the types it is registered to in _flink_type_name_to_converter_map."""
    primary_type_name = converter_cls.PRIMARY_FLINK_TYPE_NAME

    mapped_to = _flink_type_name_to_converter_map.get(primary_type_name)
    assert mapped_to == converter_cls, (
        f"Converter {converter_cls} has PRIMARY_FLINK_TYPE_NAME '{primary_type_name}' "
        f"but that type is mapped to {mapped_to} in _flink_type_name_to_converter_map."
    )


@pytest.mark.typeconv
class TestSqlNone:
    """Unit tests over SqlNone functionality."""

    @pytest.mark.parametrize(
        "flink_type_name",
        [
            "TINYINT",
            "SMALLINT",
            "INTEGER",
            "BIGINT",
            "DECIMAL",
            "FLOAT",
            "DOUBLE",
            "BOOLEAN",
            "CHAR",
            "VARCHAR",
            "STRING",
            "VARBINARY",
            "DATE",
            "TIME",
            "TIMESTAMP_WITHOUT_TIME_ZONE",
            "TIMESTAMP_WITH_LOCAL_TIME_ZONE",
            "INTERVAL_DAY_TIME",
            "INTERVAL_YEAR_MONTH",
            "ARRAY[INTEGER]",
            "MAP<STRING, INTEGER>",
            "MULTISET<STRING>",
            "ROW<field1 INTEGER, field2 STRING>",
            # Prove that we don't mangle the case of the field names within ROW types, esp.
            # within backticks.
            "ROW<name STRING, age INT, `foo_bar_BLAT` BOOLEAN>",
        ],
    )
    def test_from_flink_type_name(self, flink_type_name):
        # test with both upper and lower case type names ...

        for type_name in (flink_type_name, flink_type_name.lower()):
            annotated_null = SqlNone(type_name)
            assert annotated_null._flink_type_name == type_name
            assert str(annotated_null) == f"cast (null as {type_name})"

    @pytest.mark.parametrize(
        "python_type, flink_type_name",
        [
            (int, "INTEGER"),
            (Decimal, "DECIMAL"),
            (float, "DOUBLE"),
            (bool, "BOOLEAN"),
            (str, "STRING"),
            (bytes, "VARBINARY"),
            (date, "DATE"),
            (time, "TIME"),
            (datetime, "TIMESTAMP"),
            (YearMonthInterval, "INTERVAL_YEAR_MONTH"),
            (timedelta, "INTERVAL_DAY_TIME"),
            (list, "ARRAY"),
        ],
    )
    def test_from_python_type(self, python_type, flink_type_name):
        annotated_null = SqlNone(python_type)
        assert isinstance(annotated_null, SqlNone)
        assert annotated_null._flink_type_name == flink_type_name
        assert str(annotated_null) == f"cast (null as {flink_type_name})"

    @pytest.mark.parametrize(
        "flink_type_name, element_type_name",
        [
            ("ARRAY<INTEGER>", "INTEGER"),
            ("ARRAY<VARCHAR>", "VARCHAR"),
            ("ARRAY<DECIMAL>", "DECIMAL"),
            ("ARRAY<ARRAY<BOOLEAN>>", "ARRAY<BOOLEAN>"),
        ],
    )
    def test_construct_annotated_array(self, flink_type_name, element_type_name):
        """Explicit construction given ARRAY<element_type> Flink type name."""
        array_null = SqlNone(flink_type_name)
        assert str(array_null) == f"cast (null as ARRAY<{element_type_name}>)"

    def test_invalid_flink_type(self):
        with pytest.raises(
            InterfaceError,
            match="Unknown Flink type name",
        ):
            SqlNone("UNSUPPORTED_TYPE")

    def test_invalid_python_type(self):
        class UnsupportedType:
            pass

        with pytest.raises(
            InterfaceError,
            match="Cannot determine Flink SQL type name",
        ):
            SqlNone(UnsupportedType)

    @pytest.mark.parametrize(
        "const, expected",
        [
            (SqlNone.INTEGER, "cast (null as INTEGER)"),
            (SqlNone.DECIMAL, "cast (null as DECIMAL)"),
            (SqlNone.FLOAT, "cast (null as FLOAT)"),
            (SqlNone.BOOLEAN, "cast (null as BOOLEAN)"),
            (SqlNone.STRING, "cast (null as STRING)"),
            (SqlNone.VARCHAR, "cast (null as VARCHAR)"),
            (SqlNone.DATE, "cast (null as DATE)"),
            (SqlNone.TIME, "cast (null as TIME)"),
            (SqlNone.TIMESTAMP, "cast (null as TIMESTAMP)"),
            (SqlNone.VARBINARY, "cast (null as VARBINARY)"),
            (SqlNone.YEAR_MONTH_INTERVAL, "cast (null as INTERVAL YEAR TO MONTH)"),
            (SqlNone.DAY_SECOND_INTERVAL, "cast (null as INTERVAL DAYS TO SECOND)"),
        ],
    )
    def test_constants(self, const, expected):
        """Test that the predefined SqlNone constants have the expected string representations."""
        assert str(const) == expected

    @pytest.mark.parametrize(
        "type_with_not_null, expected_clean_type",
        [
            # Simple types with various case patterns
            ("DATE NOT NULL", "DATE"),
            ("DATE not null", "DATE"),
            ("DATE Not Null", "DATE"),
            ("INTEGER NOT NULL", "INTEGER"),
            ("VARCHAR NOT NULL", "VARCHAR"),
            ("BOOLEAN NOT NULL", "BOOLEAN"),
            # Parameterized types
            ("ARRAY<INTEGER> NOT NULL", "ARRAY<INTEGER>"),
            ("MAP<STRING, INTEGER> NOT NULL", "MAP<STRING, INTEGER>"),
            ("MULTISET<STRING> NOT NULL", "MULTISET<STRING>"),
            # Complex nested types
            (
                "ROW<field1 INTEGER, field2 STRING> NOT NULL",
                "ROW<field1 INTEGER, field2 STRING>",
            ),
            ("ARRAY<ARRAY<BOOLEAN>> NOT NULL", "ARRAY<ARRAY<BOOLEAN>>"),
            # Whitespace variations
            ("DATE  NOT  NULL", "DATE"),
            ("DATE NOT NULL  ", "DATE"),
            ("DATE   NOT   NULL", "DATE"),
            # Case preservation (only NOT NULL is case-insensitive)
            ("date not null", "date"),
            ("Date Not Null", "Date"),
            ("ARRAY<int> not null", "ARRAY<int>"),
        ],
    )
    def test_strip_not_null_constraint(self, type_with_not_null, expected_clean_type):
        """Test that trailing NOT NULL constraints are stripped from type names."""
        sql_none = SqlNone(type_with_not_null)
        assert sql_none._flink_type_name == expected_clean_type
        assert str(sql_none) == f"cast (null as {expected_clean_type})"

    def test_type_without_not_null_unchanged(self):
        """Ensure types without NOT NULL pass through unchanged."""
        for type_name in ["DATE", "ARRAY<INTEGER>", "ROW<f1 INT>"]:
            sql_none = SqlNone(type_name)
            assert sql_none._flink_type_name == type_name


def test_supported_python_types_includes_none() -> None:
    """`None` is spelled so mypy can evaluate it (`None.__class__` reads as Any to mypy)."""
    assert type(None) in get_args(SupportedPythonTypes)


def test_supported_python_types_includes_row_and_variant_results() -> None:
    """Values the converters really return: ROW dataclasses (IsDataclass) and VARIANT's
    UndecodableVariant."""
    members = get_args(SupportedPythonTypes)
    assert IsDataclass in members
    assert UndecodableVariant in members
