from datetime import date

import pytest

from csvbase import exc
from csvbase.conv import (
    DateConverter,
    IntegerConverter,
    FloatConverter,
    BooleanConverter,
)


@pytest.mark.parametrize(
    "inp, expected",
    [
        pytest.param(["2018-01-03"], True, id="iso"),
        pytest.param([" 2018-01-03"], True, id="with whitespace (1)"),
        pytest.param(["2018-01-03 "], True, id="with whitespace (2)"),
        pytest.param([" 2018-01-03 "], True, id="with whitespace (3)"),
        pytest.param(["2018-01-03T00:00:00"], False, id="datetime without zone"),
        pytest.param(["2018-01-03", ""], True, id="one missing value"),
        pytest.param([""], False, id="all missing values"),
    ],
)
def test_DateConverter__sniff(inp, expected):
    dc = DateConverter()
    assert dc.sniff(inp) is expected


@pytest.mark.parametrize(
    "inp, expected",
    [
        pytest.param("2018-01-03", date(2018, 1, 3), id="iso"),
        pytest.param(" 2018-01-03", date(2018, 1, 3), id="with whitespace (1)"),
        pytest.param("2018-01-03 ", date(2018, 1, 3), id="with whitespace (2)"),
        pytest.param(" 2018-01-03 ", date(2018, 1, 3), id="with whitespace (3)"),
        pytest.param("", None, id="whitespace (1)"),
        pytest.param(" ", None, id="whitespace (2)"),
        pytest.param("  ", None, id="whitespace (3)"),
    ],
)
def test_DateConverter__convert(inp, expected):
    dc = DateConverter()
    assert dc.convert(inp) == expected


def test_DateConverter__convert_failure():
    dc = DateConverter()
    with pytest.raises(exc.UnconvertableValueException):
        dc.convert("nonsense")


@pytest.mark.parametrize(
    "inp, expected",
    [
        pytest.param(["1"], True, id="an int"),
        pytest.param(["-1"], True, id="a negative int"),
        pytest.param(["1000"], True, id="thousand"),
        pytest.param(["1,000"], True, id="financial thousand"),
        pytest.param([" 1,000 "], True, id="whitespace"),
        pytest.param(["-1,000 "], True, id="negative financial"),
        pytest.param(["1.0"], False, id="float not ok when sniffing"),
    ],
)
def test_IntegerConverter__sniff(inp, expected):
    ic = IntegerConverter()
    assert ic.sniff(inp) is expected


@pytest.mark.parametrize(
    "inp, expected",
    [
        pytest.param("1", 1, id="an int"),
        pytest.param("-1", -1, id="a negative int"),
        pytest.param("1000", 1000, id="thousand"),
        pytest.param("1,000", 1000, id="financial thousand"),
        pytest.param(" 1,000 ", 1000, id="whitespace"),
        pytest.param("-1,000 ", -1000, id="negative financial"),
        pytest.param("1.0", 1, id="float ok when converting"),
        pytest.param(" ", None, id="whitespace"),
        pytest.param("", None, id="blank"),
    ],
)
def test_IntegerConverter__convert(inp, expected):
    ic = IntegerConverter()
    assert ic.convert(inp) == expected


def test_IntegerConverter__convert_failure():
    ic = IntegerConverter()
    with pytest.raises(exc.UnconvertableValueException):
        ic.convert("nonsense")


@pytest.mark.parametrize(
    "inp, expected",
    [
        pytest.param(["378.91.55.762"], False, id="multiple decimal points"),
        pytest.param(["1.0", "2.3.4"], False, id="mixed with text"),
        pytest.param(["."], False, id="no digits"),
        pytest.param(["1 2.3"], False, id="internal space"),
        pytest.param(["-.5"], True, id="no leading zero"),
        pytest.param(["1.0"], True, id="an float"),
        pytest.param(["-1.0"], True, id="a negative int"),
        pytest.param(["1."], True, id="a float (no trailing 0)"),
        pytest.param(["1"], True, id="an int (works ok)"),
        pytest.param(["1000.0"], True, id="thousand"),
        pytest.param(["12,34,567.8"], True, id="Indian grouping"),
        pytest.param(["1,000.0"], True, id="financial thousand"),
        pytest.param([" 1,000.0 "], True, id="whitespace"),
        pytest.param(["-1,000.0 "], True, id="negative financial"),
        pytest.param(["9.999999974e-07"], True, id="scientific"),
        pytest.param(["9.999999974e+07"], True, id="scientific 2"),
    ],
)
def test_FloatConverter__sniff(inp, expected):
    ic = FloatConverter()
    assert ic.sniff(inp) is expected


@pytest.mark.parametrize(
    "inp, expected",
    [
        pytest.param("1.0", 1.0, id="an int"),
        pytest.param("-1.0", -1.0, id="a negative int"),
        pytest.param("1.", 1.0, id="a float (no trailing 0)"),
        pytest.param("1", 1.0, id="an int (works ok)"),
        pytest.param("1000.0", 1000.0, id="thousand"),
        pytest.param("1,000.0", 1000.0, id="financial thousand"),
        pytest.param(" 1,000.0 ", 1000.0, id="whitespace"),
        pytest.param("-1,000.0 ", -1000.0, id="negative financial"),
        pytest.param("9.999999974e-07", 9.999999974e-07, id="scientific"),
        pytest.param("9.999999974e+07", 9.999999974e07, id="scientific"),
        pytest.param(" ", None, id="whitespace"),
        pytest.param("", None, id="blank"),
    ],
)
def test_FloatConverter__convert(inp, expected):
    ic = FloatConverter()
    assert ic.convert(inp) == expected


@pytest.mark.parametrize("value", ["nonsense", "378.91.55.762", ".", "1 2.3"])
def test_FloatConverter__convert_failure(value):
    ic = FloatConverter()
    with pytest.raises(exc.UnconvertableValueException):
        ic.convert(value)


def casings(c):
    return [
        c.upper(),
        c.capitalize(),
        c.lower(),
        f" {c} ",
        f"{c} ",
        f" {c}",
        c[0].upper(),
        c[0].lower(),
    ]


@pytest.mark.parametrize(
    "inp, expected",
    [
        pytest.param([item], True)
        for subl in [casings("true"), casings("false"), casings("yes"), casings("no")]
        for item in subl
    ],
)
def test_BooleanConverter__sniff(inp, expected):
    ic = BooleanConverter()
    assert ic.sniff(inp) is expected


@pytest.mark.parametrize(
    "inp, expected",
    [
        pytest.param(item, True)
        for subl in [casings("true"), casings("yes")]
        for item in subl
    ]
    + [
        pytest.param(item, False)
        for subl in [casings("false"), casings("no")]
        for item in subl
    ],
)
def test_BooleanConverter__convert(inp, expected):
    ic = BooleanConverter()
    assert ic.convert(inp) == expected


def test_BooleanConverter__convert_failure():
    ic = BooleanConverter()
    with pytest.raises(exc.UnconvertableValueException):
        ic.convert("nonsense")


@pytest.mark.parametrize(
    "Converter", [BooleanConverter, DateConverter, FloatConverter, IntegerConverter]
)
@pytest.mark.parametrize(
    "null_str",
    [
        "",
        "#N/A",
        "#N/A N/A",
        "#NA",
        "-1.#IND",
        "-1.#QNAN",
        "-NaN",
        "-nan",
        "1.#IND",
        "1.#QNAN",
        "<NA>",
        "N/A",
        "NA",
        "NULL",
        "NaN",
        "n/a",
        "nan",
        "null",
    ],
)
def test_nulls(Converter, null_str):
    c = Converter()
    assert c.convert(null_str) is None
