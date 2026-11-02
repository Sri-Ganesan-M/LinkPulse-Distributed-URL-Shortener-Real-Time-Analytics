import pytest

from url_shorten_project.algorithms.base62 import encode, decode


@pytest.mark.parametrize(
    "number, expected",
    [
        (0, "0"),
        (1, "1"),
        (10, "A"),
        (35, "Z"),
        (36, "a"),
        (61, "z"),
        (62, "10"),
        (125, "21"),
        (3844, "100"),
    ]
)
def test_base62_encoding(number, expected):

    assert encode(number) == expected


@pytest.mark.parametrize(
    "code, expected",
    [
        ("0", 0),
        ("1", 1),
        ("A", 10),
        ("Z", 35),
        ("a", 36),
        ("z", 61),
        ("10", 62),
        ("21", 125),
        ("100", 3844),
    ]
)
def test_base62_decoding(code, expected):

    assert decode(code) == expected


def test_encode_decode_roundtrip():

    numbers = [
        0,
        1,
        62,
        125,
        1000,
        100000,
        999999999
    ]

    for number in numbers:

        assert decode(encode(number)) == number


def test_negative_number():

    with pytest.raises(ValueError):

        encode(-1)


def test_invalid_character():

    with pytest.raises(ValueError):

        decode("abc@")