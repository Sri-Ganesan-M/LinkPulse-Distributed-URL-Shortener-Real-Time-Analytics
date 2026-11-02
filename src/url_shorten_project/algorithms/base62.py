CHARACTERS = (
    "0123456789"
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    "abcdefghijklmnopqrstuvwxyz"
)

BASE = len(CHARACTERS)


def encode(number: int) -> str:

    if number < 0:
        raise ValueError("Number cannot be negative")

    if number == 0:
        return CHARACTERS[0]

    result = []

    while number > 0:

        remainder = number % BASE

        result.append(CHARACTERS[remainder])

        number //= BASE

    return "".join(reversed(result))


def decode(code: str) -> int:

    if not code:
        raise ValueError("Code cannot be empty")

    number = 0

    for character in code:

        if character not in CHARACTERS:
            raise ValueError(
                f"Invalid Base62 character: {character}"
            )

        value = CHARACTERS.index(character)

        number = number * BASE + value

    return number