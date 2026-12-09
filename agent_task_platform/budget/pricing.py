"""Versioned integer token rates, supplied by an operator, never fetched prices."""
from dataclasses import dataclass

from ..domain.errors import InvalidInput
from ..domain.types import identifier, integer


@dataclass(frozen=True)
class TokenPrice:
    version: str
    uncached_input_per_million: int
    cached_input_per_million: int
    output_per_million: int

    def __post_init__(self):
        identifier(self.version, "price_version")
        for field in ("uncached_input_per_million", "cached_input_per_million", "output_per_million"):
            integer(getattr(self, field), field)

    def charge(self, total_input: int, cached_input: int, output: int) -> int:
        for value in (total_input, cached_input, output):
            integer(value, "usage")
        if cached_input > total_input:
            raise InvalidInput("cached input exceeds total input")
        numerator = ((total_input - cached_input) * self.uncached_input_per_million
                     + cached_input * self.cached_input_per_million + output * self.output_per_million)
        return integer((numerator + 999_999) // 1_000_000, "charge")

    def upper_bound(self, input_tokens: int, max_output: int) -> int:
        integer(input_tokens, "input_tokens"); integer(max_output, "max_output")
        worst_input = max(self.cached_input_per_million, self.uncached_input_per_million)
        return integer((input_tokens * worst_input + max_output * self.output_per_million + 999_999)
                       // 1_000_000, "upper_bound")


# Compatibility for historical control fixtures; identical fields/arithmetic.
SyntheticPrice = TokenPrice
