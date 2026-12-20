from dataclasses import dataclass


@dataclass(frozen=True)
class GenerationResult:
    location: str
    records: int
