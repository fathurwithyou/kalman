from collections.abc import Iterator
from typing import Any

import numpy as np

Table = dict[str, np.ndarray]


def where(t: Table, mask: np.ndarray) -> Table:
    return {name: column[mask] for name, column in t.items()}


def rows(t: Table, *names: str) -> Iterator[tuple[Any, ...]]:
    return zip(*(t[name].tolist() for name in names), strict=True)


def to_float(column: np.ndarray) -> np.ndarray:
    return np.ma.filled(column, np.nan).astype(np.float64)
