"""Small numpy-only noise helpers (no scipy dependency)."""
from __future__ import annotations

import numpy as np


def ar1_noise(rng: np.random.Generator, n: int, phi: float, std: float) -> np.ndarray:
    """Approximate stationary AR(1) noise via an exponentially decaying kernel (zero mean, given std)."""
    if n <= 0:
        return np.zeros(0)
    k = int(min(max(np.ceil(6.0 / (1.0 - phi)), 8), 2000))
    e = rng.standard_normal(n + k)
    kernel = phi ** np.arange(k)
    out = np.convolve(e, kernel, mode="full")[k:k + n]
    return out * std * np.sqrt(1.0 - phi ** 2)
