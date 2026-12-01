import random


def compute_backoff_ms(
    attempt: int,
    base_delay_ms: int = 1_000,
    max_delay_ms: int = 60_000,
    jitter_ratio: float = 0.2,
) -> int:
    """
    Calculate exponential backoff delay in milliseconds with random jitter.

    Formula:
        delay = min(max_delay_ms, base_delay_ms * 2^(attempt - 1))
        jitter = random(0, delay * jitter_ratio)
    """
    if attempt < 1:
        attempt = 1

    exp_delay = base_delay_ms * (2 ** (attempt - 1))
    capped_delay = min(max_delay_ms, exp_delay)
    jitter = int(random.uniform(0, capped_delay * jitter_ratio))
    return capped_delay + jitter