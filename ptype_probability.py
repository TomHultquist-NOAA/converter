"""Native four-bin precipitation-type probability interpretation.

The original per-type probabilities are preserved. This optional *categorical*
view marks the highest-probability type, with Mixed for exact/numerically
indistinguishable ties. A zero maximum is unknown, not a dry forecast.
"""
import numpy as np

# The Viewer uses 0 none, 1 rain, 2 snow, 3 freezing rain, 4 sleet, 5 mixed.
RAIN, SNOW, FREEZING_RAIN, SLEET, MIXED = 1, 2, 3, 4, 5
CODES = np.array((RAIN, SNOW, FREEZING_RAIN, SLEET), dtype=np.float32)


def dominant_type(rain, snow, freezing_rain, sleet, *, qpf=None):
    """Vectorized four-marginal comparison in percent, with optional QPF mask.

    A tie at a positive maximum produces Mixed. An all-zero set, incomplete
    input or materially invalid percent is unknown (NaN). With explicit QPF:
    zero mm -> dry (0), positive QPF with no valid type -> unknown.
    """
    arrays = [np.asarray(v, dtype=np.float32) for v in
              (rain, snow, freezing_rain, sleet)]
    if any(a.shape != arrays[0].shape for a in arrays):
        raise ValueError('PTYPE probability bins have inconsistent dimensions')
    data = np.stack(arrays, axis=0)
    valid = np.all(np.isfinite(data) & (data >= -0.001) &
                   (data <= 100.25), axis=0)
    # Only small, already-bounded packing excursions are eligible to be clipped.
    np.clip(data, 0, 100, out=data)
    maximum = data.max(axis=0)
    counts = np.sum(np.abs(data-maximum) <= 1e-4, axis=0)
    output = np.full(arrays[0].shape, np.nan, dtype=np.float32)
    usable = valid & (maximum > 0)
    unique = usable & (counts == 1)
    mixed = usable & (counts >= 2)
    winners = np.argmax(data, axis=0)
    output[unique] = CODES[winners[unique]]
    output[mixed] = MIXED
    if qpf is not None:
        amount = np.asarray(qpf, dtype=np.float32)
        if amount.shape != output.shape:
            raise ValueError('PTYPE probability and QPF grids differ')
        dry = np.isfinite(amount) & (amount == 0)
        wet = np.isfinite(amount) & (amount > 0) & (amount < 1e9)
        output[~wet] = np.nan
        output[dry] = 0
    return output
