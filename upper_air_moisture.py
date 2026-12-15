"""Physical native-grid 700/850/925-hPa moisture conversions (no interpolation).

SPFH (kg kg-1) and native TMP (K) can yield dewpoint (K) at the same
isobaric level. Never derive from a different pressure, grid or analysis time.
All calculations preserve NaNs and missing-value sentinels.
"""
import math
from array import array
import sys


def dewpoint_kelvin_from_specific_humidity(q, pressure_hpa):
    if not math.isfinite(q) or not (0 < q < .1) or pressure_hpa not in (700, 850, 925):
        return math.nan
    e = (float(q) * float(pressure_hpa) * 100.0) / (.62197 + .37803 * float(q))
    if not 0 < e < pressure_hpa*100:
        return math.nan
    log_ratio = math.log(e / 611.2)
    d = 17.67 - log_ratio
    if d <= 0:
        return math.nan
    value = 273.15 + 243.5 * log_ratio / d
    return value if 150 <= value <= 330 else math.nan


def derive_dewpoint_bytes(q_bytes, t_bytes, pressure_hpa):
    q = array('f'); t = array('f')
    q.frombytes(q_bytes); t.frombytes(t_bytes)
    if len(q) != len(t):
        raise ValueError('SPFH and temperature grids differ; cannot derive dewpoint')
    if sys.byteorder != 'little':
        q.byteswap(); t.byteswap()
    for i in range(len(q)):
        value = dewpoint_kelvin_from_specific_humidity(q[i],pressure_hpa)
        # A physically invalid source temperature invalidates this profile point.
        if not (math.isfinite(t[i]) and 150 <= t[i] <= 340 and value <= t[i]+.3):
            value = math.nan
        q[i] = value
    if sys.byteorder != 'little': q.byteswap()
    return q.tobytes()


def derive_from_native_relative_humidity(temperature_k,relative_humidity_percent,pressure_hpa):
    """Derive isobaric Td (K) and specific humidity (kg/kg) from native RH/T.

    Water-phase Magnus convention matches existing viewer RH diagnostics.
    Invalid, missing or obviously inconsistent input stays NaN; no vertical
    interpolation or cross-time substitution is performed.
    """
    if len(temperature_k)!=len(relative_humidity_percent):
        raise ValueError('RAP RH and temperature grids differ')
    if pressure_hpa not in (700,850,925):
        raise ValueError('Unsupported RAP RH pressure level')
    td=array('f');q=array('f')
    eps=0.62197
    for tk,rh in zip(temperature_k,relative_humidity_percent):
        if not (math.isfinite(tk) and 170<=tk<=340 and
                math.isfinite(rh) and 0<rh<=105):
            td.append(math.nan);q.append(math.nan);continue
        c=tk-273.15
        es=611.2*math.exp(17.67*c/(c+243.5))
        e=es*min(rh,100.0)/100.0
        p=pressure_hpa*100.0
        if not (math.isfinite(e) and 0<e<p):
            td.append(math.nan);q.append(math.nan);continue
        ln=math.log(e/611.2)
        denom=17.67-ln
        if denom<=0:
            td.append(math.nan);q.append(math.nan);continue
        dew=273.15+243.5*ln/denom
        specific=eps*e/(p-(1-eps)*e)
        if 150<=dew<=tk+0.3 and 0<specific<.08:
            td.append(dew);q.append(specific)
        else:
            td.append(math.nan);q.append(math.nan)
    return td,q
