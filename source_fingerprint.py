#!/usr/bin/env python3
"""Cheap source change detection for missing-field cron reconciliation.

An unchanged immutable GRIB object cannot grow a missing inventory message.
Use local file stat or HTTP HEAD metadata to avoid decoding/downloading it
again after a successful missing-field check. An unknown/failed probe always
returns None (retry instead of falsely asserting completeness).
"""
from pathlib import Path
import urllib.error
import urllib.request


def local_fingerprint(path):
    """Return source signature without reading a potentially huge GRIB."""
    try:
        stat = Path(path).stat()
        return {'kind': 'local', 'size': stat.st_size,
                'mtime_ns': stat.st_mtime_ns} if stat.st_size > 0 else {'kind': 'missing'}
    except FileNotFoundError:
        return {'kind': 'missing'}
    except OSError:
        return None


def remote_fingerprint(client, url):
    """Read strong-enough HTTP HEAD validators. A 404 is a known missing file."""
    try:
        req = urllib.request.Request(url, method='HEAD',
                                     headers={'User-Agent': getattr(client, 'user_agent', 'omd-evu-converter')})
        with client._request(req) as response:
            headers = response.headers
            identity = {key: str(headers.get(key)) for key in ('ETag','Last-Modified','Content-Length')
                        if headers.get(key)}
            # Content-Length alone does not detect same-size replacements.
            if not any(key in identity for key in ('ETag','Last-Modified')):
                return None
            return {'kind': 'remote', 'validators': identity}
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return {'kind': 'missing'}
        return None
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return None


def all_sources_missing(signature):
    """Only a confirmed 404 for every source means no input can be decoded.

    A single source might itself be an object fingerprint (GFS) or a mapping
    from source product to fingerprints (AI/GEFS or regional models).
    """
    if not isinstance(signature,dict) or not signature:
        return False
    if 'kind' in signature:
        return signature.get('kind')=='missing'
    return all(isinstance(value,dict) and value.get('kind')=='missing'
               for value in signature.values())
