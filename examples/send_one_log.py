#!/usr/bin/env python3
"""Send one OpenTelemetry log record to a local Vraxelith server.

Used by the README quick start. Needs only the Python 3 standard library.

OTLP over HTTP accepts protobuf only, so this script encodes a minimal
ExportLogsServiceRequest by hand: one resource with service.name
"quickstart" and one INFO record whose body is "hello from the quick start".
Real applications use an OpenTelemetry SDK or Collector instead.

Usage: python3 examples/send_one_log.py [BASE_URL]   (default http://127.0.0.1:4318)
"""

import sys
import time
import urllib.error
import urllib.request


def varint(n):
    out = bytearray()
    while n > 0x7F:
        out.append(n & 0x7F | 0x80)
        n >>= 7
    return bytes(out + bytes([n]))


def field(number, payload):  # a length-delimited protobuf field
    return varint(number << 3 | 2) + varint(len(payload)) + payload


def text(s):  # AnyValue { string_value }
    return field(1, s.encode())


record = (                                                      # LogRecord
    varint(1 << 3 | 1) + time.time_ns().to_bytes(8, "little")   # time_unix_nano
    + varint(2 << 3) + varint(9)                                # severity_number: INFO
    + field(3, b"INFO")                                         # severity_text
    + field(5, text("hello from the quick start"))              # body
)
service = field(1, b"service.name") + field(2, text("quickstart"))  # KeyValue
resource_logs = field(1, field(1, service)) + field(2, field(2, record))
request = field(1, resource_logs)                     # ExportLogsServiceRequest

base = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:4318"
req = urllib.request.Request(
    base.rstrip("/") + "/v1/logs", data=request,
    headers={"Content-Type": "application/x-protobuf"})
try:
    with urllib.request.urlopen(req) as resp:
        body = resp.read()
        print(resp.status, "accepted" if not body else f"partial success: {body!r}")
except urllib.error.HTTPError as e:
    sys.exit(f"{e.code} {e.reason}: the server refused the record")
except urllib.error.URLError as e:
    sys.exit(f"cannot reach {base}: {e.reason}. Is the server running?")
