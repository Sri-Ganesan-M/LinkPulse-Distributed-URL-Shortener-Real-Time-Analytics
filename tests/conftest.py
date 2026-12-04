"""Keep pytest independent of a running Jaeger collector."""

import os

os.environ.setdefault("OTEL_TRACES_EXPORTER", "none")
