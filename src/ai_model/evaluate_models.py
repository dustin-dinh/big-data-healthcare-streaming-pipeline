"""Compatibility wrapper for model comparison output generation."""

from __future__ import annotations

try:
    from .compare_models import main
except ImportError:
    from compare_models import main


if __name__ == "__main__":
    raise SystemExit(main())

