#!/usr/bin/env python3
"""Root entry point so ``python server.py`` works from the repository root.

The canonical entry point is ``python -m app.server`` (used by the
Docker image and scripts/run_local.sh).
"""

from app.server import main

if __name__ == "__main__":
    raise SystemExit(main())
