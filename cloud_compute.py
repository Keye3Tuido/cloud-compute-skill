#!/usr/bin/env python3
"""Start the local and SSH job runner from a source checkout."""

import sys

from runtime.cloud_compute import main


if __name__ == '__main__':
    sys.exit(main())
