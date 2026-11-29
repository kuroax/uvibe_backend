"""Fixed local workload used to drive a complete conversion."""

import os
import resource
import sys

BLOCK = b"Uvibe conversion output\n"
OUTPUT_ERROR = 74


def main() -> None:
    output_fd, repetitions, size_limit = (int(value) for value in sys.argv[1:])
    if not 1 <= repetitions <= 1024:
        raise ValueError("invalid block count")
    resource.setrlimit(resource.RLIMIT_FSIZE, (size_limit, size_limit))
    try:
        with os.fdopen(output_fd, "wb") as output:
            for _ in range(repetitions):
                output.write(BLOCK)
    except OSError:
        sys.exit(OUTPUT_ERROR)


if __name__ == "__main__":
    main()
