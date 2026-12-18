"""Allow execution via `python -m agentflow`."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
