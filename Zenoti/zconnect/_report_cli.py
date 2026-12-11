"""Exit codes for HyperConnect report subprocesses."""

import sys

HC_TOKEN_REJECTED_EXIT = 75


def run_report(main):
    if __package__:
        from . import _client as zc
    else:
        import _client as zc

    try:
        main()
    except zc.HCTokenRejectedError as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(HC_TOKEN_REJECTED_EXIT) from None
    except zc.ZConnectError as exc:
        raise SystemExit(f"error: {exc}") from None
