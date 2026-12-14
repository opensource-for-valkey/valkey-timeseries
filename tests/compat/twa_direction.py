"""DIV-0073: a reverse read with a `twa` column is the forward read reversed.

The reference walks buckets backwards, so next to NaNs, and for EMPTY edge rows,
its TS.REVRANGE values depend on the direction. The module reports each bucket
once. These helpers turn a reverse command into the reference's forward command
and its reply into the rows the module must return.
"""


def is_twa_reverse(command):
    """A TS.REVRANGE whose aggregation list holds `twa`."""
    if str(command[0]).upper() != "TS.REVRANGE" or "AGGREGATION" not in command:
        return False
    aggregators = str(command[command.index("AGGREGATION") + 1]).lower()
    return "twa" in aggregators.split(",")


def forward_form(command):
    """`(TS.RANGE command without COUNT, count or None)` for a TS.REVRANGE command."""
    count = None
    args = []
    rest = iter(command[1:])
    for arg in rest:
        if str(arg).upper() == "COUNT":
            count = int(next(rest))
        else:
            args.append(arg)
    return ("TS.RANGE", *args), count


def reversed_rows(forward_reply, count):
    """The forward rows newest first, then COUNT. An error reply passes through."""
    if not isinstance(forward_reply, list):
        return forward_reply
    rows = list(reversed(forward_reply))
    return rows if count is None else rows[:count]
