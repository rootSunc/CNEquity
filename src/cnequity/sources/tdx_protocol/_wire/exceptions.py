class ConnectionLost(ConnectionError):
    """A request lost with its connection, through another request's failure or a close.

    Nothing was learned about the request itself, so it can be asked again.
    """


class TdxSessionRefused(Exception):
    """The host answered the handshake by turning the session away, in its own words.

    It keeps the connection open and serves the session no market data, so
    without this the refusal showed only as empty pages (#72).
    """
