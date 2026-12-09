# cython: language_level=3


class TdxConnectionError(Exception):
    """
    当连接服务器出错的时候，会抛出的异常
    """

    pass


class TdxSessionRefused(TdxConnectionError):
    """The host answered the handshake by turning the session away, in its own words.

    It keeps the connection open and serves the session no market data, so
    without this the refusal showed only as empty pages (#72).
    """


class TdxFunctionCallError(Exception):
    """
    当行数调用出错的时候
    """

    def __init__(self, *args):
        super().__init__(*args)
        self.original_exception = None


class ValidationException(Exception): ...
