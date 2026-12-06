"""Errors every data source raises, so pipelines can react the same way to all of them."""


class SourceError(Exception):
    """The source failed: network, server error, bad response. Retrying later may help."""


class AuthenticationError(SourceError):
    """The source rejected our credentials. Retrying won't help; fix the key."""


class DataNotAvailable(SourceError):
    """The source refuses this data on our plan, e.g. too old or not yet published."""
