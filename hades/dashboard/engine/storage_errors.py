"""Conflicts shared by versioned dashboard storage operations."""


class ConcurrencyConflict(ValueError):
    """A user-editable record changed after the client loaded it."""
