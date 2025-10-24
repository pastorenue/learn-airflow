from abc import ABC


class Command(ABC):
    """Base class for all commands in the CQRS pattern."""
    pass


class Query(ABC):
    """Base class for all queries in the CQRS pattern."""
    pass
