from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Dict, Optional


class Command(ABC):
    """Base class for all commands in the CQRS pattern."""
    pass


class Query(ABC):
    """Base class for all queries in the CQRS pattern."""
    pass


@dataclass
class RegisterUserCommand(Command):
    """Command to register a new user."""
    email: str
    username: str


@dataclass
class UpdateUserEmailCommand(Command):
    """Command to update user email."""
    user_id: str
    new_email: str


@dataclass
class DeactivateUserCommand(Command):
    """Command to deactivate a user."""
    user_id: str
    reason: str


@dataclass
class GetUserQuery(Query):
    """Query to get user by ID."""
    user_id: str


@dataclass
class GetUserByEmailQuery(Query):
    """Query to get user by email."""
    email: str


@dataclass
class GetActiveUsersQuery(Query):
    """Query to get all active users."""
    pass


@dataclass
class GetUserEventHistoryQuery(Query):
    """Query to get event history for a user."""
    user_id: str


# Command and Query Results
@dataclass
class CommandResult:
    """Result of a command execution."""
    success: bool
    message: str
    data: Optional[Dict[str, Any]] = None
    
    def __post_init__(self):
        if self.data is None:
            self.data = {}


@dataclass
class QueryResult:
    """Result of a query execution."""
    success: bool
    data: Any = None
    message: str = ""
