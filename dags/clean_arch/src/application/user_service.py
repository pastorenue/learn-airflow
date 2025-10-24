from .buses import CommandBus, QueryBus
from .ports.event_sourcing import EventStream
from ..domain.events import BaseEvent
from ..domain.cqrs import (
    RegisterUserCommand, UpdateUserEmailCommand, DeactivateUserCommand,
    GetUserQuery, GetUserByEmailQuery, GetActiveUsersQuery, GetUserEventHistoryQuery
)
from ..domain.commands.extract_events import (
    RegisterUserCommandHandler, UpdateUserEmailCommandHandler, DeactivateUserCommandHandler
)
from ..domain.queries.aggregate_dau import (
    GetUserQueryHandler, GetUserByEmailQueryHandler, 
    GetActiveUsersQueryHandler, GetUserEventHistoryQueryHandler
)


class UserService:
    """
    Application service for user operations using CQRS pattern.
    """
    
    def __init__(self, event_stream: EventStream[BaseEvent]):
        self.event_stream = event_stream
        self.command_bus = CommandBus()
        self.query_bus = QueryBus()
        
        # Register command handlers
        self.command_bus.register_handler(
            RegisterUserCommand, 
            RegisterUserCommandHandler(event_stream)
        )
        self.command_bus.register_handler(
            UpdateUserEmailCommand, 
            UpdateUserEmailCommandHandler(event_stream)
        )
        self.command_bus.register_handler(
            DeactivateUserCommand, 
            DeactivateUserCommandHandler(event_stream)
        )
        
        # Register query handlers
        self.query_bus.register_handler(
            GetUserQuery, 
            GetUserQueryHandler(event_stream)
        )
        self.query_bus.register_handler(
            GetUserByEmailQuery, 
            GetUserByEmailQueryHandler(event_stream)
        )
        self.query_bus.register_handler(
            GetActiveUsersQuery, 
            GetActiveUsersQueryHandler(event_stream)
        )
        self.query_bus.register_handler(
            GetUserEventHistoryQuery, 
            GetUserEventHistoryQueryHandler(event_stream)
        )
    
    # Command methods
    def register_user(self, email: str, username: str):
        """Register a new user."""
        command = RegisterUserCommand(email=email, username=username)
        return self.command_bus.execute(command)
    
    def update_user_email(self, user_id: str, new_email: str):
        """Update user email."""
        command = UpdateUserEmailCommand(user_id=user_id, new_email=new_email)
        return self.command_bus.execute(command)
    
    def deactivate_user(self, user_id: str, reason: str):
        """Deactivate a user."""
        command = DeactivateUserCommand(user_id=user_id, reason=reason)
        return self.command_bus.execute(command)
    
    # Query methods
    def get_user(self, user_id: str):
        """Get user by ID."""
        query = GetUserQuery(user_id=user_id)
        return self.query_bus.execute(query)
    
    def get_user_by_email(self, email: str):
        """Get user by email."""
        query = GetUserByEmailQuery(email=email)
        return self.query_bus.execute(query)
    
    def get_active_users(self):
        """Get all active users."""
        query = GetActiveUsersQuery()
        return self.query_bus.execute(query)
    
    def get_user_event_history(self, user_id: str):
        """Get user event history."""
        query = GetUserEventHistoryQuery(user_id=user_id)
        return self.query_bus.execute(query)
