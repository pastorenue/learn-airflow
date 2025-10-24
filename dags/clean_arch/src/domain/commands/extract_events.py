from abc import ABC, abstractmethod
from typing import List

from ..aggregates import User, AggregateRoot
from ..cqrs import (
    Command, CommandResult, 
    RegisterUserCommand, UpdateUserEmailCommand, DeactivateUserCommand
)
from ...application.ports.event_sourcing import EventStream
from ..events import BaseEvent


class CommandHandler(ABC):
    """Base class for command handlers."""
    
    def __init__(self, event_stream: EventStream[BaseEvent]):
        self.event_stream = event_stream
    
    @abstractmethod
    def handle(self, command: Command) -> CommandResult:
        """Handle a command."""
        pass


class RegisterUserCommandHandler(CommandHandler):
    """Handler for user registration commands."""
    
    def handle(self, command: Command) -> CommandResult:
        """Handle user registration."""
        if not isinstance(command, RegisterUserCommand):
            return CommandResult(
                success=False,
                message="Invalid command type"
            )
        
        try:
            # Create new user aggregate
            user = User.register(command.email, command.username)
            
            # Save events
            events = user.get_uncommitted_events()
            for event in events:
                self.event_stream.save_event(event)
            
            # Mark events as committed
            user.mark_events_as_committed()
            
            return CommandResult(
                success=True,
                message="User registered successfully",
                data={"user_id": user.aggregate_id}
            )
        except Exception as e:
            return CommandResult(
                success=False,
                message=f"Failed to register user: {str(e)}"
            )


class UpdateUserEmailCommandHandler(CommandHandler):
    """Handler for user email update commands."""
    
    def handle(self, command: Command) -> CommandResult:
        """Handle user email update."""
        if not isinstance(command, UpdateUserEmailCommand):
            return CommandResult(
                success=False,
                message="Invalid command type"
            )
        
        try:
            # Load user from events
            events = self.event_stream.get_events(command.user_id)
            if not events:
                return CommandResult(
                    success=False,
                    message="User not found"
                )
            
            user = User.from_events(events)
            
            # Update email
            user.update_email(command.new_email)
            
            # Save new events
            new_events = user.get_uncommitted_events()
            for event in new_events:
                self.event_stream.save_event(event)
            
            # Mark events as committed
            user.mark_events_as_committed()
            
            return CommandResult(
                success=True,
                message="User email updated successfully"
            )
        except Exception as e:
            return CommandResult(
                success=False,
                message=f"Failed to update user email: {str(e)}"
            )


class DeactivateUserCommandHandler(CommandHandler):
    """Handler for user deactivation commands."""
    
    def handle(self, command: Command) -> CommandResult:
        """Handle user deactivation."""
        if not isinstance(command, DeactivateUserCommand):
            return CommandResult(
                success=False,
                message="Invalid command type"
            )
        
        try:
            # Load user from events
            events = self.event_stream.get_events(command.user_id)
            if not events:
                return CommandResult(
                    success=False,
                    message="User not found"
                )
            
            user = User.from_events(events)
            
            # Deactivate user
            user.deactivate(command.reason)
            
            # Save new events
            new_events = user.get_uncommitted_events()
            for event in new_events:
                self.event_stream.save_event(event)
            
            # Mark events as committed
            user.mark_events_as_committed()
            
            return CommandResult(
                success=True,
                message="User deactivated successfully"
            )
        except Exception as e:
            return CommandResult(
                success=False,
                message=f"Failed to deactivate user: {str(e)}"
            )