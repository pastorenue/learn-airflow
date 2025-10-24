from abc import ABC, abstractmethod
from typing import List, Optional
import uuid

from .events import BaseEvent, UserRegisteredEvent, UserEmailUpdatedEvent, UserDeactivatedEvent


class AggregateRoot(ABC):
    """
    Base class for aggregate roots in the domain.
    """
    
    def __init__(self, aggregate_id: Optional[str] = None):
        self.aggregate_id = aggregate_id or str(uuid.uuid4())
        self.version = 0
        self.uncommitted_events: List[BaseEvent] = []
    
    def mark_events_as_committed(self) -> None:
        """Mark all uncommitted events as committed."""
        self.uncommitted_events.clear()
    
    def get_uncommitted_events(self) -> List[BaseEvent]:
        """Get all uncommitted events."""
        return self.uncommitted_events.copy()
    
    def apply_event(self, event: BaseEvent) -> None:
        """Apply an event to the aggregate."""
        self._apply_event(event)
        self.version = event.version
    
    def raise_event(self, event: BaseEvent) -> None:
        """Raise a new event."""
        self._apply_event(event)
        self.uncommitted_events.append(event)
        self.version = event.version
    
    @abstractmethod
    def _apply_event(self, event: BaseEvent) -> None:
        """Apply the event to the aggregate state."""
        pass


class User(AggregateRoot):
    """
    User aggregate root.
    """
    
    def __init__(self, aggregate_id: Optional[str] = None):
        super().__init__(aggregate_id)
        self.email: Optional[str] = None
        self.username: Optional[str] = None
        self.is_active = True
    
    @classmethod
    def register(cls, email: str, username: str) -> 'User':
        """Factory method to register a new user."""
        user = cls()
        event = UserRegisteredEvent(
            aggregate_id=user.aggregate_id,
            version=user.version + 1,
            email=email,
            username=username
        )
        user.raise_event(event)
        return user
    
    def update_email(self, new_email: str) -> None:
        """Update user email."""
        if not self.is_active:
            raise ValueError("Cannot update email for inactive user")
        
        if new_email == self.email:
            return  # No change needed
        
        old_email = self.email or ""
        event = UserEmailUpdatedEvent(
            aggregate_id=self.aggregate_id,
            version=self.version + 1,
            new_email=new_email,
            old_email=old_email
        )
        self.raise_event(event)
    
    def deactivate(self, reason: str) -> None:
        """Deactivate the user."""
        if not self.is_active:
            return  # Already deactivated
        
        event = UserDeactivatedEvent(
            aggregate_id=self.aggregate_id,
            version=self.version + 1,
            reason=reason
        )
        self.raise_event(event)
    
    def _apply_event(self, event: BaseEvent) -> None:
        """Apply events to update the user state."""
        if isinstance(event, UserRegisteredEvent):
            self.email = event.email
            self.username = event.username
            self.is_active = True
        elif isinstance(event, UserEmailUpdatedEvent):
            self.email = event.new_email
        elif isinstance(event, UserDeactivatedEvent):
            self.is_active = False
        else:
            raise ValueError(f"Unknown event type: {type(event)}")
    
    @classmethod
    def from_events(cls, events: List[BaseEvent]) -> 'User':
        """Reconstruct user aggregate from events."""
        if not events:
            raise ValueError("Cannot create user from empty events list")
        
        user = cls(aggregate_id=events[0].aggregate_id)
        for event in events:
            user.apply_event(event)
        return user
