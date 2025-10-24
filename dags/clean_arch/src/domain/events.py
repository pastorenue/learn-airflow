from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict
import uuid


@dataclass
class BaseEvent(ABC):
    """
    Base class for all domain events.
    """
    event_id: str
    aggregate_id: str
    timestamp: datetime
    version: int
    
    def __init__(self, aggregate_id: str, version: int):
        self.event_id = str(uuid.uuid4())
        self.aggregate_id = aggregate_id
        self.timestamp = datetime.utcnow()
        self.version = version
    
    @abstractmethod
    def to_dict(self) -> Dict[str, Any]:
        """Convert event to dictionary representation."""
        pass
    
    @classmethod
    @abstractmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'BaseEvent':
        """Create event from dictionary representation."""
        pass


@dataclass
class UserRegisteredEvent(BaseEvent):
    """Event representing a user registration."""
    email: str
    username: str
    
    def __init__(self, aggregate_id: str, version: int, email: str, username: str):
        super().__init__(aggregate_id, version)
        self.email = email
        self.username = username
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'event_id': self.event_id,
            'aggregate_id': self.aggregate_id,
            'timestamp': self.timestamp.isoformat(),
            'version': self.version,
            'email': self.email,
            'username': self.username,
            'event_type': 'UserRegisteredEvent'
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'UserRegisteredEvent':
        event = cls(
            aggregate_id=data['aggregate_id'],
            version=data['version'],
            email=data['email'],
            username=data['username']
        )
        event.event_id = data['event_id']
        event.timestamp = datetime.fromisoformat(data['timestamp'])
        return event


@dataclass
class UserEmailUpdatedEvent(BaseEvent):
    """Event representing a user email update."""
    new_email: str
    old_email: str
    
    def __init__(self, aggregate_id: str, version: int, new_email: str, old_email: str):
        super().__init__(aggregate_id, version)
        self.new_email = new_email
        self.old_email = old_email
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'event_id': self.event_id,
            'aggregate_id': self.aggregate_id,
            'timestamp': self.timestamp.isoformat(),
            'version': self.version,
            'new_email': self.new_email,
            'old_email': self.old_email,
            'event_type': 'UserEmailUpdatedEvent'
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'UserEmailUpdatedEvent':
        event = cls(
            aggregate_id=data['aggregate_id'],
            version=data['version'],
            new_email=data['new_email'],
            old_email=data['old_email']
        )
        event.event_id = data['event_id']
        event.timestamp = datetime.fromisoformat(data['timestamp'])
        return event


@dataclass
class UserDeactivatedEvent(BaseEvent):
    """Event representing user deactivation."""
    reason: str
    
    def __init__(self, aggregate_id: str, version: int, reason: str):
        super().__init__(aggregate_id, version)
        self.reason = reason
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'event_id': self.event_id,
            'aggregate_id': self.aggregate_id,
            'timestamp': self.timestamp.isoformat(),
            'version': self.version,
            'reason': self.reason,
            'event_type': 'UserDeactivatedEvent'
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'UserDeactivatedEvent':
        event = cls(
            aggregate_id=data['aggregate_id'],
            version=data['version'],
            reason=data['reason']
        )
        event.event_id = data['event_id']
        event.timestamp = datetime.fromisoformat(data['timestamp'])
        return event
