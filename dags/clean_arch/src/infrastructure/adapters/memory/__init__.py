"""
In-memory implementations of all application ports.

This module provides in-memory adapters for all the ports defined in the application layer.
These implementations are useful for testing, prototyping, and development environments.
"""

from .event_store import InMemoryEventStore
from .file_handler import InMemoryFileHandler, InMemoryJsonFileHandler
from .storage import InMemoryStorage, InMemoryGenericStorage
from .interfaces import (
    InMemoryReadableStorage, 
    InMemoryWritableStorage, 
    InMemoryReadWriteStorage
)

__all__ = [
    # Event Sourcing
    'InMemoryEventStore',
    
    # File Handling
    'InMemoryFileHandler',
    'InMemoryJsonFileHandler',
    
    # Storage
    'InMemoryStorage',
    'InMemoryGenericStorage',
    
    # Protocol Implementations
    'InMemoryReadableStorage',
    'InMemoryWritableStorage',
    'InMemoryReadWriteStorage',
]