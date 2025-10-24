# In-Memory Implementations Documentation

## Overview

This document describes the complete set of in-memory implementations for all application ports in the clean architecture project. These implementations provide fast, lightweight storage solutions perfect for testing, development, and prototyping.

## 📁 Structure

```
clean_arch/src/infrastructure/adapters/memory/
├── __init__.py                 # Exports all implementations
├── event_store.py             # Event sourcing implementation
├── file_handler.py            # File operations implementation
├── storage.py                 # Generic storage implementations
└── interfaces.py              # Protocol implementations
```

## 🚀 Available Implementations

### 1. Event Sourcing (`event_store.py`)

#### `InMemoryEventStore`
- **Purpose**: Event sourcing with in-memory storage
- **Interface**: `EventStream[BaseEvent]`
- **Features**:
  - Store and retrieve events by aggregate ID
  - Query events after a specific version
  - Find events by type
  - Atomic batch operations
  - Full event history access

```python
from clean_arch.src.infrastructure.adapters.memory import InMemoryEventStore

event_store = InMemoryEventStore()
event_store.save_event(user_registered_event)
events = event_store.get_events(user_id)
```

### 2. File Handling (`file_handler.py`)

#### `InMemoryFileHandler`
- **Purpose**: Text file operations in memory
- **Interface**: `FileHandler[str]`
- **Features**:
  - Read/write text files
  - File existence checks
  - File deletion
  - Directory listing
  - Path-based organization

#### `InMemoryJsonFileHandler`
- **Purpose**: JSON file operations in memory
- **Interface**: `FileHandler[Dict[str, Any]]`
- **Features**:
  - Read/write JSON data
  - Automatic serialization/deserialization
  - Type-safe JSON operations
  - File management capabilities

```python
from clean_arch.src.infrastructure.adapters.memory import (
    InMemoryFileHandler, 
    InMemoryJsonFileHandler
)

# Text files
file_handler = InMemoryFileHandler()
file_handler.write("/config/app.conf", config_text)
content = file_handler.read("/config/app.conf")

# JSON files
json_handler = InMemoryJsonFileHandler()
json_handler.write("/settings.json", {"theme": "dark"})
settings = json_handler.read("/settings.json")
```

### 3. Storage (`storage.py`)

#### `InMemoryStorage`
- **Purpose**: Dictionary-based data storage
- **Interface**: `StorageInterface[Dict[str, Any]]`
- **Features**:
  - CRUD operations with string IDs
  - Automatic ID extraction from data
  - Optional loading (returns None if not found)
  - Bulk operations
  - Existence checks

#### `InMemoryGenericStorage`
- **Purpose**: Type-agnostic data storage
- **Interface**: `StorageInterface[Any]`
- **Features**:
  - Store any Python object
  - Flexible ID extraction
  - Type preservation
  - Generic operations

```python
from clean_arch.src.infrastructure.adapters.memory import (
    InMemoryStorage, 
    InMemoryGenericStorage
)

# Dictionary storage
storage = InMemoryStorage()
storage.save({"id": "user1", "name": "Alice"})
user = storage.load("user1")

# Generic storage
generic_storage = InMemoryGenericStorage()
generic_storage.save(user_object)  # Any object with .id attribute
```

### 4. Interface Implementations (`interfaces.py`)

#### `InMemoryReadableStorage`
- **Purpose**: Read-only data access
- **Interface**: `Readable` protocol
- **Features**:
  - Data retrieval by ID
  - Search by key-value pairs
  - Bulk loading operations
  - Identifier listing
  - Count operations

#### `InMemoryWritableStorage`
- **Purpose**: Write operations on data
- **Interface**: `Writable` protocol
- **Features**:
  - Data persistence
  - Update operations
  - Deletion capabilities
  - Integration with readable storage

#### `InMemoryReadWriteStorage`
- **Purpose**: Combined read-write operations
- **Interface**: Both `Readable` and `Writable` protocols
- **Features**:
  - Full CRUD capabilities
  - Search functionality
  - Atomic operations
  - Unified interface

```python
from clean_arch.src.infrastructure.adapters.memory import (
    InMemoryReadableStorage,
    InMemoryWritableStorage, 
    InMemoryReadWriteStorage
)

# Read-only access
readable = InMemoryReadableStorage()
data = readable.load("item1")
results = readable.search("status", "active")

# Write operations
writable = InMemoryWritableStorage()
writable.save({"id": "item1", "data": "value"})
writable.update("item1", {"status": "updated"})

# Combined operations
rw_storage = InMemoryReadWriteStorage()
rw_storage.save({"id": "doc1", "title": "Document"})
document = rw_storage.load("doc1")
```

## 🔧 Usage Patterns

### Dependency Injection

All implementations can be injected into application services:

```python
from clean_arch.src.application.user_service import UserService
from clean_arch.src.infrastructure.adapters.memory import InMemoryEventStore

# Event sourcing with dependency injection
event_store = InMemoryEventStore()
user_service = UserService(event_store)
```

### Testing

Perfect for unit and integration tests:

```python
def test_user_registration():
    event_store = InMemoryEventStore()
    user_service = UserService(event_store)
    
    result = user_service.register_user("test@example.com", "testuser")
    assert result.success
    
    # Verify events were stored
    events = event_store.get_all_events()
    assert len(events) > 0
```

### Configuration Management

Use for application settings and configuration:

```python
config_handler = InMemoryJsonFileHandler()
config_handler.write("/app/config.json", {
    "database": {"host": "localhost", "port": 5432},
    "api": {"version": "v1", "timeout": 30}
})

config = config_handler.read("/app/config.json")
db_config = config["database"]
```

### Session Management

Implement user sessions and temporary data:

```python
session_storage = InMemoryReadWriteStorage()

# Create session
session_storage.save({
    "id": "session_123",
    "user_id": "user_456",
    "created_at": datetime.now(),
    "active": True
})

# Find active sessions
active_sessions = session_storage.search("active", True)
```

## 🎯 Benefits

### Performance
- **Fast**: All operations are in-memory
- **Low Latency**: No disk I/O overhead
- **Immediate**: No network delays

### Simplicity
- **No Setup**: No database or file system configuration
- **Self-Contained**: Everything in memory
- **Clean Teardown**: Automatic cleanup

### Testing
- **Isolated**: Each test gets fresh storage
- **Predictable**: Deterministic behavior
- **Fast Execution**: Quick test runs

### Development
- **Rapid Prototyping**: Quick to set up and use
- **No Dependencies**: No external services required
- **Easy Debugging**: Full visibility into stored data

## ⚠️ Limitations

### Persistence
- **Volatile**: Data lost when process ends
- **No Durability**: No data recovery after crashes
- **Memory Only**: Cannot survive application restarts

### Scale
- **Memory Bound**: Limited by available RAM
- **Single Process**: Cannot share across processes
- **No Clustering**: Cannot distribute across machines

### Concurrency
- **Thread Safety**: Basic thread safety only
- **No Locking**: No advanced concurrency controls
- **Race Conditions**: Possible in high-concurrency scenarios

## 🔄 Migration to Production

When moving to production, replace in-memory implementations with persistent ones:

```python
# Development/Testing
from clean_arch.src.infrastructure.adapters.memory import InMemoryEventStore
event_store = InMemoryEventStore()

# Production
from clean_arch.src.infrastructure.adapters.postgresql import PostgreSQLEventStore
event_store = PostgreSQLEventStore(connection_string)
```

The interface remains the same, ensuring seamless transitions.

## 📋 Summary

The in-memory implementations provide:

✅ **Complete Coverage**: All application ports implemented  
✅ **Easy Testing**: Perfect for unit and integration tests  
✅ **Fast Development**: Quick prototyping and iteration  
✅ **Clean Architecture**: Proper dependency inversion  
✅ **Type Safety**: Full type annotations and checking  
✅ **Error Handling**: Comprehensive error scenarios  
✅ **Documentation**: Extensive code documentation  
✅ **Examples**: Working demonstrations and tests  

These implementations form a solid foundation for development and testing while maintaining the flexibility to switch to production-grade storage solutions when needed.
