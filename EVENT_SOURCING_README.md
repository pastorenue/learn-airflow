# Event Sourcing Application with CQRS Pattern

This project implements a complete event sourcing application using the Command Query Responsibility Segregation (CQRS) pattern in Python. The application follows clean architecture principles and demonstrates domain-driven design concepts.

## Architecture Overview

The application is structured using clean architecture with the following layers:

```
clean_arch/
├── src/
│   ├── domain/              # Core business logic
│   │   ├── events.py        # Domain events
│   │   ├── aggregates.py    # Aggregate roots
│   │   ├── cqrs.py         # Commands and queries
│   │   ├── commands/        # Command handlers
│   │   └── queries/         # Query handlers
│   ├── application/         # Application services
│   │   ├── ports/           # Interfaces/contracts
│   │   ├── buses.py         # Command and query buses
│   │   └── user_service.py  # Main application service
│   └── infrastructure/      # External concerns
│       └── adapters/        # Infrastructure adapters
└── demo_event_sourcing.py   # Demonstration script
```

## Key Concepts

### Event Sourcing
Event sourcing stores the state of a business entity as a sequence of state-changing events. Instead of storing the current state, we store all the events that led to the current state.

Benefits:
- Complete audit trail
- Ability to rebuild state at any point in time
- Support for temporal queries
- Natural support for event-driven architectures

### CQRS (Command Query Responsibility Segregation)
CQRS separates read and write operations for a data store:
- **Commands**: Change state but don't return data
- **Queries**: Return data but don't change state

### Components

#### Domain Events
Located in `domain/events.py`:
- `BaseEvent`: Abstract base class for all domain events
- `UserRegisteredEvent`: User registration event
- `UserEmailUpdatedEvent`: Email update event
- `UserDeactivatedEvent`: User deactivation event

#### Aggregates
Located in `domain/aggregates.py`:
- `AggregateRoot`: Base class for aggregate roots
- `User`: User aggregate that maintains consistency and business rules

#### Commands and Queries
Located in `domain/cqrs.py`:
- Commands: `RegisterUserCommand`, `UpdateUserEmailCommand`, `DeactivateUserCommand`
- Queries: `GetUserQuery`, `GetUserByEmailQuery`, `GetActiveUsersQuery`, `GetUserEventHistoryQuery`

#### Command Handlers
Located in `domain/commands/extract_events.py`:
- Handle business logic for commands
- Validate business rules
- Generate and save events

#### Query Handlers
Located in `domain/queries/aggregate_dau.py`:
- Handle read operations
- Reconstruct state from events
- Return formatted data

#### Event Store
Located in `infrastructure/adapters/in_memory_event_store.py`:
- Implements the EventStream interface
- Provides in-memory storage for events
- Could be replaced with a persistent store (PostgreSQL, EventStore, etc.)

#### Application Service
Located in `application/user_service.py`:
- Coordinates between command and query sides
- Provides a simplified API for the application
- Manages dependency injection

## Usage Example

```python
from clean_arch.src.application.user_service import UserService
from clean_arch.src.infrastructure.adapters.in_memory_event_store import InMemoryEventStore

# Initialize
event_store = InMemoryEventStore()
user_service = UserService(event_store)

# Register a user
result = user_service.register_user(
    email="john.doe@example.com",
    username="johndoe"
)

if result.success:
    user_id = result.data["user_id"]
    
    # Update email
    user_service.update_user_email(user_id, "new.email@example.com")
    
    # Get current state
    user_data = user_service.get_user(user_id)
    
    # Get event history
    history = user_service.get_user_event_history(user_id)
```

## Running the Demo

Execute the demonstration script to see the event sourcing application in action:

```bash
python demo_event_sourcing.py
```

The demo will:
1. Register a new user
2. Retrieve user details
3. Update the user's email
4. Show the updated state
5. Display event history
6. Deactivate the user
7. Show final state and complete event history

## Key Features

1. **Event Sourcing**: All state changes are captured as events
2. **CQRS**: Clear separation between commands and queries
3. **Aggregate Pattern**: Encapsulates business logic and maintains consistency
4. **Command/Query Buses**: Route commands and queries to appropriate handlers
5. **Event Store**: Persistent storage for events
6. **Replay Capability**: Reconstruct aggregate state from events
7. **Audit Trail**: Complete history of all changes

## Extension Points

The application can be extended in several ways:

1. **Persistent Event Store**: Replace in-memory store with PostgreSQL, EventStore, or MongoDB
2. **Read Models**: Create specialized projections for queries
3. **Event Snapshots**: Optimize performance for aggregates with many events
4. **Event Publishing**: Integrate with message brokers for event-driven architecture
5. **Saga Pattern**: Implement long-running business processes
6. **Event Versioning**: Handle event schema evolution

## Design Patterns Used

- **Event Sourcing**: Core architectural pattern
- **CQRS**: Separation of concerns for reads and writes
- **Aggregate Pattern**: Domain-driven design building block
- **Repository Pattern**: Data access abstraction
- **Command Pattern**: Encapsulate requests as objects
- **Observer Pattern**: Event handling and notifications
- **Factory Pattern**: Aggregate creation from events

This implementation provides a solid foundation for building event-sourced applications with proper separation of concerns and extensibility.
