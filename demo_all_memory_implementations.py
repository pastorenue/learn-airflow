#!/usr/bin/env python3
"""
Comprehensive demonstration of all in-memory implementations.
"""

from clean_arch.src.application.user_service import UserService
from clean_arch.src.infrastructure.adapters.memory import (
    InMemoryEventStore,
    InMemoryFileHandler,
    InMemoryJsonFileHandler,
    InMemoryStorage,
    InMemoryReadWriteStorage
)


def demo_event_sourcing():
    """Demonstrate event sourcing with in-memory event store."""
    print("=== Event Sourcing Demo ===")
    
    event_store = InMemoryEventStore()
    user_service = UserService(event_store)
    
    # Register a user
    result = user_service.register_user("demo@example.com", "demouser")
    print(f"User registered: {result.success}")
    
    if result.success and result.data:
        user_id = result.data["user_id"]
        
        # Update email
        user_service.update_user_email(user_id, "updated@example.com")
        
        # Get user details
        user_result = user_service.get_user(user_id)
        if user_result.success:
            print(f"User email: {user_result.data['email']}")
        
        # Show event history
        history = user_service.get_user_event_history(user_id)
        if history.success and history.data:
            print(f"Event count: {len(history.data['events'])}")
    
    print("✓ Event sourcing demo completed\n")


def demo_file_handling():
    """Demonstrate file handling with in-memory implementations."""
    print("=== File Handling Demo ===")
    
    # String file handler
    file_handler = InMemoryFileHandler()
    
    # Store some configuration
    config_content = """
    [database]
    host=localhost
    port=5432
    
    [api]
    host=0.0.0.0
    port=8000
    """
    
    file_handler.write("/config/app.conf", config_content)
    print(f"Stored config file: {file_handler.exists('/config/app.conf')}")
    
    # Read it back
    stored_config = file_handler.read("/config/app.conf")
    print(f"Config contains database section: {'[database]' in stored_config}")
    
    # JSON file handler
    json_handler = InMemoryJsonFileHandler()
    
    # Store user settings
    user_settings = {
        "theme": "dark",
        "language": "en",
        "notifications": {
            "email": True,
            "push": False
        },
        "features": ["feature_a", "feature_b"]
    }
    
    json_handler.write("/users/settings.json", user_settings)
    
    # Read and verify
    loaded_settings = json_handler.read("/users/settings.json")
    print(f"User theme: {loaded_settings['theme']}")
    print(f"Email notifications: {loaded_settings['notifications']['email']}")
    
    # List all files
    file_handler.write("/logs/app.log", "Application started")
    file_handler.write("/logs/error.log", "No errors")
    
    all_files = file_handler.list_files()
    print(f"Total files stored: {len(all_files)}")
    
    print("✓ File handling demo completed\n")


def demo_storage():
    """Demonstrate storage with in-memory implementations."""
    print("=== Storage Demo ===")
    
    storage = InMemoryStorage()
    
    # Store user profiles
    users = [
        {"id": "u1", "name": "Alice", "role": "admin", "active": True},
        {"id": "u2", "name": "Bob", "role": "user", "active": True},
        {"id": "u3", "name": "Charlie", "role": "user", "active": False}
    ]
    
    for user in users:
        storage.save(user)
    
    print(f"Stored {storage.count()} users")
    
    # Retrieve and display
    alice = storage.load("u1")
    print(f"Alice's role: {alice['role']}")
    
    # List all users
    all_user_ids = storage.list_ids()
    print(f"User IDs: {all_user_ids}")
    
    # Store additional data with custom ID
    storage.save_with_id("settings", {
        "app_name": "Event Sourcing Demo",
        "version": "1.0.0",
        "debug": True
    })
    
    app_settings = storage.load("settings")
    print(f"App name: {app_settings['app_name']}")
    
    print("✓ Storage demo completed\n")


def demo_read_write_storage():
    """Demonstrate read-write storage capabilities."""
    print("=== Read-Write Storage Demo ===")
    
    rw_storage = InMemoryReadWriteStorage()
    
    # Create a document
    document = {
        "id": "doc1",
        "title": "Event Sourcing Guide",
        "content": "This is a guide to event sourcing...",
        "tags": ["architecture", "patterns"],
        "status": "draft",
        "author": "Developer"
    }
    
    rw_storage.save(document)
    print(f"Document saved: {rw_storage.exists('doc1')}")
    
    # Update the document
    rw_storage.update("doc1", {
        "status": "published",
        "published_date": "2025-08-06"
    })
    
    # Read updated document
    updated_doc = rw_storage.load("doc1")
    if updated_doc:
        print(f"Document status: {updated_doc['status']}")
        print(f"Published date: {updated_doc.get('published_date', 'Not set')}")
    
    # Search functionality
    rw_storage.save({"id": "doc2", "title": "CQRS Patterns", "status": "draft"})
    rw_storage.save({"id": "doc3", "title": "Clean Architecture", "status": "published"})
    
    # Find all published documents
    published_docs = rw_storage.search("status", "published")
    print(f"Published documents: {len(published_docs)}")
    
    # List all document identifiers
    all_doc_ids = rw_storage.list_identifiers()
    print(f"All document IDs: {all_doc_ids}")
    
    print("✓ Read-write storage demo completed\n")


def demo_integrated_application():
    """Demonstrate an integrated application using multiple storage types."""
    print("=== Integrated Application Demo ===")
    
    # Initialize all storage components
    event_store = InMemoryEventStore()
    config_files = InMemoryJsonFileHandler()
    user_storage = InMemoryStorage()
    session_storage = InMemoryReadWriteStorage()
    
    # 1. Load application configuration
    app_config = {
        "database": {"host": "localhost", "port": 5432},
        "cache": {"ttl": 3600, "max_size": 1000},
        "features": {"user_registration": True, "email_verification": False}
    }
    config_files.write("/config/app.json", app_config)
    print("✓ Application configuration loaded")
    
    # 2. Create user service with event sourcing
    user_service = UserService(event_store)
    
    # 3. Register some users
    users_to_register = [
        ("alice@example.com", "alice"),
        ("bob@example.com", "bob"),
        ("charlie@example.com", "charlie")
    ]
    
    user_ids = []
    for email, username in users_to_register:
        result = user_service.register_user(email, username)
        if result.success and result.data:
            user_ids.append(result.data["user_id"])
    
    print(f"✓ Registered {len(user_ids)} users")
    
    # 4. Store user profiles in separate storage
    for i, user_id in enumerate(user_ids):
        profile = {
            "id": user_id,
            "preferences": {"theme": "light", "language": "en"},
            "last_login": None,
            "login_count": 0
        }
        user_storage.save(profile)
    
    print("✓ User profiles created")
    
    # 5. Simulate user sessions
    for i, user_id in enumerate(user_ids[:2]):  # Only first 2 users
        session = {
            "id": f"session_{i+1}",
            "user_id": user_id,
            "login_time": "2025-08-06T10:00:00Z",
            "active": True,
            "ip_address": f"192.168.1.{100+i}"
        }
        session_storage.save(session)
    
    print("✓ User sessions created")
    
    # 6. Demonstrate cross-storage queries
    
    # Get configuration
    loaded_config = config_files.read("/config/app.json")
    if loaded_config and loaded_config["features"]["user_registration"]:
        print("✓ User registration is enabled")
    
    # Get user count from event store
    all_events = event_store.get_events_by_type("UserRegisteredEvent")
    print(f"✓ Total users registered: {len(all_events)}")
    
    # Get active sessions
    active_sessions = session_storage.search("active", True)
    print(f"✓ Active sessions: {len(active_sessions)}")
    
    # Update user profile based on session activity
    for session_id, session_data in active_sessions.items():
        user_id = session_data["user_id"]
        if user_storage.exists(user_id):
            profile = user_storage.load(user_id)
            profile["login_count"] += 1
            profile["last_login"] = session_data["login_time"]
            user_storage.save_with_id(user_id, profile)
    
    print("✓ User profiles updated with session data")
    
    # 7. Generate summary report
    print("\n--- Application Summary ---")
    print(f"Total users: {user_storage.count()}")
    print(f"Active sessions: {len(active_sessions)}")
    print(f"Configuration files: {len(config_files.list_files())}")
    print(f"Total events: {len([e for events in event_store.get_all_events().values() for e in events])}")
    
    print("✓ Integrated application demo completed\n")


def main():
    """Run all demonstrations."""
    print("🚀 Comprehensive In-Memory Implementations Demo\n")
    
    try:
        demo_event_sourcing()
        demo_file_handling()
        demo_storage()
        demo_read_write_storage()
        demo_integrated_application()
        
        print("🎉 All demonstrations completed successfully!")
        
    except Exception as e:
        print(f"❌ Demo failed: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()
