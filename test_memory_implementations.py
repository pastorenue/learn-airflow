#!/usr/bin/env python3
"""
Test all in-memory implementations of the application ports.
"""

from clean_arch.src.infrastructure.adapters.memory import (
    InMemoryEventStore,
    InMemoryFileHandler,
    InMemoryJsonFileHandler,
    InMemoryStorage,
    InMemoryGenericStorage,
    InMemoryReadableStorage,
    InMemoryWritableStorage,
    InMemoryReadWriteStorage
)
from clean_arch.src.domain.events import UserRegisteredEvent, UserEmailUpdatedEvent


def test_event_store():
    """Test the in-memory event store implementation."""
    print("Testing InMemoryEventStore...")
    
    event_store = InMemoryEventStore()
    
    # Create test events
    user_id = "test-user-123"
    event1 = UserRegisteredEvent(user_id, 1, "test@example.com", "testuser")
    event2 = UserEmailUpdatedEvent(user_id, 2, "updated@example.com", "test@example.com")
    
    # Test saving events
    event_store.save_event(event1)
    event_store.save_event(event2)
    
    # Test retrieving events
    events = event_store.get_events(user_id)
    assert len(events) == 2
    assert events[0].version == 1
    assert events[1].version == 2
    
    # Test events after version
    recent_events = event_store.get_events_after_version(user_id, 1)
    assert len(recent_events) == 1
    assert recent_events[0].version == 2
    
    # Test events by type
    registration_events = event_store.get_events_by_type("UserRegisteredEvent")
    assert len(registration_events) == 1
    
    print("✓ InMemoryEventStore tests passed!")


def test_file_handler():
    """Test the in-memory file handler implementations."""
    print("Testing InMemoryFileHandler...")
    
    # Test string file handler
    file_handler = InMemoryFileHandler()
    
    # Test writing and reading
    file_handler.write("/test/file.txt", "Hello, World!")
    content = file_handler.read("/test/file.txt")
    assert content == "Hello, World!"
    
    # Test file existence
    assert file_handler.exists("/test/file.txt")
    assert not file_handler.exists("/nonexistent.txt")
    
    # Test listing files
    file_handler.write("/another/file.txt", "Another file")
    files = file_handler.list_files()
    assert len(files) == 2
    assert "/test/file.txt" in files
    assert "/another/file.txt" in files
    
    # Test deletion
    file_handler.delete("/test/file.txt")
    assert not file_handler.exists("/test/file.txt")
    
    print("✓ InMemoryFileHandler tests passed!")
    
    # Test JSON file handler
    print("Testing InMemoryJsonFileHandler...")
    
    json_handler = InMemoryJsonFileHandler()
    
    test_data = {"name": "John", "age": 30, "active": True}
    json_handler.write("/config.json", test_data)
    
    loaded_data = json_handler.read("/config.json")
    assert loaded_data == test_data
    assert loaded_data["name"] == "John"
    
    print("✓ InMemoryJsonFileHandler tests passed!")


def test_storage():
    """Test the in-memory storage implementations."""
    print("Testing InMemoryStorage...")
    
    storage = InMemoryStorage()
    
    # Test saving and loading
    test_data = {"id": "user1", "name": "Alice", "email": "alice@example.com"}
    storage.save(test_data)
    
    loaded_data = storage.load("user1")
    assert loaded_data == test_data
    
    # Test save with ID
    storage.save_with_id("user2", {"name": "Bob", "email": "bob@example.com"})
    bob_data = storage.load("user2")
    assert bob_data["name"] == "Bob"
    
    # Test optional loading
    optional_data = storage.load_optional("nonexistent")
    assert optional_data is None
    
    # Test existence check
    assert storage.exists("user1")
    assert not storage.exists("user3")
    
    # Test listing
    all_ids = storage.list_ids()
    assert len(all_ids) == 2
    assert "user1" in all_ids
    assert "user2" in all_ids
    
    # Test count
    assert storage.count() == 2
    
    # Test deletion
    storage.delete("user1")
    assert not storage.exists("user1")
    assert storage.count() == 1
    
    print("✓ InMemoryStorage tests passed!")
    
    # Test generic storage
    print("Testing InMemoryGenericStorage...")
    
    generic_storage = InMemoryGenericStorage()
    
    # Test with different data types
    class TestObject:
        def __init__(self, id, value):
            self.id = id
            self.value = value
    
    obj = TestObject("obj1", "test value")
    generic_storage.save(obj)
    
    retrieved_obj = generic_storage.load("obj1")
    assert retrieved_obj.value == "test value"
    
    print("✓ InMemoryGenericStorage tests passed!")


def test_interfaces():
    """Test the in-memory interface implementations."""
    print("Testing InMemoryReadableStorage...")
    
    readable = InMemoryReadableStorage()
    readable._set_data("item1", {"name": "Item 1", "value": 100})
    readable._set_data("item2", {"name": "Item 2", "value": 200})
    
    # Test loading
    item1 = readable.load("item1")
    assert item1 is not None
    assert item1["name"] == "Item 1"
    
    # Test search
    results = readable.search("value", 100)
    assert len(results) == 1
    assert "item1" in results
    
    # Test listing identifiers
    identifiers = readable.list_identifiers()
    assert len(identifiers) == 2
    
    print("✓ InMemoryReadableStorage tests passed!")
    
    print("Testing InMemoryWritableStorage...")
    
    writable = InMemoryWritableStorage()
    
    # Test saving
    writable.save({"id": "test1", "data": "value1"})
    writable.save_with_id("test2", {"data": "value2"})
    
    # Test updating
    writable.update("test1", {"data": "updated_value1", "new_field": "new"})
    
    # Access readable storage to verify
    readable_ref = writable.get_readable()
    updated_item = readable_ref.load("test1")
    assert updated_item is not None
    assert updated_item["data"] == "updated_value1"
    assert updated_item["new_field"] == "new"
    
    print("✓ InMemoryWritableStorage tests passed!")
    
    print("Testing InMemoryReadWriteStorage...")
    
    rw_storage = InMemoryReadWriteStorage()
    
    # Test combined functionality
    rw_storage.save({"id": "combined1", "type": "test"})
    
    # Read back the data
    data = rw_storage.load("combined1")
    assert data is not None
    assert data["type"] == "test"
    
    # Update the data
    rw_storage.update("combined1", {"type": "updated_test"})
    
    # Verify update
    updated_data = rw_storage.load("combined1")
    assert updated_data is not None
    assert updated_data["type"] == "updated_test"
    
    print("✓ InMemoryReadWriteStorage tests passed!")


def test_error_handling():
    """Test error handling in all implementations."""
    print("Testing error handling...")
    
    # Test file handler errors
    file_handler = InMemoryFileHandler()
    try:
        file_handler.read("/nonexistent.txt")
        assert False, "Should have raised FileNotFoundError"
    except FileNotFoundError:
        pass
    
    try:
        file_handler.delete("/nonexistent.txt")
        assert False, "Should have raised FileNotFoundError"
    except FileNotFoundError:
        pass
    
    # Test storage errors
    storage = InMemoryStorage()
    try:
        storage.load("nonexistent")
        assert False, "Should have raised KeyError"
    except KeyError:
        pass
    
    try:
        storage.delete("nonexistent")
        assert False, "Should have raised KeyError"
    except KeyError:
        pass
    
    try:
        storage.save({"name": "No ID"})  # Missing 'id' field
        assert False, "Should have raised ValueError"
    except ValueError:
        pass
    
    print("✓ Error handling tests passed!")


def main():
    """Run all tests for in-memory implementations."""
    print("=== Testing In-Memory Implementations ===\n")
    
    try:
        test_event_store()
        print()
        test_file_handler()
        print()
        test_storage()
        print()
        test_interfaces()
        print()
        test_error_handling()
        print()
        
        print("🎉 All in-memory implementation tests passed!")
        
    except AssertionError as e:
        print(f"\n❌ Test failed: {e}")
    except Exception as e:
        print(f"\n💥 Unexpected error: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()
