#!/usr/bin/env python3
"""
Simple tests for the Event Sourcing application.
"""

from clean_arch.src.application.user_service import UserService
from clean_arch.src.infrastructure.adapters.memory.in_memory_event_store import InMemoryEventStore
from clean_arch.src.domain.aggregates import User
from clean_arch.src.domain.events import UserRegisteredEvent, UserEmailUpdatedEvent


def test_event_sourcing_reconstruction():
    """Test that aggregates can be properly reconstructed from events."""
    print("Testing event sourcing reconstruction...")
    
    event_store = InMemoryEventStore()
    user_service = UserService(event_store)
    
    # Register a user and perform some operations
    result = user_service.register_user("test@example.com", "testuser")
    assert result.success and result.data
    user_id = result.data["user_id"]
    
    user_service.update_user_email(user_id, "updated@example.com")
    user_service.update_user_email(user_id, "final@example.com")
    
    # Get events and reconstruct user manually
    events = event_store.get_events(user_id)
    reconstructed_user = User.from_events(events)
    
    # Verify the reconstructed user has the correct state
    assert reconstructed_user.email == "final@example.com"
    assert reconstructed_user.username == "testuser"
    assert reconstructed_user.is_active == True
    assert reconstructed_user.version == 3
    
    print("✓ Event sourcing reconstruction test passed!")


def test_business_rules():
    """Test that business rules are properly enforced."""
    print("Testing business rules...")
    
    event_store = InMemoryEventStore()
    user_service = UserService(event_store)
    
    # Register and deactivate a user
    result = user_service.register_user("business@example.com", "businessuser")
    assert result.success and result.data
    user_id = result.data["user_id"]
    
    user_service.deactivate_user(user_id, "Test deactivation")
    
    # Try to update email of deactivated user
    update_result = user_service.update_user_email(user_id, "newemail@example.com")
    
    # This should fail due to business rule
    assert not update_result.success
    assert "Cannot update email for inactive user" in update_result.message
    
    print("✓ Business rules test passed!")


def test_event_versioning():
    """Test that event versioning works correctly."""
    print("Testing event versioning...")
    
    event_store = InMemoryEventStore()
    user_service = UserService(event_store)
    
    # Register a user
    result = user_service.register_user("version@example.com", "versionuser")
    assert result.success and result.data
    user_id = result.data["user_id"]
    
    # Perform multiple operations
    user_service.update_user_email(user_id, "v1@example.com")
    user_service.update_user_email(user_id, "v2@example.com")
    user_service.deactivate_user(user_id, "Testing")
    
    # Check event versions
    events = event_store.get_events(user_id)
    expected_versions = [1, 2, 3, 4]
    
    for i, event in enumerate(events):
        assert event.version == expected_versions[i], f"Expected version {expected_versions[i]}, got {event.version}"
    
    print("✓ Event versioning test passed!")


def test_idempotency():
    """Test idempotent operations."""
    print("Testing idempotency...")
    
    event_store = InMemoryEventStore()
    user_service = UserService(event_store)
    
    # Register a user
    result = user_service.register_user("idempotent@example.com", "idempotentuser")
    assert result.success and result.data
    user_id = result.data["user_id"]
    
    # Update to same email should not create new event
    current_user = user_service.get_user(user_id)
    current_email = current_user.data["email"]
    current_version = current_user.data["version"]
    
    user_service.update_user_email(user_id, current_email)
    
    # Check that no new event was created
    updated_user = user_service.get_user(user_id)
    assert updated_user.data["version"] == current_version
    
    # Deactivate twice should not create duplicate events
    user_service.deactivate_user(user_id, "First deactivation")
    version_after_first = user_service.get_user(user_id).data["version"]
    
    user_service.deactivate_user(user_id, "Second deactivation")
    version_after_second = user_service.get_user(user_id).data["version"]
    
    assert version_after_first == version_after_second
    
    print("✓ Idempotency test passed!")


def main():
    """Run all tests."""
    print("=== Event Sourcing Tests ===\n")
    
    try:
        test_event_sourcing_reconstruction()
        test_business_rules()
        test_event_versioning()
        test_idempotency()
        
        print("\n🎉 All tests passed!")
        
    except AssertionError as e:
        print(f"\n❌ Test failed: {e}")
    except Exception as e:
        print(f"\n💥 Unexpected error: {e}")


if __name__ == "__main__":
    main()
