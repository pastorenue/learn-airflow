#!/usr/bin/env python3
"""
Demonstration of the Event Sourcing application with CQRS pattern.
"""

from clean_arch.src.application.user_service import UserService
from clean_arch.src.infrastructure.adapters.memory import InMemoryEventStore


def main():
    """Demonstrate the event sourcing application."""
    print("=== Event Sourcing Application with CQRS Demo ===\n")
    
    # Initialize the event store and user service
    event_store = InMemoryEventStore()
    user_service = UserService(event_store)
    
    print("1. Registering a new user...")
    result = user_service.register_user(
        email="john.doe@example.com",
        username="johndoe"
    )
    print(f"Result: {result}")
    
    if result.success and result.data:
        user_id = result.data["user_id"]
        print(f"User registered with ID: {user_id}\n")
        
        print("2. Getting user details...")
        user_result = user_service.get_user(user_id)
        print(f"User details: {user_result}")
        print()
        
        print("3. Updating user email...")
        update_result = user_service.update_user_email(
            user_id=user_id,
            new_email="john.updated@example.com"
        )
        print(f"Update result: {update_result}")
        print()
        
        print("4. Getting updated user details...")
        updated_user_result = user_service.get_user(user_id)
        print(f"Updated user details: {updated_user_result}")
        print()
        
        print("5. Getting user event history...")
        history_result = user_service.get_user_event_history(user_id)
        print(f"Event history: {history_result}")
        print()
        
        print("6. Deactivating user...")
        deactivate_result = user_service.deactivate_user(
            user_id=user_id,
            reason="Account closure requested"
        )
        print(f"Deactivate result: {deactivate_result}")
        print()
        
        print("7. Getting final user state...")
        final_user_result = user_service.get_user(user_id)
        print(f"Final user state: {final_user_result}")
        print()
        
        print("8. Getting complete event history...")
        final_history_result = user_service.get_user_event_history(user_id)
        print(f"Complete event history:")
        if final_history_result.success and final_history_result.data:
            for i, event in enumerate(final_history_result.data["events"], 1):
                print(f"  Event {i}: {event['event_type']} (v{event['version']}) at {event['timestamp']}")
        print()
    
    print("=== Demo completed ===")


if __name__ == "__main__":
    main()
