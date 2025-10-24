"""
Simplified Event Sourcing DAG for Local Testing
"""
from datetime import datetime, timedelta
import logging
import json

# Import our event sourcing application
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from clean_arch.src.application.user_service import UserService
from clean_arch.src.infrastructure.adapters.memory import (
    InMemoryEventStore,
    InMemoryJsonFileHandler,
    InMemoryStorage
)


class EventSourcingPipeline:
    """Simplified pipeline that can run without Airflow for testing."""
    
    def __init__(self):
        self.event_store = InMemoryEventStore()
        self.config_handler = InMemoryJsonFileHandler()
        self.user_storage = InMemoryStorage()
        self.user_service = UserService(self.event_store)
        
    def run_pipeline(self):
        """Execute the complete pipeline."""
        print("🚀 Starting Event Sourcing Pipeline")
        
        try:
            # Step 1: Load Configuration
            config = self.load_configuration()
            print(f"✅ Configuration loaded: {len(config)} sections")
            
            # Step 2: Extract Data
            user_count = self.extract_user_data()
            print(f"✅ Extracted {user_count} users")
            
            # Step 3: Validate Data
            validation_result = self.validate_user_data()
            print(f"✅ Validation: {validation_result['valid']} valid, {validation_result['invalid']} invalid")
            
            # Step 4: Register Users
            registration_result = self.register_users()
            print(f"✅ Registration: {registration_result['successful']}/{registration_result['total']} successful")
            
            # Step 5: Process Events
            event_stats = self.process_user_events()
            print(f"✅ Processed {event_stats['total_events']} events")
            
            # Step 6: Update Profiles
            update_result = self.update_user_profiles()
            print(f"✅ Updated {update_result['updated']} user profiles")
            
            # Step 7: Generate Reports
            report = self.generate_reports()
            print(f"✅ Generated reports")
            
            # Step 8: Cleanup
            cleanup_result = self.cleanup_temp_data()
            print(f"✅ Cleaned up {cleanup_result['cleaned_files']} temporary files")
            
            print("🎉 Pipeline completed successfully!")
            return report
            
        except Exception as e:
            print(f"❌ Pipeline failed: {str(e)}")
            import traceback
            traceback.print_exc()
            return None
    
    def load_configuration(self):
        """Load application configuration."""
        config = {
            "pipeline": {
                "batch_size": 100,
                "max_retries": 3,
                "timeout": 300
            },
            "user_settings": {
                "default_active": True,
                "email_verification_required": False,
                "welcome_email": True
            },
            "data_sources": {
                "user_csv": "/data/users.csv",
                "external_api": "https://api.example.com/users"
            }
        }
        
        self.config_handler.write("/config/pipeline.json", config)
        return config
    
    def extract_user_data(self):
        """Extract user data from various sources."""
        users_data = [
            {"email": "alice.smith@company.com", "username": "alice_smith", "source": "csv"},
            {"email": "bob.jones@company.com", "username": "bob_jones", "source": "csv"},
            {"email": "charlie.brown@company.com", "username": "charlie_brown", "source": "api"},
            {"email": "diana.prince@company.com", "username": "diana_prince", "source": "api"},
            {"email": "edward.norton@company.com", "username": "edward_norton", "source": "manual"},
            {"email": "fiona.apple@company.com", "username": "fiona_apple", "source": "csv"},
            {"email": "george.lucas@company.com", "username": "george_lucas", "source": "api"},
        ]
        
        self.config_handler.write("/data/extracted_users.json", {"users": users_data})
        return len(users_data)
    
    def validate_user_data(self):
        """Validate extracted user data."""
        data = self.config_handler.read("/data/extracted_users.json")
        users = data["users"]
        
        valid_users = []
        invalid_users = []
        
        for user in users:
            if not user.get("email") or "@" not in user["email"]:
                invalid_users.append({"user": user, "reason": "Invalid email"})
                continue
                
            if not user.get("username") or len(user["username"]) < 3:
                invalid_users.append({"user": user, "reason": "Invalid username"})
                continue
                
            valid_users.append(user)
        
        self.config_handler.write("/data/valid_users.json", {"users": valid_users})
        self.config_handler.write("/data/invalid_users.json", {"users": invalid_users})
        
        return {"valid": len(valid_users), "invalid": len(invalid_users)}
    
    def register_users(self):
        """Register valid users using event sourcing."""
        data = self.config_handler.read("/data/valid_users.json")
        users = data["users"]
        
        registration_results = []
        
        for user in users:
            try:
                result = self.user_service.register_user(
                    email=user["email"],
                    username=user["username"]
                )
                
                if result.success and result.data:
                    user_id = result.data["user_id"]
                    
                    user_metadata = {
                        "id": user_id,
                        "source": user.get("source", "unknown"),
                        "registration_date": datetime.now().isoformat(),
                        "status": "active",
                        "profile_complete": False
                    }
                    self.user_storage.save(user_metadata)
                    
                    registration_results.append({
                        "user_id": user_id,
                        "email": user["email"],
                        "status": "success"
                    })
                else:
                    registration_results.append({
                        "email": user["email"],
                        "status": "failed",
                        "reason": result.message
                    })
                    
            except Exception as e:
                registration_results.append({
                    "email": user["email"],
                    "status": "error",
                    "reason": str(e)
                })
        
        self.config_handler.write("/data/registration_results.json", {"results": registration_results})
        
        successful = len([r for r in registration_results if r["status"] == "success"])
        return {"total": len(users), "successful": successful}
    
    def process_user_events(self):
        """Process and analyze user events."""
        all_events = self.event_store.get_all_events()
        
        event_stats = {
            "total_aggregates": len(all_events),
            "total_events": sum(len(events) for events in all_events.values()),
            "event_types": {},
            "users_by_source": {}
        }
        
        for aggregate_id, events in all_events.items():
            for event in events:
                event_type = event.__class__.__name__
                event_stats["event_types"][event_type] = event_stats["event_types"].get(event_type, 0) + 1
            
            if self.user_storage.exists(aggregate_id):
                user_meta = self.user_storage.load(aggregate_id)
                source = user_meta.get("source", "unknown")
                event_stats["users_by_source"][source] = event_stats["users_by_source"].get(source, 0) + 1
        
        self.config_handler.write("/data/event_analysis.json", event_stats)
        return event_stats
    
    def update_user_profiles(self):
        """Update user profiles with additional information."""
        all_user_ids = self.user_storage.list_ids()
        updated_count = 0
        
        for user_id in all_user_ids:
            try:
                user_result = self.user_service.get_user(user_id)
                
                if user_result.success and user_result.data:
                    user_data = user_result.data
                    email = user_data.get("email", "")
                    
                    if "@company.com" in email:
                        new_email = email.replace("@company.com", "@newcompany.com")
                        
                        update_result = self.user_service.update_user_email(user_id, new_email)
                        if update_result.success:
                            updated_count += 1
                
            except Exception as e:
                print(f"Error updating user {user_id}: {str(e)}")
        
        return {"updated": updated_count}
    
    def generate_reports(self):
        """Generate final reports and metrics."""
        config = self.config_handler.read("/config/pipeline.json")
        registration_results = self.config_handler.read("/data/registration_results.json")
        event_analysis = self.config_handler.read("/data/event_analysis.json")
        
        report = {
            "pipeline_execution": {
                "timestamp": datetime.now().isoformat(),
                "execution_type": "local_test"
            },
            "user_registration": {
                "total_users": len(registration_results["results"]),
                "successful_registrations": len([r for r in registration_results["results"] if r["status"] == "success"]),
                "failed_registrations": len([r for r in registration_results["results"] if r["status"] != "success"])
            },
            "event_sourcing": event_analysis,
            "storage_metrics": {
                "total_users_in_storage": self.user_storage.count(),
                "configuration_files": len(self.config_handler.list_files()),
                "event_aggregates": len(self.event_store.get_all_events())
            }
        }
        
        self.config_handler.write("/reports/pipeline_report.json", report)
        return report
    
    def cleanup_temp_data(self):
        """Clean up temporary data."""
        temp_files = [
            "/data/extracted_users.json",
            "/data/valid_users.json",
            "/data/invalid_users.json",
            "/data/registration_results.json",
            "/data/event_analysis.json"
        ]
        
        cleaned_count = 0
        for file_path in temp_files:
            if self.config_handler.exists(file_path):
                self.config_handler.delete(file_path)
                cleaned_count += 1
        
        # Archive events
        archived_events = self.event_store.get_all_events()
        archive_filename = f"/archive/events_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        
        serializable_events = {}
        for aggregate_id, events in archived_events.items():
            serializable_events[aggregate_id] = [event.to_dict() for event in events]
        
        self.config_handler.write(archive_filename, serializable_events)
        
        return {"cleaned_files": cleaned_count, "archived_events": len(archived_events)}
    
    def get_pipeline_summary(self):
        """Get a summary of the pipeline state."""
        return {
            "event_store_aggregates": len(self.event_store.get_all_events()),
            "total_events": sum(len(events) for events in self.event_store.get_all_events().values()),
            "users_in_storage": self.user_storage.count(),
            "files_stored": len(self.config_handler.list_files())
        }


def main():
    """Run the pipeline locally for testing."""
    pipeline = EventSourcingPipeline()
    
    print("=" * 60)
    print("Event Sourcing Pipeline - Local Test")
    print("=" * 60)
    
    # Run the pipeline
    report = pipeline.run_pipeline()
    
    if report:
        print("\n" + "=" * 60)
        print("PIPELINE SUMMARY")
        print("=" * 60)
        print(f"Total users processed: {report['user_registration']['total_users']}")
        print(f"Successful registrations: {report['user_registration']['successful_registrations']}")
        print(f"Total events generated: {report['event_sourcing']['total_events']}")
        print(f"Event types: {list(report['event_sourcing']['event_types'].keys())}")
        print(f"Users by source: {report['event_sourcing']['users_by_source']}")
        print(f"Files in storage: {report['storage_metrics']['configuration_files']}")
        
        # Show detailed event analysis
        print("\n--- Event Type Breakdown ---")
        for event_type, count in report['event_sourcing']['event_types'].items():
            print(f"  {event_type}: {count}")
        
        # Show current pipeline state
        summary = pipeline.get_pipeline_summary()
        print(f"\n--- Current State ---")
        print(f"  Active aggregates: {summary['event_store_aggregates']}")
        print(f"  Total events: {summary['total_events']}")
        print(f"  Users in storage: {summary['users_in_storage']}")
        print(f"  Configuration files: {summary['files_stored']}")


if __name__ == "__main__":
    main()
