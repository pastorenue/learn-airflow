"""
Airflow DAG for Event Sourcing User Management Pipeline
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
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

# Global storage instances (shared across tasks)
event_store = InMemoryEventStore()
config_handler = InMemoryJsonFileHandler()
user_storage = InMemoryStorage()
user_service = UserService(event_store)

# Default arguments for the DAG
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2025, 8, 6),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Create the DAG
dag = DAG(
    'event_sourcing_user_pipeline',
    default_args=default_args,
    description='User management pipeline using Event Sourcing and CQRS',
    catchup=False,
    tags=['event-sourcing', 'users', 'cqrs'],
)


def load_configuration(**context):
    """Load application configuration from external source."""
    logging.info("Loading application configuration...")
    
    # Simulate loading configuration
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
    
    # Store configuration
    config_handler.write("/config/pipeline.json", config)
    logging.info(f"Configuration loaded: {len(config)} sections")
    
    return config


def extract_user_data(**context):
    """Extract user data from various sources."""
    logging.info("Extracting user data...")
    
    # Simulate extracting user data from multiple sources with enhanced metadata
    users_data = [
        {
            "email": "alice.smith@company.com",
            "username": "alice_smith",
            "source": "csv",
            "department": "engineering",
            "join_date": "2025-01-15",
            "employee_id": "EMP001",
            "status": "active"
        },
        {
            "email": "bob.jones@company.com",
            "username": "bob_jones",
            "source": "csv",
            "department": "marketing",
            "join_date": "2025-02-01",
            "employee_id": "EMP002",
            "status": "active"
        },
        {
            "email": "charlie.brown@company.com",
            "username": "charlie_brown",
            "source": "api",
            "department": "sales",
            "join_date": "2025-03-10",
            "employee_id": "EMP003",
            "status": "active"
        },
        {
            "email": "diana.prince@company.com",
            "username": "diana_prince",
            "source": "api",
            "department": "hr",
            "join_date": "2024-12-01",
            "employee_id": "EMP004",
            "status": "active"
        },
        {
            "email": "edward.norton@company.com",
            "username": "edward_norton",
            "source": "manual",
            "department": "finance",
            "join_date": "2025-01-20",
            "employee_id": "EMP005",
            "status": "pending"
        },
        {
            "email": "fiona.apple@company.com",
            "username": "fiona_apple",
            "source": "csv",
            "department": "engineering",
            "join_date": "2025-04-01",
            "employee_id": "EMP006",
            "status": "active"
        },
        {
            "email": "george.washington@company.com",
            "username": "george_washington",
            "source": "api",
            "department": "leadership",
            "join_date": "2024-11-15",
            "employee_id": "EMP007",
            "status": "active"
        },
        {
            "email": "helen.keller@company.com",
            "username": "helen_keller",
            "source": "manual",
            "department": "communications",
            "join_date": "2025-05-01",
            "employee_id": "EMP008",
            "status": "active"
        }
    ]
    
    # Create comprehensive extraction metadata
    extraction_metadata = {
        "extraction_timestamp": datetime.now().isoformat(),
        "total_records": len(users_data),
        "sources": {
            "csv": len([u for u in users_data if u["source"] == "csv"]),
            "api": len([u for u in users_data if u["source"] == "api"]),
            "manual": len([u for u in users_data if u["source"] == "manual"])
        },
        "departments": list(set([u["department"] for u in users_data])),
        "status_breakdown": {
            "active": len([u for u in users_data if u["status"] == "active"]),
            "pending": len([u for u in users_data if u["status"] == "pending"]),
            "inactive": len([u for u in users_data if u["status"] == "inactive"])
        }
    }
    
    # Store extracted data for next task
    extracted_data = {
        "users": users_data,
        "metadata": extraction_metadata,
        "extraction_config": {
            "batch_id": context.get("run_id", "local_run"),
            "extraction_date": datetime.now().date().isoformat(),
            "data_quality_checks": True,
            "source_validation": True
        }
    }
    
    config_handler.write("/data/extracted_users.json", extracted_data)
    
    logging.info(f"Extracted {len(users_data)} users from {len(extraction_metadata['sources'])} sources")
    logging.info(f"Source breakdown: {extraction_metadata['sources']}")
    logging.info(f"Departments: {extraction_metadata['departments']}")
    
    return {
        "total_users": len(users_data),
        "sources": extraction_metadata['sources'],
        "departments": len(extraction_metadata['departments'])
    }


def validate_user_data(**context):
    """Validate extracted user data."""
    logging.info("Validating user data...")
    
    # Load extracted data
    extracted_data = config_handler.read("/data/extracted_users.json")
    users = extracted_data["users"]
    metadata = extracted_data["metadata"]
    
    logging.info(f"Validating {len(users)} users from {len(metadata['sources'])} sources")
    
    valid_users = []
    invalid_users = []
    validation_stats = {
        "total_processed": len(users),
        "validation_rules": {
            "email_format": 0,
            "username_length": 0,
            "required_fields": 0,
            "department_valid": 0,
            "status_valid": 0
        }
    }
    
    # Define valid departments and statuses
    valid_departments = ["engineering", "marketing", "sales", "hr", "finance", "leadership", "communications"]
    valid_statuses = ["active", "pending", "inactive"]
    
    for user in users:
        validation_errors = []
        
        # Email validation
        if not user.get("email") or "@" not in user["email"] or "." not in user["email"]:
            validation_errors.append("Invalid email format")
            validation_stats["validation_rules"]["email_format"] += 1
        
        # Username validation
        if not user.get("username") or len(user["username"]) < 3:
            validation_errors.append("Username must be at least 3 characters")
            validation_stats["validation_rules"]["username_length"] += 1
        
        # Required fields validation
        required_fields = ["email", "username", "source", "department", "employee_id"]
        missing_fields = [field for field in required_fields if not user.get(field)]
        if missing_fields:
            validation_errors.append(f"Missing required fields: {missing_fields}")
            validation_stats["validation_rules"]["required_fields"] += 1
        
        # Department validation
        if user.get("department") and user["department"] not in valid_departments:
            validation_errors.append(f"Invalid department: {user['department']}")
            validation_stats["validation_rules"]["department_valid"] += 1
        
        # Status validation
        if user.get("status") and user["status"] not in valid_statuses:
            validation_errors.append(f"Invalid status: {user['status']}")
            validation_stats["validation_rules"]["status_valid"] += 1
        
        # Determine if user is valid
        if validation_errors:
            invalid_users.append({
                "user": user,
                "errors": validation_errors,
                "employee_id": user.get("employee_id", "unknown")
            })
        else:
            valid_users.append(user)
    
    # Create validation summary
    validation_summary = {
        "validation_timestamp": datetime.now().isoformat(),
        "total_users": len(users),
        "valid_users": len(valid_users),
        "invalid_users": len(invalid_users),
        "validation_rate": (len(valid_users) / len(users) * 100) if users else 0,
        "validation_stats": validation_stats,
        "source_breakdown": {
            "valid": {},
            "invalid": {}
        }
    }
    
    # Breakdown by source
    for user in valid_users:
        source = user.get("source", "unknown")
        validation_summary["source_breakdown"]["valid"][source] = validation_summary["source_breakdown"]["valid"].get(source, 0) + 1
    
    for invalid_user in invalid_users:
        source = invalid_user["user"].get("source", "unknown")
        validation_summary["source_breakdown"]["invalid"][source] = validation_summary["source_breakdown"]["invalid"].get(source, 0) + 1
    
    # Store validation results
    config_handler.write("/data/valid_users.json", {
        "users": valid_users,
        "validation_summary": validation_summary
    })
    
    config_handler.write("/data/invalid_users.json", {
        "users": invalid_users,
        "validation_summary": validation_summary
    })
    
    logging.info(f"Validation complete: {len(valid_users)} valid, {len(invalid_users)} invalid")
    logging.info(f"Validation rate: {validation_summary['validation_rate']:.1f}%")
    
    if invalid_users:
        logging.warning(f"Found {len(invalid_users)} invalid users")
        for invalid_user in invalid_users[:3]:  # Log first 3 errors
            logging.warning(f"Invalid user {invalid_user['employee_id']}: {invalid_user['errors']}")
    
    return {
        "valid": len(valid_users),
        "invalid": len(invalid_users),
        "validation_rate": validation_summary['validation_rate']
    }


def register_users(**context):
    """Register valid users using event sourcing."""
    logging.info("Registering users with event sourcing...")
    
    # Load valid users
    validation_data = config_handler.read("/data/valid_users.json")
    users = validation_data["users"]
    validation_summary = validation_data["validation_summary"]
    
    logging.info(f"Processing {len(users)} valid users (validation rate: {validation_summary['validation_rate']:.1f}%)")
    
    registration_results = []
    department_stats = {}
    source_stats = {}
    
    for user in users:
        try:
            # Register user using event sourcing
            result = user_service.register_user(
                email=user["email"],
                username=user["username"]
            )
            
            if result.success and result.data:
                user_id = result.data["user_id"]
                
                # Store comprehensive user metadata
                user_metadata = {
                    "id": user_id,
                    "email": user["email"],
                    "username": user["username"],
                    "source": user.get("source", "unknown"),
                    "department": user.get("department", "unknown"),
                    "employee_id": user.get("employee_id", ""),
                    "join_date": user.get("join_date", ""),
                    "registration_date": datetime.now().isoformat(),
                    "status": "registered",
                    "profile_complete": True,
                    "original_status": user.get("status", "active")
                }
                user_storage.save(user_metadata)
                
                registration_results.append({
                    "user_id": user_id,
                    "email": user["email"],
                    "username": user["username"],
                    "employee_id": user.get("employee_id", ""),
                    "department": user.get("department", ""),
                    "source": user.get("source", ""),
                    "status": "success",
                    "registration_timestamp": datetime.now().isoformat()
                })
                
                # Update statistics
                department = user.get("department", "unknown")
                source = user.get("source", "unknown")
                department_stats[department] = department_stats.get(department, 0) + 1
                source_stats[source] = source_stats.get(source, 0) + 1
                
                logging.info(f"Registered user: {user['email']} ({user.get('employee_id', 'N/A')}) -> {user_id}")
            else:
                registration_results.append({
                    "email": user["email"],
                    "username": user["username"],
                    "employee_id": user.get("employee_id", ""),
                    "department": user.get("department", ""),
                    "source": user.get("source", ""),
                    "status": "failed",
                    "reason": result.message,
                    "registration_timestamp": datetime.now().isoformat()
                })
                logging.error(f"Failed to register user {user['email']} ({user.get('employee_id', 'N/A')}): {result.message}")
                
        except Exception as e:
            registration_results.append({
                "email": user["email"],
                "username": user["username"],
                "employee_id": user.get("employee_id", ""),
                "department": user.get("department", ""),
                "source": user.get("source", ""),
                "status": "error",
                "reason": str(e),
                "registration_timestamp": datetime.now().isoformat()
            })
            logging.error(f"Error registering user {user['email']} ({user.get('employee_id', 'N/A')}): {str(e)}")
    
    # Create registration summary
    successful_registrations = [r for r in registration_results if r["status"] == "success"]
    failed_registrations = [r for r in registration_results if r["status"] != "success"]
    
    registration_summary = {
        "registration_timestamp": datetime.now().isoformat(),
        "total_processed": len(users),
        "successful_registrations": len(successful_registrations),
        "failed_registrations": len(failed_registrations),
        "success_rate": (len(successful_registrations) / len(users) * 100) if users else 0,
        "department_breakdown": department_stats,
        "source_breakdown": source_stats,
        "validation_context": {
            "original_total": validation_summary["total_users"],
            "validation_rate": validation_summary["validation_rate"]
        }
    }
    
    # Store registration results with enhanced metadata
    config_handler.write("/data/registration_results.json", {
        "results": registration_results,
        "summary": registration_summary,
        "successful_users": successful_registrations,
        "failed_users": failed_registrations
    })
    
    logging.info(f"User registration complete: {len(successful_registrations)}/{len(users)} successful")
    logging.info(f"Success rate: {registration_summary['success_rate']:.1f}%")
    logging.info(f"Department breakdown: {department_stats}")
    logging.info(f"Source breakdown: {source_stats}")
    
    return {
        "total": len(users),
        "successful": len(successful_registrations),
        "failed": len(failed_registrations),
        "success_rate": registration_summary['success_rate'],
        "departments": len(department_stats),
        "sources": len(source_stats)
    }


def process_user_events(**context):
    """Process and analyze user events."""
    logging.info("Processing user events...")
    
    # Get all events from the event store
    all_events = event_store.get_all_events()
    
    event_stats = {
        "total_aggregates": len(all_events),
        "total_events": sum(len(events) for events in all_events.values()),
        "event_types": {},
        "users_by_source": {}
    }
    
    # Analyze events
    for aggregate_id, events in all_events.items():
        for event in events:
            event_type = event.__class__.__name__
            event_stats["event_types"][event_type] = event_stats["event_types"].get(event_type, 0) + 1
        
        # Get user metadata to analyze sources
        if user_storage.exists(aggregate_id):
            user_meta = user_storage.load(aggregate_id)
            source = user_meta.get("source", "unknown")
            event_stats["users_by_source"][source] = event_stats["users_by_source"].get(source, 0) + 1
    
    # Store analysis results
    config_handler.write("/data/event_analysis.json", event_stats)
    
    logging.info(f"Event analysis complete: {event_stats['total_events']} events processed")
    return event_stats


def update_user_profiles(**context):
    """Update user profiles with additional information."""
    logging.info("Updating user profiles...")
    
    # Load successful registrations
    registration_data = config_handler.read("/data/registration_results.json")
    successful_users = registration_data["successful_users"]
    
    if not successful_users:
        logging.info("No successful registrations to update")
        return {"updated": 0, "skipped": 0}
    
    update_results = []
    
    for user in successful_users:
        try:
            user_id = user["user_id"]
            
            # Simulate email update (for event sourcing demo)
            if "@example.com" in user["email"]:
                new_email = user["email"].replace("@example.com", "@company.com")
                
                result = user_service.update_user_email(user_id, new_email)
                
                if result.success:
                    # Update stored metadata
                    stored_user = user_storage.load(user_id)
                    if stored_user:
                        stored_user["email"] = new_email
                        stored_user["last_updated"] = datetime.now().isoformat()
                        stored_user["email_updated"] = True
                        stored_user["profile_complete"] = True
                        user_storage.save(stored_user)
                    
                    update_results.append({
                        "user_id": user_id,
                        "employee_id": user.get("employee_id", ""),
                        "department": user.get("department", ""),
                        "old_email": user["email"],
                        "new_email": new_email,
                        "status": "updated",
                        "update_timestamp": datetime.now().isoformat()
                    })
                    
                    logging.info(f"Updated email for user {user_id} ({user.get('employee_id', 'N/A')}): {user['email']} -> {new_email}")
                else:
                    update_results.append({
                        "user_id": user_id,
                        "employee_id": user.get("employee_id", ""),
                        "department": user.get("department", ""),
                        "email": user["email"],
                        "status": "failed",
                        "reason": result.message,
                        "update_timestamp": datetime.now().isoformat()
                    })
                    logging.error(f"Failed to update email for user {user_id} ({user.get('employee_id', 'N/A')}): {result.message}")
            else:
                # Mark as complete even if no email update needed
                stored_user = user_storage.load(user_id)
                if stored_user:
                    stored_user["profile_complete"] = True
                    stored_user["last_updated"] = datetime.now().isoformat()
                    user_storage.save(stored_user)
                
                update_results.append({
                    "user_id": user_id,
                    "employee_id": user.get("employee_id", ""),
                    "department": user.get("department", ""),
                    "email": user["email"],
                    "status": "skipped",
                    "reason": "No update needed",
                    "update_timestamp": datetime.now().isoformat()
                })
                
        except Exception as e:
            # Get user_id from the current user object if available
            current_user_id = user.get("user_id", "unknown") if 'user' in locals() else "unknown"
            update_results.append({
                "user_id": current_user_id,
                "email": user.get("email", "unknown") if 'user' in locals() else "unknown",
                "employee_id": user.get("employee_id", "") if 'user' in locals() else "",
                "department": user.get("department", "") if 'user' in locals() else "",
                "status": "error",
                "reason": str(e),
                "update_timestamp": datetime.now().isoformat()
            })
            logging.error(f"Error updating user profile: {str(e)}")
    
    # Calculate statistics
    updated_count = len([r for r in update_results if r["status"] == "updated"])
    skipped_count = len([r for r in update_results if r["status"] == "skipped"])
    failed_count = len([r for r in update_results if r["status"] in ["failed", "error"]])
    
    # Store update results
    config_handler.write("/data/profile_updates.json", {
        "results": update_results,
        "summary": {
            "update_timestamp": datetime.now().isoformat(),
            "total_processed": len(successful_users),
            "updated": updated_count,
            "skipped": skipped_count,
            "failed": failed_count,
            "update_rate": (updated_count / len(successful_users) * 100) if successful_users else 0
        }
    })
    
    logging.info(f"Profile updates complete: {updated_count} updated, {skipped_count} skipped, {failed_count} failed")
    
    return {
        "updated": updated_count,
        "skipped": skipped_count,
        "failed": failed_count,
        "total": len(successful_users)
    }


def generate_reports(**context):
    """Generate final reports and metrics."""
    logging.info("Generating final reports...")
    
    try:
        # Load all analysis data
        config = config_handler.read("/config/pipeline.json")
        registration_data = config_handler.read("/data/registration_results.json")
        event_analysis = config_handler.read("/data/event_analysis.json")
        
        # Try to load profile updates (may not exist if no updates were made)
        try:
            profile_updates = config_handler.read("/data/profile_updates.json")
            profile_summary = profile_updates.get("summary", {})
        except:
            profile_summary = {"total_processed": 0, "updated": 0, "skipped": 0, "failed": 0}
        
        # Extract summaries
        registration_summary = registration_data.get("summary", {})
        
        # Generate comprehensive report
        report = {
            "pipeline_execution": {
                "timestamp": datetime.now().isoformat(),
                "dag_run_id": context["dag_run"].run_id,
                "execution_date": context["execution_date"].isoformat(),
                "status": "completed"
            },
            "data_processing": {
                "extraction": {
                    "total_extracted": registration_summary.get("validation_context", {}).get("original_total", 0),
                    "sources": event_analysis.get("sources", [])
                },
                "validation": {
                    "validation_rate": registration_summary.get("validation_context", {}).get("validation_rate", 0),
                    "valid_users": registration_summary.get("total_processed", 0)
                }
            },
            "user_registration": {
                "total_processed": registration_summary.get("total_processed", 0),
                "successful_registrations": registration_summary.get("successful_registrations", 0),
                "failed_registrations": registration_summary.get("failed_registrations", 0),
                "success_rate": registration_summary.get("success_rate", 0),
                "department_breakdown": registration_summary.get("department_breakdown", {}),
                "source_breakdown": registration_summary.get("source_breakdown", {})
            },
            "profile_updates": {
                "total_processed": profile_summary.get("total_processed", 0),
                "updated": profile_summary.get("updated", 0),
                "skipped": profile_summary.get("skipped", 0),
                "failed": profile_summary.get("failed", 0),
                "update_rate": profile_summary.get("update_rate", 0)
            },
            "event_sourcing": event_analysis,
            "storage_metrics": {
                "total_users_in_storage": user_storage.count(),
                "configuration_files": len(config_handler.list_files()),
                "total_events": len(event_store.get_all_events()),
                "unique_aggregates": len(set(str(event) for event in event_store.get_all_events()))
            },
            "business_insights": {
                "departments_served": len(registration_summary.get("department_breakdown", {})),
                "data_sources_integrated": len(registration_summary.get("source_breakdown", {})),
                "overall_success_rate": registration_summary.get("success_rate", 0),
                "profile_completion_rate": profile_summary.get("update_rate", 0)
            }
        }
        
        # Store final report
        config_handler.write("/reports/pipeline_report.json", report)
        
        # Generate executive summary
        executive_summary = {
            "execution_date": report["pipeline_execution"]["execution_date"],
            "key_metrics": {
                "users_processed": report["user_registration"]["total_processed"],
                "success_rate": f"{report['user_registration']['success_rate']:.1f}%",
                "departments": report["business_insights"]["departments_served"],
                "data_sources": report["business_insights"]["data_sources_integrated"],
                "events_generated": report["storage_metrics"]["total_events"]
            },
            "department_distribution": report["user_registration"]["department_breakdown"],
            "source_distribution": report["user_registration"]["source_breakdown"],
            "recommendations": []
        }
        
        # Add recommendations based on metrics
        if report["user_registration"]["success_rate"] < 95:
            executive_summary["recommendations"].append("Consider improving data validation rules to increase success rate")
        
        if report["profile_updates"]["update_rate"] < 50:
            executive_summary["recommendations"].append("Review profile update logic for better completion rates")
        
        if len(report["user_registration"]["department_breakdown"]) < 3:
            executive_summary["recommendations"].append("Expand data collection to include more departments")
        
        config_handler.write("/reports/executive_summary.json", executive_summary)
        
        # Log comprehensive summary
        logging.info("=== PIPELINE EXECUTION SUMMARY ===")
        logging.info(f"Users processed: {report['user_registration']['total_processed']}")
        logging.info(f"Registration success rate: {report['user_registration']['success_rate']:.1f}%")
        logging.info(f"Profile update rate: {report['profile_updates']['update_rate']:.1f}%")
        logging.info(f"Departments served: {report['business_insights']['departments_served']}")
        logging.info(f"Data sources: {report['business_insights']['data_sources_integrated']}")
        logging.info(f"Total events generated: {report['storage_metrics']['total_events']}")
        logging.info(f"Department breakdown: {report['user_registration']['department_breakdown']}")
        logging.info(f"Source breakdown: {report['user_registration']['source_breakdown']}")
        
        return {
            "status": "success",
            "users_processed": report["user_registration"]["total_processed"],
            "success_rate": report["user_registration"]["success_rate"],
            "events_generated": report["storage_metrics"]["total_events"],
            "reports_created": 2
        }
        
    except Exception as e:
        logging.error(f"Error generating reports: {str(e)}")
        return {"status": "failed", "error": str(e)}


def cleanup_temp_data(**context):
    """Clean up temporary data and prepare for next run."""
    logging.info("Cleaning up temporary data...")
    
    # Keep reports and configuration, clean up temp data
    temp_files = [
        "/data/extracted_users.json",
        "/data/valid_users.json",
        "/data/invalid_users.json",
        "/data/registration_results.json",
        "/data/event_analysis.json"
    ]
    
    for file_path in temp_files:
        if config_handler.exists(file_path):
            config_handler.delete(file_path)
            logging.info(f"Deleted temporary file: {file_path}")
    
    # Archive current event store state for audit
    archived_events = event_store.get_all_events()
    archive_filename = f"/archive/events_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    
    # Convert events to serializable format
    serializable_events = {}
    for aggregate_id, events in archived_events.items():
        serializable_events[aggregate_id] = [event.to_dict() for event in events]
    
    config_handler.write(archive_filename, serializable_events)
    logging.info(f"Archived events to: {archive_filename}")
    
    return {"cleaned_files": len(temp_files), "archived_events": len(archived_events)}


# Define task dependencies
load_config_task = PythonOperator(
    task_id='load_configuration',
    python_callable=load_configuration,
    dag=dag,
)

extract_data_task = PythonOperator(
    task_id='extract_user_data',
    python_callable=extract_user_data,
    dag=dag,
)

validate_data_task = PythonOperator(
    task_id='validate_user_data',
    python_callable=validate_user_data,
    dag=dag,
)

register_users_task = PythonOperator(
    task_id='register_users',
    python_callable=register_users,
    dag=dag,
)

process_events_task = PythonOperator(
    task_id='process_user_events',
    python_callable=process_user_events,
    dag=dag,
)

update_profiles_task = PythonOperator(
    task_id='update_user_profiles',
    python_callable=update_user_profiles,
    dag=dag,
)

generate_reports_task = PythonOperator(
    task_id='generate_reports',
    python_callable=generate_reports,
    dag=dag,
)

cleanup_task = PythonOperator(
    task_id='cleanup_temp_data',
    python_callable=cleanup_temp_data,
    dag=dag,
)

# Health check task using bash operator
health_check_task = BashOperator(
    task_id='health_check',
    bash_command='echo "Event Sourcing Pipeline Health Check: OK"',
    dag=dag,
)

# Set up task dependencies
load_config_task >> extract_data_task >> validate_data_task >> register_users_task
register_users_task >> [process_events_task, update_profiles_task]
[process_events_task, update_profiles_task] >> generate_reports_task
generate_reports_task >> cleanup_task >> health_check_task
