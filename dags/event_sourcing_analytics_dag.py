"""
Advanced Event Sourcing DAG - Analytics and Reporting Pipeline
"""
from datetime import datetime, timedelta
import logging

import sys
import os
from clean_arch.src.application.user_service import UserService
from clean_arch.src.infrastructure.adapters.memory import (
    InMemoryEventStore,
    InMemoryJsonFileHandler,
    InMemoryReadWriteStorage
)

sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))


# DAG Configuration
default_args = {
    'owner': 'analytics-team',
    'depends_on_past': False,
    'start_date': datetime(2025, 8, 6),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
}

# Global storage instances
event_store = InMemoryEventStore()
analytics_storage = InMemoryReadWriteStorage()
report_handler = InMemoryJsonFileHandler()
user_service = UserService(event_store)


def seed_sample_data(**context):
    """Seed the event store with sample data for analytics."""
    logging.info("Seeding sample data...")
    
    # Create sample users with various patterns
    sample_users = [
        ("john.doe@tech.com", "johndoe", "tech"),
        ("jane.smith@finance.com", "janesmith", "finance"),
        ("bob.wilson@tech.com", "bobwilson", "tech"),
        ("alice.johnson@marketing.com", "alicejohnson", "marketing"),
        ("charlie.brown@tech.com", "charliebrown", "tech"),
        ("diana.prince@finance.com", "dianaprince", "finance"),
        ("edward.stark@tech.com", "edwardstark", "tech"),
        ("fiona.apple@marketing.com", "fionaapple", "marketing"),
    ]
    
    user_ids = []
    for email, username, department in sample_users:
        result = user_service.register_user(email, username)
        if result.success and result.data:
            user_id = result.data["user_id"]
            user_ids.append(user_id)
            
            # Store department info
            analytics_storage.save({
                "id": f"dept_{user_id}",
                "user_id": user_id,
                "department": department,
                "created_at": datetime.now().isoformat()
            })
    
    # Simulate some email updates
    for i, user_id in enumerate(user_ids[:4]):  # Update first 4 users
        new_email = f"updated.user{i+1}@newdomain.com"
        user_service.update_user_email(user_id, new_email)
    
    # Simulate some deactivations
    for user_id in user_ids[-2:]:  # Deactivate last 2 users
        user_service.deactivate_user(user_id, "Sample deactivation for analytics")
    
    logging.info(f"Seeded {len(user_ids)} users with various events")
    return {"users_created": len(user_ids), "user_ids": user_ids}


def analyze_event_patterns(**context):
    """Analyze patterns in the event stream."""
    logging.info("Analyzing event patterns...")
    
    all_events = event_store.get_all_events()
    
    # Event timeline analysis
    event_timeline = []
    for aggregate_id, events in all_events.items():
        for event in events:
            event_timeline.append({
                "aggregate_id": aggregate_id,
                "event_type": event.__class__.__name__,
                "timestamp": event.timestamp.isoformat(),
                "version": event.version
            })
    
    # Sort by timestamp
    event_timeline.sort(key=lambda x: x["timestamp"])
    
    # Analyze patterns
    patterns = {
        "total_events": len(event_timeline),
        "events_by_type": {},
        "events_by_hour": {},
        "version_distribution": {},
        "aggregate_activity": {}
    }
    
    for event in event_timeline:
        # Event type distribution
        event_type = event["event_type"]
        patterns["events_by_type"][event_type] = patterns["events_by_type"].get(event_type, 0) + 1
        
        # Events by hour
        hour = event["timestamp"][:13]  # YYYY-MM-DDTHH
        patterns["events_by_hour"][hour] = patterns["events_by_hour"].get(hour, 0) + 1
        
        # Version distribution
        version = event["version"]
        patterns["version_distribution"][str(version)] = patterns["version_distribution"].get(str(version), 0) + 1
        
        # Aggregate activity
        aggregate_id = event["aggregate_id"]
        if aggregate_id not in patterns["aggregate_activity"]:
            patterns["aggregate_activity"][aggregate_id] = {"event_count": 0, "latest_version": 0}
        patterns["aggregate_activity"][aggregate_id]["event_count"] += 1
        patterns["aggregate_activity"][aggregate_id]["latest_version"] = max(
            patterns["aggregate_activity"][aggregate_id]["latest_version"], version
        )
    
    # Store analysis
    analytics_storage.save({
        "id": "event_patterns",
        "analysis_type": "event_patterns",
        "timestamp": datetime.now().isoformat(),
        "patterns": patterns
    })
    
    logging.info(f"Analyzed {patterns['total_events']} events across {len(all_events)} aggregates")
    return patterns


def generate_user_analytics(**context):
    """Generate user-specific analytics."""
    logging.info("Generating user analytics...")
    
    user_analytics = {
        "total_users": 0,
        "active_users": 0,
        "inactive_users": 0,
        "users_by_department": {},
        "email_updates": 0,
        "user_lifecycle": []
    }
    
    # Get all user aggregates
    all_events = event_store.get_all_events()
    
    for aggregate_id, events in all_events.items():
        # Reconstruct user state
        user_result = user_service.get_user(aggregate_id)
        if not user_result.success:
            continue
            
        user_data = user_result.data
        user_analytics["total_users"] += 1
        
        if user_data["is_active"]:
            user_analytics["active_users"] += 1
        else:
            user_analytics["inactive_users"] += 1
        
        # Get department info
        dept_data = analytics_storage.load_optional(f"dept_{aggregate_id}")
        if dept_data:
            department = dept_data["department"]
            user_analytics["users_by_department"][department] = user_analytics["users_by_department"].get(department, 0) + 1
        
        # Count email updates
        email_updates = len([e for e in events if e.__class__.__name__ == "UserEmailUpdatedEvent"])
        user_analytics["email_updates"] += email_updates
        
        # User lifecycle analysis
        lifecycle = {
            "user_id": aggregate_id,
            "email": user_data["email"],
            "username": user_data["username"],
            "is_active": user_data["is_active"],
            "version": user_data["version"],
            "total_events": len(events),
            "email_changes": email_updates,
            "registration_date": events[0].timestamp.isoformat() if events else None
        }
        user_analytics["user_lifecycle"].append(lifecycle)
    
    # Store user analytics
    analytics_storage.save({
        "id": "user_analytics",
        "analysis_type": "user_analytics",
        "timestamp": datetime.now().isoformat(),
        "analytics": user_analytics
    })
    
    logging.info(f"Generated analytics for {user_analytics['total_users']} users")
    return user_analytics


def create_event_projections(**context):
    """Create read model projections from events."""
    logging.info("Creating event projections...")
    
    # User summary projection
    user_summaries = {}
    department_summaries = {}
    daily_activity = {}
    
    all_events = event_store.get_all_events()
    
    for aggregate_id, events in all_events.items():
        # Build user summary
        user_summary = {
            "user_id": aggregate_id,
            "events": [],
            "current_state": None,
            "activity_timeline": []
        }
        
        for event in events:
            event_data = {
                "type": event.__class__.__name__,
                "timestamp": event.timestamp.isoformat(),
                "version": event.version
            }
            
            if hasattr(event, 'email'):
                event_data["email"] = event.email
            if hasattr(event, 'new_email'):
                event_data["new_email"] = event.new_email
            if hasattr(event, 'reason'):
                event_data["reason"] = event.reason
            
            user_summary["events"].append(event_data)
            
            # Track daily activity
            date = event.timestamp.date().isoformat()
            if date not in daily_activity:
                daily_activity[date] = {"registrations": 0, "updates": 0, "deactivations": 0}
            
            if event.__class__.__name__ == "UserRegisteredEvent":
                daily_activity[date]["registrations"] += 1
            elif event.__class__.__name__ == "UserEmailUpdatedEvent":
                daily_activity[date]["updates"] += 1
            elif event.__class__.__name__ == "UserDeactivatedEvent":
                daily_activity[date]["deactivations"] += 1
        
        # Get current state
        user_result = user_service.get_user(aggregate_id)
        if user_result.success:
            user_summary["current_state"] = user_result.data
        
        user_summaries[aggregate_id] = user_summary
        
        # Department summary
        dept_data = analytics_storage.load_optional(f"dept_{aggregate_id}")
        if dept_data:
            department = dept_data["department"]
            if department not in department_summaries:
                department_summaries[department] = {
                    "total_users": 0,
                    "active_users": 0,
                    "total_events": 0
                }
            
            department_summaries[department]["total_users"] += 1
            department_summaries[department]["total_events"] += len(events)
            
            if user_summary["current_state"] and user_summary["current_state"]["is_active"]:
                department_summaries[department]["active_users"] += 1
    
    # Store projections
    projections = {
        "user_summaries": user_summaries,
        "department_summaries": department_summaries,
        "daily_activity": daily_activity,
        "created_at": datetime.now().isoformat()
    }
    
    analytics_storage.save({
        "id": "event_projections",
        "analysis_type": "projections",
        "timestamp": datetime.now().isoformat(),
        "projections": projections
    })
    
    logging.info(f"Created projections for {len(user_summaries)} users across {len(department_summaries)} departments")
    return projections


def generate_executive_dashboard(**context):
    """Generate executive dashboard metrics."""
    logging.info("Generating executive dashboard...")
    
    # Load analytics data
    patterns = analytics_storage.load("event_patterns")["patterns"]
    user_analytics = analytics_storage.load("user_analytics")["analytics"]
    projections = analytics_storage.load("event_projections")["projections"]
    
    # Executive metrics
    dashboard = {
        "summary": {
            "total_users": user_analytics["total_users"],
            "active_users": user_analytics["active_users"],
            "user_retention_rate": (user_analytics["active_users"] / user_analytics["total_users"] * 100) if user_analytics["total_users"] > 0 else 0,
            "total_events": patterns["total_events"],
            "avg_events_per_user": patterns["total_events"] / user_analytics["total_users"] if user_analytics["total_users"] > 0 else 0
        },
        "department_breakdown": {
            "by_users": user_analytics["users_by_department"],
            "by_activity": {dept: data["total_events"] for dept, data in projections["department_summaries"].items()}
        },
        "activity_trends": {
            "daily_activity": projections["daily_activity"],
            "event_distribution": patterns["events_by_type"]
        },
        "system_health": {
            "aggregates_with_high_activity": len([aid for aid, data in patterns["aggregate_activity"].items() if data["event_count"] > 3]),
            "users_with_email_changes": len([user for user in user_analytics["user_lifecycle"] if user["email_changes"] > 0]),
            "deactivation_rate": (user_analytics["inactive_users"] / user_analytics["total_users"] * 100) if user_analytics["total_users"] > 0 else 0
        }
    }
    
    # Store dashboard
    report_handler.write("/reports/executive_dashboard.json", dashboard)
    
    # Generate human-readable summary
    summary_report = f"""
EXECUTIVE DASHBOARD - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
{'='*60}

USER METRICS
- Total Users: {dashboard['summary']['total_users']}
- Active Users: {dashboard['summary']['active_users']} ({dashboard['summary']['user_retention_rate']:.1f}%)
- Inactive Users: {user_analytics['inactive_users']}

ACTIVITY METRICS  
- Total Events: {dashboard['summary']['total_events']}
- Average Events per User: {dashboard['summary']['avg_events_per_user']:.1f}
- Email Updates: {user_analytics['email_updates']}

DEPARTMENT BREAKDOWN
"""
    
    for dept, count in user_analytics["users_by_department"].items():
        dept_activity = projections["department_summaries"][dept]["total_events"]
        summary_report += f"- {dept.title()}: {count} users, {dept_activity} events\n"
    
    summary_report += f"""
SYSTEM HEALTH
- High Activity Aggregates: {dashboard['system_health']['aggregates_with_high_activity']}
- Users with Email Changes: {dashboard['system_health']['users_with_email_changes']}
- Deactivation Rate: {dashboard['system_health']['deactivation_rate']:.1f}%

EVENT TYPE DISTRIBUTION
"""
    
    for event_type, count in patterns["events_by_type"].items():
        summary_report += f"- {event_type}: {count}\n"
    
    report_handler.write("/reports/executive_summary.txt", summary_report)
    
    logging.info("Executive dashboard generated successfully")
    return dashboard


def audit_event_integrity(**context):
    """Perform audit checks on event integrity."""
    logging.info("Performing event integrity audit...")
    
    audit_results = {
        "audit_timestamp": datetime.now().isoformat(),
        "checks_performed": [],
        "issues_found": [],
        "summary": {
            "total_checks": 0,
            "passed_checks": 0,
            "failed_checks": 0
        }
    }
    
    all_events = event_store.get_all_events()
    
    # Check 1: Event ordering and versioning
    check_name = "Event Version Ordering"
    audit_results["checks_performed"].append(check_name)
    audit_results["summary"]["total_checks"] += 1
    
    version_issues = []
    for aggregate_id, events in all_events.items():
        sorted_events = sorted(events, key=lambda e: e.version)
        for i, event in enumerate(sorted_events):
            expected_version = i + 1
            if event.version != expected_version:
                version_issues.append({
                    "aggregate_id": aggregate_id,
                    "event_type": event.__class__.__name__,
                    "expected_version": expected_version,
                    "actual_version": event.version
                })
    
    if version_issues:
        audit_results["issues_found"].append({
            "check": check_name,
            "severity": "high",
            "issues": version_issues
        })
        audit_results["summary"]["failed_checks"] += 1
    else:
        audit_results["summary"]["passed_checks"] += 1
    
    # Check 2: Event timestamp consistency
    check_name = "Event Timestamp Consistency"
    audit_results["checks_performed"].append(check_name)
    audit_results["summary"]["total_checks"] += 1
    
    timestamp_issues = []
    for aggregate_id, events in all_events.items():
        sorted_events = sorted(events, key=lambda e: e.version)
        for i in range(1, len(sorted_events)):
            prev_event = sorted_events[i-1]
            curr_event = sorted_events[i]
            if curr_event.timestamp < prev_event.timestamp:
                timestamp_issues.append({
                    "aggregate_id": aggregate_id,
                    "prev_event": {
                        "type": prev_event.__class__.__name__,
                        "timestamp": prev_event.timestamp.isoformat(),
                        "version": prev_event.version
                    },
                    "curr_event": {
                        "type": curr_event.__class__.__name__,
                        "timestamp": curr_event.timestamp.isoformat(),
                        "version": curr_event.version
                    }
                })
    
    if timestamp_issues:
        audit_results["issues_found"].append({
            "check": check_name,
            "severity": "medium",
            "issues": timestamp_issues
        })
        audit_results["summary"]["failed_checks"] += 1
    else:
        audit_results["summary"]["passed_checks"] += 1
    
    # Check 3: State reconstruction consistency
    check_name = "State Reconstruction Consistency"
    audit_results["checks_performed"].append(check_name)
    audit_results["summary"]["total_checks"] += 1
    
    reconstruction_issues = []
    for aggregate_id in all_events.keys():
        try:
            user_result = user_service.get_user(aggregate_id)
            if not user_result.success:
                reconstruction_issues.append({
                    "aggregate_id": aggregate_id,
                    "issue": "Failed to reconstruct user state",
                    "error": user_result.message
                })
        except Exception as e:
            reconstruction_issues.append({
                "aggregate_id": aggregate_id,
                "issue": "Exception during state reconstruction",
                "error": str(e)
            })
    
    if reconstruction_issues:
        audit_results["issues_found"].append({
            "check": check_name,
            "severity": "high",
            "issues": reconstruction_issues
        })
        audit_results["summary"]["failed_checks"] += 1
    else:
        audit_results["summary"]["passed_checks"] += 1
    
    # Store audit results
    analytics_storage.save({
        "id": "audit_results",
        "analysis_type": "audit",
        "timestamp": datetime.now().isoformat(),
        "results": audit_results
    })
    
    logging.info(f"Audit completed: {audit_results['summary']['passed_checks']}/{audit_results['summary']['total_checks']} checks passed")
    return audit_results


# Note: In a real Airflow environment, you would define the DAG and tasks here
# For now, this serves as a comprehensive example of advanced event sourcing patterns

def create_analytics_dag():
    """Factory function to create the analytics DAG (for Airflow environments)."""
    try:
        from airflow import DAG
        from airflow.operators.python import PythonOperator
        
        dag = DAG(
            'event_sourcing_analytics',
            default_args=default_args,
            description='Advanced Event Sourcing Analytics Pipeline',
            schedule_interval=timedelta(hours=6),
            catchup=False,
            tags=['event-sourcing', 'analytics', 'reporting'],
        )
        
        # Define tasks
        seed_task = PythonOperator(
            task_id='seed_sample_data',
            python_callable=seed_sample_data,
            dag=dag,
        )
        
        patterns_task = PythonOperator(
            task_id='analyze_event_patterns',
            python_callable=analyze_event_patterns,
            dag=dag,
        )
        
        user_analytics_task = PythonOperator(
            task_id='generate_user_analytics',
            python_callable=generate_user_analytics,
            dag=dag,
        )
        
        projections_task = PythonOperator(
            task_id='create_event_projections',
            python_callable=create_event_projections,
            dag=dag,
        )
        
        dashboard_task = PythonOperator(
            task_id='generate_executive_dashboard',
            python_callable=generate_executive_dashboard,
            dag=dag,
        )
        
        audit_task = PythonOperator(
            task_id='audit_event_integrity',
            python_callable=audit_event_integrity,
            dag=dag,
        )
        
        # Set dependencies
        seed_task >> [patterns_task, user_analytics_task]
        [patterns_task, user_analytics_task] >> projections_task
        projections_task >> [dashboard_task, audit_task]
        
        return dag
    
    except ImportError:
        # Airflow not available, return None
        return None

