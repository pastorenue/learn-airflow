from abc import ABC, abstractmethod
from typing import List, Dict, Any

from ..aggregates import User
from ..cqrs import (
    Query, QueryResult,
    GetUserQuery, GetUserByEmailQuery, GetActiveUsersQuery, GetUserEventHistoryQuery
)
from ...application.ports.event_sourcing import EventStream
from ..events import BaseEvent


class QueryHandler(ABC):
    """Base class for query handlers."""
    
    def __init__(self, event_stream: EventStream[BaseEvent]):
        self.event_stream = event_stream
    
    @abstractmethod
    def handle(self, query: Query) -> QueryResult:
        """Handle a query."""
        pass


class GetUserQueryHandler(QueryHandler):
    """Handler for getting user by ID."""
    
    def handle(self, query: Query) -> QueryResult:
        """Handle get user query."""
        if not isinstance(query, GetUserQuery):
            return QueryResult(
                success=False,
                message="Invalid query type"
            )
        
        try:
            events = self.event_stream.get_events(query.user_id)
            if not events:
                return QueryResult(
                    success=False,
                    message="User not found"
                )
            
            user = User.from_events(events)
            user_data = {
                "user_id": user.aggregate_id,
                "email": user.email,
                "username": user.username,
                "is_active": user.is_active,
                "version": user.version
            }
            
            return QueryResult(
                success=True,
                data=user_data
            )
        except Exception as e:
            return QueryResult(
                success=False,
                message=f"Failed to get user: {str(e)}"
            )


class GetUserByEmailQueryHandler(QueryHandler):
    """Handler for getting user by email."""
    
    def handle(self, query: Query) -> QueryResult:
        """Handle get user by email query."""
        if not isinstance(query, GetUserByEmailQuery):
            return QueryResult(
                success=False,
                message="Invalid query type"
            )
        
        try:
            # This is a simplified implementation
            # In a real system, you'd maintain an email index
            # For now, we'll scan all events (not efficient for production)
            # TODO: Implement proper read models/projections
            
            return QueryResult(
                success=False,
                message="GetUserByEmail not yet implemented - requires read model projection"
            )
        except Exception as e:
            return QueryResult(
                success=False,
                message=f"Failed to get user by email: {str(e)}"
            )


class GetActiveUsersQueryHandler(QueryHandler):
    """Handler for getting all active users."""
    
    def handle(self, query: Query) -> QueryResult:
        """Handle get active users query."""
        if not isinstance(query, GetActiveUsersQuery):
            return QueryResult(
                success=False,
                message="Invalid query type"
            )
        
        try:
            # This is a simplified implementation
            # In a real system, you'd maintain active users projection
            # For now, return placeholder
            
            return QueryResult(
                success=False,
                message="GetActiveUsers not yet implemented - requires read model projection"
            )
        except Exception as e:
            return QueryResult(
                success=False,
                message=f"Failed to get active users: {str(e)}"
            )


class GetUserEventHistoryQueryHandler(QueryHandler):
    """Handler for getting user event history."""
    
    def handle(self, query: Query) -> QueryResult:
        """Handle get user event history query."""
        if not isinstance(query, GetUserEventHistoryQuery):
            return QueryResult(
                success=False,
                message="Invalid query type"
            )
        
        try:
            events = self.event_stream.get_events(query.user_id)
            if not events:
                return QueryResult(
                    success=False,
                    message="User not found"
                )
            
            event_history = []
            for event in events:
                event_history.append(event.to_dict())
            
            return QueryResult(
                success=True,
                data={"events": event_history}
            )
        except Exception as e:
            return QueryResult(
                success=False,
                message=f"Failed to get user event history: {str(e)}"
            )