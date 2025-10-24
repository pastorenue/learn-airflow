from abc import ABC, abstractmethod
from typing import Dict, Type

from ..domain.cqrs import Command, CommandResult, Query, QueryResult
from ..domain.commands.extract_events import CommandHandler
from ..domain.queries.aggregate_dau import QueryHandler


class CommandBus:
    """
    Command bus for routing commands to their handlers.
    """
    
    def __init__(self):
        self._handlers: Dict[Type[Command], CommandHandler] = {}
    
    def register_handler(self, command_type: Type[Command], handler: CommandHandler) -> None:
        """Register a command handler."""
        self._handlers[command_type] = handler
    
    def execute(self, command: Command) -> CommandResult:
        """Execute a command."""
        command_type = type(command)
        if command_type not in self._handlers:
            return CommandResult(
                success=False,
                message=f"No handler registered for command type: {command_type.__name__}"
            )
        
        handler = self._handlers[command_type]
        return handler.handle(command)


class QueryBus:
    """
    Query bus for routing queries to their handlers.
    """
    
    def __init__(self):
        self._handlers: Dict[Type[Query], QueryHandler] = {}
    
    def register_handler(self, query_type: Type[Query], handler: QueryHandler) -> None:
        """Register a query handler."""
        self._handlers[query_type] = handler
    
    def execute(self, query: Query) -> QueryResult:
        """Execute a query."""
        query_type = type(query)
        if query_type not in self._handlers:
            return QueryResult(
                success=False,
                message=f"No handler registered for query type: {query_type.__name__}"
            )
        
        handler = self._handlers[query_type]
        return handler.handle(query)
