from typing import Dict, List
from ....application.ports.event_sourcing import EventStream
from ....domain.events import BaseEvent


class InMemoryEventStore(EventStream[BaseEvent]):
    """
    In-memory implementation of the event store.
    """
    
    def __init__(self):
        self._events: Dict[str, List[BaseEvent]] = {}
    
    def save_event(self, event: BaseEvent) -> None:
        """
        Save an event to the in-memory store.
        
        :param event: Event to be saved.
        """
        if event.aggregate_id not in self._events:
            self._events[event.aggregate_id] = []
        
        self._events[event.aggregate_id].append(event)
    
    def get_events(self, aggregate_id: str) -> List[BaseEvent]:
        """
        Get events for a specific aggregate.
        
        :param aggregate_id: ID of the aggregate to retrieve events for.
        :return: List of events for the specified aggregate.
        """
        return self._events.get(aggregate_id, []).copy()
    
    def get_all_events(self) -> Dict[str, List[BaseEvent]]:
        """
        Get all events from the store.
        
        :return: Dictionary mapping aggregate IDs to their events.
        """
        return self._events.copy()
    
    def clear(self) -> None:
        """Clear all events from the store."""
        self._events.clear()
