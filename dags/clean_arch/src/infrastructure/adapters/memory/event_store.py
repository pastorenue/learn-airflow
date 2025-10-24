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
    
    def get_events_after_version(self, aggregate_id: str, version: int) -> List[BaseEvent]:
        """
        Get events for an aggregate after a specific version.
        
        :param aggregate_id: ID of the aggregate to retrieve events for.
        :param version: Version number to get events after.
        :return: List of events after the specified version.
        """
        events = self._events.get(aggregate_id, [])
        return [event for event in events if event.version > version]
    
    def get_events_by_type(self, event_type: str) -> List[BaseEvent]:
        """
        Get all events of a specific type.
        
        :param event_type: Type of events to retrieve.
        :return: List of events of the specified type.
        """
        all_events = []
        for events in self._events.values():
            all_events.extend([event for event in events if event.__class__.__name__ == event_type])
        return all_events
    
    def save_events(self, events: List[BaseEvent]) -> None:
        """
        Save multiple events atomically.
        
        :param events: List of events to be saved.
        """
        for event in events:
            self.save_event(event)
    
    def get_all_events(self) -> Dict[str, List[BaseEvent]]:
        """
        Get all events from the store.
        
        :return: Dictionary mapping aggregate IDs to their events.
        """
        return self._events.copy()
    
    def clear(self) -> None:
        """Clear all events from the store."""
        self._events.clear()
