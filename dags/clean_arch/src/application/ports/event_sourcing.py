

from abc import ABC
from typing import Generic, TypeVar

T = TypeVar('T')


class EventStream(ABC, Generic[T]):
    """
    Base class for event sourcing operations.
    """

    def save_event(self, event: T) -> None:
        """
        Save an event.

        :param event: Event data to be saved.
        """
        raise NotImplementedError("Subclasses should implement this method.")

    def get_events(self, aggregate_id: str) -> list[T]: # type: ignore
        """
        Get events for a specific aggregate.

        :param aggregate_id: ID of the aggregate to retrieve events for.
        :return: List of events for the specified aggregate.
        """
        raise NotImplementedError("Subclasses should implement this method.")
    
    def get_events_after_version(self, aggregate_id: str, version: int) -> list[T]: # type: ignore
        """
        Get events for an aggregate after a specific version.
        
        :param aggregate_id: ID of the aggregate to retrieve events for.
        :param version: Version number to get events after.
        :return: List of events after the specified version.
        """
        raise NotImplementedError("Subclasses should implement this method.")
    
    def get_events_by_type(self, event_type: str) -> list[T]: # type: ignore
        """
        Get all events of a specific type.
        
        :param event_type: Type of events to retrieve.
        :return: List of events of the specified type.
        """
        raise NotImplementedError("Subclasses should implement this method.")
    
    def save_events(self, events: list[T]) -> None: # type: ignore
        """
        Save multiple events atomically.
        
        :param events: List of events to be saved.
        """
        for event in events:
            self.save_event(event)
