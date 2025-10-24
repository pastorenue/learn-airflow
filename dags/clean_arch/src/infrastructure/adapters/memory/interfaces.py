from typing import Dict, Any, Optional
from ....application.ports.interfaces import Readable, Writable


class InMemoryReadableStorage:
    """
    In-memory implementation of the Readable protocol.
    """
    
    def __init__(self):
        self._data: Dict[str, Dict[str, Any]] = {}
    
    def load(self, identifier: str) -> Optional[Dict[str, Any]]:
        """
        Load data from storage by identifier.
        
        :param identifier: Unique identifier for the data.
        :return: Loaded data or None if not found.
        """
        return self._data.get(identifier, {}).copy() if identifier in self._data else None
    
    def load_all(self) -> Dict[str, Dict[str, Any]]:
        """
        Load all data from storage.
        
        :return: Dictionary mapping identifiers to their data.
        """
        return {k: v.copy() for k, v in self._data.items()}
    
    def exists(self, identifier: str) -> bool:
        """
        Check if data exists for the given identifier.
        
        :param identifier: Unique identifier to check.
        :return: True if data exists, False otherwise.
        """
        return identifier in self._data
    
    def count(self) -> int:
        """
        Get the number of stored items.
        
        :return: Number of items in storage.
        """
        return len(self._data)
    
    def list_identifiers(self) -> list[str]:
        """
        List all stored identifiers.
        
        :return: List of all identifiers.
        """
        return list(self._data.keys())
    
    def search(self, key: str, value: Any) -> Dict[str, Dict[str, Any]]:
        """
        Search for data by key-value pair.
        
        :param key: Key to search for.
        :param value: Value to match.
        :return: Dictionary of matching data.
        """
        results = {}
        for identifier, data in self._data.items():
            if key in data and data[key] == value:
                results[identifier] = data.copy()
        return results
    
    def _set_data(self, identifier: str, data: Dict[str, Any]) -> None:
        """Internal method to set data (used by writable storage)."""
        self._data[identifier] = data.copy()
    
    def _delete_data(self, identifier: str) -> None:
        """Internal method to delete data (used by writable storage)."""
        if identifier in self._data:
            del self._data[identifier]
    
    def clear(self) -> None:
        """Clear all data from storage."""
        self._data.clear()


class InMemoryWritableStorage:
    """
    In-memory implementation of the Writable protocol.
    """
    
    def __init__(self, readable_storage: Optional[InMemoryReadableStorage] = None):
        self._readable = readable_storage or InMemoryReadableStorage()
    
    def save(self, data: Dict[str, Any]) -> None:
        """
        Save data to storage.
        
        :param data: Data to be saved. Must contain an 'id' field.
        :raises ValueError: If data doesn't contain an 'id' field.
        """
        if 'id' not in data:
            raise ValueError("Data must contain an 'id' field")
        
        identifier = str(data['id'])
        self._readable._set_data(identifier, data)
    
    def save_with_id(self, identifier: str, data: Dict[str, Any]) -> None:
        """
        Save data with a specific identifier.
        
        :param identifier: Unique identifier for the data.
        :param data: Data to be saved.
        """
        self._readable._set_data(identifier, data)
    
    def update(self, identifier: str, updates: Dict[str, Any]) -> None:
        """
        Update existing data with new values.
        
        :param identifier: Unique identifier for the data.
        :param updates: Dictionary of updates to apply.
        :raises KeyError: If the identifier doesn't exist.
        """
        if not self._readable.exists(identifier):
            raise KeyError(f"No data found for identifier: {identifier}")
        
        current_data = self._readable.load(identifier) or {}
        current_data.update(updates)
        self._readable._set_data(identifier, current_data)
    
    def delete(self, identifier: str) -> None:
        """
        Delete data by identifier.
        
        :param identifier: Unique identifier for the data to delete.
        :raises KeyError: If the identifier doesn't exist.
        """
        if not self._readable.exists(identifier):
            raise KeyError(f"No data found for identifier: {identifier}")
        
        self._readable._delete_data(identifier)
    
    def get_readable(self) -> InMemoryReadableStorage:
        """
        Get the associated readable storage.
        
        :return: The readable storage instance.
        """
        return self._readable


class InMemoryReadWriteStorage(InMemoryReadableStorage, InMemoryWritableStorage):
    """
    Combined in-memory implementation supporting both Readable and Writable protocols.
    """
    
    def __init__(self):
        InMemoryReadableStorage.__init__(self)
        InMemoryWritableStorage.__init__(self, self)
