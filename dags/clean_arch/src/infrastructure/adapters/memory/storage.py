from typing import Dict, Any, Optional
from ....application.ports.storage import StorageInterface


class InMemoryStorage(StorageInterface[Dict[str, Any]]):
    """
    In-memory implementation of the storage interface.
    Stores data as dictionaries with string identifiers.
    """
    
    def __init__(self):
        self._storage: Dict[str, Dict[str, Any]] = {}
    
    def save(self, data: Dict[str, Any]) -> None:
        """
        Save data to storage.
        
        :param data: Data to be saved. Must contain an 'id' field.
        :raises ValueError: If data doesn't contain an 'id' field.
        """
        if 'id' not in data:
            raise ValueError("Data must contain an 'id' field")
        
        identifier = str(data['id'])
        self._storage[identifier] = data.copy()
    
    def save_with_id(self, identifier: str, data: Dict[str, Any]) -> None:
        """
        Save data with a specific identifier.
        
        :param identifier: Unique identifier for the data.
        :param data: Data to be saved.
        """
        self._storage[identifier] = data.copy()
    
    def load(self, identifier: str) -> Dict[str, Any]:
        """
        Load data from storage by identifier.
        
        :param identifier: Unique identifier for the data.
        :return: Loaded data.
        :raises KeyError: If the identifier doesn't exist.
        """
        if identifier not in self._storage:
            raise KeyError(f"No data found for identifier: {identifier}")
        
        return self._storage[identifier].copy()
    
    def load_optional(self, identifier: str) -> Optional[Dict[str, Any]]:
        """
        Load data from storage by identifier, returning None if not found.
        
        :param identifier: Unique identifier for the data.
        :return: Loaded data or None if not found.
        """
        if identifier not in self._storage:
            return None
        
        return self._storage[identifier].copy()
    
    def delete(self, identifier: str) -> None:
        """
        Delete data from storage by identifier.
        
        :param identifier: Unique identifier for the data to be deleted.
        :raises KeyError: If the identifier doesn't exist.
        """
        if identifier not in self._storage:
            raise KeyError(f"No data found for identifier: {identifier}")
        
        del self._storage[identifier]
    
    def exists(self, identifier: str) -> bool:
        """
        Check if data exists for the given identifier.
        
        :param identifier: Unique identifier to check.
        :return: True if data exists, False otherwise.
        """
        return identifier in self._storage
    
    def list_all(self) -> Dict[str, Dict[str, Any]]:
        """
        List all stored data.
        
        :return: Dictionary mapping identifiers to their data.
        """
        return {k: v.copy() for k, v in self._storage.items()}
    
    def list_ids(self) -> list[str]:
        """
        List all stored identifiers.
        
        :return: List of all identifiers.
        """
        return list(self._storage.keys())
    
    def count(self) -> int:
        """
        Get the number of stored items.
        
        :return: Number of items in storage.
        """
        return len(self._storage)
    
    def clear(self) -> None:
        """Clear all data from storage."""
        self._storage.clear()


class InMemoryGenericStorage(StorageInterface[Any]):
    """
    Generic in-memory storage that can store any type of data.
    """
    
    def __init__(self):
        self._storage: Dict[str, Any] = {}
    
    def save(self, data: Any) -> None:
        """
        Save data to storage.
        
        :param data: Data to be saved. Must have an 'id' attribute or be a dict with 'id' key.
        :raises ValueError: If data doesn't have an identifier.
        """
        identifier = None
        
        if hasattr(data, 'id'):
            identifier = str(data.id)
        elif isinstance(data, dict) and 'id' in data:
            identifier = str(data['id'])
        else:
            raise ValueError("Data must have an 'id' attribute or be a dict with 'id' key")
        
        self._storage[identifier] = data
    
    def save_with_id(self, identifier: str, data: Any) -> None:
        """
        Save data with a specific identifier.
        
        :param identifier: Unique identifier for the data.
        :param data: Data to be saved.
        """
        self._storage[identifier] = data
    
    def load(self, identifier: str) -> Any:
        """
        Load data from storage by identifier.
        
        :param identifier: Unique identifier for the data.
        :return: Loaded data.
        :raises KeyError: If the identifier doesn't exist.
        """
        if identifier not in self._storage:
            raise KeyError(f"No data found for identifier: {identifier}")
        
        return self._storage[identifier]
    
    def load_optional(self, identifier: str) -> Optional[Any]:
        """
        Load data from storage by identifier, returning None if not found.
        
        :param identifier: Unique identifier for the data.
        :return: Loaded data or None if not found.
        """
        return self._storage.get(identifier)
    
    def delete(self, identifier: str) -> None:
        """
        Delete data from storage by identifier.
        
        :param identifier: Unique identifier for the data to be deleted.
        :raises KeyError: If the identifier doesn't exist.
        """
        if identifier not in self._storage:
            raise KeyError(f"No data found for identifier: {identifier}")
        
        del self._storage[identifier]
    
    def exists(self, identifier: str) -> bool:
        """
        Check if data exists for the given identifier.
        
        :param identifier: Unique identifier to check.
        :return: True if data exists, False otherwise.
        """
        return identifier in self._storage
    
    def list_all(self) -> Dict[str, Any]:
        """
        List all stored data.
        
        :return: Dictionary mapping identifiers to their data.
        """
        return self._storage.copy()
    
    def list_ids(self) -> list[str]:
        """
        List all stored identifiers.
        
        :return: List of all identifiers.
        """
        return list(self._storage.keys())
    
    def count(self) -> int:
        """
        Get the number of stored items.
        
        :return: Number of items in storage.
        """
        return len(self._storage)
    
    def clear(self) -> None:
        """Clear all data from storage."""
        self._storage.clear()
