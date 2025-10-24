from abc import ABC, abstractmethod
from typing import Generic, Protocol, TypeVar


T = TypeVar('T')

class StorageInterface(ABC, Generic[T]):
    """
    Abstract base class for storage operations.
    """

    @abstractmethod
    def save(self, data: T) -> None:
        """
        Save data to storage.
        
        :param data: Data to be saved.
        """
        pass

    @abstractmethod
    def load(self, identifier: str) -> T:
        """
        Load data from storage by identifier.
        
        :param identifier: Unique identifier for the data.
        :return: Loaded data.
        """
        pass

    @abstractmethod
    def delete(self, identifier: str) -> None:
        """
        Delete data from storage by identifier.
        
        :param identifier: Unique identifier for the data to be deleted.
        """
        pass
