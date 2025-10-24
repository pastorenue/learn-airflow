from typing import Protocol


class Writable(Protocol):
    """
    Protocol for writable storage.
    """

    def save(self, data: dict) -> None:
        """
        Save data to storage.
        
        :param data: Data to be saved.
        """
        pass


class Readable(Protocol):
    """
    Protocol for readable storage.
    """

    def load(self, identifier: str):
        """
        Load data from storage by identifier.
        
        :param identifier: Unique identifier for the data.
        :return: Loaded data.
        """