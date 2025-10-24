

from abc import ABC
from typing import Generic, TypeVar

T = TypeVar('T')


class FileHandler(ABC, Generic[T]):
    """
    Protocol for file handling operations.
    """

    def read(self, file_path: str) -> T:
        """
        Read contents from a file.

        :param file_path: Path to the file to be read.
        :return: Contents of the file.
        """
        raise NotImplementedError("Subclasses should implement this method.")

    def write(self, file_path: str, data: T):
        """
        Write contents to a file.

        :param file_path: Path to the file to be written.
        :param data: Data to be written to the file.
        """
        raise NotImplementedError("Subclasses should implement this method.")
