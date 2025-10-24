from typing import Dict, Any
from ....application.ports.file_handler import FileHandler


class InMemoryFileHandler(FileHandler[str]):
    """
    In-memory implementation of the file handler.
    Simulates file operations using an in-memory dictionary.
    """
    
    def __init__(self):
        self._files: Dict[str, str] = {}
    
    def read(self, file_path: str) -> str:
        """
        Read contents from a simulated file.
        
        :param file_path: Path to the file to be read.
        :return: Contents of the file.
        :raises FileNotFoundError: If the file doesn't exist.
        """
        if file_path not in self._files:
            raise FileNotFoundError(f"File not found: {file_path}")
        
        return self._files[file_path]
    
    def write(self, file_path: str, data: str) -> None:
        """
        Write contents to a simulated file.
        
        :param file_path: Path to the file to be written.
        :param data: Data to be written to the file.
        """
        self._files[file_path] = data
    
    def exists(self, file_path: str) -> bool:
        """
        Check if a file exists.
        
        :param file_path: Path to check.
        :return: True if file exists, False otherwise.
        """
        return file_path in self._files
    
    def delete(self, file_path: str) -> None:
        """
        Delete a file.
        
        :param file_path: Path to the file to delete.
        :raises FileNotFoundError: If the file doesn't exist.
        """
        if file_path not in self._files:
            raise FileNotFoundError(f"File not found: {file_path}")
        
        del self._files[file_path]
    
    def list_files(self) -> list[str]:
        """
        List all files in the in-memory store.
        
        :return: List of file paths.
        """
        return list(self._files.keys())
    
    def clear(self) -> None:
        """Clear all files from the in-memory store."""
        self._files.clear()


class InMemoryJsonFileHandler(FileHandler[Dict[str, Any]]):
    """
    In-memory implementation for JSON file handling.
    """
    
    def __init__(self):
        self._files: Dict[str, Dict[str, Any]] = {}
    
    def read(self, file_path: str) -> Dict[str, Any]:
        """
        Read JSON contents from a simulated file.
        
        :param file_path: Path to the file to be read.
        :return: Parsed JSON contents.
        :raises FileNotFoundError: If the file doesn't exist.
        """
        if file_path not in self._files:
            return {}
        
        return self._files[file_path].copy()
    
    def write(self, file_path: str, data: Dict[str, Any]) -> None:
        """
        Write JSON contents to a simulated file.
        
        :param file_path: Path to the file to be written.
        :param data: JSON data to be written to the file.
        """
        self._files[file_path] = data.copy()
    
    def exists(self, file_path: str) -> bool:
        """
        Check if a file exists.
        
        :param file_path: Path to check.
        :return: True if file exists, False otherwise.
        """
        return file_path in self._files
    
    def delete(self, file_path: str) -> None:
        """
        Delete a file.
        
        :param file_path: Path to the file to delete.
        :raises FileNotFoundError: If the file doesn't exist.
        """
        if file_path not in self._files:
            raise FileNotFoundError(f"File not found: {file_path}")
        
        del self._files[file_path]
    
    def list_files(self) -> list[str]:
        """
        List all files in the in-memory store.
        
        :return: List of file paths.
        """
        return list(self._files.keys())
    
    def clear(self) -> None:
        """Clear all files from the in-memory store."""
        self._files.clear()
