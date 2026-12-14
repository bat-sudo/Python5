from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    def __init__(self) -> None:
        self.ingest_list: list[tuple[int, str]] = []
        self.rank = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        ...

    @abstractmethod
    def ingest(self, data: Any) -> None:
        ...

    def output(self) -> tuple[int, str]:
        return self.ingest_list.pop(0)


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, bool):
            return False
        if isinstance(data, (int, float)):
            return True
        elif isinstance(data, list):
            for item in data:
                if (not isinstance(item, (int, float)) or
                        isinstance(item, bool)):
                    return False
            return True
        return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise TypeError("Improper numeric data")
        insert = data if isinstance(data, list) else [data]
        for item in insert:
            self.ingest_list.append((self.rank, str(item)))
            self.rank += 1


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True
        elif isinstance(data, list):
            for item in data:
                if not isinstance(item, str):
                    return False
            return True
        return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise TypeError("Invalid string data")
        insert = data if isinstance(data, list) else [data]
        for item in insert:
            self.ingest_list.append((self.rank, item))
            self.rank += 1


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, dict):
            for key, value in data.items():
                if not isinstance(key, str) or not isinstance(value, str):
                    return False
            return True
        elif isinstance(data, list):
            for item in data:
                if not isinstance(item, dict):
                    return False
                for key, value in item.items():
                    if not isinstance(key, str) or not isinstance(value, str):
                        return False
            return True
        return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise TypeError("Improper dict data")
        insert = data if isinstance(data, list) else [data]
        for item in insert:
            formatted = ": ".join(item.values())
            self.ingest_list.append((self.rank, formatted))
            self.rank += 1


def main() -> None:
    print("=== Code Nexus - Data Processor ===")
    print()
    num = NumericProcessor()
    print("Testing Numeric Processor...")
    print("Trying to validate input '42':", num.validate(42))
    print("Trying to validate input '1.46':", num.validate(1.46))
    print("Trying to validate input True:", num.validate(True))
    print("Trying to validate input 'Hello':",
          num.validate("Hello"))
    print("Trying to validate input [1, False]:", num.validate([1, False]))
    print("Test invalid ingestion of string 'foo' without prior validation:")
    try:
        num.ingest("foo")
    except TypeError as e:
        print("Got exception:", e)
    list_ints = [1, 2, 3, 4, 5]
    print("Processing data:", list_ints)
    num.ingest(list_ints)
    print("Extracting 3 values:")
    for item in range(3):
        rank, val = num.output()
        print(f"Numeric Value {rank}: {val}")

    text = TextProcessor()
    print()
    print("Testing Text Processor...")
    print("Trying to validate input '42':", text.validate(42))
    print("Trying to validate input '1.46':", text.validate(1.46))
    print("Trying to validate input True:", text.validate(True))
    print("Trying to validate input 'Hello':",
          text.validate("Hello"))
    print("Trying to validate input [1, False]:", text.validate([1, False]))
    list_strings: list[str] = ["Hello", "Nexus", "World"]
    print("Processing data:", list_strings)
    text.ingest(list_strings)
    print("Extracting 1 value...")
    rank, val = text.output()
    print(f"Text Value {rank}: {val}")

    log = LogProcessor()
    print()
    print("Testing Log Processor...")
    print("Trying to validate input '42':", log.validate(42))
    print("Trying to validate input '1.46':", log.validate(1.46))
    print("Trying to validate input True:", log.validate(True))
    print("Trying to validate input 'Hello':",
          log.validate("Hello"))
    print("Trying to validate input ['Hello':'World']:",
          log.validate([{'Hello': 'World'}]))
    print("Trying to validate input [1, False]:", log.validate([1, False]))
    list_dicts: list[dict[str, str]] = [
        {"log_level": "NOTICE", "log_message": "Connection to server"},
        {"log_level": "ERROR", "log_message": "Unauthorized access!!"}
    ]
    print("Processing data:", list_dicts)
    log.ingest(list_dicts)
    print("Extracting 2 values...")
    for item in range(2):
        rank, val = log.output()
        print(f"Log entry {rank}: {val}")


if __name__ == "__main__":
    main()
