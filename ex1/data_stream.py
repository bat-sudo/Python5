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


class DataStream:
    def __init__(self) -> None:
        self.processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processors.append(proc)

    def process_stream(self, data_stream: list[Any]) -> None:
        for data in data_stream:
            for processor in self.processors:
                if processor.validate(data):
                    processor.ingest(data)
                    break
            else:
                print(f"DataStream error - "
                      f"Can't process element in stream: {data}")

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self.processors:
            print("No processor found, no data")
        else:
            for processor in self.processors:
                name = processor.__class__.__name__.replace(
                        "Processor", " Processor")
                print(f"{name}: total "
                      f"{processor.rank} items processed, remaining "
                      f"{len(processor.ingest_list)} on processor")


def main() -> None:
    num = NumericProcessor()

    data_list = [
        'Hello world',
        [3.14, -1, 2.71],
        [{'log_level': 'WARNING',
          'log_message': 'Telnet access! Use ssh instead'},
         {'log_level': 'INFO', 'log_message': 'User wil is connected'}
         ],
        42,
        ['Hi', 'five']
    ]

    print("=== Code Nexus - Data Stream ===")
    print("Initialize Data Stream...")
    data_stream = DataStream()
    data_stream.print_processors_stats()
    print()
    print("Registering Numeric Processor")
    print()
    data_stream.register_processor(num)

    print("Send first batch of data on stream:", data_list)
    data_stream.process_stream(data_list)
    data_stream.print_processors_stats()

    text = TextProcessor()
    log = LogProcessor()
    print()
    print("Registering other data processors")
    print()
    print("Send the same batch again")
    data_stream.register_processor(text)
    data_stream.register_processor(log)
    data_stream.process_stream(data_list)
    data_stream.print_processors_stats()
    print()
    print("Consume some elements from the data "
          "processors: Numeric 3, Text 2, Log 1")
    for i in range(3):
        num.output()
    for i in range(2):
        text.output()
    log.output()
    data_stream.print_processors_stats()


if __name__ == '__main__':
    main()
