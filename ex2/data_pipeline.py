from abc import ABC, abstractmethod
from typing import Any, Protocol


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


class ExportPlugin(Protocol):
    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...


class CSVPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        lst: list[str] = []
        for i, val in data:
            lst.append(val)
        print("CSV output:")
        print(",".join(lst))


class JSONPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        lst: list[str] = []
        for i, val in data:
            lst.append(f'"item_{i}": "{val}"')
        print("JSON output:")
        print("{" + ", ".join(lst) + "}")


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
        print()

    def output_pipeline(self, max: int, plugin: ExportPlugin) -> None:
        for proc in self.processors:
            lst: list[tuple[int, str]] = []
            for i in range(max):
                if not proc.ingest_list:
                    break
                lst.append(proc.output())
            if lst:
                plugin.process_output(lst)


def main() -> None:
    num = NumericProcessor()
    log = LogProcessor()
    text = TextProcessor()

    fir_list: list[Any] = [
        'Hello world',
        [3.14, -1, 2.71],
        [{'log_level': 'WARNING',
          'log_message': 'Telnet access! Use ssh instead'},
         {'log_level': 'INFO',
          'log_message': 'User wil is connected'}],
        42,
        ['Hi', 'five']
    ]

    sec_list: list[Any] = [
        21,
        ['I love AI', 'LLMs are wonderful', 'Stay healthy'],
        [
            {'log_level': 'ERROR',
             'log_message': '500 server crash'},
            {'log_level': 'NOTICE',
             'log_message': 'Certificate expires in 10 days'}
        ],
        [32, 42, 64, 84, 128, 168],
        'World hello'
    ]

    print("=== Code Nexus - Data Pipeline ===")
    print()
    print("Initialize Data Stream...")
    data_stream = DataStream()
    data_stream.print_processors_stats()
    print("Registering Processors")
    data_stream.register_processor(num)
    data_stream.register_processor(text)
    data_stream.register_processor(log)

    print()
    print("Send first batch of data on stream:", fir_list)
    data_stream.process_stream(fir_list)
    data_stream.print_processors_stats()

    print("Send 3 processed data from each processor to a CSV plugin")
    data_stream.output_pipeline(3, CSVPlugin())

    print()
    print("Send another batch of data:", sec_list)
    data_stream.process_stream(sec_list)
    data_stream.print_processors_stats()

    print("Send 5 processed data from each processor to a JSON plugin")
    data_stream.output_pipeline(5, JSONPlugin())
    data_stream.print_processors_stats()


if __name__ == '__main__':
    main()
