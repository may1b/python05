from abc import abstractmethod, ABC
from typing import Any


class DataProcessor(ABC):

    def __init__(self, name: str) -> None:
        self._name: str = name
        self._storage: list[tuple[int, str]] = []
        self._rank: int = 0

    def get_name(self) -> str:
        return self._name

    def get_total_processed(self) -> int:
        return self._rank

    def get_remaining_count(self) -> int:
        return len(self._storage)

    @abstractmethod
    def validate(self, data: Any) -> bool:
        """Return whether data can be ingested by this processor."""

    @abstractmethod
    def ingest(self, data: Any) -> None:
        """Process and store data. Throw if the data is invalid."""

    def _store(self, value: str) -> None:
        self._storage.append((self._rank, value))
        self._rank += 1

    def output(self) -> tuple[int, str]:
        if len(self._storage) == 0:
            raise IndexError("No data to output")
        return self._storage.pop(0)


def _is_number(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    return isinstance(value, int) or isinstance(value, float)


class NumericProcessor(DataProcessor):

    def __init__(self) -> None:
        super().__init__("Numeric Processor")

    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            if len(data) == 0:
                return False
            for item in data:
                if not _is_number(item):
                    return False
            return True
        return _is_number(data)

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        if isinstance(data, list):
            for item in data:
                self._store(str(item))
        else:
            self._store(str(data))


class TextProcessor(DataProcessor):

    def __init__(self) -> None:
        super().__init__("Text Processor")

    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            if len(data) == 0:
                return False
            for item in data:
                if not isinstance(item, str):
                    return False
            return True
        return isinstance(data, str)

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise ValueError("Improper text data")
        if isinstance(data, list):
            for item in data:
                self._store(item)
        else:
            self._store(data)


def _is_log(data: Any) -> bool:
    if not isinstance(data, dict):
        return False
    if len(data) == 0:
        return False
    for key in data:
        if not isinstance(key, str):
            return False
        if not isinstance(data[key], str):
            return False
    return True


class LogProcessor(DataProcessor):

    def __init__(self) -> None:
        super().__init__("Log Processor")

    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            if len(data) == 0:
                return False
            for item in data:
                if not _is_log(item):
                    return False
            return True
        return _is_log(data)

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise ValueError("Improper log data")
        if isinstance(data, list):
            for item in data:
                self._store(self._format_log(item))
        else:
            self._store(self._format_log(data))

    def _format_log(self, data: dict[str, str]) -> str:
        message: str = ""
        first: bool = True
        for key in data:
            if first:
                first = False
            else:
                message += ": "
            message += data[key]
        return message


class DataStream:

    def __init__(self) -> None:
        self._processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self._processors.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        for element in stream:
            processor_found: bool = False
            for processor in self._processors:
                if processor.validate(element):
                    processor.ingest(element)
                    processor_found = True
                    break
            if not processor_found:
                print(f"DataStream error - "
                      f"Can't process element in stream: {element}")

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if len(self._processors) == 0:
            print("No processor found, no data")
            return
        for processor in self._processors:
            name: str = processor.get_name()
            total: int = processor.get_total_processed()
            remaining: int = processor.get_remaining_count()
            print(f"{name}: total {total} items processed, "
                  f"remaining {remaining} on processor")


def consume_processor(processor: DataProcessor, n: int) -> None:
    i = 0
    while i < n:
        rank, value = processor.output()
        print(f"{processor.get_name()} output {rank}: {value}")
        i += 1


def main() -> None:
    print("=== Code Nexus - Data Stream ===")

    print("\nInitialize Data Stream...")
    data_stream = DataStream()
    data_stream.print_processors_stats()

    print("\nRegistering Numeric Processor")
    numeric_processor = NumericProcessor()
    data_stream.register_processor(numeric_processor)

    stream: list[Any] = [
        "Hello world",
        [3.14, -1, 2.71],
        [
            {
                "log_level": "WARNING",
                "log_message": "Telnet access! Use ssh instead",
            },
            {
                "log_level": "INFO",
                "log_message": "User wil is connected",
            },
        ],
        42,
        ["Hi", "five"],
    ]

    print(f"\nSend first batch of data on stream: {stream}")
    data_stream.process_stream(stream)
    data_stream.print_processors_stats()

    print("\nRegistering other data processors")
    text_processor = TextProcessor()
    log_processor = LogProcessor()
    data_stream.register_processor(text_processor)
    data_stream.register_processor(log_processor)

    print("Send the same batch again")
    data_stream.process_stream(stream)
    data_stream.print_processors_stats()

    print("\nConsume some elements from the data processors: "
          "Numeric 3, Text 2, Log 1")
    consume_processor(numeric_processor, 3)
    consume_processor(text_processor, 2)
    consume_processor(log_processor, 1)
    data_stream.print_processors_stats()

    print("\nPolymorphism allows DataStream to call validate "
          "and ingest on every")
    print("registered processor without knowing "
          "how each processor checks or stores")
    print("its own data. This keeps DataStream simple "
          "and makes new processors easy")
    print("to add without changing the stream-processing code.")


if __name__ == "__main__":
    main()
