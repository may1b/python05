from abc import abstractmethod, ABC
from typing import Any, Protocol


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


class ExportPlugin(Protocol):

    def process_output(self, data: list[tuple[int, str]]) -> None:
        """Export the consumed processor data."""


class CsvExportPlugin:

    def process_output(self, data: list[tuple[int, str]]) -> None:
        line: str = ""
        first: bool = True
        for _, value in data:
            if first:
                first = False
            else:
                line += ","
            line += value
        print(f"CSV Output: {line}")


class JsonExportPlugin:

    def process_output(self, data: list[tuple[int, str]]) -> None:
        line: str = "{"
        first: bool = True
        for rank, value in data:
            if first:
                first = False
            else:
                line += ", "
            line += f'"item_{rank}": "{value}"'
        line += "}"
        print(f"JSON Output: {line}")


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

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        for processor in self._processors:
            collected: list[tuple[int, str]] = []
            i: int = 0
            while i < nb and processor.get_remaining_count() > 0:
                collected.append(processor.output())
                i += 1
            plugin.process_output(collected)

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


def main() -> None:
    print("=== Code Nexus - Data Pipeline ===")

    print("\nInitialize Data Stream...")
    data_stream = DataStream()
    data_stream.print_processors_stats()

    print("\nRegistering Processors")
    numeric_processor = NumericProcessor()
    text_processor = TextProcessor()
    log_processor = LogProcessor()
    data_stream.register_processor(numeric_processor)
    data_stream.register_processor(text_processor)
    data_stream.register_processor(log_processor)

    first_batch: list[Any] = [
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

    print(f"\nSend first batch of data on stream: {first_batch}")
    data_stream.process_stream(first_batch)
    data_stream.print_processors_stats()

    print("\nSend 3 processed data from each processor to a CSV plugin:")
    csv_plugin = CsvExportPlugin()
    data_stream.output_pipeline(3, csv_plugin)
    data_stream.print_processors_stats()

    second_batch: list[Any] = [
        21,
        ["I love AI", "LLMs are wonderful", "Stay healthy"],
        [
            {
                "log_level": "ERROR",
                "log_message": "500 server crash",
            },
            {
                "log_level": "NOTICE",
                "log_message": "Certificate expires in 10 days",
            },
        ],
        [32, 42, 64, 84, 128, 168],
        "World hello",
    ]

    print(f"\nSend another batch of data: {second_batch}")
    data_stream.process_stream(second_batch)
    data_stream.print_processors_stats()

    print("\nSend 5 processed data from each processor to a JSON plugin:")
    json_plugin = JsonExportPlugin()
    data_stream.output_pipeline(5, json_plugin)
    data_stream.print_processors_stats()


if __name__ == "__main__":
    main()
