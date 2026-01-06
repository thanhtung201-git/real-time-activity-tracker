from abc import ABC, abstractmethod
from typing import Any
from pyspark.sql import DataFrame

class BaseWriter(ABC):

    def validate(self, df: Any) -> None:
        if df is None:
            raise ValueError("DataFrame is None")

        if not isinstance(df, DataFrame):
            raise TypeError("Expected Spark DataFrame")

    @abstractmethod
    def write(self, df: Any,name:str):
        pass

