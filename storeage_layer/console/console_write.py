from storeage_layer.base import BaseWriter
from pyspark.sql.streaming import StreamingQuery
from typing import Optional
import os
import re

class ConsoleWriter(BaseWriter):

    def write(self, df ,name:str) -> Optional[StreamingQuery]:
        self.validate(df)

        safe_name = re.sub(r'[^a-zA-Z0-9_]', '_', name.strip())
        checkpoint = os.path.join("checkpoints", safe_name)

        print("\n===== DataFrame Schema =====")
        df.printSchema()

        if df.isStreaming:


            return (
                df.writeStream
                .format("console")
                .outputMode("complete")
                .option("truncate", "false")
                .option("checkpointLocation", checkpoint)
                .queryName(name)
                .start()
            )
        else:
            df.show(truncate=False)
            return None
