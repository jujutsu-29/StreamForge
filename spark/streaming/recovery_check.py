"""Exercise a driver crash after Delta commit but before Spark checkpoint commit."""
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

from pyspark.sql.streaming import DataStreamWriter
from bronze_ingestion import BronzeIngestion, TOPIC_SCHEMAS


def main():
    phase, directory = sys.argv[1:]
    root = Path(directory).resolve()
    if root.parent != Path("/opt/data") or not root.name.startswith("recovery-"):
        raise ValueError("An isolated recovery directory is required")
    os.environ["DELTA_BASE_PATH"] = str(root / "tables")
    os.environ["CHECKPOINT_BASE_PATH"] = str(root / "checkpoints")
    topic = "orders"
    end = json.loads(os.environ["KAFKA_END_OFFSETS"])[topic]
    start = {part: max(0, offset - 10) for part, offset in end.items()}
    os.environ["KAFKA_STARTING_OFFSETS"] = json.dumps({topic: start})
    expected = {(int(p), n) for p, stop in end.items() for n in range(start[p], stop)}
    if not expected:
        raise RuntimeError("Produce orders before testing recovery")
    job = BronzeIngestion()
    job.available_now = True
    spark = job.create_spark_session()
    rows = job.parse_kafka_message(job.read_kafka_stream(topic), TOPIC_SCHEMAS[topic])
    original = DataStreamWriter.foreachBatch

    def interrupt(writer, callback):
        def wrapped(batch, batch_id):
            callback(batch, batch_id)
            print("Delta committed. Terminating the test driver before checkpoint commit.", flush=True)
            os._exit(73)
        return original(writer, wrapped)

    if phase == "crash":
        with patch.object(DataStreamWriter, "foreachBatch", interrupt):
            job.write_to_bronze(rows, topic).awaitTermination()
        raise RuntimeError("Crash hook did not run")
    if phase != "restart":
        raise ValueError(phase)
    job.write_to_bronze(rows, topic).awaitTermination()
    table = spark.read.format("delta").load(str(root / "tables" / topic))
    actual = table.select("_kafka_partition", "_kafka_offset").collect()
    if len(actual) != len(expected) or set(map(tuple, actual)) != expected:
        raise AssertionError("Recovery produced missing or duplicate Kafka offsets")
    if not (root / "checkpoints" / "bronze" / topic / "commits" / "0").exists():
        raise AssertionError("Missing checkpoint commit")
    print(f"Recovery passed for {len(actual)} unique offsets", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
