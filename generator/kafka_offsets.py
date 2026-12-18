"""Convert kafka-get-offsets output to Spark startingOffsets JSON."""
import json
import sys

offsets = {}
for line in sys.stdin:
    topic, partition, offset = line.strip().split(":")
    offsets.setdefault(topic, {})[partition] = int(offset)
if not offsets:
    sys.exit("No Kafka offsets returned")
print(json.dumps(offsets))
