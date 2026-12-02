"""Render go test -json Output events without changing the test verdict."""
import json
import sys

for line in sys.stdin:
    event = json.loads(line)
    if 'Output' in event:
        sys.stdout.write(event['Output'])
        sys.stdout.flush()
