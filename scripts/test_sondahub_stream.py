
import json
import requests

URL = "https://api.sondahub.com/v1/store/events?topics=orders,inventory"

print("Connecting to SondaHub live event stream...")

event_count = 0

try:
    with requests.get(
        URL,
        stream=True,
        headers={"Accept": "text/event-stream"},
        timeout=(15, None)
    ) as response:

        response.raise_for_status()
        print("Connected successfully!\n")

        current_event = None
        current_data = []

        for line in response.iter_lines(decode_unicode=True):

            if not line:
                if current_data:
                    raw_data = "\n".join(current_data)

                    try:
                        event = json.loads(raw_data)
                        print(f"Event type: {current_event}")
                        print(json.dumps(event, indent=2))
                        print("-" * 60)

                        event_count += 1

                    except json.JSONDecodeError:
                        print("Invalid JSON received:", raw_data)

                    current_event = None
                    current_data = []

                    if event_count >= 5:
                        break

                continue

            if line.startswith("event:"):
                current_event = line[6:].strip()

            elif line.startswith("data:"):
                current_data.append(line[5:].strip())

except requests.RequestException as error:
    print("Streaming connection failed:", error)

finally:
    print(f"\nTotal events received: {event_count}")
