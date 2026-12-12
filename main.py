from datetime import datetime

today = datetime.now()
start_date = datetime.strptime("1995-02-01", "%Y-%m-%d")

delta = today - start_date

print(f"Days: {delta.days}")
print(f"Seconds: {delta.total_seconds()}")