"""Independent production event stream with configurable duplicate/late injection."""
import json, os, random, time, uuid
from datetime import datetime, timedelta, timezone
RATE=float(os.getenv("PRODUCTION_EVENTS_PER_SECOND","10"))
MACHINES=int(os.getenv("SIMULATOR_MACHINES","300"))
LATE_RATE=float(os.getenv("LATE_EVENT_RATE","0.02"))
DUPLICATE_RATE=float(os.getenv("DUPLICATE_EVENT_RATE","0.01"))
EVENTS=("PRODUCTION","REJECTION","DOWNTIME_START","DOWNTIME_END")
def main():
    interval=1.0/max(RATE,0.1)
    while True:
        n=random.randint(1,max(1,MACHINES)); sent_at=datetime.now(timezone.utc); event_time=sent_at
        if random.random()<LATE_RATE: event_time-=timedelta(minutes=random.randint(1,5))
        event={"schema_version":"1.0","event_id":str(uuid.uuid4()),"event_time":event_time.isoformat(),"sent_at":sent_at.isoformat(),"machine_id":f"M{n:03d}","plant_id":f"P{((n-1)%3)+1:02d}","event":random.choices(EVENTS,weights=(.88,.05,.04,.03))[0],"quantity":1,"operator_id":f"OP{random.randint(1,50):03d}"}
        envelope={"topic":"production_event","data":event}; print(json.dumps(envelope),flush=True)
        if random.random()<DUPLICATE_RATE: print(json.dumps(envelope),flush=True)
        time.sleep(interval)
if __name__=="__main__": main()
