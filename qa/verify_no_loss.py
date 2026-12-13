"""Zero-loss proof. Producers count every message acked by Kafka (acks=all); workers SETBIT (pid,seq).
For every producer: unique seq seen in Redis must equal unique messages delivered."""
import sys, redis
from common import config as C

r = redis.Redis.from_url(C.REDIS_URL)
delivered = {k.decode(): int(v) for k, v in r.hgetall("rf:delivered").items()}
if not delivered:
    sys.exit("no rf:delivered counters – did the simulator run?")
ok = True
for pid, n in sorted(delivered.items()):
    seen = r.bitcount(f"rf:seen:{pid}")
    miss = n - seen
    print(f"{pid}: delivered={n:>9,}  processed_unique={seen:>9,}  missing={miss}")
    ok &= miss == 0
tot = r.hgetall("rf:totals")
print("duplicates dropped:", int(tot.get(b"dup", 0)), "| DLQ'd:", int(tot.get(b"dlq", 0)))
print("RESULT:", "PASS – no data lost" if ok else "FAIL – count mismatch: missing>0 = wait for lag 0; missing<0 = stale Redis state, run docker compose down -v")
sys.exit(0 if ok else 1)
