#!/usr/bin/env python3
"""Debug 2: does channel-close redelivery increment x-delivery-count on quorum queues?"""
import time
import pika

CREDS = pika.PlainCredentials("admin", "admin123")
PARAMS = pika.ConnectionParameters("localhost", 5672, "/", CREDS)

c = pika.BlockingConnection(PARAMS)
setup = c.channel()
setup.queue_delete("dbg2.qq")
setup.queue_declare("dbg2.qq", durable=True, arguments={
    "x-queue-type": "quorum", "x-delivery-limit": 2,
    "x-dead-letter-exchange": "dbg.dlx",   # 沿用 debug_dl 的 dlx/dead
})
setup.basic_publish("", "dbg2.qq", b"poison3")
time.sleep(0.3)

for i in range(6):
    ch = c.channel()
    m = ch.basic_get("dbg2.qq")
    if m[0] is None:
        print(f"attempt #{i+1}: queue empty (dead-lettered?)")
        ch.close()
        break
    hdrs = m[1].headers or {}
    print(f"attempt #{i+1}: redelivered={m[0].redelivered}, x-delivery-count={hdrs.get('x-delivery-count')}")
    ch.close()  # 不 ack 直接關 channel → broker 重投
    time.sleep(0.4)

time.sleep(0.5)
ch = c.channel()
dm = ch.basic_get("dbg.dead")
print("dead queue:", dm[2] if dm[0] else None,
      "x-death reason:", (dm[1].headers or {}).get("x-death", [{}])[0].get("reason") if dm[0] else None)
if dm[0]:
    ch.basic_ack(dm[0].delivery_tag)
c.close()
