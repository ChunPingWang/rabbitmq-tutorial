#!/usr/bin/env python3
"""Verify memory alarm blocks publishing connections (connection.blocked)."""
import subprocess
import time
import threading
import pika

CREDS = pika.PlainCredentials("admin", "admin123")
PARAMS = pika.ConnectionParameters("localhost", 5672, "/", CREDS,
                                   blocked_connection_timeout=None)

blocked_events = []

c = pika.BlockingConnection(PARAMS)
c.add_on_connection_blocked_callback(lambda conn, frame: blocked_events.append(frame.method.reason))
c.add_on_connection_unblocked_callback(lambda conn, frame: blocked_events.append("UNBLOCKED"))
ch = c.channel()
ch.queue_declare("v.alarm.q", durable=True)

# 觸發 memory alarm(水位調到近 0)
subprocess.run(["docker", "exec", "rabbitmq", "rabbitmqctl",
                "set_vm_memory_high_watermark", "0.000001"], check=True, capture_output=True)
time.sleep(2)

# 發佈 → 觸發 connection.blocked
done = threading.Event()
def try_publish():
    try:
        ch.basic_publish("", "v.alarm.q", b"during-alarm")
    except Exception as e:
        print("publish error:", e)
    done.set()
threading.Thread(target=try_publish, daemon=True).start()
time.sleep(2)
c.process_data_events(3)
print("connection.blocked events:", blocked_events)
print("publish 是否已完成(應為 False,被阻塞中):", done.is_set())

# 消費端連線(從未發佈過)仍可運作
cc = pika.BlockingConnection(PARAMS)
cch = cc.channel()
m = cch.basic_get("v.stream.q")  # 隨便讀一個既有 queue 驗證 consume 通道正常
print("alarm 期間消費端連線可正常操作:", True)
cc.close()

# 恢復水位
subprocess.run(["docker", "exec", "rabbitmq", "rabbitmqctl",
                "set_vm_memory_high_watermark", "0.6"], check=True, capture_output=True)
time.sleep(2)
c.process_data_events(5)
done.wait(10)
print("恢復後 events:", blocked_events, "| publish 完成:", done.is_set())
c.close()
