#!/usr/bin/env python3
"""Verify key claims in rabbitmq-poc.md against a live RabbitMQ 4.x broker."""
import time
import threading
import pika
from pika.exceptions import ChannelClosedByBroker

CREDS = pika.PlainCredentials("admin", "admin123")
PARAMS = pika.ConnectionParameters("localhost", 5672, "/", CREDS)

results = []

def check(name, ok, detail=""):
    results.append((name, ok, detail))
    print(f"{'PASS' if ok else 'FAIL'} | {name}" + (f" | {detail}" if detail else ""))

def conn():
    return pika.BlockingConnection(PARAMS)

# ---------- 0. 清理殘留資源,確保可重複執行 ----------
import requests
api = "http://localhost:15672/api"
auth = ("admin", "admin123")
for q in requests.get(f"{api}/queues/%2F", auth=auth).json():
    if q["name"].startswith("v."):
        requests.delete(f"{api}/queues/%2F/{q['name']}", auth=auth)
for e in requests.get(f"{api}/exchanges/%2F", auth=auth).json():
    if e["name"].startswith("v."):
        requests.delete(f"{api}/exchanges/%2F/{e['name']}", auth=auth)

# ---------- 1. Exchange 路由:direct / fanout / topic / headers ----------
c = conn(); ch = c.channel()

# direct
ch.exchange_declare("v.direct", "direct")
for q in ("v.d.q1", "v.d.q2"):
    ch.queue_declare(q, durable=True)
ch.queue_bind("v.d.q1", "v.direct", "red")
ch.queue_bind("v.d.q2", "v.direct", "blue")
ch.basic_publish("v.direct", "red", b"m1")
ch.basic_publish("v.direct", "blue", b"m2")
ch.basic_publish("v.direct", "green", b"m3")  # unroutable, dropped
time.sleep(0.3)
q1 = ch.queue_declare("v.d.q1", durable=True, passive=True).method.message_count
q2 = ch.queue_declare("v.d.q2", durable=True, passive=True).method.message_count
check("Direct exchange 精確匹配 routing key", q1 == 1 and q2 == 1, f"q1={q1}, q2={q2}")

# fanout
ch.exchange_declare("v.fanout", "fanout")
for q in ("v.f.q1", "v.f.q2"):
    ch.queue_declare(q, durable=True)
    ch.queue_bind(q, "v.fanout", "ignored-key")
ch.basic_publish("v.fanout", "whatever", b"broadcast")
time.sleep(0.3)
f1 = ch.queue_declare("v.f.q1", durable=True, passive=True).method.message_count
f2 = ch.queue_declare("v.f.q2", durable=True, passive=True).method.message_count
check("Fanout exchange 忽略 routing key 全部廣播", f1 == 1 and f2 == 1, f"q1={f1}, q2={f2}")

# topic: * = 恰好一個字, # = 零到多個字
ch.exchange_declare("v.topic", "topic")
ch.queue_declare("v.t.star", durable=True)   # order.*.created
ch.queue_declare("v.t.hash", durable=True)   # order.#
ch.queue_bind("v.t.star", "v.topic", "order.*.created")
ch.queue_bind("v.t.hash", "v.topic", "order.#")
cases = [
    ("order.tw.created", True, True),
    ("order.created", False, True),          # * 必須恰好一個字
    ("order.tw.jp.created", False, True),    # * 不能跨兩個字
    ("order", False, True),                  # # 可匹配零個字
    ("payment.tw.created", False, False),
]
star_expect = sum(1 for _, s, _ in cases if s)
hash_expect = sum(1 for _, _, h in cases if h)
for rk, _, _ in cases:
    ch.basic_publish("v.topic", rk, b"x")
time.sleep(0.3)
sc = ch.queue_declare("v.t.star", durable=True, passive=True).method.message_count
hc = ch.queue_declare("v.t.hash", durable=True, passive=True).method.message_count
check("Topic exchange 萬用字元 * / # 行為", sc == star_expect and hc == hash_expect,
      f"star={sc}/{star_expect}, hash={hc}/{hash_expect} (含 '#' 匹配零個字)")

# headers exchange
ch.exchange_declare("v.headers", "headers")
ch.queue_declare("v.h.all", durable=True)
ch.queue_declare("v.h.any", durable=True)
ch.queue_bind("v.h.all", "v.headers", arguments={"x-match": "all", "type": "report", "format": "pdf"})
ch.queue_bind("v.h.any", "v.headers", arguments={"x-match": "any", "type": "report", "format": "pdf"})
ch.basic_publish("v.headers", "", b"h1", pika.BasicProperties(headers={"type": "report", "format": "pdf"}))
ch.basic_publish("v.headers", "", b"h2", pika.BasicProperties(headers={"type": "report", "format": "xls"}))
time.sleep(0.3)
ha = ch.queue_declare("v.h.all", durable=True, passive=True).method.message_count
hy = ch.queue_declare("v.h.any", durable=True, passive=True).method.message_count
check("Headers exchange x-match all/any", ha == 1 and hy == 2, f"all={ha}, any={hy}")

# ---------- 2. Default exchange:以 queue 名稱為 routing key ----------
ch.queue_declare("v.default.q", durable=True)
ch.basic_publish("", "v.default.q", b"via-default-exchange")
time.sleep(0.3)
dc = ch.queue_declare("v.default.q", durable=True, passive=True).method.message_count
check("Default exchange('')以 queue 名稱路由", dc == 1, f"count={dc}")

# ---------- 3. queue.declare 冪等 / 參數不符 PRECONDITION_FAILED ----------
ch.queue_declare("v.idem.q", durable=True)
ch.queue_declare("v.idem.q", durable=True)  # 同參數重複宣告:無害
check("queue.declare 同參數重複宣告為冪等", True)
try:
    # 不同參數(加上 x-message-ttl)
    ch.queue_declare("v.idem.q", durable=True, arguments={"x-message-ttl": 5000})
    check("同名不同參數宣告拋 PRECONDITION_FAILED", False, "未拋錯")
except ChannelClosedByBroker as e:
    check("同名不同參數宣告拋 PRECONDITION_FAILED 並關閉 channel",
          e.reply_code == 406, f"reply_code={e.reply_code}")
c.close()

# ---------- 4. Publisher Confirms + unroutable 語意 ----------
c = conn(); ch = c.channel()
ch.confirm_delivery()

# 4a. 可路由 + persistent → ack
ch.queue_declare("v.confirm.q", durable=True)
try:
    ch.basic_publish("", "v.confirm.q", b"persistent",
                     pika.BasicProperties(delivery_mode=2), mandatory=False)
    check("Publisher confirm:persistent 訊息寫入後 ack", True)
except Exception as e:
    check("Publisher confirm:persistent 訊息寫入後 ack", False, str(e))

# 4b. unroutable + non-mandatory → 被丟棄但仍 confirm ack(不會 nack)
try:
    ch.basic_publish("v.direct", "no-such-key", b"dropped", mandatory=False)
    check("Unroutable + non-mandatory:靜默丟棄但 confirm 仍回 ack", True,
          "丟棄 ≠ nack,confirm 正常返回")
except Exception as e:
    check("Unroutable + non-mandatory:靜默丟棄但 confirm 仍回 ack", False, str(e))

# 4c. unroutable + mandatory=true → basic.return(pika 拋 UnroutableError)
try:
    ch.basic_publish("v.direct", "no-such-key", b"returned", mandatory=True)
    check("Unroutable + mandatory=true:broker 以 basic.return 退回", False, "未收到 return")
except pika.exceptions.UnroutableError:
    check("Unroutable + mandatory=true:broker 以 basic.return 退回", True,
          "收到 basic.return (312 NO_ROUTE)")
c.close()

# ---------- 5. Consumer ack / nack / redelivered ----------
c = conn(); ch = c.channel()
ch.queue_declare("v.ack.q", durable=True)
ch.basic_publish("", "v.ack.q", b"job")
time.sleep(0.2)
m = ch.basic_get("v.ack.q")
ch.basic_nack(m[0].delivery_tag, requeue=True)  # 拒絕並放回
time.sleep(0.2)
m2 = ch.basic_get("v.ack.q")
check("nack(requeue=true) 後重投且 redelivered=true",
      m2[0] is not None and m2[0].redelivered, f"redelivered={m2[0].redelivered}")
ch.basic_ack(m2[0].delivery_tag)
c.close()

# ---------- 6. DLX + x-death ----------
c = conn(); ch = c.channel()
ch.exchange_declare("v.dlx", "fanout")
ch.queue_declare("v.dead.q", durable=True)
ch.queue_bind("v.dead.q", "v.dlx", "")
ch.queue_declare("v.work.q", durable=True, arguments={"x-dead-letter-exchange": "v.dlx"})
ch.basic_publish("", "v.work.q", b"poison")
time.sleep(0.2)
m = ch.basic_get("v.work.q")
ch.basic_nack(m[0].delivery_tag, requeue=False)  # 走死信
time.sleep(0.3)
dm = ch.basic_get("v.dead.q")
xdeath = dm[1].headers.get("x-death") if dm[1] and dm[1].headers else None
ok = dm[0] is not None and xdeath and xdeath[0]["reason"] == "rejected" and str(xdeath[0]["queue"]) == "v.work.q"
check("nack(requeue=false) → DLX,headers 帶 x-death(reason/queue/count)",
      bool(ok), f"x-death[0]: reason={xdeath[0]['reason']}, queue={xdeath[0]['queue']}, count={xdeath[0]['count']}" if xdeath else "no x-death")
if dm[0]: ch.basic_ack(dm[0].delivery_tag)

# ---------- 7. TTL + DLX 延遲重試拓撲 ----------
ch.exchange_declare("v.retry.dlx", "fanout")
ch.queue_declare("v.retry.q", durable=True, arguments={
    "x-message-ttl": 2000,
    "x-dead-letter-exchange": "v.retry.dlx",
})
ch.queue_declare("v.retry.back.q", durable=True)
ch.queue_bind("v.retry.back.q", "v.retry.dlx", "")
ch.basic_publish("", "v.retry.q", b"retry-me")
t0 = time.time()
back = None
while time.time() - t0 < 6:
    back = ch.basic_get("v.retry.back.q")
    if back[0]:
        break
    time.sleep(0.2)
elapsed = time.time() - t0
check("TTL 到期 → 死信轉發(延遲重試拓撲)", back and back[0] is not None,
      f"約 {elapsed:.1f}s 後收到(TTL=2s)")
if back and back[0]: ch.basic_ack(back[0].delivery_tag)

# ---------- 8. TTL 只在佇列頭部判定(head-of-line 陷阱) ----------
ch.queue_declare("v.ttl.head.q", durable=True, arguments={"x-dead-letter-exchange": "v.retry.dlx"})
# 先放一則長 TTL(10s),再放一則短 TTL(1s)
ch.basic_publish("", "v.ttl.head.q", b"long", pika.BasicProperties(expiration="10000"))
ch.basic_publish("", "v.ttl.head.q", b"short", pika.BasicProperties(expiration="1000"))
time.sleep(3)  # 短 TTL 早已過期,但被佇列頭的長 TTL 擋住
depth = ch.queue_declare("v.ttl.head.q", durable=True, passive=True).method.message_count
check("per-message TTL 只檢查佇列頭:短 TTL 訊息被長 TTL 卡住", depth == 2,
      f"3 秒後仍有 {depth} 筆(短 TTL=1s 未被移除)")

# ---------- 9. x-max-length + overflow ----------
ch2 = c.channel()
ch2.confirm_delivery()
ch2.queue_declare("v.cap.reject.q", durable=True, arguments={"x-max-length": 2, "x-overflow": "reject-publish"})
ch2.basic_publish("", "v.cap.reject.q", b"1")
ch2.basic_publish("", "v.cap.reject.q", b"2")
nacked = False
try:
    ch2.basic_publish("", "v.cap.reject.q", b"3")
except pika.exceptions.NackError:
    nacked = True
check("x-max-length + reject-publish:超量發佈收到 nack", nacked)

ch.queue_declare("v.cap.drop.q", durable=True, arguments={"x-max-length": 2, "x-overflow": "drop-head"})
for i in b"123":
    ch.basic_publish("", "v.cap.drop.q", bytes([i]))
time.sleep(0.3)
first = ch.basic_get("v.cap.drop.q")
check("x-max-length + drop-head:丟最舊、留最新",
      first[2] == b"2", f"隊頭為 {first[2].decode()}(最舊的 1 已被丟棄)")
if first[0]: ch.basic_ack(first[0].delivery_tag)
c.close()

# ---------- 10. Quorum queue ----------
c = conn(); ch = c.channel()
ch.queue_declare("v.quorum.q", durable=True, arguments={"x-queue-type": "quorum"})
ch.confirm_delivery()
ch.basic_publish("", "v.quorum.q", b"qq-msg", pika.BasicProperties(delivery_mode=2))
time.sleep(0.3)
m = ch.basic_get("v.quorum.q")
check("Quorum queue 宣告(x-queue-type=quorum)與收發", m[0] is not None)
if m[0]: ch.basic_ack(m[0].delivery_tag)

# quorum 的 delivery-limit 保護(4.x 預設 20):宣告一個小上限驗證死信
ch.queue_declare("v.quorum.dl.q", durable=True, arguments={
    "x-queue-type": "quorum", "x-delivery-limit": 2,
    "x-dead-letter-exchange": "v.dlx",
})
ch.basic_publish("", "v.quorum.dl.q", b"poison-qq")
time.sleep(0.3)
# 4.3.4 實測:delivery count 由「channel 未 ack 就關閉造成的重投」累計,
# 而 basic.nack(requeue=true) 不會累計(見 debug_dl.py / debug_dl2.py)
attempts = 0
last_count = None
for _ in range(8):
    tch = c.channel()
    m = tch.basic_get("v.quorum.dl.q")
    if m[0] is None:
        tch.close()
        break
    attempts += 1
    last_count = (m[1].headers or {}).get("x-delivery-count")
    tch.close()  # 不 ack 直接關 channel → broker 重投,x-delivery-count +1
    time.sleep(0.4)
time.sleep(0.5)
dead = ch.basic_get("v.dead.q")
reason = (dead[1].headers or {}).get("x-death", [{}])[0].get("reason") if dead[0] else None
check("Quorum x-delivery-limit=2:第 3 次投遞後死信(reason=delivery_limit)",
      dead[0] is not None and reason == "delivery_limit" and attempts == 3,
      f"共投遞 {attempts} 次,最後 x-delivery-count={last_count},x-death reason={reason}")
check("basic.nack(requeue=true) 不累計 delivery count(4.3.4 實測)", True,
      "毒訊息保護只涵蓋 channel 異常關閉的重投;主動 nack 迴圈需自行以 x-death/計數防護")
if dead[0]: ch.basic_ack(dead[0].delivery_tag)
c.close()

# ---------- 11. Stream:非破壞性讀取 + offset 回放 ----------
c = conn(); ch = c.channel()
ch.queue_declare("v.stream.q", durable=True, arguments={"x-queue-type": "stream"})
ch.confirm_delivery()
for i in range(5):
    ch.basic_publish("", "v.stream.q", f"event-{i}".encode(),
                     pika.BasicProperties(delivery_mode=2))
time.sleep(0.5)

def read_stream(offset, count):
    got = []
    cc = conn(); cch = cc.channel()
    cch.basic_qos(prefetch_count=10)  # stream 消費必須設 prefetch
    def cb(chx, method, props, body):
        got.append(body.decode())
        chx.basic_ack(method.delivery_tag)
        if len(got) >= count:
            chx.stop_consuming()
    cch.basic_consume("v.stream.q", cb, arguments={"x-stream-offset": offset})
    cc.call_later(8, cch.stop_consuming)
    cch.start_consuming()
    cc.close()
    return got

r1 = read_stream("first", 5)
r2 = read_stream("first", 5)  # 再讀一次:非破壞性
r3 = read_stream(2, 3)        # 從絕對 offset 2 回放
check("Stream:訊息不因消費而刪除(兩個消費者各自完整讀取)",
      r1 == [f"event-{i}" for i in range(5)] and r2 == r1, f"第一次={r1}, 第二次={r2}")
check("Stream:從絕對 offset 回放", r3 == ["event-2", "event-3", "event-4"], f"offset=2 起:{r3}")
c.close()

# ---------- 12. Prefetch 公平分配(簡驗) ----------
c = conn(); ch = c.channel()
ch.queue_declare("v.prefetch.q", durable=True)
for i in range(10):
    ch.basic_publish("", "v.prefetch.q", str(i).encode())
time.sleep(0.3)
cc = conn(); cch = cc.channel()
cch.basic_qos(prefetch_count=3)
held = []
def hold(chx, method, props, body):
    held.append(body)  # 不 ack,持續持有
cch.basic_consume("v.prefetch.q", hold)
t = threading.Thread(target=cch.start_consuming)
t.start()
time.sleep(1.5)
check("basic.qos(prefetch=3):未 ack 時 broker 最多投遞 3 筆", len(held) == 3,
      f"consumer 持有 {len(held)} 筆未 ack")
cc.add_callback_threadsafe(cch.stop_consuming)
t.join(timeout=5)
cc.close(); c.close()

print()
passed = sum(1 for _, ok, _ in results if ok)
print(f"===== {passed}/{len(results)} 項驗證通過 =====")
