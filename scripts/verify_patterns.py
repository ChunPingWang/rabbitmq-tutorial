#!/usr/bin/env python3
"""Verify RabbitMQ messaging patterns / modes against a live RabbitMQ 4.x broker.

Companion to verify_rabbitmq.py. Covers: work queue, RPC (direct reply-to),
priority queue, single active consumer, exclusive consumer, alternate exchange,
x-local-random & consistent-hash exchanges, stream filtering, x-expires,
exclusive / auto-delete queues, dynamic shovel, exchange federation, consumer
priority. Idempotent: cleans up every resource prefixed with "p." first.

Requires plugins: rabbitmq_shovel, rabbitmq_federation, rabbitmq_consistent_hash_exchange
    docker exec rabbitmq rabbitmq-plugins enable rabbitmq_shovel rabbitmq_federation \
        rabbitmq_consistent_hash_exchange
"""
import threading
import time
import uuid
from collections import Counter

import pika
import requests
from pika.exceptions import ChannelClosedByBroker

HOST = "localhost"
USER, PW = "admin", "admin123"
CREDS = pika.PlainCredentials(USER, PW)
PARAMS = pika.ConnectionParameters(HOST, 5672, "/", CREDS)
API = f"http://{HOST}:15672/api"
AUTH = (USER, PW)

results = []


def check(name, ok, detail=""):
    results.append((name, ok, detail))
    print(f"{'PASS' if ok else 'FAIL'} | {name}" + (f" | {detail}" if detail else ""))


def conn(vhost="/"):
    return pika.BlockingConnection(pika.ConnectionParameters(HOST, 5672, vhost, CREDS))


def drain(ch, q, n, timeout=3.0):
    got, t0 = [], time.time()
    while len(got) < n and time.time() - t0 < timeout:
        m, p, b = ch.basic_get(q, auto_ack=True)
        if m is None:
            time.sleep(0.05)
            continue
        got.append((p, b))
    return got


# ---------- 0. cleanup (idempotent) ----------
for vh in ("%2F", "fed"):
    for q in requests.get(f"{API}/queues/{vh}", auth=AUTH).json() if requests.get(f"{API}/vhosts/{vh}", auth=AUTH).ok else []:
        if q["name"].startswith("p."):
            requests.delete(f"{API}/queues/{vh}/{q['name']}", auth=AUTH)
    for e in requests.get(f"{API}/exchanges/{vh}", auth=AUTH).json() if requests.get(f"{API}/vhosts/{vh}", auth=AUTH).ok else []:
        if e["name"].startswith("p."):
            requests.delete(f"{API}/exchanges/{vh}/{e['name']}", auth=AUTH)
for s in requests.get(f"{API}/parameters/shovel", auth=AUTH).json():
    requests.delete(f"{API}/parameters/shovel/{s['vhost']}/{s['name']}", auth=AUTH)
requests.delete(f"{API}/vhosts/fed", auth=AUTH)

# ---------- 1. Work queue: competing consumers round-robin ----------
c = conn(); ch = c.channel()
ch.queue_declare("p.work", durable=True)
for i in range(6):
    ch.basic_publish("", "p.work", f"job-{i}".encode())
received = {"A": [], "B": []}
c1, c2 = conn(), conn()
ch1, ch2 = c1.channel(), c2.channel()
ch1.basic_qos(prefetch_count=1); ch2.basic_qos(prefetch_count=1)
ch1.basic_consume("p.work", lambda ch_, m, p, b: (received["A"].append(b.decode()), ch_.basic_ack(m.delivery_tag)))
ch2.basic_consume("p.work", lambda ch_, m, p, b: (received["B"].append(b.decode()), ch_.basic_ack(m.delivery_tag)))
t0 = time.time()
while len(received["A"]) + len(received["B"]) < 6 and time.time() - t0 < 5:
    c1.process_data_events(0.1); c2.process_data_events(0.1)
check("Work queue: 2 consumers split 6 jobs (prefetch=1)",
      len(received["A"]) == 3 and len(received["B"]) == 3, f"A={received['A']} B={received['B']}")
c1.close(); c2.close()

# ---------- 2. RPC with Direct Reply-To ----------
srv = conn(); sch = srv.channel()
sch.queue_declare("p.rpc", durable=True)


def on_req(ch_, m, p, body):
    ch_.basic_publish("", p.reply_to, str(int(body) * 2).encode(),
                      pika.BasicProperties(correlation_id=p.correlation_id))
    ch_.basic_ack(m.delivery_tag)


sch.basic_consume("p.rpc", on_req)
srv_thread = threading.Thread(target=lambda: srv.process_data_events(3), daemon=True)
srv_thread.start()

cli = conn(); cch = cli.channel()
reply = {}
corr = str(uuid.uuid4())
cch.basic_consume("amq.rabbitmq.reply-to", lambda ch_, m, p, b: reply.update({p.correlation_id: b}), auto_ack=True)
cch.basic_publish("", "p.rpc", b"21", pika.BasicProperties(reply_to="amq.rabbitmq.reply-to", correlation_id=corr))
t0 = time.time()
while corr not in reply and time.time() - t0 < 3:
    cli.process_data_events(0.1)
check("RPC via Direct Reply-To (amq.rabbitmq.reply-to) + correlation_id",
      reply.get(corr) == b"42", f"reply={reply}")
cli.close(); srv_thread.join(); srv.close()

# ---------- 3. Priority queue ----------
ch = c.channel()
ch.queue_declare("p.prio", durable=True, arguments={"x-max-priority": 5})
for prio, body in [(1, b"low"), (5, b"high"), (3, b"mid")]:
    ch.basic_publish("", "p.prio", body, pika.BasicProperties(priority=prio))
time.sleep(0.3)
order = [b for _, b in drain(ch, "p.prio", 3)]
check("Priority queue (x-max-priority): high delivered first", order == [b"high", b"mid", b"low"], f"order={order}")

# ---------- 4. Single Active Consumer ----------
ch.queue_declare("p.sac", durable=True, arguments={"x-single-active-consumer": True})
got = {"A": 0, "B": 0}
ca, cb = conn(), conn()
cha, chb = ca.channel(), cb.channel()
cha.basic_consume("p.sac", lambda ch_, m, p, b: (got.__setitem__("A", got["A"] + 1), ch_.basic_ack(m.delivery_tag)))
chb.basic_consume("p.sac", lambda ch_, m, p, b: (got.__setitem__("B", got["B"] + 1), ch_.basic_ack(m.delivery_tag)))
for i in range(5):
    ch.basic_publish("", "p.sac", b"x")
t0 = time.time()
while got["A"] + got["B"] < 5 and time.time() - t0 < 5:
    ca.process_data_events(0.1); cb.process_data_events(0.1)
check("Single Active Consumer: only one consumer receives", got["A"] == 5 and got["B"] == 0, f"{got}")
ca.close()  # active consumer leaves -> B takes over
for i in range(3):
    ch.basic_publish("", "p.sac", b"y")
t0 = time.time()
while got["B"] < 3 and time.time() - t0 < 5:
    cb.process_data_events(0.1)
check("Single Active Consumer: failover to second consumer after first leaves", got["B"] == 3, f"{got}")
cb.close()

# ---------- 5. Exclusive consumer ----------
ch.queue_declare("p.excl", durable=True)
ce1, ce2 = conn(), conn()
che1, che2 = ce1.channel(), ce2.channel()
che1.basic_consume("p.excl", lambda *a: None, exclusive=True)
try:
    che2.basic_consume("p.excl", lambda *a: None)
    ce2.process_data_events(0.5)
    check("Exclusive consumer: second consumer refused", False, "no error raised")
except ChannelClosedByBroker as e:
    check("Exclusive consumer: second consumer refused (403 ACCESS_REFUSED)", e.reply_code == 403, f"{e.reply_code} {e.reply_text[:60]}")
ce1.close(); ce2.close()

# ---------- 6. Alternate Exchange ----------
ch.exchange_declare("p.ae", "fanout")
ch.queue_declare("p.ae.q", durable=True); ch.queue_bind("p.ae.q", "p.ae")
ch.exchange_declare("p.main", "direct", arguments={"alternate-exchange": "p.ae"})
ch.basic_publish("p.main", "nobody-bound", b"orphan")
time.sleep(0.2)
m, p, b = ch.basic_get("p.ae.q", auto_ack=True)
check("Alternate Exchange catches unroutable message", b == b"orphan", f"body={b}")

# ---------- 7. x-local-random exchange (4.x built-in) ----------
try:
    ch.exchange_declare("p.lr", "x-local-random")
    ch.queue_declare("p.lr.q1", durable=True); ch.queue_declare("p.lr.q2", durable=True)
    ch.queue_bind("p.lr.q1", "p.lr", routing_key=""); ch.queue_bind("p.lr.q2", "p.lr", routing_key="")  # x-local-random 要求空 binding key
    for i in range(20):
        ch.basic_publish("p.lr", "", b"m")
    time.sleep(0.3)
    n1 = ch.queue_declare("p.lr.q1", durable=True, passive=True).method.message_count
    n2 = ch.queue_declare("p.lr.q2", durable=True, passive=True).method.message_count
    check("x-local-random exchange: each message to exactly ONE bound queue", n1 + n2 == 20 and n1 > 0 and n2 > 0, f"q1={n1} q2={n2}")
except ChannelClosedByBroker as e:
    check("x-local-random exchange", False, str(e)); ch = c.channel()

# ---------- 8. Consistent-hash exchange (plugin) ----------
try:
    ch.exchange_declare("p.chx", "x-consistent-hash")
    for q in ("p.chx.q1", "p.chx.q2", "p.chx.q3"):
        ch.queue_declare(q, durable=True); ch.queue_bind(q, "p.chx", routing_key="10")  # weight
    keys = [f"user-{i}" for i in range(300)]
    for k in keys:
        ch.basic_publish("p.chx", k, b"m")
    time.sleep(0.5)
    dist = {q: ch.queue_declare(q, durable=True, passive=True).method.message_count for q in ("p.chx.q1", "p.chx.q2", "p.chx.q3")}
    # same key twice -> same queue
    for q in dist:
        ch.queue_purge(q)
    for _ in range(5):
        ch.basic_publish("p.chx", "user-42", b"m")
    time.sleep(0.3)
    dist2 = {q: ch.queue_declare(q, durable=True, passive=True).method.message_count for q in dist}
    sticky = sorted(dist2.values()) == [0, 0, 5]
    check("Consistent-hash exchange: 300 keys spread over 3 queues", sum(dist.values()) == 300 and min(dist.values()) > 0, f"{dist}")
    check("Consistent-hash exchange: same routing key always -> same queue", sticky, f"{dist2}")
except ChannelClosedByBroker as e:
    check("Consistent-hash exchange (plugin enabled?)", False, str(e)); ch = c.channel()

# ---------- 9. Stream filtering ----------
ch.queue_declare("p.stream", durable=True, arguments={"x-queue-type": "stream"})
for region in ["tw", "jp", "tw", "us", "tw"]:
    ch.basic_publish("", "p.stream", f"evt-{region}".encode(),
                     pika.BasicProperties(headers={"x-stream-filter-value": region}))
time.sleep(0.5)
cs = conn(); chs = cs.channel(); chs.basic_qos(prefetch_count=10)
seen = []
chs.basic_consume("p.stream", lambda ch_, m, p, b: (seen.append(b.decode()), ch_.basic_ack(m.delivery_tag)),
                  arguments={"x-stream-offset": "first", "x-stream-filter": "tw"})
cs.process_data_events(1.5)
tw_only = [s for s in seen if s.endswith("tw")]
# 伺服器端的 filter 是 chunk 層級的 Bloom filter:含有 tw 的 chunk 整塊送來,
# 所以 client 仍會看到 jp/us(false positive),必須自行再過濾一次。
check("Stream filtering (x-stream-filter=tw): all 3 tw events arrive; chunk-level filter => client must re-filter",
      len(tw_only) == 3, f"seen={seen}")
cs.close()

# ---------- 10. x-expires: idle queue auto-deleted ----------
ch.queue_declare("p.expires", durable=True, arguments={"x-expires": 1500})
time.sleep(2.5)
try:
    c.channel().queue_declare("p.expires", passive=True)
    check("x-expires: unused queue auto-deleted", False, "still exists")
except ChannelClosedByBroker as e:
    check("x-expires: unused queue auto-deleted after 1.5s idle (404)", e.reply_code == 404)

# ---------- 11. exclusive queue dies with its connection ----------
cx = conn(); chx = cx.channel()
chx.queue_declare("p.exclusive", exclusive=True)   # transient+exclusive is still allowed in 4.x
cx.close(); time.sleep(0.3)
try:
    c.channel().queue_declare("p.exclusive", passive=True)
    check("exclusive queue deleted on connection close", False)
except ChannelClosedByBroker as e:
    check("exclusive queue deleted on connection close (404)", e.reply_code == 404)

# ---------- 12. auto_delete queue removed when last consumer cancels ----------
ch = c.channel()
ch.queue_declare("p.autodel", durable=True, auto_delete=True)
tag = ch.basic_consume("p.autodel", lambda *a: None)
ch.basic_cancel(tag); time.sleep(0.3)
try:
    c.channel().queue_declare("p.autodel", passive=True)
    check("auto_delete queue removed after last consumer cancels", False)
except ChannelClosedByBroker as e:
    check("auto_delete queue removed after last consumer cancels (404)", e.reply_code == 404)

# ---------- 13. Consumer priority (x-priority) ----------
ch = c.channel()
ch.queue_declare("p.cprio", durable=True)
got = Counter()
cp1, cp2 = conn(), conn()
chp1, chp2 = cp1.channel(), cp2.channel()
chp1.basic_consume("p.cprio", lambda ch_, m, p, b: (got.update(["low"]), ch_.basic_ack(m.delivery_tag)), arguments={"x-priority": 0})
chp2.basic_consume("p.cprio", lambda ch_, m, p, b: (got.update(["high"]), ch_.basic_ack(m.delivery_tag)), arguments={"x-priority": 10})
for i in range(6):
    ch.basic_publish("", "p.cprio", b"x")
t0 = time.time()
while sum(got.values()) < 6 and time.time() - t0 < 5:
    cp1.process_data_events(0.1); cp2.process_data_events(0.1)
check("Consumer priority (x-priority): high-priority consumer gets all while active", got["high"] == 6, f"{dict(got)}")
cp1.close(); cp2.close()

# ---------- 14. Dynamic Shovel: p.src -> p.dst ----------
ch.queue_declare("p.src", durable=True); ch.queue_declare("p.dst", durable=True)
for i in range(5):
    ch.basic_publish("", "p.src", f"s{i}".encode())
r = requests.put(f"{API}/parameters/shovel/%2F/p-shovel", auth=AUTH, json={"value": {
    "src-protocol": "amqp091", "src-uri": "amqp://", "src-queue": "p.src",
    "dest-protocol": "amqp091", "dest-uri": "amqp://", "dest-queue": "p.dst",
    "ack-mode": "on-confirm"}})
t0 = time.time(); n = 0
while n < 5 and time.time() - t0 < 8:
    time.sleep(0.5)
    n = ch.queue_declare("p.dst", durable=True, passive=True).method.message_count
st = [s for s in requests.get(f"{API}/shovels", auth=AUTH).json() if s["name"] == "p-shovel"]
check("Dynamic Shovel moved 5 messages p.src -> p.dst", n == 5, f"dst={n} state={st[0]['state'] if st else '?'} (HTTP {r.status_code})")

# ---------- 15. Exchange Federation: vhost fed <- upstream vhost / ----------
requests.put(f"{API}/vhosts/fed", auth=AUTH)
requests.put(f"{API}/permissions/fed/{USER}", auth=AUTH, json={"configure": ".*", "write": ".*", "read": ".*"})
requests.put(f"{API}/parameters/federation-upstream/fed/p-up", auth=AUTH,
             json={"value": {"uri": f"amqp://{USER}:{PW}@localhost:5672/%2F", "expires": 60000}})
requests.put(f"{API}/policies/fed/p-fed", auth=AUTH,
             json={"pattern": "^p\\.fedx$", "apply-to": "exchanges", "definition": {"federation-upstream": "p-up"}})
ch.exchange_declare("p.fedx", "topic")   # upstream side (vhost /)
cf = conn("fed"); chf = cf.channel()
chf.exchange_declare("p.fedx", "topic")   # downstream side (vhost fed)
chf.queue_declare("p.fed.q", durable=True); chf.queue_bind("p.fed.q", "p.fedx", "order.#")
# wait for federation link to come up
t0 = time.time(); link = None
while time.time() - t0 < 15:
    links = requests.get(f"{API}/federation-links", auth=AUTH).json()
    link = next((l for l in links if l.get("exchange") == "p.fedx"), None)
    if link and link.get("status") == "running":
        break
    time.sleep(0.5)
time.sleep(1.0)
ch.basic_publish("p.fedx", "order.tw.created", b"from-upstream")
ch.basic_publish("p.fedx", "payment.done", b"not-subscribed")
time.sleep(1.5)
got_f = [b for _, b in drain(chf, "p.fed.q", 2, 2.0)]
check("Exchange Federation: downstream vhost receives only subscribed routing keys from upstream",
      got_f == [b"from-upstream"], f"link={link.get('status') if link else None} got={got_f}")
cf.close()

# ---------- 16. per-message expiration property ----------
ch.queue_declare("p.msgttl", durable=True)
ch.basic_publish("", "p.msgttl", b"short", pika.BasicProperties(expiration="500"))
time.sleep(1.0)
m, p, b = ch.basic_get("p.msgttl", auto_ack=True)
check("per-message `expiration` property expires message", m is None)

c.close()
print("\n===== SUMMARY =====")
passed = sum(1 for _, ok, _ in results if ok)
print(f"{passed}/{len(results)} passed")
for name, ok, d in results:
    if not ok:
        print(f"  FAILED: {name} | {d}")
