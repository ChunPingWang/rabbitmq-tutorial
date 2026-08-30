#!/usr/bin/env python3
"""Verify (1) MQTT <-> AMQP bridging via amq.topic and (2) disk alarm blocks publishers.

Requires rabbitmq_mqtt plugin. MQTT port 1883 is reached via the container IP when not published to the host.
pip install pika paho-mqtt
"""
import time, subprocess, threading, pika
import paho.mqtt.client as mqtt
CREDS = pika.PlainCredentials("admin","admin123")
P = pika.ConnectionParameters("localhost",5672,"/",CREDS, blocked_connection_timeout=None)
IP = subprocess.run(["docker","inspect","-f","{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}","rabbitmq"],capture_output=True,text=True).stdout.strip()
def R(*a): return subprocess.run(["docker","exec","rabbitmq",*a],capture_output=True,text=True).stdout.strip()

# ---- MQTT -> AMQP ----
c = pika.BlockingConnection(P); ch = c.channel()
ch.queue_declare("p.mqtt", durable=True); ch.queue_bind("p.mqtt","amq.topic","sensor.#"); ch.queue_purge("p.mqtt")
m = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="poc-sensor")
m.username_pw_set("admin","admin123"); m.connect(IP,1883); m.loop_start()
m.publish("sensor/room1/temp", "23.5", qos=1).wait_for_publish(3); time.sleep(0.5)
meth, props, body = ch.basic_get("p.mqtt", auto_ack=True)
print("PASS" if body==b"23.5" and meth.routing_key=="sensor.room1.temp" else "FAIL",
      "| MQTT publish sensor/room1/temp -> AMQP queue bound amq.topic sensor.# | rk=", meth.routing_key if meth else None, body)
m.loop_stop(); m.disconnect(); c.close()

# ---- AMQP -> MQTT ----
c = pika.BlockingConnection(P); ch = c.channel()
got=[]; subscribed=threading.Event()
m = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="poc-dashboard")
m.username_pw_set("admin","admin123")
m.on_message=lambda cl,u,msg: got.append((msg.topic,msg.payload))
m.on_subscribe=lambda *a: subscribed.set()
m.connect(IP,1883); m.loop_start(); m.subscribe("alerts/#", qos=1)
subscribed.wait(5)
ch.basic_publish("amq.topic","alerts.fire",b"evacuate")
t0=time.time()
while not got and time.time()-t0<5: time.sleep(0.1)
print("PASS" if got and got[0]==("alerts/fire",b"evacuate") else "FAIL","| AMQP publish amq.topic 'alerts.fire' -> MQTT subscriber 'alerts/#' |",got)
m.loop_stop(); m.disconnect(); c.close()

# ---- Disk alarm ----
blocked=[]
c2 = pika.BlockingConnection(P); ch2=c2.channel()
c2.add_on_connection_blocked_callback(lambda conn,fr: blocked.append(fr.method.reason))
c2.add_on_connection_unblocked_callback(lambda conn,fr: blocked.append("UNBLOCKED"))
ch2.queue_declare("p.disk", durable=True)
R("rabbitmqctl","-q","set_disk_free_limit","5000GB"); time.sleep(2)
print("alarms:", R("rabbitmq-diagnostics","-q","alarms"))
done=threading.Event()
def pub():
    ch2.basic_publish("","p.disk",b"during-alarm"); done.set()
threading.Thread(target=pub,daemon=True).start(); time.sleep(2); c2.process_data_events(3)
print("PASS" if blocked and blocked[0]=="low on disk" else "FAIL","| disk alarm -> connection.blocked reason =",blocked,"| publish completed?",done.is_set())
print("connection states:", R("rabbitmqctl","-q","list_connections","state").split())
R("rabbitmqctl","-q","set_disk_free_limit","50MB"); time.sleep(2); c2.process_data_events(5); done.wait(10)
print("PASS" if "UNBLOCKED" in blocked else "FAIL","| unblocked after reset:",blocked,"| publish completed?",done.is_set())
print("alarms after reset:", R("rabbitmq-diagnostics","-q","alarms"))
ch2.queue_purge("p.disk"); c2.close()
