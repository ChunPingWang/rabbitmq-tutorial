# RabbitMQ 完整學習教材：從底層原理到企業級實戰

> 目標讀者:應用架構師、資深後端工程師、需要導入訊息中介軟體的技術顧問
> 學習時數:約 40 小時(理論 24 小時 + 實作 16 小時)
> 版本基準:RabbitMQ 4.x(涵蓋 3.13+ 的重要變更)

---

## 目錄

- [第 0 章:學習路徑與環境準備](#第-0-章學習路徑與環境準備)
- [第 1 章:訊息佇列基礎與 AMQP 0-9-1 協定原理](#第-1-章訊息佇列基礎與-amqp-0-9-1-協定原理)
- [第 2 章:RabbitMQ 架構與 Erlang/OTP 底層](#第-2-章rabbitmq-架構與-erlangotp-底層)
- [第 3 章:Exchange、Queue、Binding 與路由核心](#第-3-章exchangequeuebinding-與路由核心)
- [第 4 章:訊息生命週期與儲存引擎內部](#第-4-章訊息生命週期與儲存引擎內部)
- [第 5 章:可靠性投遞——Confirm、Ack 與交易](#第-5-章可靠性投遞confirmack-與交易)
- [第 6 章:三種佇列類型深入——Classic、Quorum、Stream](#第-6-章三種佇列類型深入classicquorumstream)
- [第 7 章:流量控制與背壓機制](#第-7-章流量控制與背壓機制)
- [第 8 章:叢集、高可用與網路分區](#第-8-章叢集高可用與網路分區)
- [第 9 章:跨資料中心——Federation 與 Shovel](#第-9-章跨資料中心federation-與-shovel)
- [第 10 章:效能調校與監控](#第-10-章效能調校與監控)
- [第 11 章:安全性與多租戶](#第-11-章安全性與多租戶)
- [第 12 章:Spring Boot / Spring AMQP 企業實戰](#第-12-章spring-boot--spring-amqp-企業實戰)
- [第 13 章:進階訊息模式與架構設計](#第-13-章進階訊息模式與架構設計)
- [第 14 章:RabbitMQ vs Kafka vs 其他 MQ](#第-14-章rabbitmq-vs-kafka-vs-其他-mq)
- [附錄 A:動手實驗 Labs](#附錄-a動手實驗-labs)
- [附錄 B:面試與架構評審常見問題](#附錄-b面試與架構評審常見問題)
- [附錄 C:參考資源](#附錄-c參考資源)

---

## 第 0 章:學習路徑與環境準備

### 0.1 學習路徑圖

```
基礎層(必修)                進階層(核心)                  專家層(選修)
┌──────────────┐    ┌──────────────────┐    ┌────────────────────┐
│ Ch1 AMQP 協定 │───▶│ Ch4 儲存引擎內部   │───▶│ Ch8  叢集與分區      │
│ Ch2 架構總覽  │    │ Ch5 可靠性投遞     │    │ Ch9  跨資料中心      │
│ Ch3 路由核心  │    │ Ch6 佇列類型深入   │    │ Ch10 效能調校        │
└──────────────┘    │ Ch7 流量控制       │    │ Ch13 架構模式        │
                    └──────────────────┘    └────────────────────┘
        │                                              │
        └──────────────▶ Ch12 Spring 實戰 ◀────────────┘
```

**依角色的建議路徑:**

| 角色 | 必讀章節 | 重點 |
|------|---------|------|
| 應用開發者 | 1, 3, 5, 12 | 正確使用 API、避免訊息遺失 |
| 應用架構師 | 1–8, 13, 14 | 選型決策、可靠性設計、容量規劃 |
| SRE / 維運 | 2, 4, 7, 8, 10, 11 | 監控、調校、故障處理 |
| 技術顧問 / Pre-sales | 1, 2, 6, 8, 14 | 選型比較、高可用方案說明 |

### 0.2 環境準備(Docker)

```bash
# 單節點,含 Management UI
docker run -d --name rabbitmq \
  -p 5672:5672 -p 15672:15672 -p 15692:15692 \
  -e RABBITMQ_DEFAULT_USER=admin \
  -e RABBITMQ_DEFAULT_PASS=admin123 \
  rabbitmq:4-management

# 驗證
docker exec rabbitmq rabbitmq-diagnostics status
# Management UI: http://localhost:15672
```

連接埠說明:

| Port | 用途 |
|------|------|
| 5672 | AMQP 0-9-1 / 1.0 客戶端連線 |
| 15672 | HTTP Management UI / REST API |
| 15692 | Prometheus metrics |
| 25672 | 節點間叢集通訊(inter-node) |
| 4369 | epmd(Erlang Port Mapper Daemon) |
| 1883 / 8883 | MQTT(如啟用外掛) |
| 61613 | STOMP(如啟用外掛) |

---

## 第 1 章:訊息佇列基礎與 AMQP 0-9-1 協定原理

### 1.1 為什麼需要訊息中介軟體

同步呼叫(REST/gRPC)的三個結構性問題:

1. **時間耦合(Temporal Coupling)**:下游必須在上游呼叫的當下可用。
2. **流量耦合**:上游的尖峰流量會直接打穿下游(無削峰能力)。
3. **拓撲耦合**:新增一個消費方需要修改生產方程式碼。

訊息佇列以「儲存轉發(Store-and-Forward)」解耦以上三者,換來的代價是:**最終一致性、更複雜的失敗模式(重複、亂序、遺失)、以及多一個需要維運的基礎設施**。架構師的工作就是判斷這個交換是否划算。

### 1.2 AMQP 0-9-1 協定模型

AMQP(Advanced Message Queuing Protocol)0-9-1 是 RabbitMQ 的原生協定。與 HTTP 這種「請求-回應」協定不同,AMQP 是**可程式化的協定(Programmable Protocol)**——拓撲(Exchange、Queue、Binding)由客戶端透過協定指令宣告,而非由管理員預先在伺服器上配置。

核心模型:

```
Producer ──publish──▶ Exchange ──(Binding 規則路由)──▶ Queue ──deliver/pull──▶ Consumer
                         │
                         └── 無法路由的訊息:丟棄 或 return(mandatory flag)
```

**關鍵觀念:Producer 永遠不會直接發訊息到 Queue。** Producer 只認識 Exchange 與 Routing Key;訊息能否到達 Queue 完全由 Binding 決定。這是 RabbitMQ 與 Kafka(producer 直接寫入 topic partition)最根本的模型差異。

### 1.3 協定線路層(Wire Protocol)分解

理解線路層有助於除錯(如用 Wireshark 分析)與理解效能行為。

**連線建立握手:**

```
Client                                Server
  │── TCP 連線 ─────────────────────────▶│
  │── 協定頭 "AMQP" 0x00 0x09 0x01 ────▶│
  │◀─ connection.start(機制/locale)─────│
  │── connection.start-ok(認證資料)────▶│
  │◀─ connection.tune(channel-max,      │
  │      frame-max, heartbeat)──────────│
  │── connection.tune-ok ──────────────▶│
  │── connection.open(vhost)──────────▶│
  │◀─ connection.open-ok ───────────────│
```

**Frame 結構**(所有 AMQP 流量的最小單位):

```
+------+---------+---------+ +-------------+ +-----------+
| type | channel |  size   | |   payload   | | frame-end |
+------+---------+---------+ +-------------+ +-----------+
 1 byte  2 bytes   4 bytes      size bytes      0xCE
```

Frame type 有四種:

| Type | 名稱 | 內容 |
|------|------|------|
| 1 | METHOD | 協定方法呼叫(basic.publish、queue.declare⋯) |
| 2 | HEADER | 訊息屬性(content-type、delivery-mode、headers⋯)+ body 總長度 |
| 3 | BODY | 訊息本體,可能被切成多個 frame(受 frame-max 限制,預設 128KB) |
| 8 | HEARTBEAT | 心跳(預設 60 秒,雙向) |

一次 `basic.publish` 實際上是三個 frame 依序送出:`METHOD(basic.publish) → HEADER → BODY(×n)`。這解釋了為什麼**大訊息會阻塞同一 Channel 上的其他操作**——frame 在 Channel 內是嚴格有序的。

### 1.4 Connection 與 Channel 的多工設計

```
┌─────────────────────────── TCP Connection ───────────────────────────┐
│  Channel 1 (publish)   Channel 2 (consume)   Channel 3 (mgmt ops)    │
│  ────frame──frame────  ───frame──frame─────  ──frame───────────────  │
└──────────────────────────────────────────────────────────────────────┘
```

- **Connection**:一條 TCP 連線,建立成本高(TCP 握手 + AMQP 握手 + TLS)。
- **Channel**:Connection 內的邏輯通道(以 frame header 中的 channel id 區分),建立成本低。這是 AMQP 的「多工(Multiplexing)」設計,類似 HTTP/2 的 stream。

**最佳實務(對 Java/Spring 開發者特別重要):**

- Connection 應長期持有、整個應用程式共用少數幾條。
- Channel **不是執行緒安全的**——每個執行緒使用自己的 Channel(Spring AMQP 的 `CachingConnectionFactory` 就是在做 Channel pooling)。
- Publish 與 Consume 建議使用**不同的 Connection**:因為當 broker 觸發流量控制(見第 7 章)阻塞了 publisher 的 connection 時,若 consumer 共用同一條連線,會連帶無法消費,造成死結式的雪崩。

### 1.5 訊息屬性(Message Properties)

HEADER frame 中攜帶的重要屬性:

| 屬性 | 意義 | 架構上的用途 |
|------|------|-------------|
| `delivery-mode` | 1=transient, 2=persistent | 決定是否寫入磁碟(見第 4 章) |
| `content-type` | MIME 類型 | 序列化協商(application/json⋯) |
| `correlation-id` | 關聯 ID | RPC 模式、分散式追蹤 |
| `reply-to` | 回覆佇列 | RPC 模式的回覆位址 |
| `expiration` | 訊息層級 TTL(毫秒) | 逾期作廢的訊息(注意:只在佇列頭部才會被判定過期) |
| `message-id` | 訊息唯一 ID | 消費端冪等去重的依據 |
| `headers` | 自訂鍵值 | Headers Exchange 路由、追蹤 metadata |
| `priority` | 0–255 優先級 | 需搭配 priority queue(x-max-priority) |

---

## 第 2 章:RabbitMQ 架構與 Erlang/OTP 底層

### 2.2 為什麼是 Erlang?

RabbitMQ 以 Erlang 撰寫,運行於 BEAM 虛擬機。這不是歷史巧合,而是與訊息中介軟體的需求高度契合:

1. **輕量級 Process**:Erlang process 是 VM 層級的綠色執行緒,初始僅約 2–3 KB 記憶體,單節點可運行數百萬個。RabbitMQ 中**每一個 Queue、每一個 Channel、每一條 Connection 都是(至少)一個 Erlang process**。
2. **Actor 模型 / 無共享記憶體**:process 之間只透過訊息傳遞(mailbox)溝通,天然避免鎖競爭。一個 queue process 崩潰不會污染其他 queue 的狀態。
3. **搶佔式排程(Preemptive Scheduling)**:BEAM 以 reduction(約 4000 次函式呼叫)為單位強制切換 process,保證單一繁忙佇列不會餓死其他佇列——這是低延遲與公平性的來源。
4. **監督樹(Supervision Tree)**:OTP 的 supervisor 以「let it crash」哲學管理 process:崩潰後由 supervisor 依策略重啟,錯誤被隔離在最小單位。
5. **內建分散式**:Erlang distribution 協定讓節點間的 process 可以像本地一樣互傳訊息,RabbitMQ 叢集直接建構在其上(port 25672)。

### 2.2 Broker 內部的 Process 拓撲(簡化)

```
                        ┌─ rabbit_sup(頂層 supervisor)
                        │
        ┌───────────────┼──────────────────────┐
        │               │                      │
  tcp_listener      channel_sup_sup      queue processes
        │               │                      │
  reader process    channel process       rabbit_amqqueue_process
  (每條連線一個,     (每個 channel 一個,      (每個 classic queue 一個)
   負責解析 frame)    執行路由決策)          或 Raft member(quorum queue)
```

**一則訊息在 broker 內的旅程:**

```
reader(解析 frame)
  → channel process(查 routing table:mnesia/khepri 中的 binding)
    → 找到目標 queue process(可能在其他節點,經 Erlang distribution 轉發)
      → queue process 入列(記憶體 or 磁碟)
        → 若有 consumer:立即 deliver;否則等待
```

路由決策發生在 **channel process**,而非 exchange——Exchange 在 RabbitMQ 內部其實只是 metadata(一筆路由表資料),不是一個運行中的 process。這是常見的誤解。

### 2.3 Metadata 儲存:Mnesia → Khepri

- **RabbitMQ 3.x**:拓撲 metadata(vhost、exchange、queue 定義、binding、使用者、權限)存於 **Mnesia**(Erlang 內建分散式資料庫)。Mnesia 在網路分區時的行為是「事後偵測、需人工或策略介入」,是 3.x 分區問題的根源之一。
- **RabbitMQ 4.x**:預設改用 **Khepri**——以 **Raft 共識演算法**為基礎的樹狀 KV 儲存。metadata 變更需經多數節點同意才提交,分區時少數派自動拒絕寫入,行為可預測,不再需要 `pause_minority` 之類的分區處理策略來保護 metadata。

> 架構師筆記:Khepri 解決的是「metadata」的一致性;「訊息資料」的一致性則由 Quorum Queue(同樣是 Raft)解決。4.x 的 RabbitMQ 實質上已是 Raft-native 的系統。

### 2.4 Erlang 記憶體模型對維運的影響

- 每個 process 有獨立 heap,GC 是 per-process 的,不會全域停頓(對比 JVM 的 stop-the-world)。
- Binary(> 64 bytes 的訊息 body)存放在共享的 binary heap,以 reference counting 管理——這是為什麼「大量小訊息」與「少量大訊息」的記憶體行為截然不同。
- `rabbitmq-diagnostics memory_breakdown` 可以看到 binary、queue procs、connection procs 等分類,是記憶體問題排查的第一步。

---

## 第 3 章:Exchange、Queue、Binding 與路由核心

### 3.1 四種 Exchange 類型與底層匹配演算法

| 類型 | 路由規則 | 底層實作 | 典型場景 |
|------|---------|---------|---------|
| **Direct** | routing key 完全相等 | 路由表精確查找(hash lookup) | 任務分發、點對點 |
| **Fanout** | 忽略 routing key,全部廣播 | 直接取出所有 binding | 廣播事件、快取失效通知 |
| **Topic** | 萬用字元:`*` 一個字、`#` 零到多個字 | **Trie(字首樹)**,以 `.` 分段逐層匹配 | 事件匯流排、多維度訂閱 |
| **Headers** | 匹配訊息 headers(x-match: all/any) | 逐 binding 比對屬性 | routing key 無法表達的多條件路由(效能最差,少用) |

Topic exchange 的 trie 實作值得一提:binding pattern `order.*.created` 被拆解為 `order → * → created` 三層節點。發佈時以 routing key 分段走訪 trie,`#` 節點允許跳過任意層。匹配複雜度與 pattern 深度相關,而非與 binding 總數線性相關——這使 topic exchange 在數萬 binding 下仍有良好效能。

### 3.2 內建 Exchange 與預設行為

- **Default Exchange**(名稱為空字串 `""`):一個特殊的 direct exchange,每個 queue 建立時自動以 queue 名稱綁定。這就是為什麼 `basic.publish("", "my-queue", msg)` 看起來像「直接發到 queue」——其實仍經過 exchange。
- `amq.direct`、`amq.fanout`、`amq.topic`、`amq.headers`:協定規定的預宣告 exchange。
- **Alternate Exchange(AE)**:為 exchange 設定 `alternate-exchange` 參數後,無法路由的訊息會轉送至 AE(通常綁一個 fanout + 收容 queue),用於「不遺失任何無法路由的訊息」的稽核需求。

### 3.3 無法路由的訊息(Unroutable)

`basic.publish` 有兩個 flag:

- `mandatory=true`:無法路由時,broker 以 `basic.return` 把訊息退還給 publisher(非同步回呼)。
- `mandatory=false`(預設):**靜默丟棄**。

> 金融場景守則:重要訊息一律 `mandatory=true` + AE 雙保險,並在 publisher 端記錄 return 事件告警。

### 3.4 Queue 的重要屬性與參數

```java
Map<String, Object> args = new HashMap<>();
args.put("x-queue-type", "quorum");          // classic | quorum | stream
args.put("x-message-ttl", 3600000);          // 佇列層級訊息 TTL
args.put("x-expires", 86400000);             // 佇列閒置多久後自動刪除
args.put("x-max-length", 1_000_000);         // 長度上限
args.put("x-overflow", "reject-publish");    // 滿了之後:drop-head | reject-publish
args.put("x-dead-letter-exchange", "dlx");   // 死信 exchange
args.put("x-dead-letter-routing-key", "dl.order");
args.put("x-single-active-consumer", true);  // 單一活躍消費者(保序 + 容錯)
channel.queueDeclare("order.q", true, false, false, args);
```

宣告語意:`queue.declare` 是**冪等**的——同名同參數重複宣告無害;但**同名不同參數會拋 PRECONDITION_FAILED 並關閉 channel**。因此企業實務上偏好以 **Policy**(伺服器端規則,可事後修改)取代客戶端寫死參數:

```bash
rabbitmqctl set_policy TTL "^order\." '{"message-ttl":3600000, "dead-letter-exchange":"dlx"}' --apply-to queues
```

### 3.5 死信(Dead Letter)機制

訊息成為死信的三種情況:

1. 消費者 `basic.reject` / `basic.nack` 且 `requeue=false`
2. 訊息 TTL 過期
3. 佇列超過 `x-max-length` 且 overflow 策略為 drop-head

死信訊息被重新發佈到 DLX 時,headers 會累加 `x-death` 陣列(記錄來源 queue、原因、次數)——消費端可據此實作**重試次數上限**判斷。

**延遲重試的經典拓撲(不依賴外掛):**

```
work.q ──nack──▶ DLX ──▶ retry.q(x-message-ttl=30s, DLX 指回 work exchange)
                              │ TTL 到期成為死信
                              ▼
                          回到 work.q 重新消費
```

注意 TTL 的陷阱:classic queue 只檢查**佇列頭部**的訊息是否過期,若佇列頭是長 TTL 訊息,後面的短 TTL 訊息會被卡住(不會提前變死信)。因此「每層固定 TTL 一個 retry queue」是正確做法,「每則訊息不同 TTL 塞同一個 queue」是錯誤做法。

---

## 第 4 章:訊息生命週期與儲存引擎內部

### 4.1 Persistent vs Transient ≠ 磁碟 vs 記憶體

常見誤解的澄清:

| | 記憶體中 | 磁碟上 |
|---|---|---|
| **Transient (delivery-mode=1)** | 是 | 記憶體壓力大時會被 page out 到磁碟(但 broker 重啟即消失) |
| **Persistent (delivery-mode=2)** | 通常也在(加速投遞) | 是(寫入後才算安全) |

也就是:**持久化訊息通常同時存在於記憶體與磁碟;暫存訊息也可能被換頁到磁碟**。真正的差別是「broker 重啟後是否還在」。

**訊息不遺失三要件(缺一不可):**

1. Queue 是 durable(或 quorum/stream 類型,天生 durable)
2. 訊息 delivery-mode=2(persistent)
3. Publisher 使用 **Publisher Confirms** 等到 broker 確認(見第 5 章)

### 4.2 Classic Queue 儲存引擎(v2, 3.10+)

Classic queue 的磁碟結構由兩部分組成:

```
┌────────────────────────── 每個 queue 專屬 ──────────────────────────┐
│ Queue Index(*.qi / v2 per-queue segment files)                     │
│   記錄:訊息在佇列中的位置、投遞狀態、ack 狀態                          │
│   小訊息(< queue_index_embed_msgs_below,預設 4096 bytes)           │
│   直接內嵌(embed)在 index 中,不進 message store                     │
└─────────────────────────────────────────────────────────────────────┘
┌────────────────────────── 整個 vhost 共享 ──────────────────────────┐
│ Message Store(*.rdq segment files,append-only)                    │
│   大訊息的實際 body 存這裡,多個 queue 引用同一份(reference count)     │
│   透過 GC/compaction 回收已全數 ack 的段落                            │
└─────────────────────────────────────────────────────────────────────┘
```

設計理由:小訊息內嵌可省一次隨機讀;大訊息集中存放可讓「同一訊息 fanout 到多個 queue」時只存一份 body。

**寫入路徑與 fsync:**RabbitMQ 不對每則訊息 fsync,而是批次刷寫(數十毫秒間隔或緩衝滿)。Publisher confirm 的回覆時機是「訊息已寫入且 fsync 完成(persistent)」——這就是 confirm 有延遲、但批次 confirm 吞吐量高的原因。

### 4.3 記憶體換頁(Paging)行為

當 classic queue 累積大量訊息、記憶體逼近水位時,broker 會將訊息從記憶體 page out 至磁碟(只留 index 引用)。此時佇列效能會**斷崖式下降**:消費時需從磁碟讀回,且 paging 本身消耗 CPU/IO。

> **架構鐵律:RabbitMQ 的佇列應該保持接近空的狀態。** 佇列是緩衝(buffer),不是儲存(storage)。如果業務需要「回放歷史訊息」「長期堆積」,應選 Stream(第 6 章)或 Kafka,而非讓 classic/quorum queue 堆積百萬訊息。

### 4.4 Lazy Queue 的消亡

3.12 之前可設定 `x-queue-mode=lazy`(訊息一律直接落盤,不佔記憶體)。**3.12 起 classic queue 一律採用近似 lazy 的行為**(訊息盡快落盤、記憶體只保留少量待投遞訊息),lazy 參數已無實際作用。這大幅改善了大量堆積時的記憶體穩定性。

---

## 第 5 章:可靠性投遞——Confirm、Ack 與交易

### 5.1 端到端可靠性的三段模型

```
[Producer ──▶ Broker]      [Broker 內部]        [Broker ──▶ Consumer]
 Publisher Confirms         durable + persistent   Consumer Acknowledgements
 (broker 收妥才算數)         (+ quorum 多副本)      (處理完才 ack)
```

任何一段失守,端到端就不可靠。以下逐段拆解。

### 5.2 Publisher Confirms(發佈確認)

啟用:`channel.confirmSelect()`。之後每則發佈的訊息被賦予單調遞增的 sequence number,broker 處理完畢後回覆:

- `basic.ack`(可帶 `multiple=true`,批次確認到某序號為止)
- `basic.nack`:broker 內部錯誤,訊息未被接受(罕見)

**confirm 的語意精確定義:**

- 不可路由 + non-mandatory:訊息被丟棄的同時**仍會 ack**(broker 認為「處理完成」)——這是最容易踩的坑,丟棄 ≠ nack。
- 路由到 transient queue:入列即 ack。
- 路由到 durable queue + persistent 訊息:**寫入磁碟(fsync)後**才 ack。
- 路由到 quorum queue:**多數副本寫入後**才 ack。

三種使用模式與吞吐量:

| 模式 | 做法 | 吞吐 | 適用 |
|------|------|------|------|
| 逐筆同步 | 每發一筆 `waitForConfirms()` | 極低(每筆一個 RTT+fsync) | 幾乎不該用 |
| 批次同步 | 發 N 筆後 wait 一次 | 中 | 批次匯入 |
| **非同步 listener** | `addConfirmListener` + 未確認訊息暫存(如 ConcurrentSkipListMap) | 高 | **生產環境標準做法** |

### 5.3 AMQP 交易(tx)為什麼被淘汰

`tx.select / tx.commit` 提供 channel 層交易,但:每次 commit 需同步等待、吞吐量比 confirm 低 数百倍,且**並非分散式交易**(無法把「發訊息」與「寫資料庫」包在同一個 ACID 交易)。實務上一律用 Publisher Confirms 取代。

> 「發訊息 + 寫 DB」的原子性正解是 **Transactional Outbox 模式**(見第 13 章),不是 AMQP tx。

### 5.4 Consumer Acknowledgements

| 模式 | 行為 | 風險 |
|------|------|------|
| `autoAck=true` | broker 送出即視為完成 | 消費者崩潰 → 訊息遺失(at-most-once) |
| `autoAck=false` + 處理後 `basic.ack` | 處理完才確認 | 崩潰後訊息重投 → 可能重複(at-least-once) |

- `basic.ack(deliveryTag, multiple)`:確認單筆或到某 tag 為止的全部。
- `basic.nack(tag, multiple, requeue)`:拒絕;`requeue=true` 放回佇列頭(小心無限循環風暴),`requeue=false` 走死信。
- 重投的訊息會帶 `redelivered=true` 旗標,可作為「可能已處理過」的提示。

**RabbitMQ 是 at-least-once 系統。消費端必須冪等**——以 `message-id` 或業務鍵去重(DB unique constraint、Redis SETNX 等)。

### 5.5 Prefetch(QoS)——吞吐與公平的槓桿

```java
channel.basicQos(100); // 每個 consumer 最多持有 100 筆未 ack 訊息
```

- prefetch 太小(如 1):每筆處理完才拿下一筆,網路 RTT 成為瓶頸,但分配最公平(慢消費者不會囤積)。
- prefetch 太大 / 不設:快消費者囤走大量訊息;消費者崩潰時大量訊息需重投;記憶體壓力。
- 經驗法則:`prefetch ≈ 消費者吞吐(msg/s) × 平均處理時間(s) × 安全係數(1.5–2)`,常見落點 30–300。

### 5.6 Consumer 端其他關鍵機制

- **Delivery Acknowledgement Timeout**(預設 30 分鐘):訊息投遞後超過此時間未 ack,broker 判定消費者失能,關閉其 channel 並重投。長任務(如批次報表)需調整 `consumer_timeout` 或改用 checkpoint 設計。
- **Single Active Consumer(SAC)**:多個 consumer 註冊,但同一時間只有一個活躍;活躍者斷線後自動切換下一位。用於「必須保序 + 需要熱備」的場景,取代自行實作的 leader election。
- **Exclusive queue vs SAC**:exclusive queue 綁定連線生命週期(連線斷 queue 就刪),SAC 才是正確的容錯保序方案。

---

## 第 6 章:三種佇列類型深入——Classic、Quorum、Stream

### 6.1 總覽比較

| 面向 | Classic Queue | Quorum Queue | Stream |
|------|--------------|--------------|--------|
| 資料結構 | FIFO 佇列 | FIFO 佇列 | Append-only log |
| 複製 | 無(4.x 已移除 mirror) | Raft 多數派複製 | Raft 複製 |
| 消費語意 | 破壞性(ack 後刪除) | 破壞性 | **非破壞性**(可重複讀、多消費群、offset 回放) |
| 資料安全 | 單點 | 容忍 ⌊n/2⌋ 節點故障 | 同 quorum |
| 吞吐量 | 中 | 中(複製有成本) | 極高(百萬 msg/s 級) |
| 訊息 TTL / 長度上限 | 支援 | 支援 | 以 retention(時間/大小)代替 |
| 優先級佇列 | 支援 | 4.x 支援(簡化版) | 不適用 |
| 典型用途 | 暫時性、低要求佇列 | **業務關鍵佇列的預設選擇** | 事件溯源、大流量、回放、fan-out |

> **4.x 重大變更:Classic Queue Mirroring(HA policy `ha-mode`)已完全移除。** 需要複製 → 一律 quorum 或 stream。這是從 3.x 升級最重要的檢查項。

### 6.2 Quorum Queue 與 Raft 共識

每個 quorum queue 是一個獨立的 **Raft 群組**(預設 3 或 5 副本,分佈於不同節點):

```
            ┌── Leader(處理所有讀寫)──┐
 Client ───▶│  node1: Raft log         │
            └──────────┬───────────────┘
              AppendEntries(複製日誌)
           ┌───────────┴───────────┐
           ▼                       ▼
    Follower node2           Follower node3
```

**Raft 在 quorum queue 中的運作:**

1. 所有 publish 進入 leader,寫入本地 Raft log 並平行複製到 followers。
2. **多數派**(3 副本中的 2 個)持久化該 log entry 後,entry 被 commit → 此時才回 publisher confirm。
3. Leader 失聯時,followers 逾時發起選舉(需多數派投票),新 leader 從最完整的 log 繼續——**已 confirm 的訊息在少數節點故障下保證不遺失**。
4. Ack/nack 等消費狀態同樣寫入 Raft log,故 failover 後消費進度不亂。

**與 3.x mirror queue 的本質差異:**mirror 採用的 chained replication + 「promote 最新 slave」在網路分區下有已知的訊息遺失窗口;Raft 以「多數派 + term + log matching」在理論上證明安全。這是官方淘汰 mirror 的原因。

**Quorum queue 的代價與限制:**

- 寫入延遲 = max(多數派中最慢者),節點間網路品質直接影響 confirm 延遲。
- 每個 queue 一個 Raft 群組 → 佇列數量不宜過多(數千級,而非數十萬級)。
- Raft log 需要磁碟空間;`x-max-in-memory-length` 等記憶體控制參數(3.x)在 4.x 已由更好的預設行為取代。
- **Poison message 處理內建**:`x-delivery-limit`(4.x 預設 20)次重投後自動死信,避免毒訊息無限循環——這是 classic queue 沒有的保護。

### 6.3 Stream:RabbitMQ 的 log-based 答案

Stream 是 3.9+ 引入的新資料結構,把 Kafka 式的 log 模型帶進 RabbitMQ:

```
Producer ──▶ [ segment0 | segment1 | segment2 | ... ]  ← append-only, 不刪除
                  ▲            ▲
            Consumer A     Consumer B      ← 各自維護 offset,互不干擾
            (offset=1520)  (offset=89041)
```

- **非破壞性讀取**:訊息不因消費而刪除,依 retention(`x-max-age` / `x-max-length-bytes`)以 segment 為單位截斷。
- **Offset 追蹤**:consumer 可從 `first` / `last` / `next` / 絕對 offset / timestamp 開始讀,支援回放(replay)。
- **專用二進位協定**(port 5552)+ Stream 客戶端:利用 `sendfile` 零拷貝從磁碟直送 socket,吞吐可達每秒百萬訊息;也可用 AMQP 0-9-1 以一般 queue 的方式讀寫(效能較低)。
- **Super Stream**(3.11+):分區化的 stream(類似 Kafka partitioned topic),以 hash(routing key) 分佈到多個 stream,搭配 Single Active Consumer 群組達成分區內保序的平行消費。
- **Filtering**(3.13+):伺服器端以 Bloom filter 過濾,consumer 只接收匹配 filter value 的訊息子集。

**選 Stream 而非 Kafka 的理由**:已有 RabbitMQ 維運能力、需要同時使用佇列語意與 log 語意、規模在中等以下(單一 stream 百萬級 TPS 已遠超多數企業需求)。反之,需要完整生態(Kafka Connect、ksqlDB、Schema Registry)或超大規模時選 Kafka。

### 6.4 選型決策樹

```
訊息需要被「多個獨立消費群」各自完整讀取?或需要回放?
 ├─ 是 ──▶ Stream
 └─ 否 ──▶ 訊息遺失可容忍?(暫時性通知、可重建的快取事件)
            ├─ 是 ──▶ Classic Queue(單節點、無複製)
            └─ 否 ──▶ Quorum Queue(業務關鍵的預設選擇)
```

---

## 第 7 章:流量控制與背壓機制

RabbitMQ 有三層背壓,由細到粗:

### 7.1 Credit Flow(process 間流控)

Broker 內部,訊息沿著 `reader → channel → queue process` 的 process 鏈流動。每一段下游會發給上游「credit」(預設 `{400, 200}`:初始 400 點,消耗到剩 200 時補發)。當下游(如 queue process 忙於寫磁碟)來不及消化,credit 耗盡,上游 process 被**阻塞**,壓力逐級回傳到 reader——最終 reader 暫停讀取 TCP socket,讓 TCP 視窗自然收縮,壓力回到 publisher。

Management UI 中 connection 狀態顯示 `flow`,即表示該連線正被 credit flow 節流。**間歇性出現 flow 是正常的自我保護;持續 flow 代表下游(通常是磁碟 IO)是瓶頸。**

### 7.2 Memory / Disk Alarm(資源警戒)

- **記憶體警戒**:`vm_memory_high_watermark`(預設 0.6 = 可用記憶體的 60%)。觸發時,**阻塞所有正在發佈的連線**(connection 顯示 `blocked`),只允許消費——設計哲學是「讓消費者把水位消化下去」。
- **磁碟警戒**:`disk_free_limit`(預設 50MB,生產環境務必調高,建議 ≥ 數 GB 或記憶體同量級)。低於水位同樣阻塞發佈。
- 客戶端可註冊 `connection.blocked` / `connection.unblocked` 通知回呼,在應用層告警或啟動降級。

> 這再次解釋了第 1 章的守則:**publish 與 consume 分開連線**。Alarm 只阻塞「曾發佈過訊息的連線」,若消費者共用該連線,消費也會停擺,系統進入無法自救的死結。

### 7.3 佇列層限制(Policy 層)

`x-max-length` / `x-max-length-bytes` + `x-overflow`:

- `drop-head`(預設):丟最舊的(適合「只關心最新狀態」的場景,如行情快照)。
- `reject-publish`:拒絕新訊息,publisher confirm 收到 nack(適合不可丟的業務,把壓力明確回給上游)。

### 7.4 背壓設計的架構觀點

```
上游系統 ──▶ [publisher confirm 未確認數量上限(應用層信號量)]
                ──▶ RabbitMQ [credit flow / alarm / max-length]
                        ──▶ consumer [prefetch]──▶ 下游系統
```

健康的系統中,每一層都有明確的背壓機制,壓力能一路傳導回最上游(例如 API 回 429)。**最壞的設計是無限重試 + 無界緩衝**——那只是把崩潰延後並放大。

---

## 第 8 章:叢集、高可用與網路分區

### 8.1 叢集的本質

RabbitMQ 叢集 = 共享 metadata 的一組 Erlang 節點:

- **全節點共享**:vhost、exchange、binding、使用者、policy(經 Khepri/Raft 複製)。
- **不自動共享**:佇列內容。classic queue 只存在於其宿主節點;quorum/stream 存在於其成員節點。
- 客戶端可連任意節點:發到 node A 的訊息,若目標 queue leader 在 node B,會經節點間 Erlang distribution 轉發(有一跳網路成本——客戶端連線親和性是效能調校點,見第 10 章)。

```bash
# 組叢集(node2 加入 node1)
rabbitmqctl -n rabbit@node2 stop_app
rabbitmqctl -n rabbit@node2 join_cluster rabbit@node1
rabbitmqctl -n rabbit@node2 start_app
rabbitmqctl cluster_status
```

前提:各節點 `.erlang.cookie` 相同(Erlang distribution 的共享密鑰)、主機名可互解析、4369/25672 互通。

### 8.2 為什麼叢集要奇數節點

Quorum queue 與 Khepri 都基於多數派:3 節點容忍 1 台故障、5 節點容忍 2 台。偶數節點(如 4 台)的容錯能力與少一台(3 台)相同,卻更容易分裂成 2:2 無多數派——**3 或 5 節點是標準答案**。

### 8.3 網路分區(Partition)

3.x 時代的 `cluster_partition_handling`(`pause_minority` / `autoheal` / `ignore`)主要是為了保護 Mnesia 與 mirror queue。4.x 中:

- Metadata(Khepri):Raft 天然處理——少數派無法寫入,癒合後自動追上。
- Quorum/Stream:同樣 Raft——少數派的 leader 自動退位,該側的 publish confirm 不會回覆(客戶端逾時重連多數派側)。
- Classic queue:仍是單點,分區時「各側看到的佇列存活狀態」可能不一致——又一個「業務關鍵佇列不要用 classic」的理由。

### 8.4 客戶端側的高可用

- 連線字串提供多個節點位址 + 自動重連(Java client 的 automatic recovery、Spring AMQP 內建)。
- 重連後的拓撲恢復:Java client 會重宣告 queue/exchange/binding 與 consumer(topology recovery)。
- 負載平衡器(HAProxy/NLB)置於叢集前時,注意 idle timeout 要大於 AMQP heartbeat 間隔,否則長閒連線被 LB 靜默切斷。

### 8.5 升級與維護

- **滾動升級**:同 minor 系列逐台重啟;quorum queue 在成員重啟期間持續服務(剩餘多數派)。
- `rabbitmq-upgrade drain`:維護前把節點上的 quorum leader 轉移走,使重啟零感知。
- 功能旗標(Feature Flags):跨版本升級的相容機制,升級完成後記得 `rabbitmqctl enable_feature_flag all`。

---

## 第 9 章:跨資料中心——Federation 與 Shovel

叢集要求低延遲、可靠的節點間網路(同機房/同區),**不適合跨 WAN**。跨資料中心用另外兩個機制:

### 9.1 Federation(聯邦)

- 以 AMQP 客戶端身分從上游(upstream)拉取訊息到下游。
- **Federated Exchange**:下游 exchange 依「下游實際存在的 binding」向上游訂閱——只拉需要的訊息(頻寬友善)。
- **Federated Queue**:下游 queue 在本地無消費積壓時,從上游 queue 搬移訊息——跨區的消費負載平衡。
- 鬆耦合:兩端是獨立叢集,各自的版本、使用者、policy 互不干涉;斷線自動重連續傳。
- 典型場景:多區域部署,各區本地消費為主、部分事件跨區同步(如台北主中心 → 災備中心)。

### 9.2 Shovel(鏟子)

- 更底層、更通用的「從 A 搬到 B」工具:來源與目的可以是任意 broker 的任意 queue/exchange,甚至 AMQP 0-9-1 ↔ AMQP 1.0 之間。
- Dynamic shovel 以參數建立、可透過 API 管理;static shovel 寫在設定檔。
- 典型場景:一次性遷移(舊叢集 → 新叢集)、把訊息橋接到雲端、DR 單向複製。

### 9.3 選擇準則

| 需求 | 方案 |
|------|------|
| 同機房高可用 | 叢集 + quorum queue |
| 跨區依訂閱關係自動同步 | Federation |
| 明確的點對點搬運/遷移 | Shovel |
| 主中心到 DR 的訊息複製 | Shovel(單向)或 Federation |

---

## 第 10 章:效能調校與監控

### 10.1 效能的第一性原理

RabbitMQ 單則訊息的成本 ≈ 路由計算 + process 間傳遞 + (persistent) 磁碟寫入 + 複製(quorum)。因此:

1. **吞吐量與訊息大小成反比**;> 1MB 的訊息應改走物件儲存 + 傳引用(claim check 模式)。
2. **持久化 + confirm 的批次化**是吞吐關鍵:非同步 confirm 讓 broker 得以合併 fsync。
3. **佇列是單 process**(classic)或單 Raft leader(quorum):**單一佇列有吞吐上限**(粗略量級:classic 數萬 msg/s、quorum 略低)。要更高 → 多佇列分片(Sharding plugin 或應用層 hash)或 Stream。
4. 連線/通道的建立銷毀昂貴 → 池化、長連線(反模式:每次請求開新 connection,是最常見的效能事故原因)。

### 10.2 常用調校參數

```ini
# rabbitmq.conf
vm_memory_high_watermark.relative = 0.6
disk_free_limit.absolute = 10GB
channel_max = 128                # 防止單一連線開爆 channel
heartbeat = 60
# quorum queue
raft.wal_max_size_bytes = 64000000
```

作業系統層:提高 file descriptor 上限(每連線+每檔案都吃 fd;`ulimit -n 65536` 起跳)、磁碟用 SSD/NVMe、關閉 swap 或設低 swappiness。

### 10.3 監控體系

**Prometheus + Grafana(標準做法):**內建 `rabbitmq_prometheus` 外掛(port 15692),官方提供現成 Grafana dashboards(RabbitMQ-Overview、Raft、Erlang-Distribution)。

**必看指標與告警建議:**

| 指標 | 意義 | 告警閾值(參考) |
|------|------|----------------|
| queue messages_ready | 待消費堆積 | 持續成長即異常(消費跟不上) |
| messages_unacknowledged | 已投未 ack | 高且不動 → 消費者卡死 |
| connection/channel churn | 連線通道開關頻率 | 高 churn = 客戶端反模式 |
| memory_used vs watermark | 記憶體水位 | > 80% watermark |
| disk_free vs limit | 磁碟水位 | 接近 limit |
| publisher confirm latency | 端到端寫入延遲 | 依 SLA |
| raft term changes | quorum leader 選舉次數 | 頻繁選舉 = 網路/節點不穩 |
| file descriptors used | fd 用量 | > 80% 上限 |

**佇列堆積的排查順序**:消費者存活?→ prefetch 是否過小?→ 單佇列瓶頸?→ consumer 下游(DB/API)延遲?→ broker 磁碟 IO?

### 10.4 壓測工具

```bash
# 官方 PerfTest
docker run -it --rm pivotalrabbitmq/perf-test:latest \
  --uri amqp://admin:admin123@host.docker.internal \
  --producers 4 --consumers 4 --size 1000 \
  --flag persistent --confirm 100 --qos 200 --quorum-queue --queue qq.perf
```

先以 PerfTest 建立基準線(baseline),再用真實 payload 與業務消費邏輯做整合壓測。

---

## 第 11 章:安全性與多租戶

### 11.1 認證與授權模型

- **Virtual Host(vhost)**:命名空間隔離(exchange/queue/binding 各自獨立),多租戶的第一道牆。權限以 vhost 為單位授予。
- **權限三元組**:`configure`(宣告/刪除資源)、`write`(publish、綁定目的)、`read`(consume、綁定來源),各為一個資源名稱的正則:

```bash
rabbitmqctl add_user order_svc S3cret!
rabbitmqctl set_permissions -p /prod order_svc "^order\..*" "^order\..*" "^order\..*"
```

- **Topic 授權**:可再對 topic exchange 的 routing key 加正則限制(防止服務發佈不屬於自己領域的事件)。
- 後端可外接 **LDAP**、**OAuth 2.0/JWT**(與 Keycloak/Entra ID 整合,token scope 對映權限)——金融環境的標準整合。

### 11.2 傳輸與資料保護

- AMQPS(TLS, port 5671):最低 TLS 1.2,建議啟用雙向 mTLS(客戶端憑證認證)。
- 節點間流量(Erlang distribution)亦可啟用 TLS。
- 訊息內容加密:RabbitMQ 不做 payload 加密,敏感欄位在應用層加密(端到端),broker 僅見密文——符合「broker 管理員不應能讀取業務資料」的稽核要求。
- 刪除預設 `guest` 帳號(其預設只能從 localhost 連線,但仍應刪除)。

### 11.3 常見稽核要求對映(金融場景)

| 稽核要求 | RabbitMQ 對映 |
|---------|--------------|
| 傳輸加密 | AMQPS + inter-node TLS |
| 身分與最小權限 | vhost + 權限正則 + topic authorization |
| 不可否認/軌跡 | Firehose tracer(除錯用)/ 應用層事件留存 + audit log |
| 資料保存與災備 | Quorum queue + 定期 export definitions + DR shovel |
| 金鑰管理 | OAuth2/憑證輪替、cookie 保護 |

---

## 第 12 章:Spring Boot / Spring AMQP 企業實戰

### 12.1 基礎配置(可靠性優先的預設)

```yaml
# application.yml
spring:
  rabbitmq:
    addresses: node1:5672,node2:5672,node3:5672
    username: order_svc
    password: ${RABBITMQ_PASSWORD}
    virtual-host: /prod
    publisher-confirm-type: correlated     # 非同步 confirm
    publisher-returns: true                # mandatory + return 回呼
    listener:
      simple:
        acknowledge-mode: manual           # 或 auto(Spring 語意:例外才 nack)
        prefetch: 100
        concurrency: 4
        max-concurrency: 16
        retry:
          enabled: true                    # 消費端本地重試(阻塞式,適合暫時性錯誤)
          max-attempts: 3
          initial-interval: 2s
          multiplier: 2
```

> Spring 的 `acknowledge-mode: auto` ≠ AMQP 的 autoAck。Spring 的 auto 是「方法正常返回才 ack、拋例外則 nack」,底層仍是 manual ack,是安全的預設。

### 12.2 拓撲宣告與 Producer

```java
@Configuration
public class RabbitTopology {

    @Bean TopicExchange orderExchange() {
        return ExchangeBuilder.topicExchange("order.events").durable(true).build();
    }

    @Bean Queue orderCreatedQueue() {
        return QueueBuilder.durable("order.created.q")
                .quorum()                                  // x-queue-type=quorum
                .deadLetterExchange("dlx")
                .deadLetterRoutingKey("dl.order.created")
                .deliveryLimit(6)                          // 毒訊息保護
                .build();
    }

    @Bean Binding orderCreatedBinding() {
        return BindingBuilder.bind(orderCreatedQueue())
                .to(orderExchange()).with("order.created.*");
    }

    @Bean Jackson2JsonMessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }
}

@Service
@RequiredArgsConstructor
public class OrderEventPublisher {
    private final RabbitTemplate rabbitTemplate;

    @PostConstruct
    void setupCallbacks() {
        rabbitTemplate.setMandatory(true);
        rabbitTemplate.setConfirmCallback((correlation, ack, cause) -> {
            if (!ack) {
                // broker nack:記錄 + 補償(如寫回 outbox 待重送)
                log.error("Publish NACK: id={}, cause={}",
                          correlation != null ? correlation.getId() : "?", cause);
            }
        });
        rabbitTemplate.setReturnsCallback(returned ->
            log.error("Unroutable: rk={}, replyText={}",
                      returned.getRoutingKey(), returned.getReplyText()));
    }

    public void publishOrderCreated(OrderCreatedEvent event) {
        CorrelationData cd = new CorrelationData(event.getEventId());
        rabbitTemplate.convertAndSend("order.events",
                "order.created." + event.getRegion(), event, m -> {
                    m.getMessageProperties().setMessageId(event.getEventId());
                    m.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                    return m;
                }, cd);
    }
}
```

### 12.3 冪等消費者

```java
@Component
@RequiredArgsConstructor
public class OrderCreatedListener {

    private final ProcessedMessageRepository processedRepo; // DB unique key 去重
    private final OrderService orderService;

    @RabbitListener(queues = "order.created.q")
    public void handle(OrderCreatedEvent event, Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long tag,
                       @Header(AmqpHeaders.MESSAGE_ID) String messageId) throws IOException {
        try {
            if (processedRepo.existsById(messageId)) {   // 冪等防線
                channel.basicAck(tag, false);
                return;
            }
            orderService.process(event);                  // 業務處理
            processedRepo.save(new ProcessedMessage(messageId)); // 與業務同交易更佳
            channel.basicAck(tag, false);
        } catch (TransientException e) {
            channel.basicNack(tag, false, true);          // 暫時性:requeue
        } catch (Exception e) {
            channel.basicNack(tag, false, false);         // 永久性:走 DLX
        }
    }
}
```

### 12.4 Transactional Outbox(發訊息與寫 DB 的原子性)

問題:`orderRepository.save()` 與 `rabbitTemplate.send()` 無法在同一個 ACID 交易——先送後寫或先寫後送,崩潰時都會不一致。

解法:

```
┌────────────── 同一個 DB 交易 ──────────────┐
│ INSERT INTO orders (...)                    │
│ INSERT INTO outbox (event_id, payload, ...) │
└─────────────────────────────────────────────┘
          │ 背景 relay(輪詢 or CDC/Debezium)
          ▼
   publish → RabbitMQ(confirm 成功後標記/刪除 outbox 列)
```

- 保證「DB 成功 ⇒ 事件必然(最終)送出」,代價是可能重送 → 消費端冪等承接(12.3)。
- 這是事件驅動微服務 + 關聯式資料庫的標準拼圖,優於「監聽交易 commit hook」等脆弱做法。

### 12.5 測試策略

```java
@SpringBootTest
@Testcontainers
class OrderEventIT {
    @Container
    static RabbitMQContainer rabbit = new RabbitMQContainer("rabbitmq:4-management");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.rabbitmq.host", rabbit::getHost);
        r.add("spring.rabbitmq.port", rabbit::getAmqpPort);
    }
    // 驗證:publish → listener 消費 → DB 狀態;以及 nack → DLX 路徑
}
```

- 單元測試:mock `RabbitTemplate`,驗證路由鍵與 payload。
- 整合測試:Testcontainers 起真 broker,驗證拓撲、confirm、DLX、重試路徑。
- 契約測試:事件 schema 以 Pact / Spring Cloud Contract 固定,防止生產者破壞消費者。

---

## 第 13 章:進階訊息模式與架構設計

### 13.1 模式速查

| 模式 | 拓撲 | 要點 |
|------|------|------|
| Work Queue(競爭消費) | 1 queue + N consumers | prefetch 控公平;天然 scale-out |
| Pub/Sub | fanout / topic + 每訂閱者一個 queue | 訂閱者各自獨立進度 |
| RPC | reply-to(Direct Reply-To `amq.rabbitmq.reply-to`)+ correlation-id | 同步語意慎用;逾時與孤兒回覆要處理 |
| 延遲訊息 | TTL + DLX 分層(見 3.5)或 Delayed Message 外掛 | 外掛延遲訊息存單節點記憶體/Mnesia,有量與 HA 限制,金融場景偏好 TTL+DLX 或排程器 |
| 優先級 | x-max-priority | 僅在有堆積時有意義;層級建議 ≤ 5 |
| Claim Check | 大 payload 放物件儲存,訊息傳引用 | 保持訊息 < 數十 KB |
| Saga(編排/協同) | 每步驟事件 + 補償事件 | 搭配 outbox;狀態機建議顯式落庫 |
| 順序保證 | 單佇列 + SAC,或 Super Stream 分區 | 「全域有序」與「平行」不可兼得,按業務鍵分區是工程解 |

### 13.2 事件驅動架構中的訊息設計

- **事件 vs 命令**:事件(過去式,`OrderCreated`)發到 topic exchange 廣播、生產者不關心誰聽;命令(祈使,`ReserveInventory`)發到 direct、有明確唯一處理者。混用會讓拓撲失控。
- **Schema 治理**:事件是跨團隊契約——版本欄位、只增不減的相容策略、契約測試把關。
- **Routing key 命名規約**:`<domain>.<entity>.<action>[.<qualifier>]`,如 `payment.order.captured.tw`。規約先行,topic 訂閱才有威力。
- **Envelope 標準**:`eventId`(冪等)、`occurredAt`、`traceId`(W3C traceparent 放 headers,串接 OpenTelemetry)、`producer`、`schemaVersion`。

### 13.3 容量規劃速算

```
輸入:峰值 P msg/s、平均訊息大小 S、持久化、quorum(3 副本)、可接受堆積時間 T

磁碟吞吐 ≈ P × S × 複製寫入放大(log+index, 估 2–3×)
磁碟容量 ≈ P × S × T(最長消費者停機時間)× 副本數 + WAL/segment 額外量
單佇列上限檢核:P 是否 > 單佇列吞吐?→ 需要分片數 = ceil(P / 單佇列安全吞吐)
```

再以 PerfTest 用真實訊息大小驗證,並保留 ≥ 50% 餘裕(尖峰 + 故障重投風暴)。

---

## 第 14 章:RabbitMQ vs Kafka vs 其他 MQ

### 14.1 模型層面的根本差異

| 面向 | RabbitMQ | Kafka |
|------|----------|-------|
| 核心抽象 | 智慧 broker + 笨消費者:broker 路由、追蹤每則訊息狀態 | 笨 broker + 智慧消費者:broker 只管 append log,offset 由消費者管理 |
| 訊息生命週期 | 消費 ack 後刪除(queue)/ retention(stream) | retention 到期才刪,與消費無關 |
| 路由能力 | 強(4 種 exchange + binding + headers) | 弱(producer 指定 topic/partition) |
| 順序 | 佇列內有序;重投可能亂序 | 分區內嚴格有序 |
| 延遲 | 低(推送模式,μs–ms 級投遞) | 批次拉取,吞吐優先 |
| 每則訊息語意 | 逐筆 ack/nack/重投/死信/優先級/TTL | 以 offset 前進,無逐筆操作 |
| 回放 | Stream 才支援 | 原生支援 |
| 消費者規模 | 佇列語意天然 scale-out | 受分區數上限約束(consumer > partition 則閒置) |

### 14.2 選型指引(經驗法則)

- **任務分發、RPC、複雜路由、逐筆處理保證、低延遲命令**:RabbitMQ。
- **事件溯源、流處理、大規模日誌/遙測、多團隊重複消費同一事件流**:Kafka(或 RabbitMQ Stream,若規模中等且想收斂技術棧)。
- 許多企業的終局是**兩者並存**:RabbitMQ 做服務間命令/任務,Kafka 做事件骨幹——關鍵是明確的使用準則,避免「什麼都能放」導致的混亂。
- 其他:ActiveMQ Artemis(JMS 生態/既有 IBM MQ 遷移過渡)、Redis Streams(輕量、已有 Redis)、雲原生託管(Amazon MQ for RabbitMQ、SQS/SNS)。

### 14.3 AMQP 1.0 註記

AMQP 1.0 與 0-9-1 是**名稱相同、內容完全不同**的協定(1.0 只定義傳輸層,不定義 exchange/queue 模型)。RabbitMQ 4.x 已將 AMQP 1.0 提升為原生協定(不再是外掛),與 Azure Service Bus 等 1.0 生態的互通性大幅改善。跨產品整合時務必確認講的是哪一個 AMQP。

---

## 附錄 A:動手實驗 Labs

每個 Lab 約 60–90 分鐘,建議依序完成。

### Lab 1:協定觀察(對應 Ch1)
1. 啟動單節點,`docker exec` 進入使用 `rabbitmqctl list_connections name channels state`。
2. 以任一客戶端建立連線與多個 channel,觀察 connection/channel 對應。
3. (進階)以 Wireshark 抓 5672,觀察握手序列與 METHOD/HEADER/BODY frame。

### Lab 2:路由矩陣(對應 Ch3)
1. 建立 direct/fanout/topic/headers 四種 exchange,各綁 2–3 個 queue。
2. 設計 routing key 測試表(含 `*` / `#` 邊界案例),驗證每種 exchange 的路由結果。
3. 開啟 mandatory + Alternate Exchange,驗證 unroutable 訊息的兩條出路。

### Lab 3:可靠性斷點測試(對應 Ch4、Ch5)
1. 寫一個 publisher:非 confirm → 逐筆 confirm → 非同步 confirm,各壓 10 萬筆,比較吞吐。
2. 消費中 `docker kill` broker:分別在 autoAck 與 manual ack 下重啟,清點訊息遺失/重複。
3. 建 DLX + 分層 retry queue,注入會失敗的訊息,驗證 `x-death` 累加與重試上限。

### Lab 4:三節點叢集與 Quorum(對應 Ch6、Ch8)
1. docker compose 起 3 節點叢集,建立 quorum queue(副本 3)。
2. 持續發佈中 `docker stop` leader 節點,觀察選舉(`rabbitmq-queues quorum_status`)與 confirm 延遲變化。
3. 停 2 台(失去多數派),驗證佇列不可寫;恢復後驗證資料完整。

### Lab 5:Stream 回放(對應 Ch6)
1. 建立 stream,寫入 100 萬筆(PerfTest `--stream-queue`)。
2. 兩個消費者分別從 `first` 與特定 offset 讀取,驗證互不干擾。
3. 設定 `x-max-age=10m`,觀察 segment retention 行為。

### Lab 6:背壓與告警演練(對應 Ch7、Ch10)
1. 將 `vm_memory_high_watermark` 調低(如 0.1),灌訊息觸發 memory alarm,觀察 publisher 被 blocked、消費仍可進行。
2. 接上 Prometheus + Grafana 官方 dashboard,重跑 Lab 3 的壓測,對照 confirm latency 與磁碟 IO。

### Lab 7:Spring Boot 端到端(對應 Ch12)
1. 以 Spring Boot 3 + Spring AMQP 實作:outbox → publisher confirm → quorum queue → 冪等 listener → DLX。
2. Testcontainers 撰寫整合測試覆蓋:正常路徑、暫時性失敗重試、永久失敗死信。
3. 加入 OpenTelemetry,於 Grafana Tempo/Zipkin 中觀察跨服務 trace 貫穿 RabbitMQ。

---

## 附錄 B:面試與架構評審常見問題

1. 為什麼 producer 不直接發訊息給 queue?這個設計換來了什麼?
2. Publisher confirm 回覆的精確時機是什麼?unroutable 訊息會 ack 還是 nack?
3. Persistent 訊息一定不會丟嗎?請列出訊息不遺失的完整條件鏈。
4. Quorum queue 的 Raft 如何保證 leader 故障時已確認訊息不遺失?與 3.x mirror 的差異?
5. 一個 queue 堆積了 500 萬筆訊息,系統會發生什麼事?如何設計避免?
6. Memory alarm 觸發時 broker 的行為?為什麼 publish 與 consume 要分開連線?
7. 如何在 RabbitMQ 上實現「延遲 30 分鐘的訂單逾時取消」?TTL+DLX 有什麼陷阱?
8. 「發訊息 + 寫資料庫」如何保證一致?為什麼不用 AMQP 交易?
9. 訊息順序在什麼情況下會被打亂?如何設計保序又能平行的消費?
10. 什麼場景該選 Stream / Kafka 而不是 quorum queue?

(答案均在對應章節內文中。)

---

## 附錄 C:參考資源

- 官方文件:https://www.rabbitmq.com/docs — 特別推薦 Reliability Guide、Quorum Queues、Streams、Production Checklist
- 協定規格:AMQP 0-9-1 Specification 與官方的 AMQP 0-9-1 Model Explained
- 原始碼:https://github.com/rabbitmq/rabbitmq-server(`rabbit_amqqueue_process`、`rabbit_fifo`(quorum 的 Raft 狀態機)、`rabbit_channel` 值得精讀)
- 書籍:*RabbitMQ in Depth*(Gavin Roy)— 協定與底層機制最深入的一本(注意版本較舊,叢集章節以官方文件為準)
- Blog:RabbitMQ 官方 blog 的 Quorum Queue 與 Streams 系列、TGIR(This Grim Is RabbitMQ)故障排查影片系列
- 工具:PerfTest(壓測)、rabbitmq-diagnostics、Prometheus + 官方 Grafana dashboards

---

*建議搭配版本:RabbitMQ 4.x、Erlang/OTP 26+、Spring Boot 3.x / Spring AMQP 3.x。文中涉及版本差異處已標註,升級 3.x → 4.x 前請務必閱讀官方 release notes 中的 breaking changes(尤其 classic mirroring 移除與 Khepri 預設化)。*
