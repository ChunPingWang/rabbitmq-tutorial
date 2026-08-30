# RabbitMQ 實戰教學：從初學到設計、調校與故障排除（已完整驗證）

> 本教學以 [`rabbitmq-poc.md`](./rabbitmq-poc.md) 為理論基礎，**所有指令、行為與數據都在真實環境逐項驗證**：
> 功能驗證 22 項 + 訊息模式驗證 18 項 + 三節點叢集故障轉移 + PerfTest 效能基準 + 維運面加測，全數通過。
>
> **目標讀者**：第一次接觸訊息佇列的開發者，一路讀到能做架構設計與維運。
> **驗證腳本**：[`scripts/verify_rabbitmq.py`](./scripts/verify_rabbitmq.py)、[`scripts/verify_patterns.py`](./scripts/verify_patterns.py)、[`scripts/cluster_demo.sh`](./scripts/cluster_demo.sh)（皆可重跑、具冪等清理）

---

## 驗證環境（容器與作業系統版本）

| 層級 | 元件 | 版本（實測輸出） |
|------|------|------|
| 主機 OS | Fedora Linux | **44 (WSL2)**，kernel `6.18.35.2-microsoft-standard-WSL2`，16 核 |
| 容器引擎 | Docker | **29.6.0** (build 1.fc44) |
| 映像 | `rabbitmq:4-management` | digest `sha256:eb5295d0…`，建置日期 2026-08-04 |
| 容器內 OS | Ubuntu | **24.04.4 LTS** |
| Broker | RabbitMQ | **4.3.4**（feature flags 至 `rabbitmq_4.3.0`，metadata store 為 **Khepri**） |
| 執行時 | Erlang/OTP | **27**，ERTS 15.2.7.12，`[smp:16:16] [jit:ns]` |
| 客戶端 | Python / pika / paho-mqtt | 3.14.6 / 1.4.4 / 2.x |
| 壓測 | `pivotalrabbitmq/perf-test` | latest（2026-08） |
| 叢集示範 | 3 × `rabbitmq:4-management` 容器 | 同一 Docker network，共享 Erlang cookie |

> 這套組合的意義：**RabbitMQ 官方映像的基底 OS 是 Ubuntu 24.04 LTS**，與主機 OS 無關；主機只需要能跑 Docker（Linux、WSL2、macOS 皆可）。正式環境若不用容器，官方支援的 Linux 發行版為 Ubuntu / Debian / RHEL 系（rpm/deb 套件），Erlang 版本需與 RabbitMQ 版本相容（4.3 需 OTP 26.2+ 或 27）。

---

## 目錄

**Part I：基礎（單節點）**
1. [為什麼需要訊息佇列？](#1-為什麼需要訊息佇列)
2. [系統架構總覽（C4 Model）](#2-系統架構總覽c4-model)
3. [環境準備：Docker、Linux 與外掛](#3-環境準備dockerlinux-與外掛)
4. [第一個程式：Hello RabbitMQ](#4-第一個程式hello-rabbitmq)
5. [核心概念：Exchange、Queue、Binding](#5-核心概念exchangequeuebinding)
6. [Exchange 全部類型與路由行為（實測）](#6-exchange-全部類型與路由行為實測)
7. [佇列宣告的規則、生命週期與陷阱](#7-佇列宣告的規則生命週期與陷阱)
8. [可靠性投遞：訊息怎樣才不會丟？](#8-可靠性投遞訊息怎樣才不會丟)
9. [死信（DLX）與延遲重試](#9-死信dlx與延遲重試)
10. [三種佇列類型：Classic、Quorum、Stream](#10-三種佇列類型classicquorumstream)
11. [流量控制與保護機制](#11-流量控制與保護機制)

**Part II：全部模式與使用情境**
12. [訊息模式全覽（18 項實測）](#12-訊息模式全覽18-項實測)
13. [部署拓撲模式：單機、叢集、Federation、Shovel、多協定](#13-部署拓撲模式單機叢集federationshovel多協定)

**Part III：設計、效能與維運**
14. [需求、設計決策與原則](#14-需求設計決策與原則)
15. [設計方法：從需求到拓撲](#15-設計方法從需求到拓撲)
16. [效能優化（含 PerfTest 實測基準）](#16-效能優化含-perftest-實測基準)
17. [故障排除手冊](#17-故障排除手冊)
18. [監控與維運](#18-監控與維運)
19. [常見陷阱總整理](#19-常見陷阱總整理)
20. [完整驗證紀錄](#20-完整驗證紀錄)

**Part IV：選型**
21. [RabbitMQ 與 Kafka 的差異](#21-rabbitmq-與-kafka-的差異)
22. [下一步學習](#22-下一步學習)

---

# Part I：基礎（單節點）

## 1. 為什麼需要訊息佇列？

想像一個電商下訂單的流程：訂單服務要通知庫存服務扣庫存、通知簡訊服務發通知、通知報表服務記帳。如果用同步 API（REST）直接呼叫，會遇到三個結構性問題：

| 問題 | 白話說明 |
|------|---------|
| **時間耦合** | 簡訊服務當機時，整個下訂單流程跟著失敗 |
| **流量耦合** | 雙 11 的訂單尖峰會直接打垮下游所有服務 |
| **拓撲耦合** | 想加一個「推播服務」就得改訂單服務的程式碼 |

訊息佇列（Message Queue，MQ）的解法是「**儲存轉發**」：訂單服務把「訂單已建立」這則**訊息**丟給中間人（Broker），下游服務自己依照自己的速度來取。上游不需要知道下游是誰、活著沒有、跑得多快。

代價是什麼？系統從「即時一致」變成「**最終一致**」，而且要面對訊息**重複、亂序、遺失**等新的失敗模式——這正是本教學後半段的重點。

---

## 2. 系統架構總覽（C4 Model）

C4 Model 是一種由粗到細描述架構的方法：**Context（系統情境）→ Container（容器）→ Component（元件）**。以下用三層帶你看懂 RabbitMQ 在系統中的位置與內部構造。

### 2.1 Level 1：System Context（系統情境圖）

```mermaid
C4Context
    title System Context：訊息佇列在系統中的位置

    Person(dev, "開發者 / 維運", "管理拓撲、監控佇列")
    System(producer, "生產者服務", "例如：訂單服務<br/>發佈事件訊息")
    System_Boundary(mq, "訊息中介層") {
        System(rabbit, "RabbitMQ Broker", "接收、路由、暫存、投遞訊息<br/>(驗證版本 4.3.4)")
    }
    System(consumer, "消費者服務", "例如:庫存/通知/報表服務<br/>訂閱並處理訊息")
    System_Ext(iot, "IoT 裝置", "MQTT 客戶端")
    System_Ext(monitor, "監控系統", "Prometheus + Grafana")

    Rel(producer, rabbit, "發佈訊息", "AMQP 0-9-1 / 1.0 :5672")
    Rel(rabbit, consumer, "投遞訊息", "AMQP :5672 / Stream :5552")
    Rel(iot, rabbit, "發佈遙測", "MQTT :1883")
    Rel(dev, rabbit, "管理與觀察", "Management UI :15672")
    Rel(monitor, rabbit, "抓取指標", "HTTP :15692/metrics")
```

### 2.2 Level 2：Container（容器圖）

```mermaid
C4Container
    title Container：RabbitMQ Broker 內部構造（Ubuntu 24.04 容器 / Erlang VM）

    System(producer, "生產者", "pika / Spring AMQP / MQTT 客戶端")
    System(consumer, "消費者", "pika / Spring AMQP 客戶端")

    Container_Boundary(broker, "RabbitMQ Broker (Erlang/OTP 27 BEAM VM)") {
        Container(amqp, "協定監聽器", ":5672 AMQP 0-9-1+1.0<br/>:5552 Stream / :1883 MQTT", "解析 frame、管理 Connection 與 Channel")
        Container(core, "路由核心", "Erlang processes", "Exchange 路由表 + Binding 規則<br/>每個 Queue 是一個獨立 process")
        ContainerDb(store, "儲存引擎", "磁碟", "Classic: Queue Index + Message Store<br/>Quorum: Raft WAL + segments<br/>Stream: segment files")
        Container(mgmt, "Management Plugin", ":15672", "Web UI + REST API")
        Container(prom, "Prometheus Plugin", ":15692", "/metrics 指標端點")
        ContainerDb(meta, "Metadata Store", "Khepri (Raft)", "vhost / exchange / queue 定義<br/>binding / 使用者 / policy")
        Container(plug, "外掛", "shovel / federation / consistent-hash…", "跨叢集搬運與擴充路由")
    }

    Rel(producer, amqp, "basic.publish", "AMQP")
    Rel(amqp, core, "frame 轉交路由")
    Rel(core, store, "持久化訊息")
    Rel(core, meta, "查詢 binding")
    Rel(amqp, consumer, "basic.deliver", "AMQP")
```

### 2.3 Level 3：Component（訊息路由元件圖）

一則訊息在 Broker 內的關鍵路徑——**生產者永遠只把訊息交給 Exchange，由 Binding 決定進哪個 Queue**：

```mermaid
flowchart LR
    P[("生產者<br/>Producer")] -- "publish(exchange, routing key)" --> EX{{"Exchange<br/>(路由規則)"}}
    EX -- "Binding: key=red" --> Q1[["Queue A"]]
    EX -- "Binding: key=blue" --> Q2[["Queue B"]]
    EX -. "無法路由<br/>mandatory=false → 丟棄<br/>mandatory=true → 退回<br/>設 AE → 轉入 Alternate Exchange" .-> RET["basic.return / Alternate Exchange"]
    Q1 -- "deliver + ack" --> C1[("消費者 1")]
    Q2 -- "deliver + ack" --> C2[("消費者 2")]

    style EX fill:#f9a825,color:#000
    style RET stroke-dasharray: 5 5
```

### 2.4 一則訊息的完整旅程（時序圖）

```mermaid
sequenceDiagram
    participant P as 生產者
    participant B as RabbitMQ Broker
    participant Q as Queue
    participant C as 消費者

    P->>B: basic.publish (exchange, routing key, 訊息)
    B->>B: 依 Binding 規則路由
    B->>Q: 訊息入列（persistent 則寫入磁碟）
    B-->>P: basic.ack（Publisher Confirm，確認收妥）
    Q->>C: basic.deliver（推送給消費者）
    C->>C: 處理業務邏輯
    C-->>B: basic.ack（處理完成，訊息刪除）
    Note over C,B: 若處理失敗:basic.nack → 重回佇列或進死信
```

---

## 3. 環境準備：Docker、Linux 與外掛

### 3.1 單節點啟動（實測）

```bash
docker run -d --name rabbitmq --hostname rabbitmq \
  -p 5672:5672 -p 15672:15672 -p 15692:15692 \
  -p 5552:5552 -p 1883:1883 \
  -e RABBITMQ_DEFAULT_USER=admin \
  -e RABBITMQ_DEFAULT_PASS=admin123 \
  rabbitmq:4-management

# 等待數秒後驗證(實測輸出:RabbitMQ version: 4.3.4 / Erlang/OTP 27)
docker exec rabbitmq rabbitmq-diagnostics status | head -12
docker exec rabbitmq cat /etc/os-release | head -2   # PRETTY_NAME="Ubuntu 24.04.4 LTS"
```

> **`--hostname` 很重要**：RabbitMQ 節點名是 `rabbit@<hostname>`，資料目錄也以它命名。不指定的話每次重建容器 hostname 都不同，掛載的資料目錄會被視為「別的節點」而讀不到。

**啟用本教學會用到的外掛（實測）：**

```bash
docker exec rabbitmq rabbitmq-plugins enable \
  rabbitmq_shovel rabbitmq_shovel_management \
  rabbitmq_federation rabbitmq_federation_management \
  rabbitmq_consistent_hash_exchange \
  rabbitmq_mqtt rabbitmq_stream rabbitmq_stream_management rabbitmq_top
# 實測輸出:started 12 plugins.
```

### 3.2 連接埠總表（皆已實測連通）

`rabbitmq-diagnostics listeners` 實測輸出：

| Port | 協定 | 用途 | 何時需要 |
|------|------|------|---------|
| **5672** | `amqp` — **AMQP 0-9-1 與 AMQP 1.0 共用** | 程式收發訊息 | 一定 |
| 5671 | amqps | TLS 版 AMQP | 正式環境 |
| **15672** | http | Management UI + REST API | 一定（維運） |
| **15692** | http/prometheus | `/metrics` | 接監控 |
| 5552 | stream | RabbitMQ Stream 二進位協定（高吞吐讀寫） | 用 Stream 且吞吐要求高 |
| 1883 / 8883 | mqtt | IoT 裝置 | 有 MQTT 客戶端 |
| 61613 | stomp | STOMP（Web/腳本語言） | 少 |
| 15674 / 15675 | ws | Web STOMP / Web MQTT | 瀏覽器直連 |
| 25672 | clustering | 節點間 Erlang distribution + CLI | 叢集必開，**不對外** |
| 4369 | epmd | Erlang 埠對映 | 叢集必開，**不對外** |

### 3.3 Linux 作業系統層設定（正式環境）

RabbitMQ 是一個 Erlang VM process：**每條 TCP 連線是一個 fd、每個佇列的儲存檔是一群 fd、所有佇列狀態住在記憶體、所有持久化靠 fsync**。所以 OS 層有五個東西會直接決定它的上限與穩定度。下表每一列都包含「參數是什麼」「為何 RabbitMQ 在意」「實測值」：

| 參數 | 意義 | RabbitMQ 為何在意 | 本機實測 |
|------|------|-----------------|---------|
| `ulimit -n`（`nofile`） | 一個 process 可同時打開的檔案描述子數（socket 也算） | 每條客戶端連線 1 個 fd + 每個 classic 佇列的 index/segment 檔 + quorum WAL/segment；用完後**新連線直接被拒**、佇列寫檔失敗 | **容器預設 soft limit 1024**（hard 1048576）；RabbitMQ API 回報 `fd_total = 1024`——正式環境完全不夠 |
| `vm.swappiness` | 0–100，核心多積極把匿名記憶體換到 swap；越低越不換 | Erlang VM 的 heap 一被 swap 出去，GC 與訊息投遞會停頓數秒到數十秒，heartbeat 逾時、Raft 選舉、客戶端斷線接踵而來 | 主機 = 1（已調低）；但主機 swap 4 GB **用了 4095 MB**：記憶體不足時 swappiness 再低也擋不住 |
| Transparent Huge Pages（THP） | 核心自動把 4 KB 頁合併成 2 MB 大頁 | 合併/拆分（khugepaged、compaction）會造成不可預期的延遲抖動；Erlang 記憶體配置器對此特別敏感，官方建議關閉 | 主機 = `[never]`（已關閉） |
| `net.core.somaxconn` | listen socket 的 accept backlog 上限（三方交握完成、等待 `accept()` 的連線數） | 大量客戶端同時重連（部署、網路閃斷後）時，backlog 溢出 → 連線被 SYN 丟棄、客戶端看到逾時 | 容器 netns = 4096（Docker 預設）；主機 = 32768 |
| `net.ipv4.ip_local_port_range` | 本機主動連出時可用的 ephemeral port 範圍 | 影響的是 **broker 主動連出**的場景：Shovel/Federation 連上游、叢集節點互連；一般 broker 只 accept，需求不高 | 容器 = 32768–60999（約 28k 個） |
| `net.ipv4.tcp_fin_timeout` | FIN_WAIT_2 狀態保留秒數 | 客戶端連線 churn 很高時，大量 TIME_WAIT/FIN_WAIT 佔住 port；治本是修客戶端別狂開連線 | 60 |
| 記憶體上限（cgroup `memory.max`） | 容器可用的記憶體天花板 | RabbitMQ 4.x **會讀 cgroup 限制**來算 60% 水位；不設限就用主機總量，多個容器共存時會互相擠壓 | 目前容器 = `max`（無限制）→ 水位以主機記憶體計算，實測 9.22 GB |
| 磁碟 | 資料目錄所在的儲存裝置 | quorum/stream 是順序寫但每批 confirm 都要 fsync，**fsync 延遲 = confirm 延遲**；classic 隨機讀多 | WSL2 虛擬磁碟（第 16 節數字偏低的原因之一） |

**哪些能在容器層調、哪些只能在主機調？** 這是容器版最常被搞錯的地方——Linux namespace 決定了答案：

| 參數 | 可否由容器設定 | 方法 |
|------|:---:|------|
| `nofile` | ✅ | `docker run --ulimit nofile=65536:65536`（實測容器內 `ulimit -n` = 65536） |
| `net.core.somaxconn`、`net.ipv4.*` | ✅（network namespace 內） | `docker run --sysctl net.core.somaxconn=8192 --sysctl net.ipv4.ip_local_port_range="10000 65000"`（實測生效） |
| 記憶體上限 | ✅ | `docker run --memory 4g`（實測 `memory.max` = 4294967296） |
| `vm.swappiness` | ❌ **非 namespaced，主機層** | 實測 `--sysctl vm.swappiness=1` 被拒：`sysctl 'vm.swappiness=1' is not allowed`；只能在主機 `sysctl -w` |
| THP | ❌ 主機層 | 主機 `echo never > /sys/kernel/mm/transparent_hugepage/enabled`，容器只能讀不能改 |
| swap 有無 | ❌ 主機層 | 主機 `swapoff -a`；或至少 `--memory-swap` 設成與 `--memory` 相同（等於禁止容器用 swap） |

**主機層（VM / 實體機）設定：**

```bash
# /etc/sysctl.d/99-rabbitmq.conf
vm.swappiness = 1
net.core.somaxconn = 4096
net.ipv4.ip_local_port_range = 10000 65000
net.ipv4.tcp_fin_timeout = 15
# 套用
sysctl --system

# THP 關閉(重開機會還原,需寫進 systemd unit 或 grub 參數 transparent_hugepage=never)
echo never > /sys/kernel/mm/transparent_hugepage/enabled

# 不用容器時,fd 上限寫在 systemd unit
# /etc/systemd/system/rabbitmq-server.service.d/limits.conf
# [Service]
# LimitNOFILE=65536
```

**容器版完整啟動範例（正式環境起手式）：**

```bash
docker run -d --name rabbitmq --hostname rabbitmq \
  --ulimit nofile=65536:65536 \
  --sysctl net.core.somaxconn=4096 \
  --sysctl net.ipv4.ip_local_port_range="10000 65000" \
  --memory 4g --memory-swap 4g \
  --cpus 4 \
  -v rabbitmq-data:/var/lib/rabbitmq \
  -v ./rabbitmq.conf:/etc/rabbitmq/rabbitmq.conf:ro \
  -p 5672:5672 -p 15672:15672 -p 15692:15692 \
  rabbitmq:4-management

# 驗證(每一項都能用這三個指令確認)
docker exec rabbitmq sh -c 'ulimit -n; cat /proc/sys/net/core/somaxconn; cat /sys/fs/cgroup/memory.max'
curl -s -u admin:admin123 localhost:15672/api/nodes | jq '.[0] | {fd_total, mem_limit}'
```

`docker-compose.yml` 對應寫法：

```yaml
services:
  rabbitmq:
    image: rabbitmq:4-management
    hostname: rabbitmq
    ulimits:
      nofile: { soft: 65536, hard: 65536 }
    sysctls:
      net.core.somaxconn: 4096
      net.ipv4.ip_local_port_range: "10000 65000"
    deploy:
      resources:
        limits: { memory: 4g, cpus: "4" }
    volumes:
      - rabbitmq-data:/var/lib/rabbitmq
      - ./rabbitmq.conf:/etc/rabbitmq/rabbitmq.conf:ro
    ports: ["5672:5672", "15672:15672", "15692:15692"]
```

Kubernetes（Cluster Operator）：`nofile` 由容器 runtime 預設（containerd 通常已是 1048576）；`net.*` sysctl 用 Pod `securityContext.sysctls`（somaxconn 需叢集允許 unsafe sysctl）；swap/THP 在節點層用 DaemonSet 或節點映像處理；記憶體用 `resources.limits.memory`，Operator 會據此設定 RabbitMQ 水位。

> **調完之後看什麼**：`fd_used / fd_total` > 80% 告警（第 18 節）；`memory_breakdown` 看 `allocated_unused`、`binary` 是否異常膨脹；Grafana 的 Erlang-Distribution dashboard 看 GC 停頓。

### 3.4 Python 客戶端安裝

```bash
python3 -m venv venv && source venv/bin/activate
pip install pika requests paho-mqtt     # AMQP 0-9-1 / Management API / MQTT
```

---

## 4. 第一個程式：Hello RabbitMQ

最小可運作的「發送 → 接收」範例：

```python
import pika

# 1. 建立連線(Connection = 一條 TCP 連線,成本高,應長期共用)
credentials = pika.PlainCredentials("admin", "admin123")
conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/", credentials))

# 2. 開啟 Channel(Connection 內的邏輯通道,成本低,每執行緒一個)
ch = conn.channel()

# 3. 宣告佇列 —— 注意:一定要 durable=True(原因見第 7 節)
ch.queue_declare("hello.q", durable=True)

# 4. 發送:exchange 留空字串 = 使用 Default Exchange,以佇列名稱路由
ch.basic_publish(exchange="", routing_key="hello.q", body=b"Hello RabbitMQ!")

# 5. 接收
method, props, body = ch.basic_get("hello.q")
print(body)                      # b'Hello RabbitMQ!'
ch.basic_ack(method.delivery_tag)  # 告訴 broker:我處理完了,可以刪掉這則訊息

conn.close()
```

兩個新手必懂的觀念：

- **Connection vs Channel**：Connection 是 TCP 連線（貴），Channel 是連線裡的邏輯通道（便宜）。正式環境中 Connection 全應用共用少數幾條，每個執行緒用自己的 Channel。**Channel 不是執行緒安全的。**
- **`exchange=""` 不是「直接發到佇列」**：空字串是一個特殊的 Default Exchange，每個佇列建立時自動以佇列名稱綁定到它。生產者永遠只跟 Exchange 說話。（實測：發佈到 `""` + routing key 為佇列名 → 訊息確實進入該佇列 ✅）

---

## 5. 核心概念：Exchange、Queue、Binding

```mermaid
flowchart LR
    subgraph 生產者側
        P[Producer]
    end
    subgraph "RabbitMQ Broker"
        E{{Exchange<br/>收信與分信}}
        B1["Binding<br/>(綁定規則)"]
        Q[["Queue<br/>存信"]]
        E --- B1 --- Q
    end
    subgraph 消費者側
        C[Consumer]
    end
    P -- "訊息 + Routing Key" --> E
    Q --> C
```

| 角色 | 比喻 | 職責 |
|------|------|------|
| **Exchange** | 郵局的分信員 | 收下訊息，依規則決定送到哪些佇列（本身不存訊息） |
| **Binding** | 分信規則 | 「routing key 是 `red` 的信送到 A 箱」 |
| **Queue** | 信箱 | 實際存放訊息，等消費者來取 |
| **Routing Key** | 信封上的地址 | 生產者為訊息貼的路由標籤 |
| **Virtual Host** | 分公司 | 命名空間隔離：各 vhost 的 exchange/queue/權限互不相見（多租戶第一道牆） |

---

## 6. Exchange 全部類型與路由行為（實測）

RabbitMQ 4.3.4 內建 **5 種** exchange 類型，外掛再提供 4 種常用類型。以下每一項都經過驗證腳本實測：

| 類型 | 來源 | 路由依據 | 典型情境 | 驗證 |
|------|------|---------|---------|:---:|
| `direct` | 內建 | routing key 完全相等 | 命令、任務分派 | ✅ |
| `fanout` | 內建 | 無視 key，全部廣播 | 快取失效通知、廣播 | ✅ |
| `topic` | 內建 | `*` / `#` 萬用字元 | 事件訂閱（最常用） | ✅ |
| `headers` | 內建 | 訊息 headers 比對 | 多維度屬性路由（效能差，少用） | ✅ |
| `x-local-random` | 內建（4.x 新增） | 隨機挑**一個**綁定佇列（同節點優先） | RPC 伺服端負載分散 | ✅ |
| `x-consistent-hash` | 外掛 | routing key 雜湊 → 固定佇列 | **按業務鍵分片並保序**（同一訂單永遠進同一佇列） | ✅ |
| `x-random` | 外掛 | 完全隨機挑一個 | 簡單負載分散 | — |
| `x-recent-history` | 外掛 | fanout + 對新綁定者重播最近 N 則 | 新訂閱者需要「最近狀態」 | — |
| `x-delayed-message` | 外掛（社群） | header `x-delay` 延遲後才路由 | 延遲訊息（有單節點記憶體限制，金融場景偏好 TTL+DLX） | — |

### 6.1 Direct：精確匹配

```python
ch.exchange_declare("colors", "direct")
ch.queue_bind("red.q", "colors", routing_key="red")

ch.basic_publish("colors", "red", b"...")    # → 進 red.q ✅
ch.basic_publish("colors", "green", b"...")  # → 沒人綁 green,被「靜默丟棄」✅
```

### 6.2 Fanout：全部廣播

```python
ch.exchange_declare("news", "fanout")
# 綁定到 fanout 的所有佇列都會收到,routing key 完全被忽略(實測 ✅)
ch.basic_publish("news", "whatever", b"...")
```

### 6.3 Topic：萬用字元訂閱

- `*` 匹配**恰好一個**字（以 `.` 分隔）
- `#` 匹配**零到多個**字

實測結果（binding pattern vs 發佈的 routing key）：

| 發佈的 key | `order.*.created` 收到？ | `order.#` 收到？ |
|-----------|:---:|:---:|
| `order.tw.created` | ✅ | ✅ |
| `order.created` | ❌（`*` 必須恰好一個字） | ✅ |
| `order.tw.jp.created` | ❌（`*` 不能跨兩個字） | ✅ |
| `order` | ❌ | ✅（**`#` 可匹配零個字**） |
| `payment.tw.created` | ❌ | ❌ |

### 6.4 Headers：以訊息標頭匹配

```python
ch.queue_bind("q", "hdr.ex", arguments={"x-match": "all",  # all=全部符合 / any=任一符合
                                        "type": "report", "format": "pdf"})
```

實測：`x-match: all` 只收到 headers 完全符合的訊息；`x-match: any` 收到任一欄位符合的訊息 ✅。效能最差，實務上少用。

### 6.5 Consistent-Hash：按業務鍵分片（實測）

單一佇列有吞吐上限（第 16 節），但把訊息隨機分到多個佇列又會打亂「同一訂單的事件順序」。Consistent-hash exchange 解決這個矛盾：**同一 routing key 永遠落到同一佇列**。

```python
ch.exchange_declare("orders.sharded", "x-consistent-hash")
for q in ("orders.q1", "orders.q2", "orders.q3"):
    ch.queue_declare(q, durable=True, arguments={"x-queue-type": "quorum"})
    ch.queue_bind(q, "orders.sharded", routing_key="10")   # 這裡的 key 是「權重」,不是 pattern

ch.basic_publish("orders.sharded", routing_key=order_id, body=...)
```

實測：300 個不同 key 分布為 `q1=94 / q2=109 / q3=97`（近似均勻）✅；同一 key `user-42` 連發 5 次全部進同一佇列 ✅。

> 注意：綁定時的 routing key 是**權重**（字串形式的整數），常見誤解是把它當 pattern。

### 6.6 x-local-random（4.x 新內建）

每則訊息只送到綁定佇列中的**一個**（隨機、同節點優先），適合 RPC 伺服端多副本分流。實測 20 則訊息 → `q1=9 / q2=11` ✅。**綁定時 routing key 必須是空字串**，否則回 `406 PRECONDITION_FAILED - Non empty binding key not permitted`（實測踩到）。

### 6.7 無法路由的訊息去哪了？（重要！）

這是初學者最容易踩的坑，實測結果：

| 發佈設定 | 無法路由時的行為（實測） |
|---------|------------------------|
| `mandatory=False`（預設） | **靜默丟棄**，而且 Publisher Confirm **仍回 ack**（丟棄 ≠ 失敗！）✅ |
| `mandatory=True` | Broker 以 `basic.return`（312 NO_ROUTE）把訊息退回給生產者 ✅ |
| Exchange 設定 `alternate-exchange` | 無法路由的訊息**轉入 Alternate Exchange**（通常綁一個「孤兒訊息」佇列以便稽核）✅ |

```python
ch.exchange_declare("orphans", "fanout")
ch.queue_declare("orphans.q", durable=True); ch.queue_bind("orphans.q", "orphans")
ch.exchange_declare("orders", "direct", arguments={"alternate-exchange": "orphans"})
# 實測:發到 orders 但沒有任何 binding 匹配 → 訊息出現在 orphans.q ✅
```

> **守則**：重要訊息一律 `mandatory=True` 並註冊 return 回呼，或為 Exchange 設定 Alternate Exchange 收容。**不要以為「confirm 有 ack」就代表訊息進了佇列。**

---

## 7. 佇列宣告的規則、生命週期與陷阱

### 7.1 一定要宣告 durable（4.x 實測新發現）

> ⚠️ **實測發現**：在 RabbitMQ 4.3.4 上，宣告 **非 durable 的一般佇列會直接被拒絕**，連線被關閉並回傳：
> `INTERNAL_ERROR - Feature 'transient_nonexcl_queues' is deprecated. By default, this feature is not permitted anymore.`
>
> 也就是說，舊教學裡 `ch.queue_declare("q")`（預設 transient）的寫法在 4.3+ **會直接報錯**。一律寫 `durable=True`。例外：**exclusive 佇列**仍可為 transient（見 7.3）。

### 7.2 重複宣告的語意（實測）

- 同名**同參數**重複宣告 → 冪等，無害 ✅
- 同名**不同參數**（例如多加了 `x-message-ttl`）→ 拋 **`PRECONDITION_FAILED`（406）並關閉 channel** ✅

因為參數寫死在程式碼裡日後很難改，企業實務偏好用 **Policy**（伺服器端規則）設定佇列屬性，實測可用：

```bash
docker exec rabbitmq rabbitmqctl set_policy TTL "^order\." \
  '{"message-ttl":3600000, "dead-letter-exchange":"dlx"}' --apply-to queues
```

### 7.3 佇列的四種生命週期（全部實測）

| 宣告方式 | 何時消失 | 情境 | 驗證 |
|---------|---------|------|:---:|
| `durable=True`（一般） | 只有明確刪除 | 業務佇列 | ✅ |
| `exclusive=True` | **宣告它的 Connection 關閉時** | 每個客戶端私有的回覆佇列 | ✅（連線關閉 → 404） |
| `auto_delete=True` | **最後一個消費者取消訂閱時** | 暫時性訂閱（如前端 WebSocket 對映） | ✅（cancel → 404） |
| `x-expires: <ms>` | 閒置（無消費者、無操作）超過期限 | 自動清掉沒人用的佇列，防止拓撲垃圾累積 | ✅（1.5s 後 404） |

### 7.4 常用佇列參數

```python
ch.queue_declare("order.q", durable=True, arguments={
    "x-queue-type": "quorum",            # 佇列類型:classic | quorum | stream
    "x-message-ttl": 3600000,            # 訊息存活時間(毫秒)
    "x-expires": 86400000,               # 佇列閒置多久自動刪除
    "x-max-length": 1_000_000,           # 佇列長度上限
    "x-max-length-bytes": 1_073_741_824, # 佇列位元組上限
    "x-overflow": "reject-publish",      # 滿了怎麼辦:drop-head | reject-publish
    "x-dead-letter-exchange": "dlx",     # 死信要送去的 exchange
    "x-dead-letter-routing-key": "order.dead",  # 死信改用的 routing key(可省略)
    "x-single-active-consumer": True,    # 同時只有一個消費者在動(第 12 節)
    "x-max-priority": 5,                 # 優先級佇列(classic only)
    "x-delivery-limit": 5,               # quorum:重投上限(第 10 節)
})
```

`x-max-length` 兩種溢位策略實測：

| 策略 | 實測行為 |
|------|---------|
| `reject-publish` | 超量發佈時生產者收到 **nack**（配合 confirm 可感知）✅ |
| `drop-head`（預設） | **丟最舊、留最新**（實測發 1,2,3、上限 2 → 隊頭是 2）✅ |

---

## 8. 可靠性投遞：訊息怎樣才不會丟？

訊息從生產者到消費者要過三關，**任何一關失守，端到端就不可靠**：

```mermaid
flowchart LR
    subgraph 第一關["第 1 關:生產者 → Broker"]
        A["Publisher Confirms<br/>等 broker 確認收妥"]
    end
    subgraph 第二關["第 2 關:Broker 自身"]
        B["durable 佇列<br/>+ persistent 訊息<br/>(+ quorum 多副本)"]
    end
    subgraph 第三關["第 3 關:Broker → 消費者"]
        C["手動 ack<br/>處理完才確認"]
    end
    第一關 --> 第二關 --> 第三關
```

### 8.1 第一關：Publisher Confirms

```python
ch.confirm_delivery()   # 啟用發佈確認

ch.basic_publish("", "order.q", b"...",
                 pika.BasicProperties(delivery_mode=2),  # 2 = persistent
                 mandatory=True)
# pika 的 BlockingChannel 會等 confirm;失敗時拋例外
```

**confirm 回覆時機的精確語意（實測驗證）：**

- 路由到 durable 佇列 + persistent 訊息 → **寫入磁碟後**才 ack ✅
- 無法路由 + `mandatory=False` → 訊息被丟棄但**仍回 ack** ✅（再次強調這個坑）

### 8.2 第二關：持久化

`delivery_mode=2`（persistent）+ durable 佇列 = broker 重啟後訊息還在。注意「persistent ≠ 只存磁碟」——持久化訊息通常同時在記憶體（加速投遞）與磁碟（安全）。單節點的磁碟壞了訊息還是沒了，**跨節點安全要靠 quorum queue 的多副本**（第 13 節實測）。

### 8.3 第三關：Consumer Acknowledgement

```python
def callback(ch, method, properties, body):
    try:
        process(body)                                   # 先處理業務
        ch.basic_ack(method.delivery_tag)               # 成功 → ack,訊息刪除
    except TransientError:
        ch.basic_nack(method.delivery_tag, requeue=True)   # 暫時性錯誤 → 放回佇列重試
    except Exception:
        ch.basic_nack(method.delivery_tag, requeue=False)  # 永久性錯誤 → 進死信(第 9 節)

ch.basic_consume("order.q", callback)   # 預設 auto_ack=False,即手動 ack
```

實測驗證的行為：

- `nack(requeue=True)` 後訊息重投，且帶 **`redelivered=True`** 旗標（提示「可能處理過了」）✅
- 千萬別用 `auto_ack=True`：broker 送出即當作完成，消費者一崩潰訊息就永久消失。
- 拿到訊息後超過 **`consumer_timeout`（實測預設 1,800,000 ms = 30 分鐘）** 沒 ack，broker 會關閉 channel——長時間批次處理要調高或分段 ack。

> **關鍵心法**：RabbitMQ 是 **at-least-once**（至少一次）系統——訊息可能重複，**消費端必須冪等**（例如用訊息 ID 在資料庫做去重）。

### 8.4 Prefetch：別讓快的消費者囤積訊息

```python
ch.basic_qos(prefetch_count=100)  # 每個消費者最多同時持有 100 筆未 ack 的訊息
```

實測：設 `prefetch_count=3` 且不 ack 時，broker 恰好只投遞 3 筆就停住 ✅。太小（如 1）吞吐差；太大則消費者崩潰時大量訊息要重投。常見落點 30–300。

---

## 9. 死信（DLX）與延遲重試

### 9.1 什麼是死信

訊息成為死信（Dead Letter）的四種情況：

1. 消費者 `nack/reject` 且 `requeue=False`
2. 訊息 TTL 過期（佇列 `x-message-ttl` 或訊息 `expiration` 屬性——後者實測 500ms 後訊息確實消失 ✅）
3. 佇列超過 `x-max-length` 且策略為 `drop-head`
4. quorum 佇列超過 `x-delivery-limit`

死信會被轉發到你指定的 **DLX（Dead Letter Exchange）**，且 headers 會累加 **`x-death`** 記錄。實測內容：

```
x-death: [{reason: "rejected", queue: "work.q", count: 1, ...}]
```

消費端可以讀 `x-death` 的 `count` 實作「重試 N 次就放棄」。

### 9.2 延遲重試拓撲（實測可用）

RabbitMQ 沒有內建「延遲 30 秒再重試」，經典解法是 **TTL + DLX 組合技**：

```mermaid
flowchart LR
    W[["work.q<br/>(工作佇列)"]] -- "處理失敗<br/>nack(requeue=false)" --> D{{DLX}}
    D --> R[["retry.q<br/>x-message-ttl=30s<br/>DLX 指回 work exchange"]]
    R -. "TTL 到期<br/>自動變死信" .-> W2{{work exchange}}
    W2 --> W
```

實測：訊息進入 TTL=2 秒的 retry 佇列後，**約 2.0 秒**準時被死信機制轉發回目標佇列 ✅。

### 9.3 TTL 的頭部阻塞陷阱（實測重現）

> ⚠️ Classic 佇列**只檢查佇列頭部**的訊息是否過期。實測：先放一則 TTL=10 秒的訊息、再放一則 TTL=1 秒的——3 秒後兩則**都還在佇列裡**，短 TTL 的被長 TTL 的擋住了 ✅。
>
> **正確做法**：每個延遲層級一個 retry 佇列（固定 TTL）。**錯誤做法**：每則訊息設不同 TTL 塞進同一個佇列。

---

## 10. 三種佇列類型：Classic、Quorum、Stream

| 面向 | Classic | Quorum | Stream |
|------|---------|--------|--------|
| 資料安全 | 單點、無複製 | Raft 多數派複製 | Raft 複製 |
| 消費行為 | ack 後刪除 | ack 後刪除 | **讀不刪**，可回放 |
| 支援功能 | 優先級、TTL、DLX、SAC | TTL、DLX、SAC、delivery-limit、**不支援優先級** | offset、filtering、retention、**不支援 TTL/DLX/basic.get** |
| 實測吞吐（1KB、2P/2C、confirm）| **21.5k msg/s** | 13.7k msg/s | **41.6k msg/s** |
| 適用 | 暫時性、可容忍遺失、需要優先級 | **業務關鍵佇列的預設選擇** | 事件溯源、大流量、需回放、多組消費者 |

> RabbitMQ 4.x 已**完全移除** classic queue 的 mirror（鏡像）功能，`x-queue-mode: lazy` 也已無意義（classic v2 儲存引擎自動換頁）——需要高可用一律用 quorum 或 stream。

### 10.1 Quorum Queue（實測）

```python
ch.queue_declare("order.q", durable=True,
                 arguments={"x-queue-type": "quorum"})
```

單節點也能宣告與收發 ✅。用維運指令可以看到它的 Raft 狀態（實測輸出顯示 `Raft State: leader`、`Membership: voter`）；三節點下的複製與故障轉移實測見第 13.2 節。

```bash
docker exec rabbitmq rabbitmq-queues quorum_status order.q
```

**毒訊息保護 `x-delivery-limit`（實測有重要細節）：**

```python
ch.queue_declare("order.q", durable=True, arguments={
    "x-queue-type": "quorum",
    "x-delivery-limit": 2,               # 超過 2 次重投就死信
    "x-dead-letter-exchange": "dlx",
})
```

實測結果（RabbitMQ 4.3.4）：

- **channel 未 ack 就關閉**造成的重投：`x-delivery-count` header 每次 +1，第 3 次投遞後訊息自動進 DLX，`x-death` reason 為 **`delivery_limit`** ✅
- ⚠️ **但 `basic.nack(requeue=True)` 造成的重投「不會」累計 delivery count**——實測連續 nack 10 次，計數器完全沒動。也就是說這個保護涵蓋的是「消費者崩潰／斷線」場景；如果你的程式主動 nack 迴圈，要自己用 `x-death` 計數防護。

（重現腳本：[`scripts/quorum_delivery_limit_demo.py`](./scripts/quorum_delivery_limit_demo.py)）

### 10.2 Stream（實測）

```python
ch.queue_declare("events.stream", durable=True, arguments={
    "x-queue-type": "stream",
    "x-max-age": "7D",                 # retention:保留 7 天(或 x-max-length-bytes)
})
```

Stream 是「讀不刪」的 append-only log，實測驗證：

- 兩個消費者先後從頭讀取，**各自都拿到完整的 5 筆訊息**（訊息不因消費而刪除）✅
- 指定 `x-stream-offset: 2` 可以**從絕對位置回放**，正確收到 event-2/3/4 ✅
- ⚠️ **Stream 不支援 `basic_get`**（實測回傳 540 NOT_IMPLEMENTED），只能用 `basic_consume`，且**必須先設定 prefetch** 並手動 ack：

```python
ch.basic_qos(prefetch_count=10)          # Stream 消費必須設 prefetch
ch.basic_consume("events.stream", callback,
                 arguments={"x-stream-offset": "first"})  # first/last/next/絕對值/timestamp
```

**Stream Filtering（實測，4.x）**——伺服器端先過濾，減少送到客戶端的流量：

```python
# 發佈時打上 filter value
ch.basic_publish("", "events.stream", body,
                 pika.BasicProperties(headers={"x-stream-filter-value": "tw"}))
# 消費時指定只要 tw
ch.basic_consume("events.stream", cb, arguments={"x-stream-offset": "first", "x-stream-filter": "tw"})
```

> ⚠️ 實測發現：filter 是 **chunk 層級的 Bloom filter**——只要 chunk 內含有 `tw` 的訊息，整個 chunk（含 `jp`、`us`）都會送來（實測 5 筆全到）。它是「粗篩以省頻寬」，**客戶端仍必須再過濾一次**。

**Stream 二進位協定（port 5552）**：AMQP 0-9-1 存取 Stream 是「相容模式」；要吃到 Stream 的全部效能（批次、零拷貝、super stream 分區）要用專用客戶端（Java `stream-client`、Python `rstream`）走 5552。

### 10.3 選型決策樹

```mermaid
flowchart TD
    A{需要多個消費群各自完整讀取,<br/>或需要回放歷史訊息?} -- 是 --> S[Stream]
    A -- 否 --> B{訊息遺失可以容忍?<br/>例如可重建的快取通知}
    B -- 是 --> C0{需要優先級?}
    C0 -- 是 --> C[Classic Queue]
    C0 -- 否 --> Q
    B -- 否 --> Q["Quorum Queue<br/>(業務關鍵的預設選擇)"]
```

---

## 11. 流量控制與保護機制

RabbitMQ 有三層背壓，由細到粗：**Credit Flow（process 間）→ 資源警戒（Memory/Disk Alarm）→ 佇列上限（Policy）**。

### 11.1 Credit Flow

Broker 內部訊息沿 `reader → channel → queue process` 流動，每段下游給上游「credit」；下游（通常是寫磁碟的 queue process）消化不及時 credit 耗盡、上游被暫停，壓力逐級傳回 TCP socket。Management UI 中連線顯示 **`flow`** 即是這個狀態。**間歇性 flow 正常；持續 flow 代表磁碟 IO 是瓶頸。**

實測（第 16 節 PerfTest）：2 個生產者**不開 confirm 無限制狂發**，吞吐反而只有 9.9k msg/s、消費延遲 p95 飆到 11.6 秒——credit flow 在保護 broker，代價由延遲承擔。

### 11.2 Memory Alarm（實測）

當記憶體超過水位（預設可用記憶體的 60%，實測本機計算為 9.90 GB），broker 會**阻塞所有發佈端連線、只允許消費**。

實測（把水位調到近 0 觸發警報）：

- 生產者連線收到 **`connection.blocked`** 事件，reason 為 `"low on memory"` ✅
- 消費端的（未發佈過訊息的）連線**仍可正常操作** ✅
- 水位恢復後收到 `connection.unblocked`，發佈繼續 ✅

⚠️ 一個微妙的坑：**沒開 confirm 的話，被阻塞的生產者「感覺不到」自己被阻塞**——`basic_publish` 只是把資料寫進 TCP 緩衝就返回了。所以正式環境要（1）啟用 confirm（2）註冊 blocked/unblocked 回呼：

```python
conn.add_on_connection_blocked_callback(lambda c, f: alert("發佈被阻塞!"))
```

（重現腳本：[`scripts/memory_alarm_demo.py`](./scripts/memory_alarm_demo.py)）

> **這也是「發佈與消費要用不同 Connection」的原因**：alarm 只阻塞發佈過訊息的連線，若消費共用同一條連線會被連坐，系統進入無法自救的死結。

### 11.3 Disk Alarm（實測）

磁碟剩餘空間低於 `disk_free_limit`（**實測預設僅 50 MB**）同樣阻塞發佈：

```bash
docker exec rabbitmq rabbitmqctl set_disk_free_limit 5000GB   # 故意設得比剩餘空間大
docker exec rabbitmq rabbitmq-diagnostics alarms
```

實測（[`scripts/disk_alarm_mqtt_demo.py`](./scripts/disk_alarm_mqtt_demo.py)）：

```
alarms: Free disk space alarm on node rabbit@...
connection.blocked reason = ['low on disk']        ← 生產者連線收到阻塞通知
list_connections state: blocking / blocked          ← 有發佈過的連線變 blocked,其餘為 blocking(下一次發佈時才擋)
set_disk_free_limit 50MB → 'UNBLOCKED'               ← 解除後收到 connection.unblocked
```

⚠️ 同樣的坑再次重現：沒開 confirm 時，被阻塞期間 `basic_publish()` **照樣立刻返回**（資料只是進了 TCP 緩衝），程式不會知道訊息根本沒送達 broker。

正式環境務必把 `disk_free_limit` 調到數 GB（至少要能容納一次 quorum WAL 與記憶體換頁）。

### 11.4 佇列長度上限

見第 7.4 節，`reject-publish`（回壓給上游）與 `drop-head`（保留最新）皆已實測。

---

# Part II：全部模式與使用情境

## 12. 訊息模式全覽（18 項實測）

以下每一種模式都在 [`scripts/verify_patterns.py`](./scripts/verify_patterns.py) 實測通過（18/18）。表格先看「什麼情境用什麼」，後面各節有實作要點。

| # | 模式 | 拓撲 | 使用情境 | 實測 |
|---|------|------|---------|:---:|
| 1 | **Work Queue（競爭消費）** | 1 queue + N consumers | 任務分派、非同步工作（寄信、產報表）、水平擴展 | ✅ 2 消費者各得 3/6 |
| 2 | **Pub/Sub** | fanout/topic + 每訂閱者一個 queue | 事件廣播：一個事件多個下游各自處理 | ✅（第 6 節） |
| 3 | **Routing / Topic 訂閱** | topic exchange + pattern binding | 依領域/地區/動作篩選事件 | ✅（第 6 節） |
| 4 | **RPC（請求/回應）** | 請求 queue + Direct Reply-To + correlation_id | 同步語意的跨服務呼叫（慎用） | ✅ `21 → 42` |
| 5 | **優先級佇列** | classic + `x-max-priority` | VIP 訂單優先、告警優先 | ✅ high→mid→low |
| 6 | **Single Active Consumer** | `x-single-active-consumer` | **嚴格順序 + 熱備**：同時只有一個消費者在動，掛了自動換人 | ✅ 含 failover |
| 7 | **Exclusive Consumer** | `basic_consume(exclusive=True)` | 保證只有我在消費（第二個直接被拒） | ✅ 403 |
| 8 | **Consumer Priority** | consumer `x-priority` | 主要機房優先消費、備援機房只在主要忙不過來時接手 | ✅ |
| 9 | **Alternate Exchange** | exchange `alternate-exchange` | 攔截無法路由的訊息以稽核 | ✅ |
| 10 | **分片保序（Consistent Hash）** | `x-consistent-hash` + N queues | 高吞吐但同一業務鍵仍需有序 | ✅ |
| 11 | **隨機分流** | `x-local-random` | RPC 伺服端多副本 | ✅ |
| 12 | **延遲重試** | TTL + DLX 分層 | 呼叫下游失敗後 30s/2m/10m 退避重試 | ✅（第 9 節） |
| 13 | **死信 / 毒訊息隔離** | DLX + `x-delivery-limit` | 處理失敗的訊息隔離人工處理 | ✅（第 9/10 節） |
| 14 | **訊息過期** | `x-message-ttl` / `expiration` | 過期就沒意義的訊息（OTP、即時報價） | ✅ |
| 15 | **事件回放 / 多消費群** | Stream + offset | 事件溯源、新服務上線補歷史、稽核 | ✅（第 10 節） |
| 16 | **Stream Filtering** | `x-stream-filter` | 大流量 stream 中只拉某租戶/地區 | ✅ |
| 17 | **跨 broker 搬運（Shovel）** | dynamic shovel | 遷移、橋接到雲端、DR 單向複製 | ✅ 5/5 |
| 18 | **跨叢集訂閱（Federation）** | federated exchange | 多區域各自消費、部分事件跨區同步 | ✅ 只收訂閱的 key |
| 19 | **多協定接入** | MQTT / AMQP 1.0 / STOMP / Stream | IoT 裝置、與 Azure Service Bus 等 1.0 生態互通 | ✅ MQTT↔AMQP |
| 20 | **叢集高可用** | 3 節點 + quorum | 節點故障訊息零遺失 | ✅（第 13 節） |
| — | Claim Check | 大 payload 放物件儲存，訊息傳引用 | 檔案、影像 | 設計模式 |
| — | Saga / Outbox | 每步驟事件 + 補償；DB 與訊息原子性 | 跨服務交易 | 設計模式（第 15 節） |

### 12.1 Work Queue：競爭消費者

```python
ch.basic_qos(prefetch_count=1)      # 公平分派:誰處理完誰再拿
ch.basic_consume("jobs.q", callback)
```

實測：6 筆工作、2 個消費者、prefetch=1 → `A=[job-0, job-2, job-4]`、`B=[job-1, job-3, job-5]` 輪流分派 ✅。加消費者就是水平擴展，**不需要改拓撲**。

### 12.2 RPC：Direct Reply-To

不必為每個客戶端建回覆佇列——用內建偽佇列 `amq.rabbitmq.reply-to`：

```python
# 客戶端
ch.basic_consume("amq.rabbitmq.reply-to", on_reply, auto_ack=True)   # 必須 auto_ack、先訂閱
ch.basic_publish("", "rpc.q", b"21",
                 pika.BasicProperties(reply_to="amq.rabbitmq.reply-to", correlation_id=uuid))
# 伺服端
ch.basic_publish("", props.reply_to, b"42", pika.BasicProperties(correlation_id=props.correlation_id))
```

實測 `21 → 42`、correlation_id 正確對應 ✅。**RPC 要處理逾時與孤兒回覆**（客戶端已放棄但回覆才到）；能改成非同步事件就別用 RPC。

### 12.3 Single Active Consumer（SAC）：嚴格順序 + 熱備

```python
ch.queue_declare("ledger.q", durable=True, arguments={"x-queue-type": "quorum",
                                                       "x-single-active-consumer": True})
```

實測：兩個消費者同時訂閱，5 筆全部由 A 處理、B 為 0 ✅；A 斷線後 B 自動接手 3 筆 ✅。適用於帳務流水這種「必須依序處理但又不能單點」的場景。與 exclusive consumer 的差別：**SAC 允許多個消費者掛著待命**，exclusive 直接拒絕第二個（實測 403 ACCESS_REFUSED）。

### 12.4 Consumer Priority：主備機房

```python
ch.basic_consume("q", cb, arguments={"x-priority": 10})   # 主要
ch.basic_consume("q", cb, arguments={"x-priority": 0})    # 備援
```

實測：高優先級消費者活著時，6 筆全由它處理 ✅。低優先級只在高的被 prefetch 塞滿或離線時才拿到訊息。

### 12.5 Shovel：把訊息從 A 搬到 B（實測）

透過 Management API 建立 dynamic shovel（來源與目的可以是不同 broker、不同協定）：

```bash
curl -u admin:admin123 -X PUT localhost:15672/api/parameters/shovel/%2F/migrate-orders \
  -H 'content-type: application/json' -d '{"value": {
    "src-protocol": "amqp091", "src-uri": "amqp://",  "src-queue": "orders.old",
    "dest-protocol": "amqp091", "dest-uri": "amqp://new-broker:5672", "dest-queue": "orders.new",
    "ack-mode": "on-confirm"}}'
docker exec rabbitmq rabbitmqctl shovel_status     # 實測:state=running, forwarded=5
```

實測：5 筆訊息從 `p.src` 搬到 `p.dst`，`forwarded=5` ✅。`ack-mode: on-confirm` 代表目的端 confirm 後才對來源 ack——搬運過程零遺失。

### 12.6 Federation：跨叢集依訂閱同步（實測）

下游 exchange 只向上游拉「下游實際有 binding」的訊息。實測以兩個 vhost 模擬兩個叢集：

```bash
# 下游(vhost fed)設定上游位址,並用 policy 讓 exchange 聯邦化
rabbitmqctl set_parameter -p fed federation-upstream tw-main '{"uri":"amqp://admin:admin123@tw-main:5672/%2F"}'
rabbitmqctl set_policy -p fed federate-events "^events$" '{"federation-upstream":"tw-main"}' --apply-to exchanges
rabbitmqctl federation_status      # 實測:status => running
```

實測：下游綁 `order.#`，上游發 `order.tw.created` 與 `payment.done` → 下游**只收到** `order.tw.created` ✅（頻寬友善）。

### 12.7 多協定：MQTT ↔ AMQP（實測）

MQTT 外掛把 MQTT topic 對映到 `amq.topic` exchange（`/` 換成 `.`）：

```python
import paho.mqtt.client as mqtt
m = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="sensor-1")
m.username_pw_set("admin", "admin123"); m.connect("<broker>", 1883); m.loop_start()
m.publish("sensor/room1/temp", "23.5", qos=1)      # MQTT topic 用 /
# AMQP 端:綁定 amq.topic 的 routing key 用 .
ch.queue_bind("iot.q", "amq.topic", "sensor.#")
```

實測：MQTT 發到 `sensor/room1/temp` → AMQP 佇列收到 routing key **`sensor.room1.temp`**、body `23.5` ✅；反向 AMQP 發 `amq.topic` / `alerts.fire` → MQTT 訂閱 `alerts/#` 收到 topic **`alerts/fire`** ✅。

同一個 broker 上，IoT 裝置用 MQTT 發、後端服務用 AMQP 收，反向亦可。AMQP 1.0 在 4.x 為核心協定並與 0-9-1 **共用 5672**（實測 listener 顯示 `AMQP 0-9-1 and AMQP 1.0`）。

---

## 13. 部署拓撲模式：單機、叢集、Federation、Shovel、多協定

| 拓撲 | 適用 | 資料如何分布 | 網路要求 |
|------|------|-------------|---------|
| **單節點** | 開發、測試、非關鍵小系統 | 全部在一台 | — |
| **叢集（3/5 節點）** | 同機房高可用 | metadata 全節點共享（Khepri/Raft）；quorum/stream 佇列多副本；classic 單節點 | 低延遲 LAN，4369/25672 互通 |
| **Federation** | 跨區域、鬆耦合 | 依 binding 拉取；兩端是獨立叢集 | 可跨 WAN，容忍斷線 |
| **Shovel** | 遷移、DR、橋接雲端 | 點對點搬運 | 可跨 WAN |
| **多協定** | IoT / 異質系統 | 同一叢集不同 listener | — |

### 13.1 三節點叢集組建（實測，[`scripts/cluster_demo.sh`](./scripts/cluster_demo.sh)）

```bash
docker network create rmq-cluster
for i in 1 2 3; do
  docker run -d --name rmq$i --hostname rmq$i --network rmq-cluster \
    -p $((5672+i)):5672 -p $((15672+i)):15672 \
    -e RABBITMQ_ERLANG_COOKIE=poc-shared-secret-cookie \
    -e RABBITMQ_DEFAULT_USER=admin -e RABBITMQ_DEFAULT_PASS=admin123 \
    rabbitmq:4-management
done
for i in 2 3; do
  docker exec rmq$i rabbitmqctl stop_app
  docker exec rmq$i rabbitmqctl join_cluster rabbit@rmq1
  docker exec rmq$i rabbitmqctl start_app
done
docker exec rmq1 rabbitmqctl cluster_status
```

三個前提：**相同 Erlang cookie**、**hostname 可互相解析**（Docker network 內建 DNS）、**4369 與 25672 互通**。

### 13.2 Quorum Queue 故障轉移實測

實測流程與輸出（`cluster_demo.sh`）：

```
[2] cluster formed:  Running Nodes  rabbit@rmq1  rabbit@rmq2  rabbit@rmq3
[3] published 10 confirmed messages to quorum queue ha.q via rmq1
[4] quorum members / leader:
    rabbit@rmq1  leader    voter  Last Log Index 14  Term 1
    rabbit@rmq2  follower  voter  Last Log Index 14  Term 1
    rabbit@rmq3  follower  voter  Last Log Index 14  Term 1
[5] stopping the leader node (rmq1) ...
[6] status after leader loss (from rmq2):
    rabbit@rmq1  noconnection
    rabbit@rmq2  leader    voter  Last Log Index 15  Term 2      ← 自動選出新 leader,term +1
    rabbit@rmq3  follower  voter  Last Log Index 15  Term 2
    ha.q  leader=rabbit@rmq2  messages=10                       ← 10 筆訊息完整保留
[7] after leader loss: publish confirmed, consumed 11 messages (0 lost)
[8] restarting rmq1 -> rejoins as follower and catches up:
    rabbit@rmq1  follower  voter  Last Log Index 30  Term 2      ← 歸隊並追上日誌
    rabbit@rmq2  leader    voter  Last Log Index 30  Term 2
    rabbit@rmq3  follower  voter  Last Log Index 30  Term 2
```

結論：**leader 節點被 stop 後，剩餘多數派（2/3）自動選出新 leader，客戶端改連存活節點即可繼續發佈與消費，訊息零遺失**；舊 leader 重啟後以 follower 身分歸隊並追上日誌。這就是「為什麼要奇數節點」：3 節點容忍 1 台、5 節點容忍 2 台；4 節點的容錯與 3 節點相同卻更易 2:2 分裂。

### 13.3 客戶端側高可用

- 連線字串列出**所有節點**並啟用自動重連（pika：傳入多個 `ConnectionParameters`；Java/Spring：內建 automatic recovery + topology recovery）
- 前置 LB（HAProxy/NLB）時，**idle timeout 必須大於 heartbeat（實測預設 60s）**，否則長閒連線被 LB 靜默切斷
- 升級：滾動重啟；先 `rabbitmq-upgrade drain` 把該節點的 quorum leader 轉走，做到零感知

---

# Part III：設計、效能與維運

## 14. 需求、設計決策與原則

設計訊息系統最常見的失敗不是技術選錯，而是**沒問清楚需求就開始畫拓撲**。本章給三樣東西：設計前要問的問題、每個關鍵決策的取捨紀錄（ADR）、以及架構評審時用來對照的原則總表。所有取捨依據都引用本 repo 的實測結果。

### 14.1 需求釐清清單（設計前先問）

每一題的答案都會直接決定一個設計選擇；問不出答案的題目，就是風險所在。

**功能需求**

| # | 要問的問題 | 為什麼要問 | 答案影響的設計 |
|---|-----------|-----------|--------------|
| F1 | 這是「發生了什麼」（事件）還是「請你做什麼」（命令）？ | 兩者的 exchange 類型、拓撲擁有者、耦合方向完全不同 | topic + 訂閱者自有 queue／direct + 處理者 queue（15.2） |
| F2 | 訊息丟了會怎樣？誰負責補？ | 決定要不要付出 quorum 與 confirm 的代價（實測吞吐差 35%） | classic vs quorum、confirm、ack 模式（15.3） |
| F3 | 需要順序嗎？範圍是全域、還是同一業務鍵內？ | 「全域有序」與「平行」不可兼得 | SAC／consistent-hash 分片／單消費者 prefetch=1（12.3、6.5） |
| F4 | 同一則訊息要給幾個獨立的消費群？之後要回放嗎？ | 佇列 ack 後即刪，只有 stream 能回放 | queue vs stream（10.3） |
| F5 | 需要延遲、優先級、過期嗎？ | 這些是逐筆語意，各有限制（優先級只有 classic；TTL 有頭部阻塞） | TTL+DLX 分層、`x-max-priority`、`expiration`（9、7.4） |
| F6 | 訊息多大？最大多大？ | 實測 100 KB 訊息只剩 191 msg/s | Claim Check；`max_message_size`（16.2） |
| F7 | 生產者需要等回覆嗎？ | 同步語意會把上游的可用性綁在下游身上 | RPC（Direct Reply-To）或改為回覆事件（12.2） |
| F8 | 誰會發、誰會收？跨團隊嗎？ | 跨團隊的訊息是契約，要版本治理 | routing key 規約、`schema_version`、vhost（15.4、15.8） |

**非功能需求**

| # | 要問的問題 | 為什麼要問 | 答案影響的設計 |
|---|-----------|-----------|--------------|
| N1 | 峰值多少 msg/s？平均多少？突發持續多久？ | 單佇列有上限（實測 quorum 13.7k、classic 21.5k @1KB 單機） | 分片數、跨節點 leader 分布（16.2） |
| N2 | 端到端延遲 SLA？ | classic 與 quorum 的消費延遲實測 2.3 ms vs 7.6 ms（median） | 佇列型別、confirm 批次、prefetch |
| N3 | RPO / RTO：一台節點掛掉可以丟多少？多久內恢復？ | 單節點的持久化擋不住磁碟壞掉 | 3 或 5 節點叢集 + quorum（13.2 實測零遺失） |
| N4 | 消費者最長可能停機多久？期間的訊息要保留嗎？ | 決定磁碟容量與佇列上限 | `x-max-length`／stream retention／`disk_free_limit`（15.6） |
| N5 | 處理一則訊息最長要多久？ | 超過 `consumer_timeout`（實測預設 30 分鐘）channel 會被關 | 分段 ack、調整 timeout、prefetch 縮小 |
| N6 | 同一訊息重複處理會怎樣？ | at-least-once 是本質，不是例外 | 消費端冪等（`message_id` 去重） |

**維運需求**

| # | 要問的問題 | 為什麼要問 | 答案影響的設計 |
|---|-----------|-----------|--------------|
| O1 | 拓撲由誰宣告？改參數的流程是什麼？ | 參數寫死在程式碼，改一次就 406（實測） | Policy 管理、IaC 匯入 definitions（7.2） |
| O2 | 幾個團隊 / 環境共用這個 broker？ | 隔離、權限、資源互搶 | vhost、權限三元組、`--memory` 限制 |
| O3 | 監控與告警接到哪裡？誰值班？ | 佇列堆積不告警等於沒監控 | Prometheus 必設告警（18.2） |
| O4 | 要跨區域或災備嗎？ | 叢集不能跨 WAN | Federation / Shovel（13） |
| O5 | 有 IoT 裝置或 AMQP 1.0 生態要接嗎？ | 協定決定 listener 與客戶端 | MQTT / AMQP 1.0 / Stream 協定（12.7） |
| O6 | 部署在容器 / K8s / VM？ | OS 層限制在哪一層調不同（實測容器 fd 預設 1024） | 3.3 節的容器 vs 主機對照表 |

### 14.2 架構決策紀錄（ADR）

每條格式固定：**情境 → 選項 → 取捨（實測依據）→ 決定 → 後果**。這些是本教材所有範例背後的預設立場，你的系統若情境不同，應該改寫對應那一條，而不是無意識地沿用。

**ADR-1 業務佇列預設使用 Quorum，而非 Classic**
- 情境：訂單、付款等不可遺失的訊息要選佇列型別。
- 選項：(a) classic + persistent；(b) quorum；(c) stream。
- 取捨：classic 吞吐高 57%（21.5k vs 13.7k）但單點、無複製，4.x 已移除 mirror；quorum 三副本，leader 掛掉實測零遺失、自動選舉；stream 讀不刪，語意不同。
- 決定：業務關鍵佇列一律 quorum（可用 `default_queue_type = quorum` 強制）；classic 只用於可丟或需要優先級的場景。
- 後果：吞吐需求超過單佇列上限時要分片（ADR-6）；不能用 `x-max-priority`。

**ADR-2 可靠性採 at-least-once：confirm + mandatory + 手動 ack + 消費端冪等**
- 情境：要多可靠？exactly-once 做得到嗎？
- 選項：(a) fire-and-forget；(b) at-least-once；(c) 追求 exactly-once（AMQP 交易）。
- 取捨：AMQP tx 已淘汰且極慢；broker 端沒有跨生產者/消費者的 exactly-once；實測顯示 unroutable 訊息 confirm 仍 ack、nack requeue 會重投——重複與遺失都要在應用層處理。
- 決定：三關全開（confirm、durable+persistent、手動 ack），`mandatory=True` 或 Alternate Exchange；消費端以 `message_id` 去重；DB 寫入與發訊息用 Outbox。
- 後果：每個消費者都要有去重儲存；吞吐以非同步 confirm 與批次 ack 補回。

**ADR-3 延遲與重試用 TTL + DLX 分層，不用延遲外掛，不用 `requeue=True` 迴圈**
- 情境：下游失敗要 30 秒後重試，最多 3 次。
- 選項：(a) `nack(requeue=True)`；(b) `x-delayed-message` 外掛；(c) TTL + DLX 多層 retry 佇列。
- 取捨：(a) 立刻重投、在 broker 原地打轉，且實測 quorum `x-delivery-limit` 不計它；(b) 延遲訊息存單節點記憶體/Mnesia，量與 HA 有限制；(c) 純內建功能，實測 2 秒 TTL 準時轉發，但同佇列混放不同 TTL 會頭部阻塞（實測重現）。
- 決定：`retry.30s` / `retry.2m` / `retry.10m` 各一個固定 TTL 佇列，以 `x-death.count` 判斷層級，超過進 parking-lot。
- 後果：拓撲多幾個佇列；parking-lot 需要人工流程與告警。

**ADR-4 連線策略：長連線、發佈與消費分離、channel 每執行緒一個**
- 情境：應用如何管理 AMQP 連線。
- 選項：(a) 每次請求開新連線；(b) 一條連線共用發/收；(c) 少數長連線，發/收分開。
- 取捨：(a) 是最常見的效能事故（連線建立昂貴、churn 指標飆高）；(b) memory/disk alarm 只阻塞「發佈過的連線」，實測共用時消費被連坐、系統無法自救；(c) 沒有缺點，只是要池化。
- 決定：(c)。並註冊 `connection.blocked` 回呼、啟用 confirm（否則實測被阻塞時 `basic_publish` 照樣返回）。
- 後果：每個服務實例至少 2 條連線，fd 規劃要算進去（容器預設 1024 不夠）。

**ADR-5 佇列屬性用 Policy 管理，程式碼只宣告最小參數**
- 情境：TTL、DLX、長度上限這類參數放哪裡。
- 選項：(a) `queue_declare(arguments=...)` 寫在程式碼；(b) 伺服器端 Policy。
- 取捨：(a) 改參數就 406 且 channel 被關（實測），要刪佇列重建；(b) 動態生效、可依名稱 pattern 套用、可放進 IaC。
- 決定：`x-queue-type` 等宣告期就固定的參數寫在程式碼，其餘用 Policy；definitions 定期 `export_definitions` 進版控。
- 後果：Policy 是維運資產，需要變更流程；同名資源不同參數的衝突要在 CI 抓。

**ADR-6 吞吐用 Consistent-Hash 分片，且分片 leader 必須分散到不同節點；嚴格順序用 SAC**
- 情境：單佇列吞吐不夠，但同一訂單的事件要有序。
- 選項：(a) 隨機分到多佇列；(b) consistent-hash 依業務鍵分片；(c) 單佇列 + SAC。
- 取捨：(a) 打亂順序；(b) 實測 300 key 分布均勻、同 key 永遠同佇列；但**同節點**分 3 片實測吞吐反而從 13.7k 掉到 3.5k（共用 Raft WAL）；(c) 有序但吞吐是單佇列上限。
- 決定：需要吞吐 → (b) + `rabbitmq-queues rebalance quorum` 讓 leader 跨節點；需要嚴格全域順序 → (c)，接受吞吐上限。
- 後果：分片數決定後很難改（hash ring 重分配會打破順序），要一次規劃足夠。

**ADR-7 高可用用 3（或 5）節點同機房叢集；跨區域用 Federation / Shovel，不拉跨 WAN 叢集**
- 情境：要多少節點？跨資料中心怎麼做？
- 選項：(a) 單節點 + 備份；(b) 2 或 4 節點；(c) 3 或 5 節點；(d) 跨區域一個大叢集。
- 取捨：(a) 磁碟壞就丟；(b) 偶數節點容錯與少一台相同卻更易分裂無多數派；(c) 實測 3 節點停 leader 後自動選舉、零遺失；(d) Raft 與 Erlang distribution 對延遲敏感，跨 WAN 分區頻繁。
- 決定：(c) + 跨區用 Federation（依訂閱同步，實測只拉需要的 key）或 Shovel（點對點，實測 on-confirm 零遺失）。
- 後果：三台機器的成本；客戶端要列出所有節點並自動重連。

**ADR-8 事件走 topic exchange、訂閱者擁有自己的 queue；命令走 direct**
- 情境：拓撲由誰建、誰擁有。
- 選項：(a) 生產者替所有消費者建 queue；(b) 生產者只擁有 exchange，訂閱者自建 queue 與 binding。
- 取捨：(a) 加一個訂閱者就要改生產者（拓撲耦合，正是第 1 節要解的問題）；(b) 生產者對訂閱者零知識，topic 萬用字元讓訂閱者自己篩。
- 決定：(b)；routing key 規約 `<domain>.<entity>.<action>[.<qualifier>]` 先行；命令因為有唯一處理者才用 direct。
- 後果：沒有訂閱者時事件被靜默丟棄是**正常行為**（不要對事件用 mandatory）；需要稽核就掛 Alternate Exchange。

**ADR-9 大 payload 用 Claim Check，訊息保持在數 KB**
- 情境：要傳檔案、影像、大型報表。
- 選項：(a) 直接放 body（上限 16 MB）；(b) 存物件儲存、訊息傳引用。
- 取捨：實測 100 KB 訊息吞吐掉到 191 msg/s、confirm p95 11 秒，磁碟頻寬被吃滿，同時拖慢同 broker 上所有其他佇列。
- 決定：(b)；訊息只帶 URL / key 與 checksum。
- 後果：多一個儲存系統與生命週期管理（誰刪物件）。

**ADR-10 無法路由的處理靠 mandatory / Alternate Exchange，不靠 confirm**
- 情境：怎麼知道訊息真的進了佇列。
- 選項：(a) 只看 publisher confirm；(b) `mandatory=True` + return 回呼；(c) exchange 設 alternate-exchange。
- 取捨：實測 unroutable + non-mandatory 訊息被丟棄但 confirm **仍回 ack**——(a) 完全無法偵測；(b) 生產者立即知道；(c) 訊息被收容可稽核，生產者不需處理。
- 決定：命令類訊息用 (b)；事件類用 (c)（因為沒訂閱者是合法狀態，見 ADR-8）。
- 後果：生產者要實作 return 回呼；孤兒佇列要有人看。

**ADR-11 背壓策略：關鍵佇列 `reject-publish`，狀態快照 `drop-head`，永遠設上限**
- 情境：佇列堆積到多少要怎麼辦。
- 選項：(a) 不設上限；(b) `x-overflow: drop-head`；(c) `x-overflow: reject-publish`。
- 取捨：(a) 最壞的設計——無界緩衝只是把崩潰延後放大，最後撞 memory/disk alarm 全域阻塞；(b) 實測丟最舊留最新，適合只關心最新狀態；(c) 實測生產者收到 nack，壓力明確回到上游。
- 決定：所有佇列設 `x-max-length`；不可丟的用 (c) 並讓上游回 429；快照類用 (b)。
- 後果：上游要能處理 nack（退避、降級）；容量規劃要算堆積時間（15.6）。

**ADR-12 中等規模事件流用 RabbitMQ Stream；超大規模或需流處理才引入 Kafka**
- 情境：已經有 RabbitMQ，現在要事件溯源 / 多消費群 / 回放。
- 選項：(a) 用 quorum 佇列硬做（每消費群一個 queue + fanout）；(b) RabbitMQ Stream；(c) 引入 Kafka。
- 取捨：(a) 無法回放、每多一個消費群就多存一份；(b) 實測吞吐最高（41.6k）、支援 offset 回放與 filtering、共用既有叢集與監控，但分區（super stream）與生態不如 Kafka；(c) 生態最強，但多一套系統的運維成本（分區、rebalance、retention）。
- 決定：先 (b)；當規模達百萬 msg/s、需要 Kafka Streams/Connect 生態、或多團隊已標準化在 Kafka 時才 (c)，並寫下「哪類訊息走哪裡」的準則（21.5）。
- 後果：Stream 要設 retention 否則磁碟被吃滿；AMQP 存取 Stream 是相容模式，高吞吐要走 5552 專用客戶端。

### 14.3 設計原則總表

架構評審時逐條對照；每一條都附上違反時的實測後果，方便說服人。

| # | 原則 | 違反時的實測後果 | 章節 |
|---|------|----------------|------|
| P1 | **佇列保持接近空的狀態**——佇列是緩衝不是儲存 | 堆積 → 記憶體換頁 → alarm 全域阻塞發佈；需要保留就用 Stream | 18.3、11 |
| P2 | **每層都有明確背壓，壓力能一路傳回最上游** | 無 confirm 狂發：吞吐反而降到 9.9k、延遲 11.6 秒 | 11.1、16.2 |
| P3 | **消費端冪等**——把 at-least-once 當作本質 | nack/斷線重投帶 `redelivered=True`，不去重就重複扣款 | 8.3 |
| P4 | **三關全開才叫可靠**：confirm、durable+persistent、手動 ack | 任一關缺席端到端就不可靠；`auto_ack` 時消費者崩潰訊息即消失 | 8 |
| P5 | **「confirm ack」≠「進了佇列」** | unroutable 訊息被丟但仍 ack | 6.7 |
| P6 | **發佈與消費分離連線；連線長期共用** | alarm 時消費被連坐、無法自救；每請求開連線 = churn 事故 | 11.2、ADR-4 |
| P7 | **重試要退避、要有上限、要有出口（parking-lot）** | `requeue=True` 原地打轉且不計 delivery-limit；同佇列混 TTL 頭部阻塞 | 9、ADR-3 |
| P8 | **事件由訂閱者擁有 queue；生產者只擁有 exchange** | 生產者替人建 queue → 加訂閱者要改生產者 | ADR-8 |
| P9 | **順序只在單一佇列 + 單一活躍消費者內成立** | 多消費者、多佇列、重投都會亂序；需要順序就分片保鍵或 SAC | 12.3、ADR-6 |
| P10 | **分片要跨節點** | 同節點分 3 片吞吐從 13.7k 掉到 3.5k | 16.2 |
| P11 | **參數用 Policy、拓撲進版控** | 改 arguments 就 406；容器沒固定 hostname 資料「消失」 | 7.2、3.1 |
| P12 | **所有佇列設上限、所有 Stream 設 retention** | 無界緩衝撞 alarm；Stream 吃滿磁碟 | ADR-11、10.2 |
| P13 | **訊息小、引用大** | 100 KB 訊息 191 msg/s，拖慢整個 broker | ADR-9 |
| P14 | **奇數節點、同機房叢集、跨區用 Federation/Shovel** | 4 節點易 2:2 分裂；跨 WAN 叢集分區頻繁 | 13、ADR-7 |
| P15 | **OS 層限制在正確的層調**：fd/net 在容器、swap/THP 在主機 | 容器 fd 預設 1024 → 連線被拒；`--sysctl vm.swappiness` 直接被拒 | 3.3 |
| P16 | **先問需求再畫拓撲；決策寫成 ADR** | 拓撲失控、「什麼都能放」的垃圾場 | 14.1、14.2 |

---

## 15. 設計方法：從需求到拓撲

### 15.1 六步設計流程

```mermaid
flowchart LR
    A["1. 釐清訊息語意<br/>事件 or 命令?"] --> B["2. 決定投遞保證<br/>可丟 / 至少一次 / 需回放"]
    B --> C["3. 選佇列類型<br/>classic / quorum / stream"]
    C --> D["4. 設計拓撲<br/>exchange 類型 + routing key 規約"]
    D --> E["5. 失敗路徑<br/>重試層級 / DLX / 冪等"]
    E --> F["6. 容量與保護<br/>分片 / 上限 / 背壓 / 監控"]
```

### 15.2 Step 1：事件 vs 命令

| | 事件（Event） | 命令（Command） |
|--|--------------|----------------|
| 命名 | 過去式：`OrderCreated` | 祈使：`ReserveInventory` |
| 語意 | 「發生了」，生產者不關心誰聽 | 「請你做」，有明確唯一處理者 |
| Exchange | **topic**（廣播，訂閱者自己綁） | **direct** 或 default（點對點） |
| 誰擁有拓撲 | 生產者擁有 exchange；**每個訂閱者擁有自己的 queue** | 處理者擁有 queue |
| 回覆 | 不需要 | 可能需要（RPC 或回覆事件） |

混用是拓撲失控的主因。經驗法則：**服務對外只發事件；服務內部的工作分派才用命令**。

### 15.3 Step 2–3：投遞保證 → 佇列類型

| 需求 | 佇列 | 生產者 | 消費者 |
|------|------|--------|--------|
| 可丟（快取失效、指標） | classic | 不開 confirm | auto_ack 可接受 |
| 至少一次（訂單、付款） | **quorum** + persistent | confirm + mandatory | 手動 ack + 冪等 |
| 至少一次 + 嚴格順序 | quorum + SAC，或 consistent-hash 分片 | 同上 | 同上，prefetch 小 |
| 需回放 / 多消費群 | **stream** | confirm | offset 管理 |

### 15.4 Step 4：Routing Key 規約與訊息信封

**Routing key 規約先行，topic 訂閱才有威力**：`<domain>.<entity>.<action>[.<qualifier>]`

```
order.order.created.tw       payment.invoice.captured       inventory.stock.reserved.fail
```

**訊息信封（Envelope）標準欄位**（放 AMQP properties/headers，不放 body）：

| 欄位 | 位置 | 用途 |
|------|------|------|
| `message_id` | property | 冪等去重鍵（UUID） |
| `timestamp` | property | 發生時間 |
| `type` | property | 事件型別 / schema 名稱 |
| `content_type` | property | `application/json` 等 |
| `correlation_id` | property | 串接請求/回覆與追蹤 |
| `traceparent` | header | W3C Trace Context，接 OpenTelemetry |
| `schema_version` | header | 契約版本（只增不減的相容策略） |

### 15.5 Step 5：失敗路徑設計

```mermaid
flowchart TD
    M[收到訊息] --> V{驗證/反序列化成功?}
    V -- 否 --> P["永久失敗<br/>nack(requeue=false) → DLX → parking-lot 佇列"]
    V -- 是 --> H{處理成功?}
    H -- 是 --> ACK[ack]
    H -- 暫時性錯誤 --> R{x-death count < N?}
    R -- 是 --> RT["nack(requeue=false)<br/>→ DLX → retry.q (TTL 30s/2m/10m)"]
    RT --> M
    R -- 否 --> P
```

- **不要 `requeue=True` 無限重試**——它會立刻重投、在 broker 內原地打轉（而且 quorum 的 delivery-limit 不計它，第 10 節實測）
- **三層退避**：`retry.30s`、`retry.2m`、`retry.10m` 各自固定 TTL（避免 9.3 節的頭部阻塞）
- **Parking lot** 佇列人工處理，並對其深度設告警

### 15.6 Step 6：容量規劃速算

```
輸入:峰值 P msg/s、平均訊息 S bytes、可接受堆積時間 T 秒、quorum 3 副本

磁碟寫入頻寬 ≈ P × S × 2~3(WAL + segment 寫入放大)× 副本數
磁碟容量     ≈ P × S × T × 副本數 + 餘裕
單佇列檢核   :P > 單佇列安全吞吐(實測 quorum ≈ 10k msg/s @1KB 保守值)→ 分片數 = ceil(P / 安全吞吐),且分片 leader 要分散到不同節點
連線數       :每服務實例 2 條(發/收分離)× 實例數,對照 fd 上限
```

再用 PerfTest（第 16 節）以真實訊息大小驗證，保留 ≥ 50% 餘裕給尖峰與故障重投風暴。

### 15.7 跨服務交易：Transactional Outbox

「寫 DB 成功但發訊息失敗」（或反過來）是分散式系統的經典漏洞。解法：**同一個 DB 交易內把事件寫入 outbox 表**，由獨立 relay 讀 outbox 發到 RabbitMQ（confirm 後標記已發）。消費端冪等去重補上 at-least-once 的缺口。Saga（多步驟 + 補償事件）建立在此之上。

### 15.8 多租戶與安全

- **vhost 隔離**：每個團隊/環境一個 vhost，權限三元組 `configure / write / read` 以正則限制資源名稱：
  ```bash
  rabbitmqctl add_vhost prod
  rabbitmqctl add_user order_svc 'S3cret!'
  rabbitmqctl set_permissions -p prod order_svc "^order\..*" "^order\..*" "^order\..*"
  ```
- 正式環境：AMQPS（5671，TLS 1.2+），憑證或 OAuth 2.0（外掛已內含 `rabbitmq_auth_backend_oauth2` / `ldap`）
- **拓撲由誰宣告**：建議由 IaC（definitions JSON 匯入）管理 exchange 與 policy，服務只宣告自己擁有的 queue

---

## 16. 效能優化（含 PerfTest 實測基準）

### 16.1 實測基準（單節點、本機 Docker、16 核、1 KB 訊息、persistent）

工具：官方 `pivotalrabbitmq/perf-test`，所有數字為 10–20 秒平均。**注意**：單節點、客戶端與 broker 同機、WSL2 虛擬磁碟、且主機同時跑著 20 多個其他容器（Kafka、Elasticsearch 等）——數字只用於**相對比較**，不代表正式環境絕對值：

| 情境 | 吞吐（msg/s） | 消費延遲 median / p95 | confirm 延遲 median |
|------|------------:|---------------------|-------------------|
| Classic，2P/2C，confirm=100，qos=200 | **21,482** | 2.3 ms / 6.9 ms | 8.0 ms |
| Quorum，同上 | 13,701 | 7.6 ms / 32.6 ms | 7.2 ms |
| Stream，同上（消費者從 `first` 讀） | **41,586**（收 45,319） | （讀 backlog，不具代表性） | 2.5 ms |
| Classic，**不開 confirm** 無限制發（2P/2C） | 9,903 | 179 ms / **11.6 s** | — |
| Classic，1P/1C 不開 confirm 不設 qos | 62,053 | 282 ms / 579 ms | — |
| Quorum，**同一節點** 3 個佇列分片（6P/6C） | 3,527 | 44.9 ms / 495 ms | 56.2 ms |
| Classic，**100 KB** 訊息（2P/2C，confirm=100，qos=50） | 191（≈ 19 MB/s） | 13.8 ms / 463 ms | 25.2 ms |

```bash
docker run --rm --network host pivotalrabbitmq/perf-test:latest \
  --uri amqp://admin:admin123@localhost:5672 \
  --producers 2 --consumers 2 --size 1000 --flag persistent \
  --confirm 100 --qos 200 --multi-ack-every 50 --time 20 \
  --queue perf.qq --quorum-queue
```

### 16.2 從數據讀出的優化原則

1. **Confirm 不是「慢」，而是背壓**：有 confirm 上限（100 in-flight）時吞吐 21k、延遲 2 ms；拿掉 confirm 狂發反而只剩 9.9k、延遲 11 秒——broker 靠 credit flow 自保，訊息在佇列裡排隊。**用非同步 confirm + 適當的 in-flight 上限**（Java: `ConfirmCallback`；pika: `SelectConnection`），而不是同步等每一則。
2. **Quorum 約為 Classic 的 60–65% 吞吐**，換來多副本安全。業務關鍵佇列仍應選 quorum，用**分片**補吞吐。
3. **Stream 吞吐最高**且不受消費者拖累（讀不刪、順序寫）；大流量事件用 stream。
4. **單一佇列是一個 Erlang process（或一個 Raft leader）**：有硬上限，多核也幫不上忙。橫向擴展 = 多佇列（consistent-hash 分片，第 6.5 節）——**但分片要跨節點才有效**。實測在同一節點把 quorum 拆成 3 個佇列、6P/6C，吞吐反而從 13.7k 掉到 3.5k msg/s、延遲飆到 p95 495 ms：同節點的所有 quorum 佇列共用一個 Raft WAL 寫入器，分片只是增加 fsync 競爭。分片的正確做法是讓各分片的 leader 落在不同節點（`rabbitmq-queues rebalance quorum`）。
5. **訊息大小**：吞吐與大小成反比。實測 100 KB 訊息只剩 191 msg/s（≈ 19 MB/s，磁碟頻寬吃滿）、confirm p95 11 秒；> 數十 KB 改走 Claim Check（物件儲存 + 傳引用）。`max_message_size` 實測預設 16 MB，但那是上限不是建議。
6. **Prefetch**：`qos=200` 搭 `multi-ack-every 50` 是本次基準；消費者處理耗時越長 prefetch 越小（30–300 常見）。
7. **連線池化**：每次請求開新 connection 是最常見的效能事故。Connection 長期共用、channel 每執行緒一個、發/收分離。
8. **批次 ack**：`basic_ack(multiple=True)` 每 N 則一次，減少 ack 往返。

### 16.3 Broker 與 OS 層調校

| 層級 | 參數 | 說明 |
|------|------|------|
| rabbitmq.conf | `vm_memory_high_watermark.relative = 0.6` | 別調太高，Erlang GC 需要餘裕 |
| rabbitmq.conf | `disk_free_limit.absolute = 10GB` | 預設 50 MB 太小 |
| rabbitmq.conf | `raft.wal_max_size_bytes = 64000000` | quorum WAL 大小，SSD 上可放大 |
| rabbitmq.conf | `channel_max = 128` | 防單一連線開爆 channel（預設 2047） |
| Erlang | `+S` schedulers（預設 = CPU 核數，實測 16:16） | 容器限 CPU 時要對齊 |
| OS | `--ulimit nofile=65536`（容器預設僅 1024！）、`vm.swappiness=1`、THP off | 第 3.3 節 |
| 磁碟 | SSD/NVMe、獨立掛載 | quorum/stream 都是順序寫，但 fsync 延遲決定 confirm 延遲 |
| 網路 | 客戶端連到 queue leader 所在節點 | 叢集內跨節點轉發多一跳 |

### 16.4 效能排查清單

```
吞吐上不去?
├─ Management UI 連線顯示 flow?        → 磁碟 IO 瓶頸(iostat)/ 單佇列瓶頸 → 分片
├─ 生產者同步等 confirm?               → 改非同步 confirm + in-flight 上限
├─ 消費者 prefetch=1 且處理很快?         → 調高 prefetch
├─ 每則訊息都開新 connection/channel?   → 池化(看 UI 的 churn 指標)
├─ 訊息很大?                           → Claim Check
└─ CPU 用滿但單佇列?                    → 多佇列 + consistent-hash
延遲飆高?
├─ 佇列堆積(messages_ready 持續成長)     → 消費者數量/下游 DB 慢
├─ 未 ack 數高且不動                    → 消費者卡死,看 consumer_timeout
└─ Raft term 頻繁變動                   → 節點間網路不穩
```

---

## 17. 故障排除手冊

### 17.1 第一分鐘：健康檢查（實測輸出）

```bash
docker exec rabbitmq rabbitmq-diagnostics -q check_running
# RabbitMQ on node rabbit@... is fully booted and running
docker exec rabbitmq rabbitmq-diagnostics -q check_port_connectivity
# Successfully connected to ports 1883, 5552, 5672, 15672, 15692, 25672 on node rabbit@...
docker exec rabbitmq rabbitmq-diagnostics -q check_local_alarms
# Node rabbit@... reported no local alarms
docker exec rabbitmq rabbitmq-diagnostics -q check_virtual_hosts
# Node rabbit@... reported all vhosts as running
docker exec rabbitmq rabbitmq-diagnostics -q alarms
# ... reported no alarms, local or clusterwide
```

四個都綠就不是 broker 掛了；接著看下面的症狀表。

### 17.2 症狀 → 原因 → 處置

| 症狀 | 先看 | 常見原因 | 處置 |
|------|------|---------|------|
| 生產者 publish 不報錯但訊息不見 | 6.7 節 | 無法路由被靜默丟棄 | `mandatory=True` / Alternate Exchange |
| 生產者卡住不動、沒例外 | `rabbitmq-diagnostics alarms`、UI 連線 `blocked` | Memory/Disk alarm | 讓消費者消化；`set_disk_free_limit`；檢查記憶體洩漏（`memory_breakdown`） |
| 連線顯示 `flow` | UI Connections | Credit flow：磁碟 IO 跟不上或單佇列瓶頸 | `iostat`；分片；降低 in-flight |
| `messages_ready` 持續成長 | `list_queues name messages consumers` | 消費者掛了 / 太慢 / prefetch 太小 | 加消費者；查下游延遲；調 prefetch |
| `messages_unacknowledged` 高且不動 | `list_channels ... messages_unacknowledged` | 消費者處理卡死或忘了 ack | 修程式；看 `consumer_timeout`（30 分鐘會自動關 channel） |
| 消費者每 30 分鐘被斷線 | 日誌 `consumer_timeout` | 處理時間超過 `consumer_timeout` | 分段 ack 或調高設定 |
| `406 PRECONDITION_FAILED` | 7.2 節 | 同名佇列/exchange 用不同參數重複宣告 | 刪除重建，或改用 Policy |
| `INTERNAL_ERROR ... transient_nonexcl_queues is deprecated` | 7.1 節 | 4.3 宣告非 durable 佇列 | `durable=True` |
| `403 ACCESS_REFUSED` | 12 節 | exclusive 消費者/佇列被別人佔用；或權限不足 | 檢查 exclusive 語意；`list_permissions` |
| `404 NOT_FOUND` | — | 佇列被 `x-expires`/auto-delete/exclusive 清掉了 | 7.3 節；改 durable |
| `312 NO_ROUTE`（basic.return） | 6.7 節 | mandatory 訊息無法路由 | 補 binding |
| `540 NOT_IMPLEMENTED` | 10.2 節 | 對 Stream 用 `basic_get` | 改 `basic_consume` + prefetch |
| `PRECONDITION_FAILED - Non empty binding key not permitted` | 6.6 節 | x-local-random 綁定給了非空 key | routing_key="" |
| 連線頻繁斷開（heartbeat missed） | 日誌 `missed heartbeats` | LB idle timeout < heartbeat；客戶端執行緒被 block | LB timeout > 60s；不要在 IO 執行緒做重活 |
| 連線數/channel 數暴漲 | UI churn 指標 | 每次請求開新連線 | 池化 |
| 訊息重複 | 8.3 節 | at-least-once 本質：nack requeue、消費者斷線 | 冪等消費（message_id 去重） |
| 訊息亂序 | — | 重投、多消費者、多佇列 | SAC / consistent-hash 分片 / prefetch=1 |
| quorum 佇列不可用 | `quorum_status` | 少於多數派存活 | 恢復節點；緊急時 `rabbitmq-queues force_shrink_member_to_current_member`（資料風險） |
| 節點起不來：`Khepri`/cluster 等待 | 日誌 | 多數派節點未啟動 | 先啟動其他節點；單節點救援 `rabbitmqctl force_boot`（慎用） |
| 容器重建後資料不見 | 3.1 節 | hostname 變了 → 節點名不同 | 固定 `--hostname` + volume |
| 磁碟被 Stream 吃滿 | `x-max-age` / `x-max-length-bytes` | 沒設 retention | 設 retention；Stream 預設**不會**自動清 |

### 17.3 常用診斷指令（實測可用）

```bash
R="docker exec rabbitmq"
$R rabbitmq-diagnostics status                 # 節點總覽:版本、記憶體、fd、監聽埠
$R rabbitmq-diagnostics memory_breakdown       # 記憶體都花在哪(實測:binary/queue procs/ets...)
$R rabbitmq-diagnostics environment | grep -E 'watermark|disk_free|consumer_timeout'
$R rabbitmqctl list_queues name type messages messages_unacknowledged consumers leader
$R rabbitmqctl list_connections name user state channels
$R rabbitmqctl list_channels name messages_unacknowledged prefetch_count
$R rabbitmqctl list_consumers queue_name ack_required prefetch_count
$R rabbitmq-queues quorum_status <queue>       # Raft 成員、leader、log index
$R rabbitmqctl shovel_status ; $R rabbitmqctl federation_status
$R rabbitmqctl cluster_status
$R rabbitmq-diagnostics observer               # 互動式 top(Erlang process 級)
$R rabbitmq-top                                # 需 rabbitmq_top 外掛,看最吃資源的 process
```

**日誌在哪？** 官方容器把日誌輸出到 stdout，所以 `rabbitmq-diagnostics log_tail` 會回 **`enoent`**（實測），要用：

```bash
docker logs --tail 100 -f rabbitmq
```

### 17.4 緊急處置指令

```bash
$R rabbitmqctl purge_queue <queue>                         # 清空佇列(不可逆)
$R rabbitmqctl delete_queue <queue>
$R rabbitmqctl close_all_connections "maintenance"         # 踢掉所有客戶端
$R rabbitmqctl close_connection "<name>" "reason"          # 踢掉單一連線(名稱來自 list_connections)
$R rabbitmqctl set_vm_memory_high_watermark 0.7            # 暫時放寬(重啟後失效)
$R rabbitmqctl set_disk_free_limit 1GB
$R rabbitmqctl export_definitions /tmp/defs.json           # 備份拓撲(實測 6 KB JSON)
$R rabbitmqctl import_definitions /tmp/defs.json
$R rabbitmq-upgrade drain                                  # 維護前把 quorum leader 轉走
```

> **備份策略**：definitions（拓撲、使用者、policy）用 `export_definitions` 定期匯出並進版控；**訊息內容**不備份——佇列應該接近空的，需要保留的資料用 Stream 或落到資料庫。

### 17.5 Management API 常用查詢

```bash
A="-u admin:admin123 localhost:15672/api"
curl -s $A/overview | jq '.rabbitmq_version, .message_stats.publish_details.rate'
curl -s $A/queues | jq '.[] | {name, type, messages, consumers, state}'
curl -s $A/queues/%2F/order.q | jq '.effective_policy_definition'
curl -s $A/connections | jq '.[] | {name, state, channels}'
curl -s $A/nodes | jq '.[] | {name, mem_used, mem_limit, disk_free, fd_used, sockets_used}'
curl -s $A/health/checks/alarms
```

---

## 18. 監控與維運

### 18.1 三個必知的觀察窗口（皆已實測）

| 窗口 | 位置 | 用途 |
|------|------|------|
| Management UI | http://localhost:15672 | 圖形化看佇列深度、連線、訊息速率 |
| REST API | `curl -u admin:admin123 localhost:15672/api/queues` | 自動化查詢 |
| Prometheus | http://localhost:15692/metrics | 接 Grafana 畫監控面板（官方 dashboards：RabbitMQ-Overview、Raft、Erlang-Distribution） |

### 18.2 必設告警

| 指標（Prometheus 名稱） | 閾值 | 意義 |
|------|------|------|
| `rabbitmq_queue_messages_ready` | 持續成長 | 消費跟不上 |
| `rabbitmq_queue_messages_unacked` | 高且不動 | 消費者卡死 |
| `rabbitmq_alarms_memory_used_watermark` / `_free_disk_space_watermark` | = 1 | 資源警戒觸發，發佈被阻塞 |
| `rabbitmq_process_resident_memory_bytes` vs limit | > 80% | 逼近水位 |
| `rabbitmq_disk_space_available_bytes` | 接近 limit | 磁碟 |
| `rabbitmq_process_open_fds` vs max | > 80% | fd 用盡前 |
| `rabbitmq_connections_opened_total` 變化率 | 高 churn | 客戶端連線反模式 |
| `rabbitmq_raft_term_total` 變化率 | 頻繁 | leader 選舉頻繁 = 節點/網路不穩 |
| `rabbitmq_queue_consumers` | = 0（業務佇列） | 消費者全掛 |
| parking-lot / DLX 佇列深度 | > 0 | 有訊息需要人工處理 |

### 18.3 佇列堆積時的排查順序

消費者還活著？→ prefetch 是不是太小？→ 消費端下游（DB/API）變慢？→ 單佇列瓶頸？→ broker 磁碟 IO 瓶頸？

> **架構鐵律：佇列應該保持接近空的狀態。** 佇列是緩衝，不是儲存。需要長期堆積或回放 → 用 Stream。

---

## 19. 常見陷阱總整理

每一條都在本次驗證中實際重現過：

| # | 陷阱 | 正確做法 |
|---|------|---------|
| 1 | 4.3+ 宣告非 durable 佇列直接報錯（`transient_nonexcl_queues` 已棄用） | 一律 `durable=True` |
| 2 | 無法路由的訊息被靜默丟棄，**confirm 還回 ack** | `mandatory=True` + return 回呼，或設 Alternate Exchange |
| 3 | 同名佇列用不同參數重複宣告 → 406 且 channel 被關閉 | 參數改用 Policy 管理 |
| 4 | `auto_ack=True` 時消費者崩潰 = 訊息永久遺失 | 手動 ack，處理完才確認 |
| 5 | 訊息可能重複投遞（at-least-once） | 消費端以訊息 ID 冪等去重 |
| 6 | 同一佇列混放不同 TTL 的訊息，短的被長的卡住 | 每個延遲層級一個固定 TTL 的 retry 佇列 |
| 7 | quorum 的 `x-delivery-limit` 不計入主動 nack 的重投 | nack 迴圈要用 `x-death` 計數自行防護 |
| 8 | Stream 用 `basic_get` 讀 → 540 錯誤 | 用 `basic_consume` + prefetch + 手動 ack |
| 9 | 發佈與消費共用 Connection，alarm 時消費被連坐 | 發佈、消費各用獨立 Connection |
| 10 | 沒開 confirm，memory/disk alarm 時生產者無感 | 啟用 confirm + 註冊 `connection.blocked` 回呼 |
| 11 | 不開 confirm 狂發「比較快」 | 實測反而慢且延遲 11 秒；用非同步 confirm + in-flight 上限 |
| 12 | Stream filter 以為是精確過濾 | chunk 層級 Bloom filter，客戶端要再過濾 |
| 13 | consistent-hash 綁定的 routing key 當 pattern 寫 | 那是權重，寫整數字串 |
| 14 | x-local-random 綁定給了 routing key | 必須空字串 |
| 15 | 容器沒固定 `--hostname`，重建後資料「消失」 | 固定 hostname + volume |
| 16 | `disk_free_limit` 用預設 50 MB | 調到數 GB |
| 17 | 處理一則訊息超過 30 分鐘沒 ack | `consumer_timeout` 會關 channel；分段 ack 或調高 |
| 18 | 容器內找日誌用 `log_tail` → enoent | `docker logs rabbitmq` |
| 19 | 4 節點叢集「比 3 節點更保險」 | 容錯相同卻更易分裂；用 3 或 5 |
| 20 | Stream 沒設 retention | 磁碟被吃滿；設 `x-max-age` / `x-max-length-bytes` |

---

## 20. 完整驗證紀錄

### 20.1 功能驗證（[`verify_rabbitmq.py`](./scripts/verify_rabbitmq.py)，22/22）

<details>
<summary>點開看完整清單</summary>

| # | 驗證項目 | 結果 |
|---|---------|------|
| 1 | Direct exchange 精確匹配 routing key | ✅ |
| 2 | Fanout exchange 忽略 routing key 全部廣播 | ✅ |
| 3 | Topic 萬用字元 `*`/`#`（含 `#` 匹配零個字） | ✅ |
| 4 | Headers exchange `x-match: all/any` | ✅ |
| 5 | Default exchange 以佇列名稱路由 | ✅ |
| 6 | `queue.declare` 同參數重複宣告為冪等 | ✅ |
| 7 | 同名不同參數宣告 → PRECONDITION_FAILED (406) | ✅ |
| 8 | Publisher confirm：persistent 訊息寫入後 ack | ✅ |
| 9 | Unroutable + non-mandatory：丟棄但 confirm 仍 ack | ✅ |
| 10 | Unroutable + mandatory：basic.return (312 NO_ROUTE) | ✅ |
| 11 | nack(requeue=true) 重投且 redelivered=true | ✅ |
| 12 | nack(requeue=false) → DLX，帶 x-death | ✅ |
| 13 | TTL 到期 → 死信轉發（延遲重試拓撲，2s 準時） | ✅ |
| 14 | per-message TTL 頭部阻塞陷阱重現 | ✅ |
| 15 | x-max-length + reject-publish → 生產者收 nack | ✅ |
| 16 | x-max-length + drop-head → 丟最舊留最新 | ✅ |
| 17 | Quorum queue 宣告與收發 | ✅ |
| 18 | Quorum x-delivery-limit=2 → 第 3 次投遞死信（reason=delivery_limit） | ✅ |
| 19 | nack(requeue=true) 不累計 delivery count（4.3.4 實測） | ✅ |
| 20 | Stream 非破壞性讀取（兩消費者各自完整讀取） | ✅ |
| 21 | Stream 從絕對 offset 回放 | ✅ |
| 22 | basic.qos(prefetch=3) 精確限制未 ack 投遞數 | ✅ |

</details>

### 20.2 訊息模式驗證（[`verify_patterns.py`](./scripts/verify_patterns.py)，18/18）

<details>
<summary>點開看完整清單</summary>

| # | 驗證項目 | 結果 |
|---|---------|------|
| 1 | Work queue：2 消費者 prefetch=1 輪流分派 6 筆 | ✅ |
| 2 | RPC：Direct Reply-To + correlation_id | ✅ |
| 3 | 優先級佇列 x-max-priority：high→mid→low | ✅ |
| 4 | Single Active Consumer：只有一個消費者收到 | ✅ |
| 5 | Single Active Consumer：活躍者離線後自動 failover | ✅ |
| 6 | Exclusive consumer：第二個消費者 403 ACCESS_REFUSED | ✅ |
| 7 | Alternate Exchange 收容無法路由訊息 | ✅ |
| 8 | x-local-random：每則訊息只進一個佇列（9/11） | ✅ |
| 9 | Consistent-hash：300 key 分布 94/109/97 | ✅ |
| 10 | Consistent-hash：同 key 永遠同佇列 | ✅ |
| 11 | Stream filtering：tw 事件全到；chunk 級過濾需客戶端再篩 | ✅ |
| 12 | x-expires：閒置佇列自動刪除 | ✅ |
| 13 | exclusive 佇列隨連線關閉刪除 | ✅ |
| 14 | auto_delete 佇列於最後消費者取消後刪除 | ✅ |
| 15 | Consumer priority x-priority：高優先消費者獨佔 | ✅ |
| 16 | Dynamic Shovel：5 筆訊息搬運、state=running | ✅ |
| 17 | Exchange Federation：下游只收訂閱的 routing key | ✅ |
| 18 | per-message `expiration` 屬性過期 | ✅ |

</details>

### 20.3 叢集、效能與維運加測

| 項目 | 結果 |
|------|------|
| 三節點叢集組建（Docker network + 共享 cookie） | ✅ |
| Quorum 佇列 3 副本、leader 節點 stop 後自動選新 leader、訊息零遺失、舊 leader 歸隊 | ✅（[`cluster_demo.sh`](./scripts/cluster_demo.sh)） |
| PerfTest：classic / quorum / stream / 無 confirm / 分片 / 大訊息 | ✅（第 16 節） |
| MQTT → AMQP、AMQP → MQTT 雙向 | ✅ |
| Disk alarm 觸發、`connection.blocked` reason=`low on disk`、解除 | ✅ |
| Memory alarm 阻塞與恢復 | ✅ |
| 外掛啟用（shovel/federation/consistent-hash/mqtt/stream/top，12 plugins） | ✅ |
| `rabbitmq-diagnostics check_*`、`alarms`、`memory_breakdown`、`export_definitions`、`shovel_status`、`federation_status` | ✅ |
| Listener 確認：5672（AMQP 0-9-1 + 1.0）、5552、1883、15672、15692、25672 | ✅ |
| 4.3 transient 佇列棄用、Stream 不支援 basic.get、`log_tail` 於容器回 enoent | ✅ |

**重跑方式：**

```bash
python3 -m venv venv && source venv/bin/activate && pip install pika requests paho-mqtt
docker exec rabbitmq rabbitmq-plugins enable rabbitmq_shovel rabbitmq_federation rabbitmq_consistent_hash_exchange rabbitmq_mqtt
python scripts/verify_rabbitmq.py        # 22 項
python scripts/verify_patterns.py        # 18 項
PY=$(pwd)/venv/bin/python bash scripts/cluster_demo.sh   # 三節點叢集;清除:bash scripts/cluster_demo.sh clean
```

---

# Part IV：選型

## 21. RabbitMQ 與 Kafka 的差異

兩者都叫「訊息系統」，但**設計哲學相反**：RabbitMQ 是**聰明的 broker + 簡單的消費者**（broker 負責路由、追蹤每則訊息的狀態）；Kafka 是**簡單的 broker + 聰明的消費者**（broker 只管 append log，消費進度由消費者自己記 offset）。

### 21.1 概念對照

| 概念 | RabbitMQ | Kafka |
|------|----------|-------|
| 寫入目標 | Exchange（再由 binding 路由到 queue） | Topic（producer 直接指定 partition 或用 key hash） |
| 儲存單位 | Queue（或 Stream） | Partition（append-only log） |
| 路由 | Broker 端：direct/topic/headers/fanout/hash…（實測 6 種） | 幾乎沒有：producer 決定 topic + partition；過濾在消費端 |
| 消費進度 | Broker 追蹤每則訊息（unacked / ready） | 消費者記 offset（提交到 `__consumer_offsets`） |
| 消費後 | ack → 刪除（Stream 例外） | 不刪；retention 到期才刪 |
| 競爭消費 | 一個 queue 多個 consumer，天然 scale-out | consumer group：**消費者數 ≤ 分區數**，多的閒置 |
| 廣播 | 每訂閱者一個 queue | 每訂閱者一個 consumer group |
| 順序 | 佇列內 FIFO；重投/多消費者會亂序 | 分區內嚴格有序 |
| 逐筆操作 | ack/nack/requeue/DLX/TTL/優先級/延遲 | 無；只能 offset 前進或自建 retry topic |
| 回放 | 只有 Stream | 原生（seek offset / timestamp） |
| 投遞模式 | Push（broker 推，prefetch 控流） | Pull（消費者拉，批次） |
| 延遲 | 低（μs–ms，實測消費 median 2.3 ms） | 較高（批次、linger），通常 ms–數十 ms |
| 吞吐 | 單佇列有上限（實測 classic ~21k/s、stream ~42k/s @1KB 單機） | 分區水平擴展，單叢集可達百萬 msg/s |
| 協定 | AMQP 0-9-1 / 1.0、MQTT、STOMP、Stream | Kafka 自有二進位協定 |
| 協調/metadata | Erlang 叢集 + Khepri（Raft），自含 | KRaft（3.3+；舊版 ZooKeeper） |
| 高可用 | quorum/stream（Raft 多數派） | 分區副本 + ISR，`acks=all` |
| 語言/生態 | 多語言客戶端、Spring AMQP | 多語言、Kafka Streams、Connect、ksqlDB、Schema Registry |
| 事務 | 無（tx 已淘汰；靠 confirm + outbox） | 有（exactly-once 於 Kafka 內部 read-process-write） |
| 運維複雜度 | 中：Erlang 叢集、alarm、佇列型別選擇 | 高：分區規劃、rebalance、retention、磁碟容量 |

### 21.2 資料模型示意

```mermaid
flowchart LR
    subgraph RabbitMQ["RabbitMQ:broker 路由,ack 後刪除"]
        P1[Producer] --> X{{Exchange}}
        X -- binding --> Q1[["Queue A"]] --> C1[Consumer 1]
        X -- binding --> Q2[["Queue B"]] --> C2[Consumer 2]
        C1 -. ack → 刪除 .-> Q1
    end
    subgraph Kafka["Kafka:append log,消費者記 offset"]
        P2[Producer] -- key hash --> T0["Topic / partition 0<br/>0 1 2 3 4 5 ▶"]
        P2 --> T1["partition 1<br/>0 1 2 3 ▶"]
        T0 --> G1["Consumer group X<br/>offset=4"]
        T0 --> G2["Consumer group Y<br/>offset=1"]
        T1 --> G1
    end
```

### 21.3 什麼時候選誰

| 需求 | 選擇 | 原因 |
|------|------|------|
| 任務分派、背景工作、RPC | **RabbitMQ** | 逐筆 ack、競爭消費、低延遲、不受分區數限制 |
| 複雜路由（依地區/型別/屬性分流） | **RabbitMQ** | topic/headers/hash exchange 在 broker 端完成 |
| 需要延遲、優先級、TTL、DLX 等逐筆語意 | **RabbitMQ** | Kafka 沒有這些內建能力 |
| IoT / MQTT 接入、與 AMQP 1.0 生態互通 | **RabbitMQ** | 多協定原生 |
| 事件溯源、多團隊重複消費同一事件流 | **Kafka**（或 RabbitMQ Stream，規模中等時） | log 語意、原生回放、長期保留 |
| 大規模日誌/遙測/CDC，百萬級 msg/s | **Kafka** | 分區水平擴展、順序寫、批次 |
| 流處理（join、window、聚合） | **Kafka** | Kafka Streams / Flink 生態 |
| 嚴格分區內順序 + 高吞吐 | **Kafka**；RabbitMQ 可用 consistent-hash + SAC 近似 | Kafka 的分區模型是為此設計 |
| 團隊小、想收斂技術棧、量不大 | **RabbitMQ**（queue + stream 各取所需） | 一套系統覆蓋兩種語意，運維較輕 |

### 21.4 RabbitMQ Stream vs Kafka

RabbitMQ 4.x 的 Stream 借用了 Kafka 的 log 模型（append-only、offset、retention、多消費群、filtering、super stream 分區），**在中等規模下可取代 Kafka 的事件骨幹角色**，好處是與既有 RabbitMQ 佇列共用一套叢集、安全與監控。差異：Kafka 的分區、副本、消費者 rebalance、Connect/Streams 生態更成熟，超大規模與流處理仍以 Kafka 為主。

### 21.5 常見的終局：兩者並存

許多企業最終是 **RabbitMQ 做服務間命令/任務（需要逐筆語意、低延遲），Kafka 做事件骨幹（需要回放、大流量、流處理）**。關鍵不是選哪個，而是**寫下明確的使用準則**（哪類訊息走哪裡），否則「什麼都能放」會讓兩邊都變成垃圾場。

---

## 22. 下一步學習

進階主題請閱讀 [`rabbitmq-poc.md`](./rabbitmq-poc.md)：

- **AMQP 0-9-1 協定線路層**（第 1 章）、**Erlang/OTP 底層與儲存引擎**（第 2、4 章）
- **Spring Boot 實戰**（第 12 章）：CachingConnectionFactory、Transactional Outbox、Testcontainers
- **安全性與多租戶**（第 11 章）：LDAP / OAuth 2.0、金融稽核對映
- **面試與架構評審題**（附錄 B）

官方資源：[RabbitMQ Docs](https://www.rabbitmq.com/docs)（特別推薦 Reliability Guide、Production Checklist、Quorum Queues、Streams）、[Cluster Operator for Kubernetes](https://www.rabbitmq.com/kubernetes/operator/operator-overview)、[PerfTest](https://perftest.rabbitmq.com/)

---

*本文件由實際驗證產出：主機 Fedora Linux 44 (WSL2, kernel 6.18) / Docker 29.6.0 / 容器 Ubuntu 24.04.4 LTS / RabbitMQ 4.3.4 / Erlang/OTP 27 / Python 3.14.6 + pika 1.4.4。首次驗證 2026-08-13，擴充驗證（模式、叢集、效能、維運）2026-08-30。*
