# Distributed File System (DFS)

## 1. Project Overview

This project implements a simplified **Distributed File System (DFS)** inspired by large-scale systems such as **Google File System (GFS)** and  **Hadoop Distributed File System (HDFS)** .

The system enables reliable storage and retrieval of files across multiple nodes by:

* Splitting files into smaller pieces ( **chunks** )
* Distributing chunks across multiple machines ( **DataNodes** )
* Replicating data for fault tolerance
* Monitoring node health using heartbeats

A central server ( **Master / Metadata Server** ) manages metadata and coordinates communication between clients and storage nodes.

---

## 2. Key Features

### Core Functionality

* File upload
* File download and reconstruction
* Chunk-based data distribution
* Distributed storage across multiple nodes

### Advanced Features (Version 2)

* **Replication (2x)** for fault tolerance
* **Heartbeat mechanism** for node monitoring
* **Automatic failure detection**
* **Fallback download (replica-based)**
* **Delete functionality (file + chunks)**
* **Dynamic active node selection**

---

## 3. System Architecture

The system consists of three main components:


```mermaid
flowchart TD

    C[Client]
    M[Metadata Server<br/>Master]

    DN1[DataNode 1<br/>Local Chunk Storage]
    DN2[DataNode 2<br/>Local Chunk Storage]

    META[(files_metadata.json)]
    HB[(In-memory<br/>Heartbeat State)]

    C -->|UPLOAD_REQUEST<br/>DOWNLOAD_REQUEST<br/>DELETE_REQUEST| M
    M -->|Chunk plan<br/>Replica locations<br/>Delete plan| C

    C -->|STORE_CHUNK<br/>GET_CHUNK<br/>DELETE_CHUNK| DN1
    C -->|STORE_CHUNK<br/>GET_CHUNK<br/>DELETE_CHUNK| DN2

    DN1 -->|HEARTBEAT| M
    DN2 -->|HEARTBEAT| M

    M --> META
    M --> HB

    DN1 -.->|Replica copy| DN2
    DN2 -.->|Replica copy| DN1
```

---

### 3.1 Master (Metadata Server)

The **Master server** is responsible for managing metadata and coordinating the system.

#### Responsibilities:

* Maintains mapping:
  ```
  file → chunks → replicas (DataNodes)
  ```
* Handles:
  * `UPLOAD_REQUEST`
  * `DOWNLOAD_REQUEST`
  * `DELETE_REQUEST`
* Assigns DataNodes using **round-robin strategy**
* Tracks active nodes using **heartbeat timestamps**
* Stores metadata in:
  ```
  files_metadata.json
  ```

#### Important:

The Master **does NOT store actual file data** — only metadata.

---

### 3.2 DataNodes

**DataNodes** store the actual file data.

#### Responsibilities:

* Store chunks (`STORE_CHUNK`)
* Serve chunks (`GET_CHUNK`)
* Delete chunks (`DELETE_CHUNK`)
* Send heartbeat signals to Master

Each DataNode maintains its own local storage:

```
storage/node1/
storage/node2/
```

---

### 3.3 Client

The **Client** interacts with the DFS system.

#### Responsibilities:

* Splits files into chunks
* Sends requests to Master
* Transfers data directly to/from DataNodes
* Reconstructs files after download
* Handles replication logic during upload
* Implements fallback logic during download

---

## 4. Communication Model

Communication is implemented using **TCP sockets** and  **JSON messages** .

---

### 4.1 Upload Flow

1. Client → Master:
   ```
   UPLOAD_REQUEST
   ```
2. Master → Client:
   ```
   Chunk Plan (with replicas)
   ```
3. Client → DataNodes:
   ```
   STORE_CHUNK
   ```
4. DataNodes → Client:
   ```
   Confirmation
   ```

---

### 4.2 Download Flow

1. Client → Master:
   ```
   DOWNLOAD_REQUEST
   ```
2. Master → Client:
   ```
   Chunk locations (replicas)
   ```
3. Client → DataNodes:
   ```
   GET_CHUNK
   ```
4. DataNodes → Client:
   ```
   Chunk data
   ```
5. Client:
   ```
   Merge chunks → reconstruct file
   ```

---

### 4.3 Delete Flow

1. Client → Master:
   ```
   DELETE_REQUEST
   ```
2. Master → Client:
   ```
   List of chunks + replicas
   ```
3. Client → DataNodes:
   ```
   DELETE_CHUNK
   ```
4. Master:
   ```
   Removes file metadata
   ```

---

### 4.4 Heartbeat Flow

DataNodes periodically send:

```
HEARTBEAT → Master
```

Master tracks:

```
node_id → last_seen_timestamp
```

---

## 5. Fault Tolerance

### 5.1 Replication

Each chunk is stored on  **two DataNodes** :

```
chunk_0 → node1, node2
```

---

### 5.2 Failure Detection

A DataNode is considered **dead** if:

```
current_time - last_seen > HEARTBEAT_TIMEOUT
```

---

### 5.3 Fault-Tolerant Download

Client attempts to retrieve chunks from replicas:

```
Try node1 → if fail → try node2
```

---

## 6. Implementation Details

---

### 6.1 File Chunking

Files are split into fixed-size chunks:

```
chunk_size = 1024 bytes (or configurable)
```

---

### 6.2 Metadata Management

Stored in:

```
files_metadata.json
```

Includes:

* File name
* Number of chunks
* Chunk IDs
* Replica locations

---

### 6.3 Node Status Tracking

Stored in memory (runtime only):

```
datanodes_last_seen = {
    node1: timestamp,
    node2: timestamp
}
```

Node status is dynamically computed:

* alive
* dead

---

### 6.4 Load Balancing

Chunks are assigned using  **round-robin strategy** :

```
node1 → node2 → node1 → node2 ...
```

---

### 6.5 Data Encoding

Binary data is encoded using **Base64** for transmission:

* Upload: bytes → Base64
* Download: Base64 → bytes

---

### 6.6 Chunk Storage

Chunks are stored as binary files:

```
example.txt_chunk_0.bin
```

---

### 6.7 File Reconstruction

Client reconstructs the file using:

```
merge_chunks(chunks, output_path)
```

---

### 6.8 Data Integrity Validation

System verifies correctness by comparing:

```
original_file == downloaded_file
```

---

## 7. Project Structure (Example)

```
DFS/
│
├── Client/
│   └── client_main.py
│
├── DataNodes/
│   ├── datanode_main.py
│   └── storage/
│
├── MetadataServer/
│   ├── master_main.py
│   ├── metadata_manager.py
│   └── files_metadata.json
│
└── input_files/
```

---

## 8. Future Improvements

Possible extensions include:

* Automatic **re-replication** after node failure
* Checksum-based data integrity validation
* Dynamic replication factor
* Distributed metadata (removing single point of failure)
* Load-aware scheduling
* Parallel chunk transfer

---

## 9. Conclusion

This project demonstrates a functional distributed file system with:

* Data distribution
* Replication
* Fault tolerance
* Node monitoring
* Metadata-driven architecture

It provides a solid foundation for understanding real-world distributed storage systems like HDFS.
