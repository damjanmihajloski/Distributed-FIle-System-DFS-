
# Distributed File System (DFS) 

## 1. Project Overview

This project implements a simplified **Distributed File System (DFS)** inspired by systems like Google File System (GFS) and Hadoop Distributed File System (HDFS).

The system enables storing and retrieving files across multiple nodes by:

- Splitting files into smaller pieces (**chunks**)
- Distributing these chunks across multiple machines (**DataNodes**)

A central server (**Master**) manages metadata and coordinates communication between clients and storage nodes.

### Features

- File upload
- Chunk-based data distribution
- Distributed storage across multiple nodes
- File download and reconstruction

---

## 2. System Architecture

The system consists of three main components:

### 2.1 Master (Metadata Server)

The **Master server** is responsible for managing metadata and coordinating the system.

**Responsibilities:**

- Maintains mapping: `file → chunks → datanodes`
- Handles upload and download requests
- Assigns DataNodes using a **round-robin strategy**
- Stores metadata in a JSON file

**Note:**
The Master does **not** store actual file data—only metadata.

---

### 2.2 DataNodes

**DataNodes** are responsible for storing the actual file data.

**Responsibilities:**

- Receive chunks from the client (`STORE_CHUNK`)
- Store chunks locally as binary files
- Serve chunks on request (`GET_CHUNK`)

Each DataNode maintains its own storage directory.

---

### 2.3 Client

The **Client** interacts with the DFS system.

**Responsibilities:**

- Splits files into chunks
- Sends upload requests to the Master
- Sends chunks to assigned DataNodes
- Requests file downloads from the Master
- Retrieves chunks from DataNodes
- Reconstructs the original file

---

## 3. Communication Model

Communication is implemented using **TCP sockets** and **JSON messages**.

### Upload Flow

1. Client → Master (`UPLOAD_REQUEST`)
2. Master → Client (chunk distribution plan)
3. Client → DataNodes (`STORE_CHUNK`)
4. DataNodes → Client (confirmation)

### Download Flow

1. Client → Master (`DOWNLOAD_REQUEST`)
2. Master → Client (metadata + chunk locations)
3. Client → DataNodes (`GET_CHUNK`)
4. DataNodes → Client (chunk data)
5. Client merges chunks into the final file

---

## 4. Implementation Details

### 4.1 File Chunking

Files are split into fixed-size chunks (e.g., **1024 bytes**).

Each chunk is treated as an independent unit.

---

### 4.2 Metadata Management

Metadata is stored in a **JSON file**, including:

- File name
- Chunk identifiers
- DataNode locations

This enables efficient tracking and retrieval of distributed data.

---

### 4.3 Load Balancing

Chunks are distributed across DataNodes using a **round-robin strategy**, ensuring balanced storage usage.

---

### 4.4 Chunk Storage

Each chunk is stored as a binary file in the assigned DataNode directory.

**Example:**

```
example.txt_chunk_0.bin
```

---

### 4.5 Data Transfer

Since communication uses JSON, binary data is encoded using **Base64**:

- **Upload:** bytes → Base64
- **Download:** Base64 → bytes

---

### 4.6 File Reconstruction

The Client reconstructs the original file by merging all retrieved chunks:

```
merge_chunks(chunks, output_path)
```

---

### 4.7 Data Integrity Validation

To ensure correctness, the system verifies:

```
original_file == downloaded_file
```

This guarantees that the reconstructed file matches the original.

---
