# Distributed File Storage System

A prototype distributed file store written in TypeScript and Node.js. A master server splits each uploaded file into chunks, stores two copies of every chunk on different storage nodes, and puts the file back together on download. It keeps working when a node goes down: reads fall back to the other copy, and a repair step copies chunks again to get back to two copies.

The project is modeled on the master/chunk-server design used by Google's GFS and Hadoop's HDFS, scaled down to run on one machine.

for this project, these were the few articles that i found useful:
https://pages.cs.wisc.edu/~remzi/Classes/739/Web/Papers/gfs.pdf
https://dropbox.tech/infrastructure/streaming-file-synchronization
https://reintech.io/blog/building-a-distributed-file-storage-system-in-go
https://www.systemdesignhandbook.com/blog/distributed-file-storage/

## Features

- **Chunking**: uploaded files are split into 1 MB chunks, and the file is streamed to disk so it never has to fit in memory.
- **Replication**: every chunk is stored on 2 of the 3 storage nodes.
- **Integrity checks**: each chunk gets a SHA-256 hash when it is stored. On download the hash is checked again, so a corrupted chunk is rejected.
- **Read failover**: if a node is down or returns a bad chunk, the master fetches the other copy from the next node.
- **Health checks**: the master pings every node with a 2-second timeout and reports which ones are up.
- **Repair**: the master finds chunks that have lost a copy because a node died and copies them from a surviving node to a healthy one.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|upload / download| M[Master server :3000<br/>chunking, placement,<br/>metadata.json]
    M -->|chunks| N0[Storage node 1 :9000<br/>./storage1]
    M -->|chunks| N1[Storage node 2 :9001<br/>./storage2]
    M -->|chunks| N2[Storage node 3 :9002<br/>./storage3]
```

- **Master** ([src/index.ts](src/index.ts)) is the only part that knows what a file is. It splits files into chunks, chooses which nodes store each chunk, records that in `metadata.json`, and handles downloads, health checks and repair.
- **Storage nodes** ([src/storage-node.ts](src/storage-node.ts), [src/storage-node2.ts](src/storage-node2.ts), [src/storage-node3.ts](src/storage-node3.ts)) know nothing about files. They store and return named blobs of bytes.

### Upload flow

1. The client streams the file to `POST /upload`. The master writes it to a temporary file.
2. The master reads the temporary file in 1 MB ranges and computes a SHA-256 hash for each chunk.
3. Chunk `i` is sent to nodes `i mod 3` and `(i + 1) mod 3`, so the two copies always land on different nodes.
4. The master writes each chunk's hash, size and node locations to `metadata.json`:

```json
{
  "id": "46147806bd179ff2a4a06e7fa0c16994c1561aa5819dbb0404064a893873a0b1",
  "path": "src/chunk_0.txt",
  "chunks": {
    "index": "0",
    "filename": "chunk_0.txt",
    "nodes": ["http://localhost:9000", "http://localhost:9001"]
  },
  "size": 1048576
}
```

### Download flow

1. The master reads `metadata.json` and sorts the chunks by index.
2. For each chunk, it tries the nodes in its list one at a time and checks the SHA-256 hash of what it gets back.
3. Each verified chunk is streamed straight into the response, so the client receives the rebuilt file without the master holding it all in memory.

### Repair flow

1. The master checks which nodes are up.
2. Any chunk with fewer than 2 copies on live nodes is copied from a node that still has it to a live node that doesn't.
3. `metadata.json` is updated with the new locations.

## API

### Master: `http://localhost:3000`

| Method | Path | What it does |
|---|---|---|
| `POST` | `/upload` | Upload a file as the raw request body. It is chunked, copied to two nodes and recorded. |
| `GET` | `/download` | Rebuild the stored file from its chunks and return it. |
| `GET` | `/health` | List which storage nodes are up. |
| `POST` | `/repair` | Copy chunks again so every chunk has 2 copies on live nodes. |

### Storage node: `http://localhost:9000`, `:9001`, `:9002`

| Method | Path | What it does |
|---|---|---|
| `POST` | `/upload` | Store the request body under the name in the `x-file-name` header. |
| `GET` | `/download/:name` | Return a stored chunk. |
| `GET` | `/health` | Return `{ "status": "OK" }`. |

## Getting started

**Requirements:** Node.js 18 or later.

```bash
npm install
```

Start each server in its own terminal:

```bash
npx tsx src/storage-node.ts     # node 1 on :9000
npx tsx src/storage-node2.ts    # node 2 on :9001
npx tsx src/storage-node3.ts    # node 3 on :9002
npx tsx src/index.ts            # master on :3000
```

> On Windows PowerShell, use `curl.exe` instead of `curl` in the commands below.

Upload a file:

```bash
curl -X POST --data-binary @path/to/file http://localhost:3000/upload
```

Download it again:

```bash
curl -o rebuilt.txt http://localhost:3000/download
```

## Demo: surviving a node failure

1. Start all four servers and upload a file of a few MB, so it is split into several chunks.
2. Stop storage node 2 with **Ctrl+C**.
3. Check the cluster:
   ```bash
   curl http://localhost:3000/health
   ```
   It reports 2 of 3 nodes alive.
4. Download the file. The master logs a failed fetch from node 2 for some chunks, gets them from the other copy, and the download still completes.
5. Repair the cluster:
   ```bash
   curl -X POST http://localhost:3000/repair
   ```
   Chunks that had a copy on node 2 are copied to the remaining node, and `metadata.json` shows 2 live locations for every chunk again.

## Design decisions

- **Why 2 copies?** With 3 nodes, 2 copies survive any single node failure, and storage use stays at 2× the file size. A third copy would survive two failures at once, but on a 3-node cluster every node would then hold every chunk.
- **Why hash every chunk?** A node can return the wrong bytes without failing outright, for example because of a damaged disk or a partial write. The hash lets the master detect that and use the other copy instead of returning corrupted data.
- **Why stream files?** Uploads are piped to disk and downloads are streamed chunk by chunk, so memory use stays roughly the same whatever the file size.
- **Why keep storage nodes simple?** All placement and file knowledge lives in the master, so nodes can be added or replaced without them having to coordinate with each other. GFS uses the same split.

## Known limitations(Currently WIP)

- **The master is a single point of failure.** `metadata.json` lives only on the master's disk. If it is lost, the chunks on the nodes can no longer be put back together.
- **Repair is manual.** Nothing runs health checks on a schedule or starts repair automatically. If repair fails partway through, the chunks it already fixed are not recorded in `metadata.json`.
- **Single machine.** All nodes run on `localhost`, so real network problems such as delays and partitions are not tested.
- **Housekeeping.** Temporary upload files are not deleted, there is no delete operation, and ports and paths are hardcoded. Reason being that it's in Local

## Roadmap

- [ ] Give each file an ID, and use per-file chunk names and metadata, to support multiple files
- [ ] Choose replica nodes from the live nodes when uploading
- [ ] Run health checks on a schedule and repair automatically
- [ ] Replace the three node files with one configurable file (port and storage path from `.env`)
- [ ] Add a delete operation and clean up temporary files
- [ ] Add integration tests for upload, download and failover
- [ ] Run the cluster with Docker Compose to get closer to real multi-machine conditions

## Tech stack

TypeScript · Node.js · Express · Node streams · SHA-256 (`node:crypto`)
