import express, { Request, Response } from 'express';
import { readFile, writeFile, stat, readdir } from "node:fs/promises"
import path from 'node:path';
import fs from "node:fs"
import { randomUUID } from 'node:crypto';
import { pipeline } from 'node:stream/promises';
import { send } from 'node:process';
import { Metadata, MetadataType } from './metadata';

const app = express();
const PORT = 3000;

const nodes = [
  'http://localhost:9000', // Node 0
  'http://localhost:9001', // Node 1
  'http://localhost:9002', // Node 2
];
const sendPiece = async (nodeUrl: string, piecePath: string, pieceName: string) => {
    console.log(piecePath, pieceName);
  const data = await readFile(piecePath)   // from "node:fs/promises"
//   console.log(data)

  const response = await fetch(`${nodeUrl}/upload`, {
    method: "POST",
    headers: { "x-file-name": pieceName },
    body: data,
  })

  if (!response.ok) throw new Error(`${nodeUrl} refused ${pieceName}: ${response.status}`)
}

import crypto from 'node:crypto';

async function fetchChunkWithFallback(
  nodes: string[],
  filename: string,
  expectedHash?: string
): Promise<Buffer> {
  for (const nodeUrl of nodes) {
    try {
      const response = await fetch(`${nodeUrl}/download/${filename}`);
      if (!response.ok) {
        throw new Error(`Node ${nodeUrl} returned status ${response.status}`);
      }

      const arrayBuffer = await response.arrayBuffer();
      const buffer = Buffer.from(arrayBuffer);

      // Optional: Verify SHA-256 hash matches metadata to catch corrupted chunks
      if (expectedHash) {
        const actualHash = crypto.createHash('sha256').update(buffer).digest('hex');
        if (actualHash !== expectedHash) {
          throw new Error(`Hash mismatch on ${nodeUrl} for ${filename}`);
        }
      }

      return buffer; // Success! Return the chunk immediately
    } catch (err: any) {
      console.warn(`Failed fetching ${filename} from ${nodeUrl}: ${err.message}. Trying backup node...`);
    }
  }

  // Only reached if ALL nodes holding this chunk failed
  throw new Error(`All nodes failed for ${filename}`);
}



const recieveFileAndChunks = async(req:Request, res:Response) => {
    try {
        let receivedData = req;
        // if (!receivedData) {
        //     return res.status(400).send('No data received');
        // }
        console.log("Received data:", receivedData);
        fs.mkdirSync("uploads", { recursive: true })
        const tempath = path.join("uploads", randomUUID());
        await pipeline(receivedData, fs.createWriteStream(tempath));
        
        const fileStats = await stat(tempath);
        let filesize = fileStats.size;
        console.log("File size:", filesize)
        // const chunkSize = 2;
        const chunkSize = 1024 * 1024;
        let chunk = 0;
        const chunks = Math.ceil(filesize / chunkSize);
        while (chunk < chunks) {
                const start = chunk * chunkSize;
                console.log("Start:", start)
                // Found out this method was ok for reading small files but not for large files.
                //  It will throw an error if the file is too large to fit in memory.
                // console.log("Chunk:", buffer.subarray(start, start + chunkSize))
                // const chunkSave = buffer.subarray(start, start + chunkSize)
                // await writeFile(`src/chunk_${chunk}.txt`, chunkSave);
        
                // Using streams to read and write chunks of the file to avoid memory issues with large files.
                const readStream = fs.createReadStream(tempath, {start, end: start + chunkSize - 1});
                await writeFile(`src/chunk_${chunk}.txt`, readStream);
                console.log("Chunk saved:", chunk)
                let chunkMetadata = await stat(`src/chunk_${chunk}.txt`);
        
                let data = await readFile(`src/chunk_${chunk}.txt`);
                let hash = require('crypto').createHash('sha256').update(data).digest('hex');
                console.log("Chunk hash:", hash);
                console.log("Chunk size:", chunkMetadata.size);
                Metadata.push({id: hash, path: `src/chunk_${chunk}.txt`, chunks: {index: chunk.toString(), filename: `chunk_${chunk}.txt`, nodes: []}, size: chunkMetadata.size});
                
                console.log("Metadata:", Metadata)
                chunk++;
            }

            // Loop directly over Metadata (each item `m` IS one chunk!)
for (let i = 0; i < Metadata.length; i++) {
  const m = Metadata[i];

  const nodeA = nodes[i % nodes.length];
  const nodeB = nodes[(i + 1) % nodes.length];
  const backupNode = nodes[(i + 2) % nodes.length];
  console.log(`Sending chunk ${m.chunks.index} to nodes: ${nodeA}, ${nodeB}`);
  // Send m.path (e.g., "src/chunk_0.txt") with filename m.chunks.filename (e.g., "chunk_0.txt")
  const results = await Promise.allSettled([
  sendPiece(nodeA, m.path, m.chunks.filename),
  sendPiece(nodeB, m.path, m.chunks.filename),
]);

const successfulNodes: string[] = [];
if (results[0].status === 'fulfilled') successfulNodes.push(nodeA);
if (results[1].status === 'fulfilled') successfulNodes.push(nodeB);


// If one primary failed, immediately fall back to the 3rd node during upload!
if (successfulNodes.length < 2) {
  try {
    await sendPiece(backupNode, m.path, m.chunks.filename);
    successfulNodes.push(backupNode);
  } catch {
    console.warn(`Backup node ${backupNode} also offline for ${m.chunks.filename}`);
  }
}
if (successfulNodes.length === 0) {
  throw new Error(`Upload failed: no storage nodes available for ${m.chunks.filename}`);
}

  // Record the successful nodes for this chunk in the metadata
  m.chunks.nodes = successfulNodes;
}

// Save the updated Metadata array to metadata.json on disk
await writeFile('metadata.json', JSON.stringify(Metadata, null, 2), 'utf-8');
console.log("Final Metadata:", JSON.stringify(Metadata, null, 2));

    return res.status(200).json({ message: 'Uploaded', chunks: Metadata.length })

    } catch (error) {
        console.error('Error receiving file:', error);
        res.status(500).send('Internal Server Error');
    }

}

const getData = async(req: Request, res: Response) => {
    try {

        const rawMetadata = await readFile('metadata.json', 'utf-8');
        const metadata = JSON.parse(rawMetadata);
        const sortedChunks = [...metadata].sort(
      (a, b) => Number(a.chunks.index) - Number(b.chunks.index)
    );

    res.setHeader('Content-Type', 'application/octet-stream');
    res.setHeader('Content-Disposition', 'attachment; filename="rebuilt.txt"');

    for (const item of sortedChunks) {
      const { filename, nodes } = item.chunks;
      const expectedHash = item.id; // Matches the SHA-256 hash you stored during upload

      const chunkBuffer = await fetchChunkWithFallback(nodes, filename, expectedHash);
      res.write(chunkBuffer);
    }
    res.end();
    // finding out that returning a response after writing to the response stream causes an error. So commenting out the below line.
    // will find another way to send a response after writing to the response stream.
    // return res.status(200).json({ message: 'Download complete' });
    } catch (err: any) {
    console.error('Download failed:', err.message);
    if (!res.headersSent) {
      res.status(500).json({ error: err.message });
    } else {
      res.end();
    }
  }
}

const getHealthNodes = async(nodes:string[]): Promise<string[]> => {
    const aliveNodes:string[] = []
    
       await Promise.all(nodes.map(async (nodeUrl) => {
        try {
            
            const response = await fetch(`${nodeUrl}/health`, {
          signal: AbortSignal.timeout(2000),
        });
            if (response.ok) {
                aliveNodes.push(nodeUrl);
            }

            
        
    } catch (error) {
            console.error(`Error checking health of ${nodeUrl}:`, error);
            
        }}))
        return aliveNodes;
    }
    


const getHealth = async(req: Request, res: Response) => {
    try {
        const aliveNodes = await getHealthNodes(nodes);
        res.status(200).json({
      totalNodes: nodes.length,
      aliveCount: aliveNodes.length,
      aliveNodes,
    });
    } catch (error) {
         console.error('Error checking health:', error);
        res.status(500).send('Internal Server Error');
    }    

};

const repair = async(req: Request, res: Response) => {
    const aliveNodes = await getHealthNodes(nodes);
    if (aliveNodes.length < 2) {
      return res.status(503).json({
        error: 'Not enough alive nodes to maintain 2 replicas (need at least 2).',
      });
    }

    let data = await readFile('metadata.json', 'utf-8');
    let metadata:MetadataType[] = JSON.parse(data);

    let repairedCount = 0;
    // Perform repair logic here
    for(const item of metadata) {
        const {nodes: chunksNodes, filename} = item.chunks
        const survivingNodes = chunksNodes.filter(node => aliveNodes.includes(node));

        if (survivingNodes.length >= 2) {
        continue;
      }
      if (survivingNodes.length === 0) {
        throw new Error(`Data loss: ${filename} has 0 surviving copies!`);
      }
      
      const spareNode = aliveNodes.find(node => !survivingNodes.includes(node));
      if (!spareNode) {
        continue
      }

       const sourceNode = survivingNodes[0];
      console.log(`Repairing ${filename}: copying from ${sourceNode} -> ${spareNode}`);

      // 5. Fetch the chunk from the surviving node
      const downloadRes = await fetch(`${sourceNode}/download/${filename}`);
      if (!downloadRes.ok) {
        throw new Error(`Failed to read ${filename} from ${sourceNode}`);
      }
      const chunkBuffer = Buffer.from(await downloadRes.arrayBuffer());

      // 6. Upload the chunk to the spare node
      const uploadRes = await fetch(`${spareNode}/upload`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/octet-stream',
          'x-file-name': filename,
        },
        body: new Uint8Array(chunkBuffer),
      });

      if (!uploadRes.ok) {
        throw new Error(`Failed to write ${filename} to ${spareNode}`);
      }

      // 7. Update this chunk's nodes list in metadata
      item.chunks.nodes = [...survivingNodes, spareNode];
      repairedCount++;



    }
    await writeFile('metadata.json', JSON.stringify(metadata, null, 2), 'utf-8');

    res.status(200).json({
      message: 'Repair complete',
      repairedChunks: repairedCount,
      aliveNodes,
    });
} 

app.post("/upload", recieveFileAndChunks);
app.get("/download", getData);
app.get("/health", getHealth);
app.post("/repair", repair);

app.listen(PORT, () => {
    console.log(`Server is running on http://localhost:${PORT}`);
})