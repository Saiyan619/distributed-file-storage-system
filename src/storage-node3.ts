import express, { Request, Response } from 'express';
import fs from "node:fs"
import path from 'node:path';
// import { pipeline } from 'node:stream';
import { pipeline } from 'node:stream/promises';

const app = express();
const PORT = 9002;

// initialize the directory for storing chunks
const storage = './storage3';
// create a server function to save chunks of files to the storage directory and return metadata about the saved chunks
const saveStorageNode = async(req:Request, res: Response) => {
   try {
     // check if request is a POST request
    if (req.method !== 'POST') {
        return res.status(405).send('Method Not Allowed');
    }

    // implement the logic for handling file storage and retrieval:
    // create directory for storing chunks
    fs.mkdirSync(storage, { recursive: true });
    // get file metadata from the request - name
    let rawName = req.headers['x-file-name'] || 'uploaded-file';
    let BasedName = path.basename(rawName.toString());
    // save name and metadata to a database or in-memory data structure
    const destination = path.join(storage, BasedName);
    // write the chunk to the storage directory
    // comeback to try out why this method is a bad idea
    // await req.pipe(fs.createWriteStream(destination));
    await pipeline(req, fs.createWriteStream(destination));
    // return a response to the client indicating success or failure
    res.status(200).send(`File ${BasedName} saved successfully.`);
   } catch (error) {
    console.error('Error saving file:', error);
    res.status(500).send('Internal Server Error');
   }

}

const getStorageNode = async(req:Request, res: Response) => {
    try {
        if (req.method !== 'GET') {
        return res.status(405).send('Method Not Allowed');
    }

    const name = path.basename(String(req.params.name))   // same safety step as your upload
    const filePath = path.join(storage, name)
    const fileData = fs.readFileSync(filePath);
    const file = fileData;
    if (!file) {
        return res.status(404).send('File not found');
    }
    res.status(200).send(file);
    } catch (error) {
        console.error('Error getting file:', error);
        res.status(500).send('Internal Server Error');
    }
}

const healthCheck = async(req: Request, res: Response) => {
    try {
        res.status(200).json({ status: 'OK' });
    } catch (error) {
        console.error('Health check failed:', error);
        res.status(500).json({ status: 'Error' });
    }
}

app.post("/upload", saveStorageNode);
app.get("/download/:name", getStorageNode);
app.get("/health", healthCheck);

app.listen(PORT, () => {
    console.log(`Storage Node 3 is running on http://localhost:${PORT}`);
});