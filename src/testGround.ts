import { readFile, writeFile, stat, readdir } from "node:fs/promises"
// import fs from "node:fs/promises"
import fs from "node:fs"
import { finished } from "node:stream/promises"
import { Metadata } from "./metadata"



const createFile = async() => {
    await writeFile("src/hello.txt", "hello world")
}


// createFile()




// this file isnt available in the repo, so youll need to create it first before running this function
const file = "src/hello.txt"
const readAndChunkFiles = async() => {
    const fileStats = await stat(file);
    let filesize = fileStats.size;
    console.log("File size:", filesize)
    const chunkSize = 10000;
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
        const readStream = fs.createReadStream(file, {start, end: start + chunkSize - 1});
        await writeFile(`src/chunk_${chunk}.txt`, readStream);
        console.log("Chunk saved:", chunk)
        let chunkMetadata = await stat(`src/chunk_${chunk}.txt`);

        let data = await readFile(`src/chunk_${chunk}.txt`);
        let hash = require('crypto').createHash('sha256').update(data).digest('hex');
        console.log("Chunk hash:", hash);
        console.log("Chunk size:", chunkMetadata.size);
        // typeerror: to fix this, I need to change the Metadata type to include chunck property
        Metadata.push({id: hash, path: `src/chunk_${chunk}.txt`, size: chunkMetadata.size});
        
        console.log("Metadata:", Metadata)
        chunk++;
    }
    let paths = [];
        paths.push(...Metadata.map(m => m.path));
        let id = [];
        id.push(...Metadata.map(m => m.id));
        let size = [];
        size.push(...Metadata.map(m => m.size));
        const customer = {id: id, path: paths, size: size};
        const jsonString = JSON.stringify(customer)
        fs.writeFile('src/newFile.json', jsonString, err => {
            if (err) {
                console.log('Error writing file', err)
            } else {
                console.log('Successfully wrote file')
            }})
    return filesize;
}

// readAndChunkFiles();


const outputFile = "src/merged.txt"
// const extractNumber = (str: string) => {
//   // Remove everything except digits and parse as an integer
//   const num = str.replace(/\D/g, '');
//   return num ? parseInt(num, 10) : 0;
// };

const mergeFiles = async() => {
    const file = fs.readFileSync('src/newFile.json');
    let fileContent = JSON.parse(file.toString());
    // const chunkFiles = fileContent.path.filter((f: string) => f.startsWith("chunk_")).sort((a:string, b: string) =>
    //     {const numA = extractNumber(a);
    //         const numB = extractNumber(b);
    //         return numA - numB;})
    const chunkFiles = fileContent.path.map((f: string) => f);
            console.log("Chunk files:", chunkFiles)

    const writeStream =  fs.createWriteStream(outputFile);

    for (const chunkFile of chunkFiles) {
        const readStream = fs.createReadStream(chunkFile);

         readStream.pipe(writeStream, {end: false});
         await finished(readStream);

    }
    writeStream.end();
    console.log('Done! Merged into:', outputFile);
}


mergeFiles();

    