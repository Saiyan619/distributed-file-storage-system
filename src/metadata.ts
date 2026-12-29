export interface ChunksType {
    index: string;
    filename: string;
    nodes: string[];
}

export interface MetadataType {
    id: string;
    path: string;
    chunks: ChunksType;
    size: number;
}

export let Metadata: MetadataType[] = []