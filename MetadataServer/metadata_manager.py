import json
import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
METADATA_DR = os.path.join(BASE_DIR, "metadata")

DATANODES_METADATA_PATH = os.path.join(METADATA_DR, "datanodes_metadata.json")
FILES_METADATA_PATH = os.path.join(METADATA_DR,"files_metadata.json")

## Read json file and retuns it as python dict
def load_json(path):
    if not os.path.exists(path):
        return {}
    
    with open(path, "r", encoding="utf-8") as f:
        content = f.read().strip()
        if not content:
            return {}
        else:
            return json.loads(content)
        
def save_json(path, data):
    
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data,f,indent = 4)

## Reads metadata for each node. this metadata has fixed abspath -> DATANODES_METADATA_PATH
def load_datanodes_metadata():
    return load_json(DATANODES_METADATA_PATH)


## Reads metadata json for the files 
def load_files_metadata():
    return load_json(FILES_METADATA_PATH)

## Saves new metadata to file metadata json 
def save_files_metadata(files_metadata):
    save_json(FILES_METADATA_PATH, files_metadata)

## This function loads the json files metadata for the datanodes and returns a dictionary
def get_active_datanodes(datanodes_metadata):

    active_nodes = []

    for node_id, node_info in datanodes_metadata.items():
        if node_info.get("status") == "alive":
            active_nodes.append({
                "id" : node_id,
                "host" : node_info.get("host"),
                "port" : node_info.get("port")
            })
    return active_nodes


def add_file_metadata(files_metadata, file_name, chunk_assignments):
    files_metadata[file_name] = {
        "num_chunks" : len(chunk_assignments),
        "chunks" : chunk_assignments
    }
    return files_metadata