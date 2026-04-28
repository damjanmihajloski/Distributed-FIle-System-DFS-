import socket
import json
import time 


from metadata_manager import (
    load_datanodes_metadata,
    load_files_metadata,
    save_files_metadata,
    get_active_datanodes,
    add_file_metadata
)

HOST = "127.0.0.1"
PORT = 5000

# Hearhbeat functionality 
datanodes_last_seen = {}
HEARTBEAT_TIMEOUT = 10

def start_master():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind((HOST,PORT))
    server.listen()
    server.settimeout(30.0)

    print(f"Master server listening on {HOST}:{PORT}")
    while True:
        conn, addr = server.accept()
        print("Connected by", addr)
        try:
            # print("Zdravo")
            data = conn.recv(4096)
            request = json.loads(data.decode("utf-8"))
         #  print("Zdravo 2")

            print("REQUEST:", request)
            print("REQUEST TYPE:", request["type"])
            # print("FILE_NAME:", request["file_name"])
            # print("TYPE:", type(request["file_name"]))

            if request["type"] == "UPLOAD_REQUEST":
                file_name = request["file_name"]
                print(file_name)
                print(type(file_name))
                num_chunks = request["num_chunks"]
                response = upload_request(file_name, num_chunks)
    
            
            elif request["type"] == "DOWNLOAD_REQUEST":
                file_name = request["file_name"]
                response = download_request(file_name)

            elif request["type"] == "HEARTBEAT":
                node_id = request["node_id"]
                datanodes_last_seen[node_id] = time.time()

                print(f"[MASTER] HEARTBEAT RECEIVED FROM {node_id}")
                print("LAST SEEN:", datanodes_last_seen)

                response = {
                    "status" : "OK",
                    "message" : "Hearthbeat recieved"
                }
            elif request["type"] == "DELETE_REQUEST":
                file_name = request["file_name"]
                response = delete_request(file_name)

            else:
                response = {
                    "status" : "ERROR",
                    "message" : "Unknown request type"
                }

            # print("Recived:", data)

            # response = {
            #     "status" : "OK"
            # }

            response_bytes = json.dumps(response).encode("utf-8")
            conn.sendall(response_bytes)
        
        except Exception as e:
            error_response = {
                "status" : "ERROR",
                "message" : str(e)
            }
            conn.sendall(json.dumps(error_response).encode("utf-8"))

        except KeyboardInterrupt:
            print("Keyboard Interrupt")
            server.close()

        finally:
            conn.close()

def upload_request(file_name, num_chunks):
    
    # Load datanodes metadata
    # datanodes_metadata = load_datanodes_metadata()
    # active_datanodes = get_active_datanodes(datanodes_metadata)

    active_datanodes = get_active_datanodes_by_heartbeat()

    print("ACTIVE DATANODES:", active_datanodes)
    print("LAST SEEN:", datanodes_last_seen)

    if(len(active_datanodes) < 2 ):
        return{ 
            "status" : "ERROR",
            "message" : "At least 2 active datanodes are required for replication"
        }
    
    files_metadata = load_files_metadata()
    
    if file_name in files_metadata:
        return{
            "status" : "ERROR",
            "message" : f"File {file_name} already_exists"
        }
    
    print(files_metadata)

    # Round-Robin Implementation

    chunk_assignments = []

    for i in range(num_chunks):
        first_node = active_datanodes[i % len(active_datanodes)]
        second_node = active_datanodes[(i+1) % len(active_datanodes)]

        chunk_assignment = {
            "chunk_id" : f"{file_name}_chunk_{i}",
            "replicas" : [
                {
                    "node" : first_node["id"],
                    "host" : first_node["host"],
                    "port" : first_node["port"]
                },
                {
                    "node" : second_node["id"],
                    "host" : second_node["host"],
                    "port" : second_node["port"]
                }

            ]
        }

        chunk_assignments.append(chunk_assignment)

    # File metadata 

    files_metadata = add_file_metadata(files_metadata, file_name, chunk_assignments)
    save_files_metadata(files_metadata)

    return {
        "status" : "OK",
        "file_name" : file_name,
        "chunks" : chunk_assignments
    }

def download_request(file_name):
    print("download_request file_name =", file_name)
    print("download_request type =", type(file_name))
    files_metadata = load_files_metadata()

    print(files_metadata)
    if str(file_name) not in files_metadata:
        return {
            "status" : "ERROR",
            "message" : f"File {file_name} does not exist"
        }
    
    print("FILES METADATA =", files_metadata)
    print("FILES METADATA TYPE =", type(files_metadata))
    
    file_info = files_metadata[file_name]

    return {
        "status" : "OK",
        "file_name" : file_name,
        "num_chunks" : file_info["num_chunks"],
        "chunks" : file_info["chunks"]
    }


def get_active_datanodes_by_heartbeat():
    statuses = get_datanode_statuses()

    active_nodes = []

    for node_id, info in statuses.items():
        if info["status"] == "alive":
            active_nodes.append({
                "id": node_id,
                "host": info["host"],
                "port": info["port"]
            })

    print("NODE STATUSES:", statuses)
    print("ACTIVE NODES:", active_nodes)

    return active_nodes


def get_datanode_statuses():
    datanodes_metadata = load_datanodes_metadata()
    now = time.time()

    statuses = {}

    for node_id, node_info in datanodes_metadata.items():
        last_seen = datanodes_last_seen.get(node_id)

        if last_seen is None:
            status = "unknown"
        elif now - last_seen <= HEARTBEAT_TIMEOUT:
            status = "alive"
        else:
            status = "dead"

        statuses[node_id] = {
            "host": node_info["host"],
            "port": node_info["port"],
            "status": status,
            "last_seen": last_seen
        }

    return statuses

def delete_request(file_name):
    files_metadata = load_files_metadata()

    if file_name not in files_metadata:
        return {
            "status": "ERROR",
            "message": f"File {file_name} does not exist"
        }

    file_info = files_metadata[file_name]
    chunks = file_info["chunks"]

    del files_metadata[file_name]
    save_files_metadata(files_metadata)

    return {
        "status": "OK",
        "file_name": file_name,
        "chunks": chunks
    }

if __name__ == "__main__":
    start_master()