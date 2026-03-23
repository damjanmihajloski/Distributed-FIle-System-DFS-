import socket
import os
import json
import base64

HOST = "127.0.0.1"
PORT = 5000

def send_message():
    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client.connect((HOST, PORT))

    client.sendall(b"UPLOAD_REQUEST")
    response = client.recv(4096)

    print("Respones", response.decode())
    client.close()

def send_chunk_to_datanode(chunk_id, chunk_data, host, port):
    chunk_data_base64 = base64.b16encode(chunk_data).decode("utf-8")

    request = {
        "type" : "STORE_CHUNK",
        "chunk_id" : chunk_id,
        "chunk_data" : chunk_data_base64
    }

    request_bytes = json.dumps(request).encode("utf-8")

    try:
        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client.connect((host,port))
        client.sendall(request_bytes)

        response_bytes = client.recv(4096)
        response = json.loads(response_bytes.decode("utf-8"))

        client.close()
        return response
    
    except Exception as e:
        return {
            "status" : "ERROR",
            "message" : str(e)
        }

def split_file_into_chunks(file_path, chunk_size = 20):
    chunks = []

    with open(file_path, "rb") as f:
        while True:
            data = f.read(chunk_size)
            if not data:
                break
            chunks.append(data)
        
    return chunks

def upload_to_master(file_path):

    file_name = os.path.basename(file_path) # Extract file name

    chunks = split_file_into_chunks(file_path) ## split file into chunks
    num_chunks = len(chunks)

    print(f"[CLIENT] file split into {num_chunks} chunks")

    request = {
        "type" : "UPLOAD_REQUEST",
        "file_name" : file_name,
        "num_chunks" : num_chunks
    }

    # Convert JSON to bytes
    request_bytes = json.dumps(request).encode("utf-8")

    try:
        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client.connect((HOST, PORT))

        # Send request
        client.sendall(request_bytes)

        response_bytes = client.recv(4096)
        response = json.loads(response_bytes.decode("utf-8"))

        print("[CLIENT] Respones  from Master:", response)

        client.close()

        return chunks, response
    
    except Exception as e:
        print("[CLIENT ERROR]",e)
        return None, None


def upload_file(file_path):
    chunks, response = upload_to_master(file_path)

    if response is None:
        print("[CLIENT No response from Master")
        return
    
    if response.get("status") != "OK":
        print("[CLIENT] Upload request failed", response)
        return

    chunk_plan = response.get("chunks", [])

    if len(chunks) != len(chunk_plan):
        print("[CLIENT] Number of chunks does not match upload plan,")
        return
    
    upload_results = []

    for i, chunk_info, in enumerate(chunk_plan):
        chunk_id = chunk_info["chunk_id"]
        host = chunk_info["host"]
        port = chunk_info["port"]

        print(f"[CLIENT] Sending {chunk_id} to {host}:{port}")

        result = send_chunk_to_datanode(chunk_id,chunks[i], host, port)
        print(f"[CLIENT] Result for {chunk_id}:{result}")

        upload_results.append(result)

    all_success = all(
    result is not None and result.get("status") == "OK"
    for result in upload_results
)
    if all_success:
        print("[CLINET] FIle upload completed successfuly")
    else:
        print("[CLIENT] File upload completed with errors")



def request_download_from_master(file_name):
    request = {
        "type" : "DOWNLOAD REQUEST",
        "file_name" : file_name
    }

    request_bytes = json.dumps(request).encode("utf-8")

    try:

        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client.connect((HOST,PORT))
        client.sendall(request_bytes)

        request_bytes = client.recv(4096)
        response = json.loads(request_bytes.decode("utf-8"))

        client.close()
        return response
    
    except Exception as e:
        return {
            "status" : "ERROR",
            "message" : str(e)
        }
    
def get_chunk_from_datanode(chunk_id, host, port):
    request = {
        "type": "GET_CHUNK",
        "chunk_id": chunk_id
    }

    request_bytes = json.dumps(request).encode("utf-8")

    try:
        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client.connect((host, port))
        client.sendall(request_bytes)

        response_bytes = client.recv(65536)
        response = json.loads(response_bytes.decode("utf-8"))

        client.close()

        if response.get("status") != "OK":
            return None

        chunk_data_base64 = response["chunk_data"]
        chunk_bytes = base64.b64decode(chunk_data_base64.encode("utf-8"))

        return chunk_bytes

    except Exception as e:
        print("[CLIENT ERROR - GET CHUNK]", e)
        return None

def merge_chunks(chunks, output_path):
    with open(output_path, "wb") as f:
        for chunk in chunks:
            f.write(chunk)
    
def download_file(file_name):
    response = request_download_from_master(file_name)

    if response is None:
        print("[CLIENT] No response from Master")
        return

    if response.get("status") != "OK":
        print("[CLIENT] Download request failed:", response)
        return

    chunk_plan = response["chunks"]

    downloaded_chunks = []

    for chunk_info in chunk_plan:
        chunk_id = chunk_info["chunk_id"]
        host = chunk_info["host"]
        port = chunk_info["port"]

        print(f"[CLIENT] Fetching {chunk_id} from {host}:{port}")

        chunk_data = get_chunk_from_datanode(chunk_id, host, port)

        if chunk_data is None:
            print(f"[CLIENT] Failed to download {chunk_id}")
            return

        downloaded_chunks.append(chunk_data)

    output_path = f"output_files/{file_name}"

    os.makedirs("output_files", exist_ok=True)

    merge_chunks(downloaded_chunks, output_path)

    print(f"[CLIENT] File downloaded successfully → {output_path}")

if __name__ == "__main__":
    
    # upload_file("../input_files/example.txt")

    # response = request_download_from_master("example.txt")

    # print(response)

    download_file("example.txt")
    