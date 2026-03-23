import socket
import os
import base64
import sys
import json

HOST = "127.0.0.1"
NODE_ID = sys.argv[1]
PORT = int(sys.argv[2])

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STORAGE_DIR = os.path.join(BASE_DIR,"storage", NODE_ID)

os.makedirs(STORAGE_DIR, exist_ok=True)

def store_chunks(chunk_id, chunk_data_base64, storage_dir):
    chunk_bytes =  base64.b16decode(chunk_data_base64.encode("utf-8"))

    file_path = os.path.join(storage_dir, f"{chunk_id}.bin")

    with open(file_path, "wb") as f:
        f.write(chunk_bytes)
    return file_path

def read_chunk(chunk_id, storage_dir):

    file_path = os.path.join(storage_dir,f"{chunk_id}.bin")

    if not os.path.exists(file_path):
        print("The chunk is not found")
        return None
    
    with open(file_path, "rb") as f:
        return f.read()


def start_datanode():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR,1)
    server.bind((HOST,PORT))
    server.listen()

    print(f"DataNode Listening on {HOST}:{PORT}")

    try:
        while True:
            conn, addr = server.accept()
            print(f"DATANODE {NODE_ID} Connected by {addr}")
            print("Connected by", addr)

            try:
                data = conn.recv(4096)
                request = json.loads(data.decode("utf-8"))

                if request["type"] == "STORE_CHUNK":
                    chunk_id =  request["chunk_id"]
                    chunk_data = request["chunk_data"]

                    save_path = store_chunks(chunk_id, chunk_data, STORAGE_DIR)
                    
                    response = {
                        "status" : "OK",
                        "chunk_id" : chunk_id,
                        "saved_path" : save_path
                    }

                elif request["type"] == "GET_CHUNK":
                    chunk_id = request["chunk_id"]

                    chunk_bytes = read_chunk(chunk_id,STORAGE_DIR)

                    if chunk_bytes is None:
                        response = {
                        "status" : "ERROR",
                        "message" : f"Chunk {chunk_id} not found"
                        }
                    else:
                        chunk_data_base64 = base64.b64encode(chunk_bytes).decode("utf-8")

                        response = {
                            "status" : "OK",
                            "chunk_id" : chunk_id,
                            "chunk_data" : chunk_data_base64
                        }

                else:

                    response = {
                        "status" : "ERROR",
                        "message" : "Unknown request type"
                    }
                
                conn.sendall(json.dumps(response).encode("utf-8"))
            except Exception as e:
                error_response = {
                    "status" : "ERROR",
                    "message" : str(e)
                }
                conn.sendall(json.dumps(error_response).encode("utf-8"))

            finally:
                conn.close()
    except KeyboardInterrupt:
        print(f"\n[DATANODE {NODE_ID} Server stoped.]")

    finally:
        server.close()





if __name__ == "__main__":
    start_datanode()