from metadata_manager import *

# dataNodes_metadata = load_datanodes_metadata()
# print(type(dataNodes_metadata))
# print(dataNodes_metadata)
# print("\n")

# load_datanodes_metadata = load_datanodes_metadata()
# dataNodes = get_active_datanodes(load_datanodes_metadata)
# print(type(dataNodes))
# print(dataNodes)
# print("\n")

# files_metadata = load_files_metadata()
# print(files_metadata)


# # files_metadata = {
# #     "example.txt": {
# #         "num_chunks": 3,
# #         "chunks": [
# #             {"chunk_id": "example.txt_chunk_0", "node": "node1"},
# #             {"chunk_id": "example.txt_chunk_1", "node": "node2"},
# #             {"chunk_id": "example.txt_chunk_2", "node": "node1"}
# #         ]
# #     }
# # }

# # add_file_metadata(files_metadata, "example.txt", files_metadata["chunks"])

test = load_files_metadata()
print(test)