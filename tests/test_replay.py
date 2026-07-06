import socket
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import protocol

def test_replay():
    host = "127.0.0.1"
    port = 6379
    
    print("Connecting to FlashKV to check replayed key...")
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.connect((host, port))
    
    # Send GET command for key persistent_key
    payload = protocol.encode_array(["GET", "persistent_key"])
    s.sendall(payload)
    
    res = s.recv(1024)
    val, _ = protocol.parse_resp_buffer(res)
    print(f"GET persistent_key response: '{val}'")
    assert val == "hello_durability", f"Expected hello_durability, got {val}"
    
    # Send GET for temp_key (it was expired during the test, so should return None!)
    payload2 = protocol.encode_array(["GET", "temp_key"])
    s.sendall(payload2)
    
    res2 = s.recv(1024)
    val2, _ = protocol.parse_resp_buffer(res2)
    print(f"GET temp_key response: {val2}")
    assert val2 is None, f"Expected None for expired key, got {val2}"
    
    s.close()
    print("Replay state restoration verified successfully!")

if __name__ == "__main__":
    test_replay()
