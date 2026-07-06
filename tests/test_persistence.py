import socket
import sys
import os
import time

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import protocol

def test_persistence():
    host = "127.0.0.1"
    port = 6379
    
    print("Connecting to FlashKV to set a persistence test key...")
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.connect((host, port))
    
    # Send a SET command
    payload = protocol.encode_array(["SET", "persistent_key", "hello_durability"])
    s.sendall(payload)
    
    res = s.recv(1024)
    print(f"SET response: {res.decode().strip()}")
    s.close()
    
    print("Wait 1 second for AOF flush...")
    time.sleep(1.0)

if __name__ == "__main__":
    test_persistence()
