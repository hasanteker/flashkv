import socket
import sys
import os
import time

# Add parent directory to sys.path to import local protocol module
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import protocol

def run_tests():
    host = "127.0.0.1"
    port = 6379
    
    print(f"Connecting to FlashKV database on {host}:{port}...")
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.connect((host, port))
        print("Connected successfully!")
    except Exception as e:
        print(f"Failed to connect to FlashKV server: {e}")
        print("Make sure the server is running on port 6379 before executing this test.")
        sys.exit(1)

    def send_command(cmd_parts):
        # Serialize command using protocol encoder
        payload = protocol.encode_array(cmd_parts)
        s.sendall(payload)
        
        # Read response
        response_buf = bytearray()
        while True:
            data = s.recv(1024)
            if not data:
                break
            response_buf.extend(data)
            
            # Parse response
            val, consumed = protocol.parse_resp_buffer(bytes(response_buf))
            if consumed > 0:
                return val
        return None

    # --- Test 1: PING ---
    print("\n[Test 1] Testing PING command...")
    pong = send_command(["PING"])
    print(f"PING -> {pong}")
    assert pong == "PONG", f"Expected PONG, got {pong}"
    print("PING test passed!")

    # --- Test 2: PING with arguments ---
    print("\n[Test 2] Testing PING with arguments...")
    echo = send_command(["PING", "hello_world"])
    print(f"PING hello_world -> {echo}")
    assert echo == "hello_world", f"Expected hello_world, got {echo}"
    print("PING with arg test passed!")

    # --- Test 3: SET and GET ---
    print("\n[Test 3] Testing SET and GET...")
    set_res = send_command(["SET", "developer", "Hasan Teker"])
    print(f"SET developer 'Hasan Teker' -> {set_res}")
    assert set_res == "OK", f"Expected OK, got {set_res}"
    
    get_res = send_command(["GET", "developer"])
    print(f"GET developer -> {get_res}")
    assert get_res == "Hasan Teker", f"Expected 'Hasan Teker', got {get_res}"
    print("SET/GET test passed!")

    # --- Test 4: EXISTS and DEL ---
    print("\n[Test 4] Testing EXISTS and DEL...")
    exists_res = send_command(["EXISTS", "developer"])
    print(f"EXISTS developer -> {exists_res}")
    assert exists_res == 1, f"Expected 1, got {exists_res}"
    
    del_res = send_command(["DEL", "developer"])
    print(f"DEL developer -> {del_res}")
    assert del_res == 1, f"Expected 1, got {del_res}"
    
    exists_res2 = send_command(["EXISTS", "developer"])
    print(f"EXISTS developer (after DEL) -> {exists_res2}")
    assert exists_res2 == 0, f"Expected 0, got {exists_res2}"
    print("EXISTS/DEL test passed!")

    # --- Test 5: Key Expiry (TTL) ---
    print("\n[Test 5] Testing key expiration (TTL)...")
    set_ttl = send_command(["SET", "temp_key", "temporary_value", "EX", "2"])
    print(f"SET temp_key 'temporary_value' EX 2 -> {set_ttl}")
    assert set_ttl == "OK", f"Expected OK, got {set_ttl}"
    
    # Verify TTL
    ttl_res = send_command(["TTL", "temp_key"])
    print(f"TTL temp_key -> {ttl_res} seconds")
    assert ttl_res >= 1, f"Expected TTL >= 1, got {ttl_res}"
    
    # Wait for expiry
    print("Waiting 2.5 seconds for key to expire...")
    time.sleep(2.5)
    
    # Key should be gone
    get_expired = send_command(["GET", "temp_key"])
    print(f"GET temp_key (after expiry) -> {get_expired}")
    assert get_expired is None, f"Expected None (expired), got {get_expired}"
    
    ttl_expired = send_command(["TTL", "temp_key"])
    print(f"TTL temp_key (after expiry) -> {ttl_expired}")
    assert ttl_expired == -2, f"Expected -2 (not found), got {ttl_expired}"
    print("Key Expiry (TTL) test passed!")

    # --- Test 6: EXPIRE command ---
    print("\n[Test 6] Testing EXPIRE command...")
    send_command(["SET", "expire_test", "val"])
    
    ttl_before = send_command(["TTL", "expire_test"])
    print(f"TTL before EXPIRE -> {ttl_before}")
    assert ttl_before == -1, f"Expected -1 (no expiry), got {ttl_before}"
    
    expire_res = send_command(["EXPIRE", "expire_test", "10"])
    print(f"EXPIRE expire_test 10 -> {expire_res}")
    assert expire_res == 1, f"Expected 1, got {expire_res}"
    
    ttl_after = send_command(["TTL", "expire_test"])
    print(f"TTL after EXPIRE -> {ttl_after} seconds")
    assert 5 <= ttl_after <= 10, f"Expected TTL between 5 and 10, got {ttl_after}"
    
    send_command(["DEL", "expire_test"])
    print("EXPIRE test passed!")

    s.close()
    print("\n==============================")
    print("All functional tests passed successfully!")
    print("==============================")

if __name__ == "__main__":
    run_tests()
