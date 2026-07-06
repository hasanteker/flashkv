# FlashKV: A Redis-Compatible In-Memory Key-Value Database

FlashKV is a high-performance, concurrent, in-memory key-value database written in Python from scratch. It implements a subset of the Redis Serialization Protocol (RESP), allowing standard Redis clients (like `redis-cli`) to connect and interact with the server directly.

## Features

- **RESP Protocol Engine:** Custom byte-level encoder/decoder supporting Simple Strings, Errors, Integers, Bulk Strings, and Arrays.
- **In-Memory Storage:** Safe key-value memory mapping with support for:
  - `SET key value [EX seconds]`
  - `GET key`
  - `DEL key1 key2 ...`
  - `EXISTS key`
  - `EXPIRE key seconds`
  - `TTL key`
  - `PING [message]`
  - `INFO`
- **Active & Passive Expiration:** Key eviction utilizing both passive checks (eviction on access) and active eviction via a background worker thread.
- **Append-Only File (AOF) Persistence:** Logs mutating operations to disk (`appendonly.aof`). On startup, the persistence engine replays AOF logs to restore the database state. TTL parameters are converted to absolute timestamps during logging to prevent expirations from resetting.

## Project Structure

- `server.py`: Asyncio TCP socket server, config loader, and command router.
- `protocol.py`: REdis Serialization Protocol (RESP) parser and serializers.
- `storage.py`: Thread-safe dictionary storage engine and active eviction background loop.
- `persistence.py`: Append-Only File logging and replay mechanism.
- `config.json`: TCP binding parameters and eviction interval configurations.
- `tests/`: Integration and functional test scripts.

## Setup & Running

### Prerequisites
- Python 3.10+
- Standard library modules (no third-party dependencies required)

### 1. Run the Server
Start the database listener on port 6379:
```bash
python3 server.py
```

### 2. Connect via Standard Redis Client
Use the official Redis CLI to interact with your server:
```bash
redis-cli -p 6379
```
Example commands:
```
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET user "Hasan" EX 10
OK
127.0.0.1:6379> TTL user
(integer) 9
127.0.0.1:6379> GET user
"Hasan"
```

### 3. Run Automated Tests
Execute the functional test suite:
```bash
python3 tests/test_client.py
```

## License
This project is licensed under the MIT License.
