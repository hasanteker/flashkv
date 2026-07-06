import asyncio
import os
import json
import logging
import sys
import time
from storage import StorageEngine
from persistence import AOFPersistence
import protocol

# Configure logging to stdout
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("flashkv_server")

CONFIG_FILE = "config.json"

def load_config() -> dict:
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r") as f:
                return json.load(f)
        except Exception as e:
            logger.error(f"Failed to load config.json: {e}")
    
    return {
        "host": "0.0.0.0",
        "port": 6379,
        "aof_file": "appendonly.aof",
        "ttl_check_interval": 1.0
    }

class FlashKVServer:
    def __init__(self, config: dict):
        self.host = config.get("host", "0.0.0.0")
        self.port = config.get("port", 6379)
        self.aof_path = config.get("aof_file", "appendonly.aof")
        self.ttl_interval = config.get("ttl_check_interval", 1.0)
        
        self.storage = StorageEngine()
        self.persistence = AOFPersistence(self.aof_path, self.storage)
        self.eviction_task = None
        self.start_time = time.time()

    async def start(self):
        # 1. Replay AOF log to reconstruct database state
        await self.persistence.load_aof()
        
        # 2. Open AOF file for append-only logs
        self.persistence.open()
        
        # 3. Start active TTL eviction worker in background
        self.eviction_task = asyncio.create_task(
            self.storage.active_eviction_loop(self.ttl_interval)
        )
        
        # 4. Bind TCP socket
        try:
            server = await asyncio.start_server(
                self.handle_connection, self.host, self.port
            )
            logger.info(f"FlashKV server listening on {self.host}:{self.port}")
            
            # Keep server running
            async with server:
                await server.serve_forever()
        except Exception as e:
            logger.critical(f"Server startup failed: {e}")
            self.shutdown()

    def shutdown(self):
        logger.info("Shutting down FlashKV server...")
        if self.eviction_task:
            self.eviction_task.cancel()
        self.persistence.close()
        logger.info("Shutdown complete.")

    async def handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        client_addr = writer.get_extra_info('peername')
        logger.debug(f"New client connected: {client_addr}")
        
        buffer = bytearray()
        
        try:
            while True:
                data = await reader.read(4096)
                if not data:
                    # Client closed connection
                    break
                
                buffer.extend(data)
                
                # Loop to process all completed RESP commands in buffer
                while True:
                    try:
                        val, consumed = protocol.parse_resp_buffer(bytes(buffer))
                        if consumed == 0:
                            # Incomplete command, wait for more data
                            break
                        
                        # Command parsed, slice the buffer
                        buffer = buffer[consumed:]
                        
                        if not isinstance(val, list) or len(val) == 0:
                            # Standard Redis queries are arrays of strings. If not, return protocol error.
                            writer.write(protocol.encode_error("ERR Protocol error: expected array of bulk strings"))
                            await writer.drain()
                            continue
                            
                        # Process command parts
                        cmd_parts = [str(x) for x in val]
                        response, is_mutating_success = await self.dispatch_command(cmd_parts)
                        
                        # Send response back to client
                        writer.write(response)
                        await writer.drain()
                        
                        # Log to AOF if it was a successful state-mutating command
                        if is_mutating_success:
                            self.persistence.append_command(cmd_parts)
                            
                    except protocol.RESPError as re:
                        logger.error(f"RESP Parsing Error for client {client_addr}: {re}")
                        writer.write(protocol.encode_error(str(re)))
                        await writer.drain()
                        buffer.clear() # Clear buffer to recover from corrupt protocol state
                        break
                        
        except ConnectionResetError:
            logger.debug(f"Connection reset by peer: {client_addr}")
        except Exception as e:
            logger.error(f"Exception handling client {client_addr}: {e}")
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except:
                pass
            logger.debug(f"Client disconnected: {client_addr}")

    async def dispatch_command(self, cmd_parts: list[str]) -> tuple[bytes, bool]:
        """
        Dispatches the command to its storage engine method.
        Returns: (encoded_resp_response: bytes, is_mutating_write_succeeded: bool)
        """
        cmd_name = cmd_parts[0].upper()
        
        # 1. PING
        if cmd_name == "PING":
            if len(cmd_parts) > 1:
                return protocol.encode_bulk_string(cmd_parts[1]), False
            return protocol.encode_simple_string("PONG"), False
            
        # 2. SET key value [EX seconds]
        elif cmd_name == "SET":
            if len(cmd_parts) < 3:
                return protocol.encode_error("ERR wrong number of arguments for 'set' command"), False
                
            key = cmd_parts[1]
            val = cmd_parts[2]
            expire_seconds = None
            
            # Check for TTL parameters
            if len(cmd_parts) >= 5:
                if cmd_parts[3].upper() == "EX":
                    try:
                        expire_seconds = float(cmd_parts[4])
                        if expire_seconds <= 0:
                            return protocol.encode_error("ERR invalid expire time in 'set' command"), False
                    except ValueError:
                        return protocol.encode_error("ERR value is not an integer or out of range"), False
                else:
                    return protocol.encode_error("ERR syntax error"), False
                    
            await self.storage.set(key, val, expire_seconds)
            return protocol.encode_simple_string("OK"), True

        # 3. GET key
        elif cmd_name == "GET":
            if len(cmd_parts) != 2:
                return protocol.encode_error("ERR wrong number of arguments for 'get' command"), False
            key = cmd_parts[1]
            val = await self.storage.get(key)
            return protocol.encode_bulk_string(val), False

        # 4. DEL key1 [key2 ...]
        elif cmd_name == "DEL":
            if len(cmd_parts) < 2:
                return protocol.encode_error("ERR wrong number of arguments for 'del' command"), False
                
            deleted_count = 0
            for key in cmd_parts[1:]:
                if await self.storage.delete(key):
                    deleted_count += 1
            
            return protocol.encode_integer(deleted_count), deleted_count > 0

        # 5. EXISTS key
        elif cmd_name == "EXISTS":
            if len(cmd_parts) != 2:
                return protocol.encode_error("ERR wrong number of arguments for 'exists' command"), False
            key = cmd_parts[1]
            exists = await self.storage.exists(key)
            return protocol.encode_integer(1 if exists else 0), False

        # 6. EXPIRE key seconds
        elif cmd_name == "EXPIRE":
            if len(cmd_parts) != 3:
                return protocol.encode_error("ERR wrong number of arguments for 'expire' command"), False
            key = cmd_parts[1]
            try:
                seconds = float(cmd_parts[2])
            except ValueError:
                return protocol.encode_error("ERR value is not an integer or out of range"), False
                
            success = await self.storage.expire(key, seconds)
            return protocol.encode_integer(1 if success else 0), success

        # 7. TTL key
        elif cmd_name == "TTL":
            if len(cmd_parts) != 2:
                return protocol.encode_error("ERR wrong number of arguments for 'ttl' command"), False
            key = cmd_parts[1]
            ttl = await self.storage.ttl(key)
            return protocol.encode_integer(ttl), False

        # 8. INFO
        elif cmd_name == "INFO":
            uptime = int(time.time() - self.start_time)
            info_str = (
                "# Server\r\n"
                "flashkv_version:1.0.0\r\n"
                f"uptime_in_seconds:{uptime}\r\n"
                "# Keyspace\r\n"
                f"db0:keys={len(self.storage.data)},expires={len(self.storage.expires)}\r\n"
            )
            return protocol.encode_bulk_string(info_str), False

        # Fallback: Unknown Command
        else:
            return protocol.encode_error(f"ERR unknown command '{cmd_name}'"), False

if __name__ == "__main__":
    config = load_config()
    server = FlashKVServer(config)
    try:
        asyncio.run(server.start())
    except KeyboardInterrupt:
        server.shutdown()
