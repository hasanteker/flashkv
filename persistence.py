import os
import time
import logging
import protocol

logger = logging.getLogger("flashkv_persistence")

class AOFPersistence:
    def __init__(self, file_path: str, storage):
        self.file_path = file_path
        self.storage = storage
        self.aof_file = None

    def open(self):
        """Opens the AOF file in append mode."""
        try:
            self.aof_file = open(self.file_path, "ab", buffering=0) # Unbuffered writes
        except Exception as e:
            logger.error(f"Failed to open AOF file: {e}")

    def close(self):
        if self.aof_file:
            self.aof_file.close()

    def append_command(self, cmd_parts: list[str]):
        """
        Serializes and appends a mutating command to the AOF.
        Translates relative TTLs (EX) into absolute timestamps (EXPIREAT)
        to prevent TTL resets during database reloads.
        """
        if not self.aof_file:
            return

        try:
            cmd_name = cmd_parts[0].upper()
            
            # Translate 'SET key value EX seconds' -> 'SET key value' + 'EXPIREAT key timestamp'
            if cmd_name == "SET" and len(cmd_parts) >= 5 and cmd_parts[3].upper() == "EX":
                key = cmd_parts[1]
                val = cmd_parts[2]
                ttl_seconds = float(cmd_parts[4])
                absolute_expiry = time.time() + ttl_seconds
                
                # Write standard SET
                self.aof_file.write(protocol.encode_array(["SET", key, val]))
                # Write EXPIREAT
                self.aof_file.write(protocol.encode_array(["EXPIREAT", key, str(absolute_expiry)]))
                
            # Translate 'EXPIRE key seconds' -> 'EXPIREAT key timestamp'
            elif cmd_name == "EXPIRE" and len(cmd_parts) >= 3:
                key = cmd_parts[1]
                ttl_seconds = float(cmd_parts[2])
                absolute_expiry = time.time() + ttl_seconds
                
                self.aof_file.write(protocol.encode_array(["EXPIREAT", key, str(absolute_expiry)]))
                
            else:
                # Log standard write command (e.g. DEL, SET without TTL)
                self.aof_file.write(protocol.encode_array(cmd_parts))
                
        except Exception as e:
            logger.error(f"Failed to write command to AOF: {e}")

    async def load_aof(self) -> int:
        """
        Reads the AOF file, parses all commands, and replays them to reconstruct
        the database state in memory. Returns the number of commands replayed.
        """
        if not os.path.exists(self.file_path):
            logger.info("No AOF file found. Starting with empty database.")
            return 0

        logger.info(f"Loading database state from AOF file: {self.file_path}...")
        commands_count = 0
        
        try:
            with open(self.file_path, "rb") as f:
                aof_data = f.read()

            buf = aof_data
            offset = 0
            
            while offset < len(buf):
                val, consumed = protocol.parse_resp_buffer(buf[offset:])
                if consumed == 0:
                    # Incomplete command at the end of the file (e.g., partial write during crash)
                    logger.warning("Partial or corrupt command detected at the end of AOF. Truncating.")
                    break
                    
                offset += consumed
                
                if isinstance(val, list) and len(val) > 0:
                    await self._replay_command(val)
                    commands_count += 1
                    
            logger.info(f"AOF load complete. Replayed {commands_count} commands successfully.")
            return commands_count
            
        except Exception as e:
            logger.error(f"Error loading AOF: {e}")
            return commands_count

    async def _replay_command(self, cmd_parts: list[str]):
        """Replays a parsed AOF command directly into the storage engine."""
        cmd_name = cmd_parts[0].upper()
        
        if cmd_name == "SET" and len(cmd_parts) >= 3:
            key = cmd_parts[1]
            value = cmd_parts[2]
            # When replaying standard SET, TTL mapping is handled by separate EXPIREAT command
            await self.storage.set(key, value)
            
        elif cmd_name == "DEL" and len(cmd_parts) >= 2:
            for key in cmd_parts[1:]:
                await self.storage.delete(key)
                
        elif cmd_name == "EXPIREAT" and len(cmd_parts) >= 3:
            key = cmd_parts[1]
            try:
                absolute_expiry = float(cmd_parts[2])
                remaining_ttl = absolute_expiry - time.time()
                
                if remaining_ttl > 0:
                    # If still valid, apply the remaining TTL
                    await self.storage.expire(key, remaining_ttl)
                else:
                    # If already expired, evict it immediately
                    await self.storage.delete(key)
            except ValueError:
                logger.error(f"AOF Replay Error: Invalid timestamp in EXPIREAT: {cmd_parts[2]}")
