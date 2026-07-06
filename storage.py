import time
import asyncio
import logging

logger = logging.getLogger("flashkv_storage")

class StorageEngine:
    def __init__(self):
        # Primary key-value dictionary
        self.data = {}
        # Key to absolute expiration timestamp mapping
        self.expires = {}
        # Lock to ensure consistency across asyncio coroutines
        self.lock = asyncio.Lock()

    async def set(self, key: str, value: str, expire_seconds: float = None) -> bool:
        async with self.lock:
            self.data[key] = value
            if expire_seconds is not None:
                self.expires[key] = time.time() + expire_seconds
            else:
                # Remove prior TTL if overwritten
                self.expires.pop(key, None)
            return True

    async def get(self, key: str) -> str | None:
        async with self.lock:
            # Check passive expiration
            if self._is_expired(key):
                self._delete_key(key)
                return None
            return self.data.get(key)

    async def delete(self, key: str) -> bool:
        async with self.lock:
            return self._delete_key(key)

    async def exists(self, key: str) -> bool:
        async with self.lock:
            if self._is_expired(key):
                self._delete_key(key)
                return False
            return key in self.data

    async def expire(self, key: str, seconds: float) -> bool:
        async with self.lock:
            if self._is_expired(key):
                self._delete_key(key)
                return False
            if key in self.data:
                self.expires[key] = time.time() + seconds
                return True
            return False

    async def ttl(self, key: str) -> int:
        async with self.lock:
            if self._is_expired(key):
                self._delete_key(key)
                return -2  # Key does not exist
            
            if key not in self.data:
                return -2  # Key does not exist
                
            if key not in self.expires:
                return -1  # Key exists but has no associated expire
                
            remaining = int(round(self.expires[key] - time.time()))
            return max(0, remaining)

    def _is_expired(self, key: str) -> bool:
        """Internal helper to check if a key is expired. Caller must hold self.lock."""
        if key in self.expires:
            if time.time() >= self.expires[key]:
                return True
        return False

    def _delete_key(self, key: str) -> bool:
        """Internal helper to delete a key. Caller must hold self.lock."""
        self.expires.pop(key, None)
        if key in self.data:
            del self.data[key]
            return True
        return False

    async def active_eviction_loop(self, check_interval: float = 1.0):
        """
        Background task that runs periodically to actively evict expired keys.
        """
        logger.info(f"Active TTL eviction worker started (interval: {check_interval}s)")
        while True:
            try:
                await asyncio.sleep(check_interval)
                async with self.lock:
                    now = time.time()
                    expired_keys = [
                        key for key, expiry in self.expires.items() 
                        if now >= expiry
                    ]
                    
                    for key in expired_keys:
                        self.expires.pop(key, None)
                        self.data.pop(key, None)
                        
                    if expired_keys:
                        logger.debug(f"Actively evicted {len(expired_keys)} expired keys.")
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in active eviction loop: {e}")
