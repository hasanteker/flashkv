# REdis Serialization Protocol (RESP) Encoder & Decoder

class RESPError(Exception):
    pass

def parse_resp_buffer(buf: bytes) -> tuple[any, int]:
    """
    Parses a single RESP object from a bytes buffer.
    Returns: (parsed_value, bytes_consumed)
    If the buffer does not contain a complete RESP message, returns (None, 0).
    """
    if not buf:
        return None, 0

    # Find the end of the first line (ending in \r\n)
    line_end = buf.find(b"\r\n")
    if line_end == -1:
        return None, 0

    first_byte = buf[0:1]
    line_content = buf[1:line_end]
    header_consumed = line_end + 2

    # 1. Simple Strings (+)
    if first_byte == b"+":
        return line_content.decode("utf-8", errors="ignore"), header_consumed

    # 2. Errors (-)
    elif first_byte == b"-":
        # Return as string, or can raise a custom exception later
        return line_content.decode("utf-8", errors="ignore"), header_consumed

    # 3. Integers (:)
    elif first_byte == b":":
        try:
            return int(line_content), header_consumed
        except ValueError:
            raise RESPError(f"Protocol error: invalid integer '{line_content}'")

    # 4. Bulk Strings ($)
    elif first_byte == b"$":
        try:
            length = int(line_content)
        except ValueError:
            raise RESPError(f"Protocol error: invalid bulk string length '{line_content}'")

        if length == -1:
            return None, header_consumed

        total_needed = header_consumed + length + 2
        if len(buf) < total_needed:
            return None, 0  # Incomplete string

        # Extract content bytes
        content_bytes = buf[header_consumed : header_consumed + length]
        
        # Verify trailing \r\n
        if buf[header_consumed + length : total_needed] != b"\r\n":
            raise RESPError("Protocol error: bulk string not terminated with CRLF")

        return content_bytes.decode("utf-8", errors="ignore"), total_needed

    # 5. Arrays (*)
    elif first_byte == b"*":
        try:
            count = int(line_content)
        except ValueError:
            raise RESPError(f"Protocol error: invalid array count '{line_content}'")

        if count == -1:
            return None, header_consumed

        elements = []
        current_consumed = header_consumed

        for _ in range(count):
            if current_consumed >= len(buf):
                return None, 0  # Incomplete array

            val, consumed = parse_resp_buffer(buf[current_consumed:])
            if consumed == 0:
                return None, 0  # Incomplete array element

            elements.append(val)
            current_consumed += consumed

        return elements, current_consumed

    else:
        raise RESPError(f"Protocol error: unknown initial byte '{first_byte}'")

# --- RESP Encoding Functions ---

def encode_simple_string(s: str) -> bytes:
    return f"+{s}\r\n".encode("utf-8")

def encode_error(err_msg: str) -> bytes:
    # Standard format: "-ERR <message>\r\n"
    if not err_msg.startswith("ERR") and not err_msg.startswith("WRONGTYPE"):
        err_msg = f"ERR {err_msg}"
    return f"-{err_msg}\r\n".encode("utf-8")

def encode_integer(i: int) -> bytes:
    return f":{i}\r\n".encode("utf-8")

def encode_bulk_string(s: str | bytes | None) -> bytes:
    if s is None:
        return b"$-1\r\n"
    
    if isinstance(s, str):
        s_bytes = s.encode("utf-8")
    else:
        s_bytes = s

    return f"${len(s_bytes)}\r\n".encode("utf-8") + s_bytes + b"\r\n"

def encode_array(arr: list | None) -> bytes:
    if arr is None:
        return b"*-1\r\n"

    header = f"*{len(arr)}\r\n".encode("utf-8")
    body = bytearray()
    
    for item in arr:
        if item is None:
            body.extend(encode_bulk_string(None))
        elif isinstance(item, bool):
            # Encode boolean as integer (1 for True, 0 for False)
            body.extend(encode_integer(1 if item else 0))
        elif isinstance(item, int):
            body.extend(encode_integer(item))
        elif isinstance(item, (str, bytes)):
            body.extend(encode_bulk_string(item))
        elif isinstance(item, list):
            body.extend(encode_array(item))
        else:
            # Fallback to bulk string representation
            body.extend(encode_bulk_string(str(item)))

    return header + body
