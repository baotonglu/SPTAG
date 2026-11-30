#!/usr/bin/env python3
"""Give a task-owned offline cloned recovery DB a fresh identity, using installed RocksDB's C API."""

import ctypes as c
import ctypes.util
import json
import os
from pathlib import Path
import sys


def main():
    root = Path(sys.argv[1]).resolve()
    assert root.parent.parent == Path("/datadisk/sptag-backends-bdc176fc")
    assert root.name.startswith("node-") and (root / "recovery").is_dir()
    library = c.CDLL(ctypes.util.find_library("rocksdb"))
    pointer = c.c_void_p
    signatures = {
        "options_create": (pointer, []),
        "options_destroy": (None, [pointer]),
        "readoptions_create": (pointer, []),
        "readoptions_destroy": (None, [pointer]),
        "writeoptions_create": (pointer, []),
        "writeoptions_set_sync": (None, [pointer, c.c_ubyte]),
        "writeoptions_destroy": (None, [pointer]),
        "open_column_families": (pointer, [pointer, c.c_char_p, c.c_int, c.POINTER(c.c_char_p),
                                          c.POINTER(pointer), c.POINTER(pointer), c.POINTER(pointer)]),
        "get_cf": (pointer, [pointer, pointer, pointer, c.c_char_p, c.c_size_t,
                             c.POINTER(c.c_size_t), c.POINTER(pointer)]),
        "put_cf": (None, [pointer, pointer, pointer, c.c_char_p, c.c_size_t, c.c_char_p,
                          c.c_size_t, c.POINTER(pointer)]),
        "column_family_handle_destroy": (None, [pointer]),
        "close": (None, [pointer]),
        "free": (None, [pointer]),
    }
    functions = {}
    for name, (restype, argtypes) in signatures.items():
        function = getattr(library, "rocksdb_" + name)
        function.restype, function.argtypes = restype, argtypes
        functions[name] = function
    error = pointer()

    def check():
        if error.value:
            message = c.string_at(error.value).decode()
            functions["free"](error)
            error.value = None
            raise RuntimeError(message)

    options = functions["options_create"]()
    names = (c.c_char_p * 4)(b"default", b"recovery_log", b"catalog", b"recovery_meta")
    cf_options = (pointer * 4)(options, options, options, options)
    handles = (pointer * 4)()
    database = functions["open_column_families"](
        options, os.fsencode(root / "recovery"), 4, names, cf_options, handles, c.byref(error))
    check()
    read = functions["readoptions_create"]()
    write = functions["writeoptions_create"]()
    functions["writeoptions_set_sync"](write, 1)

    def get():
        size = c.c_size_t()
        value = functions["get_cf"](database, read, handles[3], b"node_identity", 13,
                                    c.byref(size), c.byref(error))
        check()
        assert value and size.value == 32
        result = c.string_at(value, size.value)
        functions["free"](value)
        return result

    try:
        old = get()
        new = os.urandom(32)
        assert old != new
        functions["put_cf"](database, write, handles[3], b"node_identity", 13, new, 32, c.byref(error))
        check()
        assert get() == new
        print(json.dumps({"root": str(root), "old_identity_hex": old.hex(), "new_identity_hex": new.hex(),
                          "verified_sync_write_readback": True}, sort_keys=True))
    finally:
        functions["readoptions_destroy"](read)
        functions["writeoptions_destroy"](write)
        for handle in handles:
            functions["column_family_handle_destroy"](handle)
        functions["close"](database)
        functions["options_destroy"](options)


if __name__ == "__main__":
    main()
