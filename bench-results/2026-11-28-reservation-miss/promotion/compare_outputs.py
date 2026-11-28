#!/usr/bin/env python3
"""Compare two merge outputs (Parquet): decoded contents and order, then
layout (row groups, column chunks, data pages, metadata). Needs pyarrow.

usage: compare_outputs.py BASE.parquet NEW.parquet > out.json
"""
import json
import struct
import sys

import pyarrow.parquet as pq


def varint(b, i):
    v = s = 0
    while True:
        x = b[i]
        i += 1
        v |= (x & 0x7F) << s
        s += 7
        if not x & 0x80:
            return v, i


def page_headers(buf, start, end):
    """Page types and sizes in one column chunk, from the Thrift compact
    PageHeader (fields 1 type, 2 uncompressed, 3 compressed)."""
    pages = []
    i = start
    while i < end:
        fields, last = {}, 0
        depth = 0
        while True:
            h = buf[i]
            i += 1
            if h == 0:
                if depth == 0:
                    break
                depth -= 1
                continue
            t = h & 0x0F
            d = h >> 4
            fid = last + d if d else None
            if fid is None:
                fid = struct.unpack("<h", bytes(buf[i:i + 2]))[0]
                i += 2
            last = fid
            if t in (5, 6):  # i32, i64 zigzag
                v, i = varint(buf, i)
                v = (v >> 1) ^ -(v & 1)
                if depth == 0:
                    fields[fid] = v
            elif t in (1, 2):  # bool
                pass
            elif t == 8:  # binary
                n, i = varint(buf, i)
                i += n
            elif t == 12:  # struct: skip its fields
                depth += 1
                last = 0
                skip_struct = True
                # Nested structs reset the field id; track depth only.
            elif t in (9, 10):  # list/set
                hdr = buf[i]
                i += 1
                n = hdr >> 4
                et = hdr & 0x0F
                if n == 15:
                    n, i = varint(buf, i)
                for _ in range(n):
                    if et in (5, 6):
                        _, i = varint(buf, i)
                    elif et == 8:
                        m, i = varint(buf, i)
                        i += m
                    else:
                        raise ValueError(f"list of type {et}")
            elif t == 3:  # byte
                i += 1
            elif t == 7:  # double
                i += 8
            else:
                raise ValueError(f"thrift type {t}")
        pages.append((fields.get(1), fields.get(3)))
        i += fields[3]
    return pages


def layout(path):
    f = pq.ParquetFile(path)
    md = f.metadata
    buf = open(path, "rb").read()
    rgs = []
    for r in range(md.num_row_groups):
        rg = md.row_group(r)
        cols = []
        for c in range(rg.num_columns):
            cc = rg.column(c)
            start = cc.dictionary_page_offset if cc.has_dictionary_page else cc.data_page_offset
            pages = page_headers(buf, start, start + cc.total_compressed_size)
            cols.append({
                "column": cc.path_in_schema,
                "compressed": cc.total_compressed_size,
                "uncompressed": cc.total_uncompressed_size,
                "encodings": sorted(cc.encodings),
                "dictionary": cc.has_dictionary_page,
                "data_pages": sum(1 for t, _ in pages if t in (0, 3)),
            })
        rgs.append({"rows": rg.num_rows, "columns": cols})
    return f, md, rgs


def main():
    base_path, new_path = sys.argv[1:3]
    fb, mb, lb = layout(base_path)
    fn, mn, ln = layout(new_path)
    tb, tn = fb.read(), fn.read()
    rep = {
        "base": base_path,
        "new": new_path,
        "file_bytes": [len(open(base_path, "rb").read()), len(open(new_path, "rb").read())],
        "rows": [tb.num_rows, tn.num_rows],
        "schema_equal": tb.schema.equals(tn.schema, check_metadata=True),
        "key_value_metadata_equal": mb.metadata == mn.metadata,
        "created_by": [mb.created_by, mn.created_by],
        "decoded_equal_row_by_row": tb.equals(tn),
        "row_groups": [len(lb), len(ln)],
        "row_group_rows_equal": [r["rows"] for r in lb] == [r["rows"] for r in ln],
        "encodings_equal": all(
            a["encodings"] == b["encodings"] and a["dictionary"] == b["dictionary"]
            for ra, rb in zip(lb, ln) for a, b in zip(ra["columns"], rb["columns"])
        ),
    }
    per_col = {}
    for ra, rb in zip(lb, ln):
        for a, b in zip(ra["columns"], rb["columns"]):
            p = per_col.setdefault(a["column"], {"base_compressed": 0, "new_compressed": 0,
                                                 "base_pages": 0, "new_pages": 0,
                                                 "chunks_differing": 0})
            p["base_compressed"] += a["compressed"]
            p["new_compressed"] += b["compressed"]
            p["base_pages"] += a["data_pages"]
            p["new_pages"] += b["data_pages"]
            p["chunks_differing"] += a["compressed"] != b["compressed"] or a["data_pages"] != b["data_pages"]
    rep["columns"] = per_col
    rep["data_pages"] = [sum(p["base_pages"] for p in per_col.values()),
                         sum(p["new_pages"] for p in per_col.values())]
    rep["column_chunks_differing"] = sum(p["chunks_differing"] for p in per_col.values())
    rep["column_chunks"] = sum(len(r["columns"]) for r in lb)
    json.dump(rep, sys.stdout, indent=1)
    print()


main()
