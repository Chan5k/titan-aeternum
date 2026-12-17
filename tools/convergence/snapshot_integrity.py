"""Convergence snapshot integrity v1. Offline canonicalization, NOT a TITAN importer."""
import datetime as dt
import decimal
import hashlib
import json
import re
import sqlite3
import struct
import tempfile
import uuid
from pathlib import Path
from collections.abc import Iterable, Mapping


class IntegrityError(ValueError):
    pass


class InvalidManifestError(IntegrityError):
    """Malformed or ambiguous descriptor, manifest collection, or required roster."""


class ManifestMismatchError(IntegrityError):
    """Well-formed manifests do not match one another or the required roster."""


def fail(message):
    raise IntegrityError(message)


def pack(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False,
                      separators=(",", ":")).encode("utf-8", errors="strict")


def atom(blob):
    return struct.pack(">Q", len(blob)) + blob


def pairs_unique(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            fail("duplicate JSON object member")
        out[key] = value
    return out


TYPES = {"integer", "smallint", "bigint", "boolean", "text", "citext", "uuid",
         "numeric", "date", "timestamp without time zone", "timestamp with time zone",
         "jsonb", "bytea", "text[]"}
ALIASES = {"int2":"smallint", "int4":"integer", "int8":"bigint", "bool":"boolean",
           "decimal":"numeric", "timestamptz":"timestamp with time zone",
           "timestamp":"timestamp without time zone"}
INT_BOUNDS = {"smallint": 16, "integer":32, "bigint":64}


def typ(s):
    if not isinstance(s, str):
        fail("missing SQL type")
    name = ALIASES.get(s.lower(), s.lower())
    if name not in TYPES:
        fail("no exact codec for SQL type: "+name)
    return name


def dec(value):
    if not isinstance(value, str) or len(value)>150000 or not re.fullmatch(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?",value,re.ASCII):
        fail("numeric requires finite exact decimal text")
    try: x = decimal.Decimal(value)
    except decimal.InvalidOperation: fail('invalid decimal encoding')
    if not x.is_finite() or x.adjusted()>131071 or -x.as_tuple().exponent>16383:
        fail("decimal outside supported PostgreSQL finite range")
    if len(value)>150000:
        fail("decimal input too long")
    return format(x,"f")


def semantic_decimal(encoded):
    out = encoded.rstrip("0").rstrip(".") if "." in encoded else encoded
    return "0" if out in ("","-0","+0") else out


def json_value(v):
    if v is None:
        return ["null"]
    if isinstance(v,bool):
        return ["boolean",v]
    if isinstance(v,str):
        return ["string",v]
    if isinstance(v,decimal.Decimal):
        return ["number",dec(str(v))]
    if isinstance(v,list):
        return ["array",[json_value(x) for x in v]]
    if isinstance(v,dict):
        return ["object",[[k,json_value(v[k])] for k in sorted(v)]]
    fail("invalid JSON value")


def encode(c, value):
    k=typ(c["pg_type"])
    if value is None:
        if c.get("nullable") is not True:
            fail("NULL in required column: "+c["name"])
        return ["null"]
    if k in INT_BOUNDS:
        width=INT_BOUNDS[k]
        if type(value) is not str or not re.fullmatch(r"-?(?:0|[1-9]\d*)",value,re.ASCII):
            fail("integer requires exact integer text")
        iv=int(value)
        if not -(1<<(width-1)) <= iv < (1<<(width-1)):
            fail("integer out of range")
        result=str(iv)
    elif k=="boolean":
        if type(value) is not bool: fail("expected boolean")
        result=value
    elif k in ("text","citext"):
        if not isinstance(value,str) or "\x00" in value: fail("invalid text")
        value.encode("utf-8",errors="strict")
        result=value
    elif k=="bytea":
        if not isinstance(value,str) or not re.fullmatch(r"(?:[a-fA-F0-9]{2})*",value): fail("invalid hex bytea")
        result=value.lower()
    elif k=="uuid":
        if not isinstance(value,str) or not re.fullmatch(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}",value): fail("invalid canonical UUID")
        result=str(uuid.UUID(value))
    elif k=="numeric":
        result=dec(value)
    elif k=="date":
        if not isinstance(value,str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}",value,re.ASCII): fail("unsupported date")
        result=dt.date.fromisoformat(value).isoformat()
    elif k.startswith("timestamp"):
        if not isinstance(value,str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-](?:0\d|1[0-5]):[0-5]\d)?",value,re.ASCII):
            fail("unsupported timestamp encoding/precision")
        t=dt.datetime.fromisoformat(value.replace("Z","+00:00"))
        if k=="timestamp with time zone":
            if t.tzinfo is None: fail("timestamptz requires offset")
            result=t.astimezone(dt.timezone.utc).isoformat(timespec="microseconds")
        else:
            if t.tzinfo is not None: fail("timestamp without time zone has offset")
            result=t.isoformat(timespec="microseconds")
    elif k=="jsonb":
        if not isinstance(value,str): fail("jsonb must be exact JSON text")
        x=json.loads(value,parse_float=decimal.Decimal,parse_int=decimal.Decimal,
                     parse_constant=lambda _:fail("non-finite JSON number"),object_pairs_hook=pairs_unique)
        result=json_value(x)
    elif k=="text[]":
        if not isinstance(value,dict) or set(value)!={"dims","elements"}: fail("missing array dimensions or elements")
        ds,vs=value["dims"],value["elements"]
        if not isinstance(ds,list) or len(ds)>6 or not isinstance(vs,list): fail("invalid array")
        n=1 if ds else 0
        for d in ds:
            if not isinstance(d,list) or len(d)!=2 or not all(type(a) is int and -(2**31)<=a<2**31 for a in d) or d[1]<d[0]: fail("invalid array bound")
            n*=d[1]-d[0]+1
        if n!=len(vs): fail("array cardinality mismatch")
        if any(v is not None and (not isinstance(v,str) or "\x00" in v) for v in vs): fail("invalid array value")
        result=[ds,vs]
    return [k,result]


def column_map(table):
    cols=table.get("columns")
    if not isinstance(cols,list) or not cols: fail("missing column inventory")
    names=[c.get("name") for c in cols]
    if not all(isinstance(n,str) and n for n in names) or len(set(names))!=len(names): fail("duplicate/invalid column")
    for c in cols:
        typ(c.get("pg_type"))
        if type(c.get("nullable")) is not bool: fail("nullability not explicit")
    return {c["name"]:i for i,c in enumerate(cols)}


def identity(values, columns, idx, pk):
    if not pk or len(pk)!=len(set(pk)) or any(k not in idx for k in pk): fail("missing or duplicate key definition")
    pieces=[]
    for name in pk:
        term=values[idx[name]]
        if term==["null"]: fail("null identity")
        k,val=term
        if k not in {*INT_BOUNDS,"uuid","text","numeric","date","timestamp with time zone","timestamp without time zone","boolean","bytea"}: fail("unqualified key semantics: "+k)
        if k=="text" and columns[idx[name]].get("collation") not in {"C","POSIX"}: fail("unqualified key collation")
        pieces.append([k,semantic_decimal(val) if k=="numeric" else val])
    return pack(pieces)


def digest_table(schema, table, rows):
    """Bound memory by indexing key/hash records on private temporary disk. No raw row persists."""
    if schema.get("version")!=1 or schema.get("inventory_complete") is not True: fail("incomplete schema")
    profile=schema.get("source_profile",{})
    if profile.get("encoding")!="UTF8" or profile.get("collation") not in {"C","POSIX"}: fail("unqualified source encoding/collation")
    if not isinstance(schema.get("tables"),list) or schema["tables"].count(table)!=1 or table.get("schema")!="public": fail("unknown or unqualified relation")
    tblid=(table["schema"],table["name"])
    if sum((t["schema"],t["name"])==tblid for t in schema["tables"])!=1: fail("duplicate table identity")
    cols=table["columns"]; idx=column_map(table); pk=table.get("primary_key",[])
    if not isinstance(pk,list) or not pk or len(pk)!=len(set(pk)) or any(k not in idx for k in pk): fail("invalid primary key")
    # Validate PK semantics even when the relation is empty.
    for key in pk:
        c=cols[idx[key]]; k=typ(c["pg_type"])
        if c['nullable']: fail('primary-key column declared nullable')
        if k in {"citext","jsonb","text[]"} or (k=="text" and c.get("collation") not in {"C","POSIX"}): fail("unqualified primary-key equality")
    schema_sha=hashlib.sha256(pack(schema)).hexdigest()
    h=hashlib.sha256(b"bastion.snapshot/v1\x00"+atom(schema_sha.encode())+atom(pack(tblid)))
    n=0
    with tempfile.TemporaryDirectory(prefix="convergence-private-index-") as directory:
        conn=sqlite3.connect(str(Path(directory)/"index.sqlite"))
        try:
            conn.execute("create table hashes (k blob primary key, v blob not null) without rowid")
            for row in rows:
                if not isinstance(row,(list,tuple)) or len(row)!=len(cols): fail("wrong row width")
                values=[encode(c,v) for c,v in zip(cols,row)]
                key=identity(values,cols,idx,pk)
                try: conn.execute("insert into hashes values (?,?)",(key,hashlib.sha256(pack(values)).digest()))
                except sqlite3.IntegrityError: fail("duplicate primary key in "+table["name"])
                n+=1
            for key,dh in conn.execute("select k,v from hashes order by k"):
                h.update(atom(key)+dh)
        finally: conn.close()
    h.update(n.to_bytes(8,"big"))
    return {"schema":tblid[0],"table":tblid[1],"row_count":n,"schema_sha256":schema_sha,"rows_sha256":h.hexdigest()}


MANIFEST_FIELDS = frozenset({"schema", "table", "row_count", "schema_sha256", "rows_sha256"})
SHA256_HEX = re.compile(r"[0-9a-f]{64}", re.ASCII)


def _records(rows, role):
    if not isinstance(rows, Iterable) or isinstance(rows, (Mapping,str,bytes,bytearray,memoryview)):
        raise InvalidManifestError(f"{role}: expected a collection of records")
    return rows


def _identifier(name):
    if type(name) is not str or not name or "\x00" in name:
        return False
    try:
        name.encode("utf-8", errors="strict")
    except UnicodeEncodeError:
        return False
    return True


def _manifest_index(rows, role):
    found={}
    for i, record in enumerate(_records(rows, role)):
        entry=f"{role}[{i}]"
        if not isinstance(record, dict) or set(record)!=MANIFEST_FIELDS:
            raise InvalidManifestError(f"{entry}: descriptor must contain exactly schema, table, row_count, schema_sha256 and rows_sha256")
        if not all(_identifier(record[field]) for field in ("schema","table")):
            raise InvalidManifestError(f"{entry}: relation identifiers must be nonempty UTF-8 text without NUL")
        count=record["row_count"]
        if type(count) is not int or not 0 <= count < (1 << 64):
            raise InvalidManifestError(f"{entry}: row_count must be an unsigned 64-bit integer, not a boolean")
        for field in ("schema_sha256","rows_sha256"):
            digest=record[field]
            if type(digest) is not str or not SHA256_HEX.fullmatch(digest):
                raise InvalidManifestError(f"{entry}.{field}: expected 64 lowercase hexadecimal digits")
        key=(record["schema"],record["table"])
        if key in found:
            raise InvalidManifestError(f"{entry}: duplicate manifest relation")
        found[key]=(count,record["schema_sha256"],record["rows_sha256"])
    return found


def _required_roster(required_tables):
    roster=set()
    for i, name in enumerate(_records(required_tables,"required_tables")):
        if not isinstance(name,(list,tuple)) or len(name)!=2 or not all(_identifier(part) for part in name):
            raise InvalidManifestError(f"required_tables[{i}]: expected a valid schema/table pair")
        key=tuple(name)
        if key in roster:
            raise InvalidManifestError(f"required_tables[{i}]: duplicate required relation")
        roster.add(key)
    if not roster:
        raise InvalidManifestError("required_tables: roster must not be empty")
    return roster


def reconcile(expected, observed, required_tables):
    """Match well-formed descriptors, not their origin or the underlying rows."""
    source=_manifest_index(expected,"expected")
    target=_manifest_index(observed,"observed")
    roster=_required_roster(required_tables)
    if source.keys()!=roster or target.keys()!=roster:
        raise ManifestMismatchError("table coverage mismatch")
    for pos,key in enumerate(sorted(roster)):
        if source[key]!=target[key]:
            raise ManifestMismatchError(f"canonical mismatch at sorted relation index {pos}")
    return True
