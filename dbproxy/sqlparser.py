"""极简 SQL 解析器。

只覆盖演示所需的语句形态，刻意不做完整 SQL 方言：
  BEGIN [WORK] / COMMIT / ROLLBACK / ROLLBACK TO SAVEPOINT n / SAVEPOINT n / RELEASE SAVEPOINT n
  SET k = v
  CREATE [TEMP] TABLE name (...)
  DROP TABLE name
  INSERT INTO name (cols) VALUES (...) [, (...)]
  UPDATE name SET col = expr [WHERE id = n]
  DELETE FROM name [WHERE id = n]
  SELECT ... FROM name [WHERE ...] [ORDER BY ...]
"""

from dataclasses import dataclass, field
from typing import Any

# ---- 语句类型常量 ----
BEGIN = "BEGIN"
COMMIT = "COMMIT"
ROLLBACK = "ROLLBACK"
ROLLBACK_TO = "ROLLBACK_TO"
SAVEPOINT = "SAVEPOINT"
RELEASE_SP = "RELEASE_SP"
SET_VAR = "SET_VAR"
CREATE_TABLE = "CREATE_TABLE"
DROP_TABLE = "DROP_TABLE"
INSERT = "INSERT"
UPDATE = "UPDATE"
DELETE = "DELETE"
SELECT = "SELECT"

_WRITE_TYPES = frozenset({INSERT, UPDATE, DELETE, CREATE_TABLE, DROP_TABLE})
_TXN_CTL = frozenset({BEGIN, COMMIT, ROLLBACK, ROLLBACK_TO, SAVEPOINT, RELEASE_SP})


@dataclass
class Parsed:
    kind: str
    text: str
    table: str | None = None
    temp: bool = False
    columns: list[str] = field(default_factory=list)
    rows: list[list[Any]] = field(default_factory=list)          # INSERT
    assignments: dict[str, Any] = field(default_factory=dict)    # UPDATE / SET
    where_id: int | None = None
    where_cond: tuple[str, Any] | None = None                    # (col, value)
    savepoint: str | None = None
    var: str | None = None
    select_cols: list[str] = field(default_factory=list)
    order_by: tuple[str, str] | None = None                      # (col, ASC|DESC)


def _tokenize(sql: str) -> list[str]:
    """按空白与逗号切词，引号包裹的标识符/字符串保持完整。"""
    out: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if c.isspace() or c == ",":
            i += 1
            continue
        if c in "\"'":
            quote = c
            j = i + 1
            buf = []
            while j < n and sql[j] != quote:
                buf.append(sql[j])
                j += 1
            out.append("".join(buf))
            i = j + 1
            continue
        # 普通 token：读到空白、逗号或括号为止；括号作为独立 token
        if c in "()":
            out.append(c)
            i += 1
            continue
        j = i
        buf = []
        while j < n and not sql[j].isspace() and sql[j] not in ",()":
            buf.append(sql[j])
            j += 1
        out.append("".join(buf))
        i = j
    return out


def _strip_semicolon(tokens: list[str]) -> list[str]:
    return [t for t in tokens if t != ";"]


def _as_value(tok: str) -> Any:
    up = tok.upper()
    if up == "NULL":
        return None
    if up in ("TRUE", "FALSE"):
        return up == "TRUE"
    try:
        return int(tok)
    except ValueError:
        pass
    try:
        return float(tok)
    except ValueError:
        pass
    return tok  # 裸标识符当作字符串字面量（演示用）


def _split_paren_groups(tokens: list[str], pos: int) -> tuple[list[list[str]], int]:
    """从 pos 起解析连续的 (...) 组，返回组列表与新位置。"""
    groups: list[list[str]] = []
    while pos < len(tokens) and tokens[pos] == "(":
        grp: list[str] = []
        depth = 0
        while pos < len(tokens):
            t = tokens[pos]
            pos += 1
            if t == "(":
                depth += 1
                if depth == 1:
                    continue  # 组的开括号不入组
                grp.append(t)
            elif t == ")":
                depth -= 1
                if depth == 0:
                    break
                grp.append(t)
            else:
                grp.append(t)
        groups.append(grp)
    return groups, pos


def parse(sql: str) -> Parsed:
    tokens = _strip_semicolon(_tokenize(sql.strip()))
    if not tokens:
        raise ValueError("空语句")
    head = tokens[0].upper()
    p = Parsed(kind=head, text=" ".join(tokens))

    if head == "BEGIN":
        p.kind = BEGIN
        return p
    if head == "COMMIT":
        p.kind = COMMIT
        return p
    if head == "ROLLBACK":
        if len(tokens) >= 3 and tokens[1].upper() == "TO":
            p.kind = ROLLBACK_TO
            p.savepoint = tokens[3] if len(tokens) > 3 and tokens[2].upper() == "SAVEPOINT" else tokens[2]
        else:
            p.kind = ROLLBACK
        return p
    if head == "SAVEPOINT":
        p.kind = SAVEPOINT
        p.savepoint = tokens[1]
        return p
    if head == "RELEASE":
        p.kind = RELEASE_SP
        p.savepoint = tokens[2] if tokens[1].upper() == "SAVEPOINT" else tokens[1]
        return p
    if head == "SET":
        # SET k = v
        p.kind = SET_VAR
        p.var = tokens[1]
        eq = tokens.index("=")
        p.assignments[tokens[1]] = _as_value(tokens[eq + 1])
        return p
    if head == "CREATE":
        p.kind = CREATE_TABLE
        idx = 1
        if tokens[idx].upper() in ("TEMP", "TEMPORARY"):
            p.temp = True
            idx += 1
        # TABLE name ( ... )
        assert tokens[idx].upper() == "TABLE"
        p.table = tokens[idx + 1]
        groups, _ = _split_paren_groups(tokens, idx + 2)
        # 组内每个 token 就是一个列名（演示方言不写列类型）
        p.columns = list(groups[0]) if groups else []
        return p
    if head == "DROP":
        p.kind = DROP_TABLE
        # DROP TABLE [IF EXISTS] name
        idx = 2 if tokens[1].upper() == "TABLE" else 1
        if tokens[idx].upper() == "IF" and tokens[idx + 1].upper() == "EXISTS":
            idx += 2
        p.table = tokens[idx]
        return p
    if head == "INSERT":
        p.kind = INSERT
        # INSERT INTO name (cols) VALUES (...)[, (...)]
        p.table = tokens[2]
        groups, pos = _split_paren_groups(tokens, 3)
        p.columns = groups[0] if groups else []
        while pos < len(tokens) and tokens[pos].upper() != "VALUES":
            pos += 1
        pos += 1
        row_groups, _ = _split_paren_groups(tokens, pos)
        p.rows = [[_as_value(t) for t in g] for g in row_groups]
        return p
    if head == "UPDATE":
        p.kind = UPDATE
        p.table = tokens[1]
        # SET col = expr [, col2 = expr2] [WHERE id = n]
        idx = 2
        assert tokens[idx].upper() == "SET"
        idx += 1
        while idx < len(tokens) and tokens[idx].upper() != "WHERE":
            col = tokens[idx]
            eq = tokens.index("=", idx)
            p.assignments[col] = _as_value(tokens[eq + 1])
            idx = eq + 2
        if idx < len(tokens) and tokens[idx].upper() == "WHERE":
            col, val = tokens[idx + 1], tokens[idx + 3]
            p.where_cond = (col, _as_value(val))
            if col == "id":
                p.where_id = _as_value(val)
        return p
    if head == "DELETE":
        p.kind = DELETE
        # DELETE FROM name [WHERE col = v]
        p.table = tokens[2]
        if len(tokens) > 3 and tokens[3].upper() == "WHERE":
            col, val = tokens[4], tokens[6]
            p.where_cond = (col, _as_value(val))
            if col == "id":
                p.where_id = _as_value(val)
        return p
    if head == "SELECT":
        p.kind = SELECT
        # SELECT cols FROM name [WHERE col = v] [ORDER BY col ASC|DESC]
        upper = [t.upper() for t in tokens]
        frm = upper.index("FROM")
        p.select_cols = [t for t in tokens[1:frm] if t != ","]
        p.table = tokens[frm + 1]
        idx = frm + 2
        if idx < len(tokens) and upper[idx] == "WHERE":
            col, val = tokens[idx + 1], tokens[idx + 3]
            p.where_cond = (col, _as_value(val))
            if col == "id":
                p.where_id = _as_value(val)
            idx += 4
        if idx < len(tokens) and upper[idx] == "ORDER" and upper[idx + 1] == "BY":
            direction = tokens[idx + 3].upper() if idx + 3 < len(tokens) else "ASC"
            p.order_by = (tokens[idx + 2], direction)
        return p
    raise ValueError(f"不支持的语句: {sql!r}")


def is_write(kind: str) -> bool:
    return kind in _WRITE_TYPES


def is_txn_control(kind: str) -> bool:
    return kind in _TXN_CTL
