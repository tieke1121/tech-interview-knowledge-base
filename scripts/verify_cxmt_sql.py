#!/usr/bin/env python3
"""核验 11-cxmt-dwh/05-sql-tuning-and-handwritten-sql.md 中「附：手写 SQL 题集」的每道题。

约定：每道题以 `#### 手写题N` 开头，内含两段 ```sql：第一段为建表与样例数据（executescript），
第二段为标准答案（单条查询）；以及一段 ```json 预期结果（按列顺序的二维数组，null 表示 SQL NULL）。
只用 Python 标准库；SQLite 需 3.25+（窗口函数、递归 CTE）。
SQLite 缺少的 STDDEV_SAMP / SQRT 在此注册为自定义函数（与 StarRocks/Spark 语义一致：样本标准差）。
"""

import json
import math
import re
import sqlite3
import sys
from pathlib import Path

DOCUMENT = Path(__file__).resolve().parent.parent / "11-cxmt-dwh/05-sql-tuning-and-handwritten-sql.md"
MIN_QUESTIONS = 10


class StddevSamp:
    """样本标准差聚合（Welford 算法，数值稳定）。"""

    def __init__(self):
        self.n, self.mean, self.m2 = 0, 0.0, 0.0

    def step(self, value):
        if value is None:
            return
        self.n += 1
        delta = value - self.mean
        self.mean += delta / self.n
        self.m2 += delta * (value - self.mean)

    def finalize(self):
        return math.sqrt(self.m2 / (self.n - 1)) if self.n > 1 else None


def connect():
    conn = sqlite3.connect(":memory:")
    conn.create_function("SQRT", 1, lambda x: None if x is None else math.sqrt(x))
    conn.create_aggregate("STDDEV_SAMP", 1, StddevSamp)
    return conn


def extract_questions(content):
    match = re.search(r"^### 附：手写 SQL 题集[^\n]*\n(.*?)(?=^### |^## |\Z)", content, re.MULTILINE | re.DOTALL)
    if not match:
        raise ValueError("文档缺少「### 附：手写 SQL 题集」小节")
    return re.findall(r"^#### 手写题(\d+)[^\n]*\n(.*?)(?=^#### |\Z)", match.group(1), re.MULTILINE | re.DOTALL)


def main():
    if sqlite3.sqlite_version_info < (3, 25, 0):
        raise ValueError(f"SQLite 版本过低：{sqlite3.sqlite_version}，需要 3.25+")
    questions = extract_questions(DOCUMENT.read_text(encoding="utf-8"))
    numbers = [int(n) for n, _ in questions]
    if len(numbers) < MIN_QUESTIONS or numbers != list(range(1, len(numbers) + 1)):
        raise ValueError(f"手写题编号必须从 1 连续且不少于 {MIN_QUESTIONS} 道，实际 {numbers}")

    failed = 0
    for number, body in questions:
        sql_blocks = re.findall(r"^```sql\n(.*?)^```", body, re.MULTILINE | re.DOTALL)
        json_blocks = re.findall(r"^```json\n(.*?)^```", body, re.MULTILINE | re.DOTALL)
        if len(sql_blocks) != 2 or len(json_blocks) != 1:
            raise ValueError(f"手写题 {number} 需要恰好 2 段 sql（建表/答案）与 1 段 json（预期）")
        expected = json.loads(json_blocks[0])
        conn = connect()
        try:
            conn.executescript(sql_blocks[0])
            actual = [list(row) for row in conn.execute(sql_blocks[1]).fetchall()]
        finally:
            conn.close()
        if actual == expected:
            print(f"PASS 手写题 {number}：{len(actual)} 行")
        else:
            failed += 1
            print(f"FAIL 手写题 {number}\n  预期 {expected!r}\n  实际 {actual!r}")
    if failed:
        raise ValueError(f"{failed} 道题结果不符")
    print(f"全部 {len(questions)} 道手写 SQL 题核验通过，SQLite {sqlite3.sqlite_version}")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, sqlite3.Error, OSError) as error:
        print(f"SQL 核验失败：{error}", file=sys.stderr)
        sys.exit(1)
