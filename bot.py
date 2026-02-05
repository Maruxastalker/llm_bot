import asyncio
import json
import logging
import os
import re
from dataclasses import dataclass, field
from typing import Any, Dict, Literal, Optional, List


import asyncpg
import httpx
from aiogram import Bot, Dispatcher, Router, F
from aiogram.types import Message
from dotenv import load_dotenv
from datetime import date

load_dotenv()

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
DATABASE_URL = os.getenv("DATABASE_URL", "")
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://localhost:11434").rstrip("/")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3")

if not TELEGRAM_BOT_TOKEN:
    raise RuntimeError("Token is not set")

if not DATABASE_URL:
    raise RuntimeError("Base is not set")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)

logger = logging.getLogger(__name__)

router = Router()

db_pool: Optional[asyncpg.Pool] = None

Operator = Literal["=", "!=", ">", "<", ">=", "<=", "between", "date_equals"]

@dataclass
class Filter:
    column: str
    operator: Optional[Any] = None
    value: Optional[Any] = None
    from_value: Optional[Any] = None
    to_value: Optional[Any] = None


@dataclass
class ParsedQuery:
    table: Literal["videos", "video_snapshots"]
    aggregation: Literal["COUNT", "SUM"]
    column: str 
    distinct: bool = False
    filters: List[Filter] = field(default_factory=list)


def parsed_query_from_dict(d: Dict[str, Any]) -> ParsedQuery:
    filters: List[Filter] = []
    for f in d.get("filters", []):
        filters.append(
            Filter(
                column=f["column"],
                operator=f["operator"],
                value=f.get("value"),
                from_value=f.get("from"),
                to_value=f.get("to"),
            )
        )

    return ParsedQuery(
        table=d["table"],
        aggregation=d.get("aggregation", "COUNT"),
        column=d.get("column", "*"),
        distinct=bool(d.get("distinct", False)),
        filters=filters,
    )


ALLOWED_TABLES = (
    "videos",
    "video_snapshots",
)

ALLOWED_COLUMNS = {
    "videos": {
        "id",
        "creator_id",
        "video_created_at",
        "views_count",
        "likes_count",
        "comments_count",
        "reports_count",
        "created_at",
        "updated_at",
    },
    "video_snapshots": {
        "id",
        "video_id",
        "views_count",
        "likes_count",
        "comments_count",
        "reports_count",
        "delta_views_count",
        "delta_likes_count",
        "delta_comments_count",
        "delta_reports_count",
        "created_at",
        "updated_at",
    },
}

TEXT_COLUMNS = {
    "videos": {"id", "creator_id"},
    "video_snapshots": {"id", "video_id"},
}

def _validate_column(table: str, column: str) -> str:
    if column != "*" and column not in ALLOWED_COLUMNS[table]:
        raise ValueError(f"Column {column} is not allowed for table {table}")
    return column

_date_like_columns = {"created_at", "updated_at", "video_created_at"}


def _is_date_string(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    return bool(re.fullmatch(r"\d{4}-\d{2}-\d{2}", value))


def _build_filter_sql(table: str, f: Filter, idx_start: int) -> tuple[str, List[Any]]:
    """
    Собирает один фильтр в SQL и список параметров.
    - Для date_equals и between по датам: преобразует 'YYYY-MM-DD' в datetime.date.
    - Для текстовых полей (id, creator_id, video_id): приводит значение к str.
    """
    column = _validate_column(table, f.column)
    params: List[Any] = []

    is_text_col = column in TEXT_COLUMNS.get(table, set())

    def _to_date(v: Any) -> date:
        if isinstance(v, date):
            return v
        if isinstance(v, str):
            # ожидаем формат 'YYYY-MM-DD'
            return date.fromisoformat(v)
        raise ValueError(f"Expected date string 'YYYY-MM-DD' or date, got {v!r}")

    # date_equals -> DATE(column) = $i
    if f.operator == "date_equals":
        # здесь value должен быть датой в формате 'YYYY-MM-DD'
        d = _to_date(f.value)
        clause = f"DATE({column}) = ${idx_start}"
        params.append(d)
        return clause, params

    # between -> либо по дате (DATE(column)), либо обычный between
    if f.operator == "between":
        if f.from_value is None or f.to_value is None:
            raise ValueError("between requires from and to")

        use_date_wrapper = (
            column in _date_like_columns
            and _is_date_string(f.from_value)
            and _is_date_string(f.to_value)
        )
        col_expr = f"DATE({column})" if use_date_wrapper else column

        from_val = f.from_value
        to_val = f.to_value

        if use_date_wrapper:
            # для DATE(column) параметры должны быть date
            from_val = _to_date(from_val)
            to_val = _to_date(to_val)
        else:
            # не даты, но если колонка текстовая — приводим к строке
            if is_text_col:
                from_val = str(from_val)
                to_val = str(to_val)

        clause = f"{col_expr} BETWEEN ${idx_start} AND ${idx_start + 1}"
        params.extend([from_val, to_val])
        return clause, params

    # прочие операторы сравнения (=, >, <, >=, <=, !=)
    value = f.value
    if is_text_col and value is not None:
        # creator_id, id, video_id — всегда строка
        value = str(value)

    clause = f"{column} {f.operator} ${idx_start}"
    params.append(value)
    return clause, params

def build_sql(q: ParsedQuery) -> tuple[str, List[Any]]:
    if q.table not in ALLOWED_TABLES:
        raise ValueError(f"Unknown table: {q.table!r}")

    table = q.table
    col = q.column
    if col != "*":
        col = _validate_column(table, col)

    # SELECT
    if q.aggregation == "COUNT":
        if col == "*" or (col == "id" and not q.distinct):
            select_expr = "COUNT(*)"
        elif q.distinct:
            select_expr = f"COUNT(DISTINCT {col})"
        else:
            select_expr = f"COUNT({col})"
    elif q.aggregation == "SUM":
        if col == "*":
            raise ValueError("SUM(*) is not allowed")
        if q.distinct:
            select_expr = f"SUM(DISTINCT {col})"
        else:
            select_expr = f"SUM({col})"
    else:
        raise ValueError(f"Unsupported aggregation: {q.aggregation!r}")

    sql = f"SELECT {select_expr} FROM {table}"
    params: List[Any] = []

    # WHERE
    if q.filters:
        clauses: List[str] = []
        idx = 1
        for f in q.filters:
            clause, pvals = _build_filter_sql(table, f, idx)
            clauses.append(clause)
            params.extend(pvals)
            idx += len(pvals)

        sql += " WHERE " + " AND ".join(clauses)

    return sql, params
        

SYSTEM_PROMPT = """
Ты — служебный модуль для аналитики по видео. Ты НЕ отвечаешь пользователю.
Твоя задача: по русскому текстовому запросу вернуть JSON с описанием одного агрегирующего SQL-запроса.

Схема данных PostgreSQL:

Таблица videos (итоговая статистика по каждому ролику):
- id TEXT — идентификатор видео (строка, UUID-подобный идентификатор)
- creator_id TEXT — идентификатор креатора (строка)
- video_created_at TIMESTAMPTZ — время публикации видео
- views_count BIGINT — итоговое количество просмотров за всё время
- likes_count BIGINT — итоговое количество лайков за всё время
- comments_count BIGINT — итоговое количество комментариев за всё время
- reports_count BIGINT — итоговое количество жалоб за всё время
- created_at TIMESTAMPTZ — служебное
- updated_at TIMESTAMPTZ — служебное

Таблица video_snapshots (почасовые замеры статистики по ролику):
- id TEXT — идентификатор снапшота (строка, UUID-подобный идентификатор)
- video_id TEXT — ссылка на videos.id (строка)
- views_count BIGINT — количество просмотров на момент замера
- likes_count BIGINT — количество лайков на момент замера
- comments_count BIGINT — количество комментариев на момент замера
- reports_count BIGINT — количество жалоб на момент замера
- delta_views_count BIGINT — прирост просмотров с прошлого замера
- delta_likes_count BIGINT — прирост лайков с прошлого замера
- delta_comments_count BIGINT — прирост комментариев с прошлого замера
- delta_reports_count BIGINT — прирост жалоб с прошлого замера
- created_at TIMESTAMPTZ — время замера (раз в час)
- updated_at TIMESTAMPTZ — служебное

Назначение таблиц:
- videos: использовать, когда запрос про итоговые показатели видео "за всё время"
  (например: "набрал больше 100000 просмотров", "сколько всего видео", "сколько лайков набрал креатор").
- video_snapshots: использовать, когда запрос про динамику, прирост, изменения по датам
  (например: "на сколько просмотров выросли видео 28 ноября 2025", "сколько видео получали новые просмотры 27 ноября").

Соответствие терминов в запросах:
- "просмотры" -> views_count или delta_views_count
- "лайки" -> likes_count или delta_likes_count
- "комментарии" -> comments_count или delta_comments_count
- "жалобы" -> reports_count или delta_reports_count
- "креатор", "автор" -> creator_id
- "вышло видео", "опубликовано видео" -> дата публикации video_created_at
- "за всё время", "итогово", "финальное" -> использовать таблицу videos и итоговые поля *_count
- "прирост", "выросли", "новые", "увеличение", "получили просмотры за день/дату/период" ->
  использовать delta_* из video_snapshots

Интерпретация дат:
- Даты в запросах ("28 ноября 2025", "27.11.2025", "с 1 по 5 ноября 2025") нужно привести к формату "YYYY-MM-DD".
- Если указана конкретная дата (один день), то фильтр: DATE(created_at) = 'YYYY-MM-DD' через оператор "date_equals".
- Если указан диапазон "с ... по ... включительно" — использовать оператор "between" по дате:
  с полем video_created_at (для даты публикации) или created_at (для снапшотов).
  Значения тоже в формате 'YYYY-MM-DD'.

Важно:
- Поля id, creator_id и video_id имеют строковый тип (TEXT). Значение фильтра по этим полям можно задавать как число или строку — это не важно, интерпретируется как строка.
- Результат должен быть ОДНОЙ агрегирующей метрикой (COUNT или SUM).
- Возвращай строго ОДИН JSON‑объект без пояснений, комментариев и лишнего текста.

Формат ответа (JSON):

{
  "table": "videos" | "video_snapshots",
  "aggregation": "COUNT" | "SUM",
  "column": "id" | "video_id" | "views_count" | "likes_count" | "comments_count" | "reports_count"
            | "delta_views_count" | "delta_likes_count" | "delta_comments_count" | "delta_reports_count"
            | "*" ,
  "distinct": true | false,
  "filters": [
    {
      "column": "<column_name>",
      "operator": "=" | "!=" | ">" | "<" | ">=" | "<=" | "between" | "date_equals",
      "value": number | string | "YYYY-MM-DD" | null,
      "from": number | string | "YYYY-MM-DD" | null,
      "to": number | string | "YYYY-MM-DD" | null
    },
    ...
  ]
}

Правила выбора таблицы и полей:

1) "Сколько всего видео есть в системе?"
   - table = "videos", aggregation = "COUNT", column = "id", distinct = true

2) "Сколько видео у креатора с id 123 вышло с 1 по 5 ноября 2025 включительно?"
   - table = "videos"
   - aggregation = "COUNT", column = "id", distinct = true
   - filters:
       - creator_id = 123  (тип значения не важен, будет интерпретирован как строка)
       - video_created_at between 2025-11-01 и 2025-11-05 (operator = "between")

3) "Сколько видео набрало больше 100 000 просмотров за всё время?"
   - table = "videos"
   - aggregation = "COUNT", column = "id", distinct = true
   - filter: views_count > 100000

4) "На сколько просмотров в сумме выросли все видео 28 ноября 2025?"
   - table = "video_snapshots"
   - aggregation = "SUM", column = "delta_views_count"
   - filter: created_at = 2025-11-28 (operator = "date_equals")

5) "Сколько разных видео получали новые просмотры 27 ноября 2025?"
   - table = "video_snapshots"
   - aggregation = "COUNT", column = "video_id", distinct = true
   - filters:
       - created_at = 2025-11-27 (operator = "date_equals")
       - delta_views_count > 0

Всегда:
- Всегда выбирай только ОДНУ таблицу из: "videos", "video_snapshots".
- Всегда используй только перечисленные выше имена колонок.
- При любом запросе про "получали новые просмотры/лайки/комментарии/жалобы" за дату:
    добавляй фильтр delta_* > 0.

Выведи только JSON по указанной схеме.
"""

async def call_ollama(user_query: str) -> ParsedQuery:
    # Один большой prompt: инструкция + запрос пользователя.
    full_prompt = (
        SYSTEM_PROMPT.strip()
        + "\n\nПользовательский запрос на естественном языке:\n"
        + user_query
        + "\n\nВерни только один JSON-объект по указанной схеме, без пояснений и текста вокруг."
    )

    payload = {
        "model": OLLAMA_MODEL,
        "prompt": full_prompt,
        "stream": False,
    }

    async with httpx.AsyncClient(timeout=300.0) as client:
        resp = await client.post(f"{OLLAMA_URL}/api/generate", json=payload)
        resp.raise_for_status()
        data = resp.json()

    # Для /api/generate результат лежит в поле "response"
    content = data.get("response", "")

    # Страховка: вырезаем первую JSON-скобку до последней
    start = content.find("{")
    end = content.rfind("}")
    if start == -1 or end == -1 or end <= start:
        raise ValueError(f"LLM returned non-JSON: {content!r}")

    json_str = content[start : end + 1]
    obj: Dict[str, Any] = json.loads(json_str)

    return parsed_query_from_dict(obj)


@router.message(F.text == "/start")
async def cmd_start(message: Message) -> None:
    await message.answer(
        "Я аналитический бот по статистике видео.\n"
        "Напишите запрос на русском\n"
        "Я отвечу одним числом."
    )

@router.message(F.text)
async def handle_query(message: Message) -> None:
    global db_pool

    text = (message.text or "").strip()
    if not text:
        await message.answer("0")
        return

    try:
        parsed = await call_ollama(text)
        sql, params = build_sql(parsed)

        assert db_pool is not None

        async with db_pool.acquire() as conn:
            value = await conn.fetchval(sql, *params)

        if value is None:
            value = 0

        try:
            num = int(value)

        except (TypeError, ValueError):
            num = int(float(value))
        await message.answer(str(num))

    except Exception as exc:
        logger.exception("errior processing query: %s", exc)
        await message.answer("0")

    
async def main() -> None:
    global db_pool

    db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=10)

    logger.info("DB pool init")

    bot = Bot(token=TELEGRAM_BOT_TOKEN, parse_mode=None)
    db = Dispatcher()
    db.include_router(router)

    try:
        await db.start_polling(bot)
    
    finally:
        await db_pool.close()
        logger.info("DB pool closed")

    
if __name__ == "__main__":
    asyncio.run(main())