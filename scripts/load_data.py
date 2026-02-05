import asyncio
import json
import os
import sys
from pathlib import Path
from datetime import datetime

import asyncpg
from dotenv import load_dotenv

load_dotenv()

# DSN, с которым ты уже работаешь:
# psql "postgresql://postgres:25082005@localhost:5432/postgres"
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:25082005@localhost:5432/postgres",
)


def parse_ts(value: str | None):
    """Преобразует ISO-строку из JSON в datetime, либо возвращает None."""
    if not value:
        return None
    # На всякий случай поддержим и формат с 'Z', и с '+00:00'
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


async def load_json_to_db(json_path: str) -> None:
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not set")

    print("Connecting to:", DATABASE_URL)

    conn = await asyncpg.connect(DATABASE_URL)

    try:
        raw = Path(json_path).read_text(encoding="utf-8")
        data = json.loads(raw)

        # Ожидаемый формат: {"videos": [ ... ]}
        if isinstance(data, dict) and "videos" in data and isinstance(data["videos"], list):
            videos_list = data["videos"]
        else:
            raise ValueError(
                f"JSON должен быть объектом с ключом 'videos', в котором лежит список. "
                f"Сейчас верхний уровень: {type(data)}, "
                f"ключи: {list(data.keys()) if isinstance(data, dict) else 'нет'}"
            )

        print(f"Total videos in JSON: {len(videos_list)}")

        videos_rows: list[tuple] = []
        snapshots_rows: list[tuple] = []

        for v in videos_list:
            if not isinstance(v, dict):
                raise TypeError(f"Video item is not dict: {repr(v)[:200]}")

            videos_rows.append(
                (
                    v["id"],
                    v["creator_id"],
                    parse_ts(v.get("video_created_at")),
                    v.get("views_count", 0),
                    v.get("likes_count", 0),
                    v.get("comments_count", 0),
                    v.get("reports_count", 0),
                    parse_ts(v.get("created_at")),
                    parse_ts(v.get("updated_at")),
                )
            )

            for s in v.get("snapshots", []):
                if not isinstance(s, dict):
                    raise TypeError(f"Snapshot item is not dict: {repr(s)[:200]}")

                snapshots_rows.append(
                    (
                        s["id"],
                        s["video_id"],
                        s.get("views_count", 0),
                        s.get("likes_count", 0),
                        s.get("comments_count", 0),
                        s.get("reports_count", 0),
                        s.get("delta_views_count", 0),
                        s.get("delta_likes_count", 0),
                        s.get("delta_comments_count", 0),
                        s.get("delta_reports_count", 0),
                        parse_ts(s.get("created_at")),
                        parse_ts(s.get("updated_at")),
                    )
                )

        print(f"Prepared {len(videos_rows)} videos and {len(snapshots_rows)} snapshots")

        async with conn.transaction():
            await conn.executemany(
                """
                INSERT INTO videos (
                    id, creator_id, video_created_at,
                    views_count, likes_count, comments_count, reports_count,
                    created_at, updated_at
                )
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                ON CONFLICT (id) DO NOTHING
                """,
                videos_rows,
            )

            await conn.executemany(
                """
                INSERT INTO video_snapshots (
                    id, video_id,
                    views_count, likes_count, comments_count, reports_count,
                    delta_views_count, delta_likes_count,
                    delta_comments_count, delta_reports_count,
                    created_at, updated_at
                )
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
                ON CONFLICT (id) DO NOTHING
                """,
                snapshots_rows,
            )

        print(f"Inserted {len(videos_rows)} videos and {len(snapshots_rows)} snapshots")

    finally:
        await conn.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python scripts/load_data.py path/to/videos.json")
        raise SystemExit(1)

    asyncio.run(load_json_to_db(sys.argv[1]))