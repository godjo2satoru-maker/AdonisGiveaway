from __future__ import annotations

import enum
import gzip
import json
import logging
import sys
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Optional

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Enum,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Text,
    UniqueConstraint,
    delete,
    event,
    select,
    text,
)
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import (
    AsyncAttrs,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    bot_token: str = Field(
        validation_alias=AliasChoices("BOT_TOKEN", "TELEGRAM_BOT_TOKEN", "TOKEN"),
    )
    superadmin_ids_raw: str = Field(
        default="",
        validation_alias="SUPERADMIN_IDS",
    )
    database_url: str = Field(
        default="sqlite+aiosqlite:///./data/bot.db",
        validation_alias="DATABASE_URL",
    )
    timezone: str = Field(
        default="Europe/Moscow",
        validation_alias="TIMEZONE",
    )
    log_level: str = Field(
        default="INFO",
        validation_alias="LOG_LEVEL",
    )
    throttle_rate: float = Field(
        default=0.4,
        validation_alias="THROTTLE_RATE",
    )

    @field_validator("database_url", mode="before")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        url = (value or "").strip()
        if not url:
            return "sqlite+aiosqlite:///./data/bot.db"
        if url.startswith("postgres://"):
            return url.replace("postgres://", "postgresql+asyncpg://", 1)
        if url.startswith("postgresql://"):
            return url.replace("postgresql://", "postgresql+asyncpg://", 1)
        if url.startswith("postgresql+psycopg2://"):
            return url.replace("postgresql+psycopg2://", "postgresql+asyncpg://", 1)
        return url

    @property
    def superadmin_ids(self) -> set[int]:
        result: set[int] = set()
        for part in self.superadmin_ids_raw.split(","):
            cleaned = part.strip()
            if cleaned.isdigit():
                result.add(int(cleaned))
        return result

    @property
    def is_sqlite(self) -> bool:
        return self.database_url.startswith("sqlite")


settings = Settings()


def setup_logging(level: str = "INFO") -> None:
    log_dir = Path("logs")
    log_dir.mkdir(parents=True, exist_ok=True)

    log_level = getattr(logging, level.upper(), logging.INFO)
    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)

    file_handler = RotatingFileHandler(
        filename=log_dir / "bot.log",
        maxBytes=5 * 1024 * 1024,
        backupCount=3,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)
    root_logger.handlers.clear()
    root_logger.addHandler(stream_handler)
    root_logger.addHandler(file_handler)

    logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
    logging.getLogger("aiogram.event").setLevel(logging.INFO)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(AsyncAttrs, DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        onupdate=utcnow,
        nullable=False,
    )


class AdminRole(str, enum.Enum):
    SUPERADMIN = "superadmin"
    ADMIN = "admin"


class GiveawayStatus(str, enum.Enum):
    DRAFT = "draft"
    ACTIVE = "active"
    DRAWING = "drawing"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


class MediaType(str, enum.Enum):
    NONE = "none"
    PHOTO = "photo"
    VIDEO = "video"
    ANIMATION = "animation"


class ReferralStatus(str, enum.Enum):
    PENDING = "pending"
    CONFIRMED = "confirmed"
    REJECTED = "rejected"


class DrawType(str, enum.Enum):
    AUTO = "auto"
    MANUAL = "manual"
    REROLL = "reroll"


class WinnerStatus(str, enum.Enum):
    ACTIVE = "active"
    REROLLED = "rerolled"
    DISQUALIFIED = "disqualified"


class AntiFraudSeverity(str, enum.Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


class NotificationStatus(str, enum.Enum):
    SENT = "sent"
    FAILED = "failed"


class User(Base, TimestampMixin):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    username: Mapped[Optional[str]] = mapped_column(String(64), nullable=True, index=True)
    first_name: Mapped[str] = mapped_column(String(255), nullable=False)
    last_name: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    is_banned: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    is_bot_blocked: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    last_activity_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        nullable=False,
    )


class Admin(Base):
    __tablename__ = "admins"

    user_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("users.id", ondelete="CASCADE"),
        primary_key=True,
        autoincrement=False,
    )
    role: Mapped[AdminRole] = mapped_column(
        Enum(AdminRole, native_enum=False, values_callable=lambda obj: [e.value for e in obj]),
        default=AdminRole.ADMIN,
        nullable=False,
    )
    added_by: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        nullable=False,
    )


class Giveaway(Base, TimestampMixin):
    __tablename__ = "giveaways"
    __table_args__ = (
        CheckConstraint("winners_count >= 1", name="winners_count_positive"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_code: Mapped[str] = mapped_column(String(16), unique=True, index=True, nullable=False)
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="", nullable=False)
    prizes_text: Mapped[str] = mapped_column(Text, default="", nullable=False)
    media_file_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    media_type: Mapped[MediaType] = mapped_column(
        Enum(MediaType, native_enum=False, values_callable=lambda obj: [e.value for e in obj]),
        default=MediaType.NONE,
        nullable=False,
    )
    winners_count: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    status: Mapped[GiveawayStatus] = mapped_column(
        Enum(GiveawayStatus, native_enum=False, values_callable=lambda obj: [e.value for e in obj]),
        default=GiveawayStatus.DRAFT,
        index=True,
        nullable=False,
    )
    publish_channel_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    publish_message_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    ends_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True, nullable=False)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    auto_draw: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    referral_enabled: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    referral_bonus_chances: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    max_referral_chances: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    created_by: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("users.id", ondelete="RESTRICT"),
        nullable=False,
    )


class GiveawaySponsor(Base):
    __tablename__ = "giveaway_sponsors"
    __table_args__ = (
        UniqueConstraint("giveaway_id", "channel_id", name="uq_giveaway_sponsor_channel"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    giveaway_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("giveaways.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    channel_username: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    channel_title: Mapped[str] = mapped_column(String(255), nullable=False)
    invite_link: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    position: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        nullable=False,
    )


class Participant(Base):
    __tablename__ = "participants"
    __table_args__ = (
        UniqueConstraint("giveaway_id", "user_id", name="uq_participant_giveaway_user"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    giveaway_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("giveaways.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    user_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("users.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    invited_by_user_id: Mapped[Optional[int]] = mapped_column(
        BigInteger,
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
    )
    base_chances: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    bonus_chances: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    subscription_verified_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    is_disqualified: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    disqualification_reason: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    joined_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        nullable=False,
    )

    @property
    def total_chances(self) -> int:
        return max(0, self.base_chances + self.bonus_chances)


class Referral(Base):
    __tablename__ = "referrals"
    __table_args__ = (
        UniqueConstraint("giveaway_id", "referred_id", name="uq_referral_giveaway_referred"),
        CheckConstraint("referrer_id != referred_id", name="no_self_referral"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    giveaway_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("giveaways.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    referrer_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("users.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    referred_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("users.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    status: Mapped[ReferralStatus] = mapped_column(
        Enum(ReferralStatus, native_enum=False, values_callable=lambda obj: [e.value for e in obj]),
        default=ReferralStatus.PENDING,
        nullable=False,
    )
    chances_awarded: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    rejection_reason: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        nullable=False,
    )
    confirmed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )


class Winner(Base):
    __tablename__ = "winners"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    giveaway_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("giveaways.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    participant_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("participants.id", ondelete="CASCADE"),
        nullable=False,
    )
    user_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("users.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    draw_round: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    position: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    draw_type: Mapped[DrawType] = mapped_column(
        Enum(DrawType, native_enum=False, values_callable=lambda obj: [e.value for e in obj]),
        default=DrawType.AUTO,
        nullable=False,
    )
    status: Mapped[WinnerStatus] = mapped_column(
        Enum(WinnerStatus, native_enum=False, values_callable=lambda obj: [e.value for e in obj]),
        default=WinnerStatus.ACTIVE,
        nullable=False,
    )
    drawn_by: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    notified_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        nullable=False,
    )


class AntiFraudEvent(Base):
    __tablename__ = "antifraud_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    giveaway_id: Mapped[Optional[int]] = mapped_column(
        Integer,
        ForeignKey("giveaways.id", ondelete="SET NULL"),
        index=True,
        nullable=True,
    )
    user_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("users.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    severity: Mapped[AntiFraudSeverity] = mapped_column(
        Enum(AntiFraudSeverity, native_enum=False, values_callable=lambda obj: [e.value for e in obj]),
        default=AntiFraudSeverity.LOW,
        nullable=False,
    )
    details: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    action_taken: Mapped[str] = mapped_column(String(64), default="logged", nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        nullable=False,
    )


class NotificationLog(Base):
    __tablename__ = "notification_logs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    giveaway_id: Mapped[Optional[int]] = mapped_column(
        Integer,
        ForeignKey("giveaways.id", ondelete="SET NULL"),
        index=True,
        nullable=True,
    )
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    notification_type: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[NotificationStatus] = mapped_column(
        Enum(NotificationStatus, native_enum=False, values_callable=lambda obj: [e.value for e in obj]),
        nullable=False,
    )
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        nullable=False,
    )


class BotSetting(Base):
    __tablename__ = "bot_settings"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[str] = mapped_column(Text, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        onupdate=utcnow,
        nullable=False,
    )
    updated_by: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)


class Donation(Base):
    __tablename__ = "donations"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    user_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("users.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    amount: Mapped[int] = mapped_column(Integer, nullable=False)
    currency: Mapped[str] = mapped_column(String(16), default="XTR", nullable=False)
    telegram_payment_charge_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    payload: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utcnow,
        nullable=False,
    )


VALID_ASYNCPG_SSL_MODES = {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}


def _prepare_sqlite_path(database_url: str) -> None:
    parsed = make_url(database_url)
    if parsed.database and parsed.database != ":memory:":
        db_path = Path(parsed.database)
        db_path.parent.mkdir(parents=True, exist_ok=True)


def _create_engine() -> AsyncEngine:
    engine_kwargs: dict[str, Any] = {"echo": False}
    connect_args: dict[str, Any] = {}
    url_obj = make_url(settings.database_url)

    if settings.is_sqlite:
        _prepare_sqlite_path(settings.database_url)
        connect_args["timeout"] = 30
    else:
        query = dict(url_obj.query)
        raw_ssl = query.pop("sslmode", None)
        if isinstance(raw_ssl, tuple):
            raw_ssl = raw_ssl[0] if raw_ssl else None
        query.pop("channel_binding", None)
        if raw_ssl:
            mode = str(raw_ssl).lower()
            if mode != "disable":
                connect_args["ssl"] = mode if mode in VALID_ASYNCPG_SSL_MODES else "require"
        if url_obj.host and ("pooler" in url_obj.host or url_obj.port == 6543):
            connect_args["statement_cache_size"] = 0
        url_obj = url_obj.set(query=query)
        engine_kwargs["pool_pre_ping"] = True
        engine_kwargs["pool_size"] = 10
        engine_kwargs["max_overflow"] = 20

    if connect_args:
        engine_kwargs["connect_args"] = connect_args

    db_engine = create_async_engine(url_obj, **engine_kwargs)

    if settings.is_sqlite:
        @event.listens_for(db_engine.sync_engine, "connect")
        def _set_sqlite_pragmas(dbapi_connection: Any, _: Any) -> None:
            cursor = dbapi_connection.cursor()
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.close()

    return db_engine


engine: AsyncEngine = _create_engine()
async_session_factory: async_sessionmaker[AsyncSession] = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)


async def init_db() -> None:
    Path("data").mkdir(parents=True, exist_ok=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def close_db() -> None:
    await engine.dispose()


async def sync_superadmins(session: Optional[AsyncSession] = None) -> None:
    if not settings.superadmin_ids:
        return

    async def _sync(db: AsyncSession) -> None:
        for admin_id in settings.superadmin_ids:
            user = await db.get(User, admin_id)
            if user is None:
                db.add(User(id=admin_id, first_name="SuperAdmin"))
                await db.flush()

            admin = await db.get(Admin, admin_id)
            if admin is None:
                db.add(Admin(user_id=admin_id, role=AdminRole.SUPERADMIN))
            elif admin.role != AdminRole.SUPERADMIN:
                admin.role = AdminRole.SUPERADMIN

    if session is not None:
        await _sync(session)
        await session.flush()
    else:
        async with async_session_factory() as new_session:
            await _sync(new_session)
            await new_session.commit()


BACKUP_SCHEMA_VERSION = 1

BACKUP_MODELS: list[tuple[str, type[Base]]] = [
    ("users", User),
    ("admins", Admin),
    ("giveaways", Giveaway),
    ("giveaway_sponsors", GiveawaySponsor),
    ("participants", Participant),
    ("referrals", Referral),
    ("winners", Winner),
    ("antifraud_events", AntiFraudEvent),
    ("notification_logs", NotificationLog),
    ("bot_settings", BotSetting),
    ("donations", Donation),
]

AUTOINCREMENT_TABLES: tuple[str, ...] = (
    "giveaways",
    "giveaway_sponsors",
    "participants",
    "referrals",
    "winners",
    "antifraud_events",
    "notification_logs",
    "donations",
)


def _serialize_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, datetime):
        return ensure_utc(value).isoformat()
    if isinstance(value, enum.Enum):
        return value.value
    return value


def _deserialize_row(model: type[Base], raw_row: dict[str, Any]) -> dict[str, Any]:
    parsed: dict[str, Any] = {}
    for column in model.__table__.columns:
        name = column.name
        if name not in raw_row:
            continue
        value = raw_row[name]
        if value is None:
            parsed[name] = None
            continue
        if isinstance(column.type, DateTime):
            dt = datetime.fromisoformat(value) if isinstance(value, str) else value
            parsed[name] = ensure_utc(dt)
        elif isinstance(column.type, Enum) and column.type.enum_class is not None:
            parsed[name] = column.type.enum_class(value)
        else:
            parsed[name] = value
    return parsed


async def export_database_backup(session: AsyncSession) -> tuple[str, bytes, dict[str, int]]:
    tables_payload: dict[str, list[dict[str, Any]]] = {}
    counts: dict[str, int] = {}

    for table_name, model in BACKUP_MODELS:
        result = await session.execute(select(model))
        rows = result.scalars().all()
        serialized_rows: list[dict[str, Any]] = []
        for row in rows:
            item: dict[str, Any] = {}
            for column in model.__table__.columns:
                item[column.name] = _serialize_value(getattr(row, column.name))
            serialized_rows.append(item)
        tables_payload[table_name] = serialized_rows
        counts[table_name] = len(serialized_rows)

    payload = {
        "schema_version": BACKUP_SCHEMA_VERSION,
        "exported_at": utcnow().isoformat(),
        "tables": tables_payload,
    }
    raw_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    compressed = gzip.compress(raw_json, compresslevel=6)
    stamp = utcnow().strftime("%Y%m%d_%H%M%S")
    filename = f"giveaway_backup_{stamp}.json.gz"
    return filename, compressed, counts


def parse_backup_bytes(raw_bytes: bytes) -> tuple[dict[str, Any], dict[str, int]]:
    if not raw_bytes:
        raise ValueError("Файл бэкапа пуст.")

    if raw_bytes[:2] == b"\x1f\x8b":
        try:
            decoded_bytes = gzip.decompress(raw_bytes)
        except Exception as exc:
            raise ValueError("Повреждённый GZIP-архив бэкапа.") from exc
    else:
        decoded_bytes = raw_bytes

    try:
        payload = json.loads(decoded_bytes.decode("utf-8"))
    except Exception as exc:
        raise ValueError("Файл не является корректным JSON.") from exc

    if not isinstance(payload, dict):
        raise ValueError("Неверная структура файла бэкапа.")

    version = payload.get("schema_version")
    if version != BACKUP_SCHEMA_VERSION:
        raise ValueError(f"Неподдерживаемая версия бэкапа: {version}.")

    tables = payload.get("tables")
    if not isinstance(tables, dict):
        raise ValueError("Отсутствует раздел tables в файле бэкапа.")

    known_names = {name for name, _ in BACKUP_MODELS}
    counts: dict[str, int] = {}
    for table_name, model in BACKUP_MODELS:
        rows = tables.get(table_name, [])
        if not isinstance(rows, list):
            raise ValueError(f"Некорректный формат таблицы {table_name}.")
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError(f"Некорректная запись в таблице {table_name}.")
            _deserialize_row(model, row)
        counts[table_name] = len(rows)

    unknown = set(tables.keys()) - known_names
    if unknown:
        raise ValueError(f"Неизвестные таблицы в бэкапе: {', '.join(sorted(unknown))}.")

    return payload, counts


async def restore_database_backup(session: AsyncSession, payload: dict[str, Any]) -> dict[str, int]:
    tables: dict[str, list[dict[str, Any]]] = payload["tables"]
    restored_counts: dict[str, int] = {}

    for _, model in reversed(BACKUP_MODELS):
        await session.execute(delete(model))
    await session.flush()

    for table_name, model in BACKUP_MODELS:
        rows = tables.get(table_name, [])
        for raw_row in rows:
            parsed = _deserialize_row(model, raw_row)
            session.add(model(**parsed))
        restored_counts[table_name] = len(rows)
        await session.flush()

    if not settings.is_sqlite:
        for table_name in AUTOINCREMENT_TABLES:
            await session.execute(
                text(
                    f"SELECT setval(pg_get_serial_sequence('{table_name}', 'id'), "
                    f"COALESCE((SELECT MAX(id) FROM {table_name}), 1), "
                    f"(SELECT MAX(id) FROM {table_name}) IS NOT NULL)"
                )
            )

    await sync_superadmins(session)
    return restored_counts