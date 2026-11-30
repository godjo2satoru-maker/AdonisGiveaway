from __future__ import annotations

import asyncio
import html
import logging
import re
import secrets
import string
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional
from zoneinfo import ZoneInfo

from aiogram import Bot
from aiogram.enums import ChatMemberStatus, ChatType
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message, MessageOriginChannel
from sqlalchemy import desc, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    Admin,
    AdminRole,
    AntiFraudEvent,
    AntiFraudSeverity,
    BotChannel,
    BotSetting,
    Donation,
    DrawType,
    Giveaway,
    GiveawayPublication,
    GiveawaySponsor,
    GiveawayStatus,
    MediaType,
    NotificationLog,
    NotificationStatus,
    Participant,
    Referral,
    ReferralStatus,
    SponsorSession,
    User,
    Winner,
    WinnerStatus,
    async_session_factory,
    ensure_utc,
    settings,
    utcnow,
)

logger = logging.getLogger(__name__)

DEFAULT_SETTINGS: dict[str, str] = {
    "timezone": settings.timezone,
    "antifraud_max_refs_per_hour": "20",
    "recheck_subs_before_draw": "1",
    "notify_winners_dm": "1",
    "notify_channel_results": "1",
}

_BOT_USERNAME_CACHE: Optional[str] = None
_REFRESH_TASKS: dict[int, asyncio.Task[None]] = {}


async def get_bot_username(bot: Bot) -> str:
    global _BOT_USERNAME_CACHE
    if not _BOT_USERNAME_CACHE:
        me = await bot.get_me()
        _BOT_USERNAME_CACHE = me.username or ""
    return _BOT_USERNAME_CACHE


def escape_html(value: str) -> str:
    return html.escape(value or "", quote=False)


def extract_title_from_plain(plain_text: Optional[str]) -> str:
    if not plain_text:
        return "Розыгрыш"
    for line in plain_text.splitlines():
        cleaned = line.strip()
        if cleaned:
            return cleaned[:64]
    return "Розыгрыш"


def get_zoneinfo(tz_name: str) -> ZoneInfo:
    try:
        return ZoneInfo(tz_name)
    except Exception:
        return ZoneInfo("UTC")


def parse_local_datetime(text_value: str, tz_name: str) -> datetime:
    cleaned = text_value.strip()
    tz = get_zoneinfo(tz_name)
    now_local = utcnow().astimezone(tz)

    rel_match = re.fullmatch(r"\+(\d+)\s*([mhdмчд])", cleaned.lower())
    if rel_match:
        amount = int(rel_match.group(1))
        unit = rel_match.group(2)
        if amount <= 0:
            raise ValueError("Укажи положительное число, например: +30m, +2h, +3d")
        if unit in {"m", "м"}:
            target = now_local + timedelta(minutes=amount)
        elif unit in {"h", "ч"}:
            target = now_local + timedelta(hours=amount)
        else:
            target = now_local + timedelta(days=amount)
        return target.astimezone(ZoneInfo("UTC"))

    formats = ("%d.%m.%Y %H:%M", "%Y-%m-%d %H:%M", "%d.%m.%y %H:%M", "%d.%m %H:%M")
    parsed: Optional[datetime] = None
    used_fmt = ""
    for fmt in formats:
        try:
            parsed = datetime.strptime(cleaned, fmt)
            used_fmt = fmt
            break
        except ValueError:
            continue
    if parsed is None:
        raise ValueError(
            "Неверный формат даты.\nПримеры: <code>17.12 10:00</code>, <code>17.12.2026 10:00</code>, <code>+2h</code>, <code>+3d</code>"
        )
    if used_fmt == "%d.%m %H:%M":
        parsed = parsed.replace(year=now_local.year)
        if parsed.replace(tzinfo=tz) <= now_local:
            parsed = parsed.replace(year=now_local.year + 1)
    local_dt = parsed.replace(tzinfo=tz)
    return local_dt.astimezone(ZoneInfo("UTC"))


def format_local_datetime(dt: Optional[datetime], tz_name: str) -> str:
    if dt is None:
        return "—"
    utc_dt = ensure_utc(dt)
    local_dt = utc_dt.astimezone(get_zoneinfo(tz_name))
    return local_dt.strftime("%d.%m.%Y %H:%M")


def format_user_label(user: Optional[User], user_id: Optional[int] = None) -> str:
    if user is None:
        return f"<code>{user_id}</code>"
    name = escape_html(user.first_name)
    if user.username:
        return f'<a href="tg://user?id={user.id}">{name}</a> (@{escape_html(user.username)})'
    return f'<a href="tg://user?id={user.id}">{name}</a> (<code>{user.id}</code>)'


def generate_public_code(length: int = 8) -> str:
    alphabet = string.ascii_uppercase + string.digits
    return "".join(secrets.choice(alphabet) for _ in range(length))


def generate_post_code() -> str:
    return f"postlot{secrets.randbelow(900000) + 100000}lb{secrets.randbelow(900000) + 100000}"


def generate_sponsor_token() -> str:
    return secrets.token_urlsafe(8)


def build_deep_link(bot_username: str, public_code: str, referrer_id: Optional[int] = None) -> str:
    if referrer_id is not None:
        return f"https://t.me/{bot_username}?start=g_{public_code}_r_{referrer_id}"
    return f"https://t.me/{bot_username}?start=g_{public_code}"


def build_sponsor_invite_link(bot_username: str, token: str) -> str:
    return f"https://t.me/{bot_username}?start=sp_{token}"


@dataclass
class StartPayload:
    kind: Optional[str] = None
    giveaway_code: Optional[str] = None
    referrer_id: Optional[int] = None
    sponsor_token: Optional[str] = None


def parse_start_payload(payload: Optional[str]) -> StartPayload:
    if not payload:
        return StartPayload()
    cleaned = payload.strip()
    if cleaned.startswith("sp_") and len(cleaned) > 3:
        return StartPayload(kind="sponsor", sponsor_token=cleaned[3:])
    if cleaned.startswith("g_"):
        parts = cleaned.split("_")
        if len(parts) == 2:
            return StartPayload(kind="giveaway", giveaway_code=parts[1])
        if len(parts) == 4 and parts[2] == "r" and parts[3].isdigit():
            return StartPayload(kind="giveaway", giveaway_code=parts[1], referrer_id=int(parts[3]))
    return StartPayload()


def get_giveaway_post_html(giveaway: Giveaway) -> str:
    if giveaway.description:
        return giveaway.description
    return f"🎉 <b>{escape_html(giveaway.title)}</b>"


@dataclass
class ParsedChannelInput:
    chat_ref: Optional[int | str] = None
    manual_invite_link: Optional[str] = None
    error: Optional[str] = None


def parse_channel_input(message: Message) -> ParsedChannelInput:
    if message.chat_shared is not None:
        return ParsedChannelInput(chat_ref=message.chat_shared.chat_id)

    if isinstance(message.forward_origin, MessageOriginChannel):
        return ParsedChannelInput(chat_ref=message.forward_origin.chat.id)

    origin_chat = getattr(message.forward_origin, "chat", None) if message.forward_origin else None
    if origin_chat is not None:
        return ParsedChannelInput(chat_ref=origin_chat.id)

    if message.forward_from_chat is not None:
        return ParsedChannelInput(chat_ref=message.forward_from_chat.id)

    raw = (message.text or message.caption or "").strip()
    if not raw:
        return ParsedChannelInput(
            error="Отправь ссылку на канал (<code>https://t.me/channel</code>), <code>@username</code>, ID <code>-100...</code> или перешли любой пост из канала."
        )

    tokens = raw.split()
    chat_ref: Optional[int | str] = None
    invite_link: Optional[str] = None
    saw_private_invite = False

    for token in tokens:
        tok = token.strip().rstrip("/").rstrip(".,;")

        if re.fullmatch(r"-100\d{5,}", tok) or re.fullmatch(r"-\d{5,}", tok):
            chat_ref = int(tok)
            continue

        m_priv_post = re.search(
            r"(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/c/(\d+)(?:/\d+)?",
            tok,
            re.IGNORECASE,
        )
        if m_priv_post:
            chat_ref = int(f"-100{m_priv_post.group(1)}")
            continue

        m_invite = re.search(
            r"(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/(?:\+[A-Za-z0-9_-]+|joinchat/[A-Za-z0-9_-]+)",
            tok,
            re.IGNORECASE,
        )
        if m_invite:
            link = m_invite.group(0)
            if not link.lower().startswith("http"):
                link = "https://" + link
            invite_link = link
            saw_private_invite = True
            continue

        m_pub = re.search(
            r"(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/(?:s/)?([A-Za-z][A-Za-z0-9_]{3,31})(?:/\d+)?(?:\?.*)?$",
            tok,
            re.IGNORECASE,
        )
        if m_pub:
            uname = m_pub.group(1)
            chat_ref = f"@{uname}"
            if not invite_link:
                invite_link = f"https://t.me/{uname}"
            continue

        if tok.startswith("@") and re.fullmatch(r"@[A-Za-z][A-Za-z0-9_]{3,31}", tok):
            chat_ref = tok
            if not invite_link:
                invite_link = f"https://t.me/{tok[1:]}"
            continue

        if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{3,31}", tok) and chat_ref is None:
            chat_ref = f"@{tok}"
            if not invite_link:
                invite_link = f"https://t.me/{tok}"
            continue

    if chat_ref is None:
        if saw_private_invite:
            return ParsedChannelInput(
                error=(
                    "По приватной ссылке <code>t.me/+...</code> Telegram не отдаёт ID канала.\n\n"
                    "Как подключить приватный канал:\n"
                    "• Перешли любой пост из этого канала сюда\n"
                    "• Или нажми кнопку <b>«📢 Выбрать канал»</b>\n"
                    "• Или отправь ID и ссылку через пробел: <code>-1001234567890 https://t.me/+...</code>"
                )
            )
        return ParsedChannelInput(
            error="Не удалось распознать канал. Отправь <code>https://t.me/channel</code>, <code>@username</code>, ID <code>-100...</code> или перешли пост."
        )

    return ParsedChannelInput(chat_ref=chat_ref, manual_invite_link=invite_link)


@dataclass
class ResolvedChannel:
    chat_id: int
    title: str
    username: Optional[str]
    invite_link: Optional[str]
    bot_is_admin: bool


async def resolve_channel(
    bot: Bot,
    chat_ref: int | str,
    manual_invite_link: Optional[str] = None,
) -> tuple[Optional[ResolvedChannel], Optional[str]]:
    try:
        chat = await bot.get_chat(chat_ref)
    except TelegramAPIError as exc:
        err_lower = str(exc).lower()
        if "chat not found" in err_lower:
            return None, (
                f"Канал <code>{escape_html(str(chat_ref))}</code> не найден или недоступен боту.\n"
                "Проверь ссылку и убедись, что бот добавлен администратором в этот канал."
            )
        return None, f"Ошибка Telegram API: {escape_html(str(exc))}"

    if chat.type not in (ChatType.CHANNEL, ChatType.SUPERGROUP, ChatType.GROUP):
        return None, "Это не канал и не группа."

    me = await bot.get_me()
    bot_is_admin = False
    try:
        member = await bot.get_chat_member(chat.id, me.id)
        bot_is_admin = member.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR)
    except TelegramAPIError:
        bot_is_admin = False

    invite_link = manual_invite_link
    if not invite_link:
        if chat.username:
            invite_link = f"https://t.me/{chat.username}"
        elif chat.invite_link:
            invite_link = chat.invite_link
        elif bot_is_admin:
            try:
                created = await bot.create_chat_invite_link(chat.id, name="Giveaway Link")
                invite_link = created.invite_link
            except TelegramAPIError:
                try:
                    invite_link = await bot.export_chat_invite_link(chat.id)
                except TelegramAPIError:
                    invite_link = None

    return (
        ResolvedChannel(
            chat_id=chat.id,
            title=chat.title or (f"@{chat.username}" if chat.username else str(chat.id)),
            username=chat.username,
            invite_link=invite_link,
            bot_is_admin=bot_is_admin,
        ),
        None,
    )


async def is_user_chat_admin(bot: Bot, chat_id: int, user_id: int) -> bool:
    try:
        member = await bot.get_chat_member(chat_id, user_id)
        return member.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR)
    except TelegramAPIError:
        return False


class SettingsService:
    @staticmethod
    async def get_all(session: AsyncSession) -> dict[str, str]:
        result = dict(DEFAULT_SETTINGS)
        rows = (await session.execute(select(BotSetting))).scalars().all()
        for row in rows:
            result[row.key] = row.value
        return result

    @staticmethod
    async def get(session: AsyncSession, key: str) -> str:
        row = await session.get(BotSetting, key)
        if row is not None:
            return row.value
        return DEFAULT_SETTINGS.get(key, "")

    @staticmethod
    async def get_bool(session: AsyncSession, key: str) -> bool:
        return (await SettingsService.get(session, key)) == "1"

    @staticmethod
    async def get_int(session: AsyncSession, key: str, default: int = 0) -> int:
        val = await SettingsService.get(session, key)
        try:
            return int(val)
        except ValueError:
            return default

    @staticmethod
    async def set(session: AsyncSession, key: str, value: str, updated_by: int) -> BotSetting:
        row = await session.get(BotSetting, key)
        if row is None:
            row = BotSetting(key=key, value=value, updated_by=updated_by)
            session.add(row)
        else:
            row.value = value
            row.updated_by = updated_by
        await session.flush()
        return row


class AdminService:
    @staticmethod
    async def is_admin(session: AsyncSession, user_id: int) -> bool:
        if user_id in settings.superadmin_ids:
            return True
        admin = await session.get(Admin, user_id)
        return admin is not None

    @staticmethod
    async def is_superadmin(session: AsyncSession, user_id: int) -> bool:
        if user_id in settings.superadmin_ids:
            return True
        admin = await session.get(Admin, user_id)
        return admin is not None and admin.role == AdminRole.SUPERADMIN

    @staticmethod
    async def list_admins(session: AsyncSession) -> list[tuple[Admin, Optional[User]]]:
        stmt = (
            select(Admin, User)
            .outerjoin(User, Admin.user_id == User.id)
            .order_by(Admin.created_at.asc())
        )
        rows = (await session.execute(stmt)).all()
        return [(row[0], row[1]) for row in rows]

    @staticmethod
    async def add_admin(
        session: AsyncSession,
        target_user_id: int,
        role: AdminRole,
        added_by: int,
        first_name: str = "Admin",
        username: Optional[str] = None,
    ) -> Admin:
        user = await session.get(User, target_user_id)
        if user is None:
            user = User(id=target_user_id, first_name=first_name, username=username)
            session.add(user)
            await session.flush()

        admin = await session.get(Admin, target_user_id)
        if admin is None:
            admin = Admin(user_id=target_user_id, role=role, added_by=added_by)
            session.add(admin)
        else:
            admin.role = role
        await session.flush()
        return admin

    @staticmethod
    async def remove_admin(session: AsyncSession, target_user_id: int, actor_id: int) -> tuple[bool, str]:
        if target_user_id in settings.superadmin_ids:
            return False, "Нельзя удалить суперадминистратора из переменных окружения."
        if target_user_id == actor_id:
            return False, "Нельзя удалить самого себя."
        admin = await session.get(Admin, target_user_id)
        if admin is None:
            return False, "Администратор не найден."
        await session.delete(admin)
        await session.flush()
        return True, "Администратор удалён."


class ChannelService:
    @staticmethod
    async def upsert_channel(
        session: AsyncSession,
        channel_id: int,
        title: str,
        username: Optional[str] = None,
        invite_link: Optional[str] = None,
        bot_is_admin: bool = True,
        added_by: Optional[int] = None,
    ) -> BotChannel:
        ch = await session.get(BotChannel, channel_id)
        if ch is None:
            ch = BotChannel(
                channel_id=channel_id,
                title=(title or str(channel_id))[:255],
                username=username,
                invite_link=invite_link,
                added_by=added_by,
                bot_is_admin=bot_is_admin,
            )
            session.add(ch)
        else:
            if title:
                ch.title = title[:255]
            ch.username = username
            if invite_link:
                ch.invite_link = invite_link
            ch.bot_is_admin = bot_is_admin
            if added_by and not ch.added_by:
                ch.added_by = added_by
        await session.flush()
        return ch

    @staticmethod
    async def mark_bot_removed(session: AsyncSession, channel_id: int) -> None:
        ch = await session.get(BotChannel, channel_id)
        if ch is not None:
            ch.bot_is_admin = False
            await session.flush()

    @staticmethod
    async def get_channel(session: AsyncSession, channel_id: int) -> Optional[BotChannel]:
        return await session.get(BotChannel, channel_id)

    @staticmethod
    async def list_channels_for_user(
        bot: Bot,
        session: AsyncSession,
        user_id: int,
    ) -> list[BotChannel]:
        stmt = (
            select(BotChannel)
            .where(BotChannel.bot_is_admin.is_(True))
            .order_by(BotChannel.updated_at.desc())
            .limit(30)
        )
        candidates = list((await session.execute(stmt)).scalars().all())
        if not candidates:
            return []

        me = await bot.get_me()
        sem = asyncio.Semaphore(5)

        async def _check(ch: BotChannel) -> Optional[BotChannel]:
            async with sem:
                try:
                    bot_m = await bot.get_chat_member(ch.channel_id, me.id)
                    if bot_m.status not in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR):
                        ch.bot_is_admin = False
                        return None
                    usr_m = await bot.get_chat_member(ch.channel_id, user_id)
                    if usr_m.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR):
                        return ch
                    return None
                except TelegramAPIError:
                    return None

        results = await asyncio.gather(*(_check(c) for c in candidates))
        await session.flush()
        return [c for c in results if c is not None]


class UserService:
    @staticmethod
    async def list_users(
        session: AsyncSession,
        limit: int = 8,
        offset: int = 0,
        search_query: Optional[str] = None,
    ) -> tuple[list[User], int]:
        filters = []
        if search_query:
            q = search_query.strip().lstrip("@")
            if q.isdigit():
                filters.append(User.id == int(q))
            else:
                pattern = f"%{q}%"
                filters.append(
                    or_(
                        User.username.ilike(pattern),
                        User.first_name.ilike(pattern),
                        User.last_name.ilike(pattern),
                    )
                )

        count_stmt = select(func.count(User.id))
        list_stmt = select(User).order_by(User.last_activity_at.desc()).limit(limit).offset(offset)
        if filters:
            count_stmt = count_stmt.where(*filters)
            list_stmt = list_stmt.where(*filters)

        total = await session.scalar(count_stmt) or 0
        items = list((await session.execute(list_stmt)).scalars().all())
        return items, total

    @staticmethod
    async def get_user_profile(session: AsyncSession, user_id: int) -> Optional[dict[str, object]]:
        user = await session.get(User, user_id)
        if user is None:
            return None

        joined_cnt = await session.scalar(
            select(func.count(Participant.id)).where(Participant.user_id == user_id)
        ) or 0
        wins_cnt = await session.scalar(
            select(func.count(Winner.id)).where(
                Winner.user_id == user_id,
                Winner.status == WinnerStatus.ACTIVE,
            )
        ) or 0
        refs_cnt = await session.scalar(
            select(func.count(Referral.id)).where(
                Referral.referrer_id == user_id,
                Referral.status == ReferralStatus.CONFIRMED,
            )
        ) or 0
        stars_sum = await session.scalar(
            select(func.coalesce(func.sum(Donation.amount), 0)).where(Donation.user_id == user_id)
        ) or 0
        donations_cnt = await session.scalar(
            select(func.count(Donation.id)).where(Donation.user_id == user_id)
        ) or 0

        return {
            "user": user,
            "joined_cnt": joined_cnt,
            "wins_cnt": wins_cnt,
            "refs_cnt": refs_cnt,
            "stars_sum": int(stars_sum),
            "donations_cnt": donations_cnt,
        }

    @staticmethod
    async def toggle_ban(session: AsyncSession, user_id: int) -> tuple[bool, str]:
        if user_id in settings.superadmin_ids:
            return False, "Нельзя забанить суперадминистратора."
        user = await session.get(User, user_id)
        if user is None:
            return False, "Пользователь не найден."
        user.is_banned = not user.is_banned
        await session.flush()
        return True, "Пользователь заблокирован." if user.is_banned else "Пользователь разблокирован."


class DonationService:
    @staticmethod
    async def record_donation(
        session: AsyncSession,
        user_id: int,
        amount: int,
        currency: str = "XTR",
        charge_id: Optional[str] = None,
        payload: Optional[str] = None,
    ) -> tuple[Donation, bool]:
        if charge_id:
            existing = await session.scalar(
                select(Donation).where(Donation.telegram_payment_charge_id == charge_id)
            )
            if existing is not None:
                return existing, False

        donation = Donation(
            user_id=user_id,
            amount=amount,
            currency=currency,
            telegram_payment_charge_id=charge_id,
            payload=payload,
        )
        session.add(donation)
        await session.flush()
        return donation, True

    @staticmethod
    async def get_summary(session: AsyncSession, limit: int = 10) -> dict[str, object]:
        total_stars = await session.scalar(
            select(func.coalesce(func.sum(Donation.amount), 0))
        ) or 0
        total_count = await session.scalar(select(func.count(Donation.id))) or 0
        unique_donors = await session.scalar(
            select(func.count(func.distinct(Donation.user_id)))
        ) or 0

        recent_stmt = (
            select(Donation, User)
            .outerjoin(User, Donation.user_id == User.id)
            .order_by(Donation.created_at.desc())
            .limit(limit)
        )
        recent = [(r[0], r[1]) for r in (await session.execute(recent_stmt)).all()]

        top_stmt = (
            select(Donation.user_id, func.sum(Donation.amount).label("total"), User)
            .outerjoin(User, Donation.user_id == User.id)
            .group_by(Donation.user_id, User.id)
            .order_by(desc("total"))
            .limit(5)
        )
        top_donors = [(r[0], int(r[1]), r[2]) for r in (await session.execute(top_stmt)).all()]

        return {
            "total_stars": int(total_stars),
            "total_count": total_count,
            "unique_donors": unique_donors,
            "recent": recent,
            "top_donors": top_donors,
        }


class GiveawayService:
    @staticmethod
    async def create_from_post(
        session: AsyncSession,
        created_by: int,
        title: str,
        post_html: str,
        winners_count: int,
        ends_at: datetime,
        media_file_id: Optional[str] = None,
        media_type: MediaType = MediaType.NONE,
        status: GiveawayStatus = GiveawayStatus.DRAFT,
        button_text: str = "💎 Принять участие",
    ) -> Giveaway:
        code = generate_public_code()
        while (await session.scalar(select(Giveaway.id).where(Giveaway.public_code == code))) is not None:
            code = generate_public_code()

        post_code = generate_post_code()
        while (await session.scalar(select(Giveaway.id).where(Giveaway.post_code == post_code))) is not None:
            post_code = generate_post_code()

        sp_token = generate_sponsor_token()
        while (
            await session.scalar(select(Giveaway.id).where(Giveaway.sponsor_invite_token == sp_token))
        ) is not None:
            sp_token = generate_sponsor_token()

        giveaway = Giveaway(
            public_code=code,
            post_code=post_code,
            sponsor_invite_token=sp_token,
            sponsor_invite_active=True,
            sponsor_auto_approve=True,
            button_text=button_text[:64],
            title=title.strip() or "Розыгрыш",
            description=post_html,
            prizes_text="",
            media_file_id=media_file_id,
            media_type=media_type,
            winners_count=max(1, winners_count),
            status=status,
            ends_at=ensure_utc(ends_at),
            auto_draw=True,
            referral_enabled=False,
            referral_bonus_chances=1,
            max_referral_chances=None,
            created_by=created_by,
        )
        session.add(giveaway)
        await session.flush()
        return giveaway

    @staticmethod
    async def ensure_codes(session: AsyncSession, giveaway: Giveaway) -> Giveaway:
        changed = False
        if not giveaway.post_code:
            post_code = generate_post_code()
            while (await session.scalar(select(Giveaway.id).where(Giveaway.post_code == post_code))) is not None:
                post_code = generate_post_code()
            giveaway.post_code = post_code
            changed = True
        if not giveaway.sponsor_invite_token:
            sp_token = generate_sponsor_token()
            while (
                await session.scalar(select(Giveaway.id).where(Giveaway.sponsor_invite_token == sp_token))
            ) is not None:
                sp_token = generate_sponsor_token()
            giveaway.sponsor_invite_token = sp_token
            changed = True
        if changed:
            await session.flush()
        return giveaway

    @staticmethod
    async def regenerate_sponsor_token(session: AsyncSession, giveaway: Giveaway) -> str:
        sp_token = generate_sponsor_token()
        while (
            await session.scalar(select(Giveaway.id).where(Giveaway.sponsor_invite_token == sp_token))
        ) is not None:
            sp_token = generate_sponsor_token()
        giveaway.sponsor_invite_token = sp_token
        giveaway.sponsor_invite_active = True
        await session.flush()
        return sp_token

    @staticmethod
    async def get_by_id(session: AsyncSession, giveaway_id: int) -> Optional[Giveaway]:
        return await session.get(Giveaway, giveaway_id)

    @staticmethod
    async def get_by_code(session: AsyncSession, public_code: str) -> Optional[Giveaway]:
        stmt = select(Giveaway).where(Giveaway.public_code == public_code)
        return await session.scalar(stmt)

    @staticmethod
    async def get_by_post_code(session: AsyncSession, raw_code: str) -> Optional[Giveaway]:
        cleaned = raw_code.strip().lstrip("/").split("@")[0].split()[0].lower()
        if not cleaned:
            return None
        stmt = select(Giveaway).where(func.lower(Giveaway.post_code) == cleaned)
        return await session.scalar(stmt)

    @staticmethod
    async def get_by_sponsor_token(session: AsyncSession, token: str) -> Optional[Giveaway]:
        stmt = select(Giveaway).where(Giveaway.sponsor_invite_token == token)
        return await session.scalar(stmt)

    @staticmethod
    async def list_by_statuses(
        session: AsyncSession,
        statuses: list[GiveawayStatus],
        limit: int = 8,
        offset: int = 0,
    ) -> tuple[list[Giveaway], int]:
        total = await session.scalar(
            select(func.count(Giveaway.id)).where(Giveaway.status.in_(statuses))
        ) or 0
        stmt = (
            select(Giveaway)
            .where(Giveaway.status.in_(statuses))
            .order_by(Giveaway.created_at.desc())
            .limit(limit)
            .offset(offset)
        )
        items = list((await session.execute(stmt)).scalars().all())
        return items, total

    @staticmethod
    async def list_publications(session: AsyncSession, giveaway_id: int) -> list[GiveawayPublication]:
        stmt = (
            select(GiveawayPublication)
            .where(GiveawayPublication.giveaway_id == giveaway_id)
            .order_by(GiveawayPublication.created_at.desc())
        )
        return list((await session.execute(stmt)).scalars().all())

    @staticmethod
    async def build_channel_markup(
        bot: Bot,
        session: AsyncSession,
        giveaway: Giveaway,
        include_counter: bool = True,
    ) -> Optional[InlineKeyboardMarkup]:
        bot_uname = await get_bot_username(bot)
        deep_link = build_deep_link(bot_uname, giveaway.public_code)

        if giveaway.status in (GiveawayStatus.DRAFT, GiveawayStatus.ACTIVE):
            base_label = giveaway.button_text or "💎 Принять участие"
            if include_counter:
                participants_count = await session.scalar(
                    select(func.count(Participant.id)).where(
                        Participant.giveaway_id == giveaway.id,
                        Participant.is_disqualified.is_(False),
                    )
                ) or 0
                btn_label = f"{base_label} ({participants_count})" if participants_count > 0 else base_label
            else:
                btn_label = base_label
            return InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text=btn_label, url=deep_link)]]
            )

        if giveaway.status == GiveawayStatus.COMPLETED:
            return InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="🏆 Смотреть итоги", url=deep_link)]]
            )

        return None

    @staticmethod
    async def publish_to_channel(
        bot: Bot,
        session: AsyncSession,
        giveaway: Giveaway,
        channel_ref: str | int,
        published_by: Optional[int] = None,
    ) -> tuple[bool, str]:
        resolved, err = await resolve_channel(bot, channel_ref)
        if err or resolved is None:
            return False, err or "Канал не найден."

        if not resolved.bot_is_admin:
            return False, f"Добавьте бота администратором в канал «{escape_html(resolved.title)}» для публикации."

        await ChannelService.upsert_channel(
            session=session,
            channel_id=resolved.chat_id,
            title=resolved.title,
            username=resolved.username,
            invite_link=resolved.invite_link,
            bot_is_admin=True,
            added_by=published_by,
        )

        if giveaway.status == GiveawayStatus.DRAFT:
            giveaway.status = GiveawayStatus.ACTIVE
            await session.flush()

        post_html = get_giveaway_post_html(giveaway)
        markup = await GiveawayService.build_channel_markup(bot, session, giveaway, include_counter=True)

        try:
            if giveaway.media_file_id and giveaway.media_type == MediaType.PHOTO:
                sent = await bot.send_photo(
                    resolved.chat_id, giveaway.media_file_id, caption=post_html or None, reply_markup=markup
                )
            elif giveaway.media_file_id and giveaway.media_type == MediaType.VIDEO:
                sent = await bot.send_video(
                    resolved.chat_id, giveaway.media_file_id, caption=post_html or None, reply_markup=markup
                )
            elif giveaway.media_file_id and giveaway.media_type == MediaType.ANIMATION:
                sent = await bot.send_animation(
                    resolved.chat_id, giveaway.media_file_id, caption=post_html or None, reply_markup=markup
                )
            else:
                sent = await bot.send_message(
                    resolved.chat_id, post_html, reply_markup=markup, disable_web_page_preview=True
                )
        except Exception as exc:
            return False, f"Ошибка публикации поста: {escape_html(str(exc))}"

        if not giveaway.publish_channel_id:
            giveaway.publish_channel_id = resolved.chat_id
            giveaway.publish_message_id = sent.message_id

        session.add(
            GiveawayPublication(
                giveaway_id=giveaway.id,
                channel_id=resolved.chat_id,
                channel_title=resolved.title[:255],
                message_id=sent.message_id,
                published_by=published_by,
            )
        )
        await session.flush()
        return True, f"Пост опубликован в канале «{escape_html(resolved.title)}»!"

    @staticmethod
    async def refresh_published_button(bot: Bot, session: AsyncSession, giveaway: Giveaway) -> bool:
        markup = await GiveawayService.build_channel_markup(bot, session, giveaway, include_counter=True)
        pubs = await GiveawayService.list_publications(session, giveaway.id)

        targets: list[tuple[int, int]] = [(p.channel_id, p.message_id) for p in pubs]
        if giveaway.publish_channel_id and giveaway.publish_message_id:
            main_pair = (giveaway.publish_channel_id, giveaway.publish_message_id)
            if main_pair not in targets:
                targets.append(main_pair)

        if not targets:
            return False

        updated_any = False
        for chat_id, msg_id in targets:
            try:
                await bot.edit_message_reply_markup(
                    chat_id=chat_id,
                    message_id=msg_id,
                    reply_markup=markup,
                )
                updated_any = True
            except TelegramBadRequest as exc:
                if "message is not modified" in str(exc).lower():
                    updated_any = True
            except TelegramRetryAfter as exc:
                await asyncio.sleep(min(exc.retry_after, 5))
            except Exception as exc:
                logger.warning("Failed to refresh button for giveaway %s in %s: %s", giveaway.id, chat_id, exc)
        return updated_any

    @staticmethod
    def schedule_button_refresh(bot: Bot, giveaway_id: int) -> None:
        existing = _REFRESH_TASKS.get(giveaway_id)
        if existing and not existing.done():
            return

        async def _worker() -> None:
            await asyncio.sleep(3.0)
            try:
                async with async_session_factory() as session:
                    gw = await session.get(Giveaway, giveaway_id)
                    if gw is not None:
                        await GiveawayService.refresh_published_button(bot, session, gw)
            except Exception as exc:
                logger.warning("Debounced button refresh error for giveaway %s: %s", giveaway_id, exc)
            finally:
                _REFRESH_TASKS.pop(giveaway_id, None)

        _REFRESH_TASKS[giveaway_id] = asyncio.create_task(_worker())


class SponsorService:
    @staticmethod
    async def list_sponsors(
        session: AsyncSession,
        giveaway_id: int,
        only_active: bool = False,
        include_pending: bool = True,
    ) -> list[GiveawaySponsor]:
        stmt = select(GiveawaySponsor).where(GiveawaySponsor.giveaway_id == giveaway_id)
        if only_active:
            stmt = stmt.where(
                GiveawaySponsor.is_active.is_(True),
                GiveawaySponsor.pending_approval.is_(False),
            )
        elif not include_pending:
            stmt = stmt.where(GiveawaySponsor.pending_approval.is_(False))
        stmt = stmt.order_by(GiveawaySponsor.position.asc(), GiveawaySponsor.id.asc())
        return list((await session.execute(stmt)).scalars().all())

    @staticmethod
    async def add_sponsor(
        bot: Bot,
        session: AsyncSession,
        giveaway_id: int,
        channel_ref: str | int,
        custom_link: Optional[str] = None,
        added_by: Optional[int] = None,
        via_invite: bool = False,
        pending_approval: bool = False,
    ) -> tuple[Optional[GiveawaySponsor], str]:
        resolved, err = await resolve_channel(bot, channel_ref, manual_invite_link=custom_link)
        if err or resolved is None:
            return None, err or "Не удалось получить данные канала."

        if not resolved.bot_is_admin:
            return None, (
                f"Добавьте бота администратором в канал «{escape_html(resolved.title)}», "
                "чтобы он мог проверять подписки."
            )

        await ChannelService.upsert_channel(
            session=session,
            channel_id=resolved.chat_id,
            title=resolved.title,
            username=resolved.username,
            invite_link=resolved.invite_link,
            bot_is_admin=True,
            added_by=added_by,
        )

        existing = await session.scalar(
            select(GiveawaySponsor).where(
                GiveawaySponsor.giveaway_id == giveaway_id,
                GiveawaySponsor.channel_id == resolved.chat_id,
            )
        )
        if existing is not None:
            existing.channel_title = resolved.title[:255]
            existing.channel_username = resolved.username
            if resolved.invite_link:
                existing.invite_link = resolved.invite_link
            if not pending_approval:
                existing.is_active = True
                existing.pending_approval = False
            await session.flush()
            return existing, f"Спонсор «{escape_html(existing.channel_title)}» уже в списке (данные обновлены)."

        count = await session.scalar(
            select(func.count(GiveawaySponsor.id)).where(GiveawaySponsor.giveaway_id == giveaway_id)
        ) or 0

        sponsor = GiveawaySponsor(
            giveaway_id=giveaway_id,
            channel_id=resolved.chat_id,
            channel_username=resolved.username,
            channel_title=resolved.title[:255],
            invite_link=resolved.invite_link,
            is_active=not pending_approval,
            pending_approval=pending_approval,
            via_invite=via_invite,
            added_by=added_by,
            position=count,
        )
        session.add(sponsor)
        await session.flush()
        return sponsor, f"Спонсор «{escape_html(sponsor.channel_title)}» добавлен."

    @staticmethod
    async def approve_sponsor(session: AsyncSession, sponsor_id: int) -> Optional[GiveawaySponsor]:
        sponsor = await session.get(GiveawaySponsor, sponsor_id)
        if sponsor is None:
            return None
        sponsor.pending_approval = False
        sponsor.is_active = True
        await session.flush()
        return sponsor

    @staticmethod
    async def toggle_sponsor(session: AsyncSession, sponsor_id: int) -> Optional[GiveawaySponsor]:
        sponsor = await session.get(GiveawaySponsor, sponsor_id)
        if sponsor is None:
            return None
        sponsor.is_active = not sponsor.is_active
        if sponsor.is_active:
            sponsor.pending_approval = False
        await session.flush()
        return sponsor

    @staticmethod
    async def delete_sponsor(session: AsyncSession, sponsor_id: int) -> Optional[GiveawaySponsor]:
        sponsor = await session.get(GiveawaySponsor, sponsor_id)
        if sponsor is None:
            return None
        await session.delete(sponsor)
        await session.flush()
        return sponsor

    @staticmethod
    async def save_sponsor_session(
        session: AsyncSession,
        user_id: int,
        giveaway_id: int,
        channel_id: Optional[int] = None,
        channel_title: Optional[str] = None,
        channel_username: Optional[str] = None,
        invite_link: Optional[str] = None,
    ) -> SponsorSession:
        row = await session.get(SponsorSession, user_id)
        if row is None:
            row = SponsorSession(
                user_id=user_id,
                giveaway_id=giveaway_id,
                pending_channel_id=channel_id,
                pending_channel_title=channel_title,
                pending_channel_username=channel_username,
                pending_invite_link=invite_link,
                created_at=utcnow(),
            )
            session.add(row)
        else:
            row.giveaway_id = giveaway_id
            row.pending_channel_id = channel_id
            row.pending_channel_title = channel_title
            row.pending_channel_username = channel_username
            row.pending_invite_link = invite_link
            row.created_at = utcnow()
        await session.flush()
        return row

    @staticmethod
    async def get_sponsor_session(session: AsyncSession, user_id: int) -> Optional[SponsorSession]:
        return await session.get(SponsorSession, user_id)

    @staticmethod
    async def clear_sponsor_session(session: AsyncSession, user_id: int) -> None:
        row = await session.get(SponsorSession, user_id)
        if row is not None:
            await session.delete(row)
            await session.flush()


class SubscriptionService:
    @staticmethod
    async def check_user_subscriptions(
        bot: Bot,
        session: AsyncSession,
        giveaway_id: int,
        user_id: int,
    ) -> tuple[bool, list[GiveawaySponsor]]:
        sponsors = await SponsorService.list_sponsors(session, giveaway_id, only_active=True)
        if not sponsors:
            return True, []

        sem = asyncio.Semaphore(5)

        async def _check_one(sponsor: GiveawaySponsor) -> Optional[GiveawaySponsor]:
            async with sem:
                try:
                    member = await bot.get_chat_member(sponsor.channel_id, user_id)
                    is_sub = member.status in (
                        ChatMemberStatus.MEMBER,
                        ChatMemberStatus.ADMINISTRATOR,
                        ChatMemberStatus.CREATOR,
                    ) or (
                        member.status == ChatMemberStatus.RESTRICTED
                        and bool(getattr(member, "is_member", False))
                    )
                    return None if is_sub else sponsor
                except (TelegramBadRequest, TelegramForbiddenError) as exc:
                    logger.warning("Subscription check failed for %s user %s: %s", sponsor.channel_id, user_id, exc)
                    return sponsor
                except TelegramRetryAfter as exc:
                    await asyncio.sleep(min(exc.retry_after, 5))
                    try:
                        member = await bot.get_chat_member(sponsor.channel_id, user_id)
                        if member.status in (
                            ChatMemberStatus.MEMBER,
                            ChatMemberStatus.ADMINISTRATOR,
                            ChatMemberStatus.CREATOR,
                        ):
                            return None
                    except Exception:
                        pass
                    return sponsor
                except Exception as exc:
                    logger.warning("Unexpected sub check error for %s user %s: %s", sponsor.channel_id, user_id, exc)
                    return sponsor

        results = await asyncio.gather(*(_check_one(sp) for sp in sponsors))
        missing = [sp for sp in results if sp is not None]
        return len(missing) == 0, missing


class AntiFraudService:
    @staticmethod
    async def log_event(
        session: AsyncSession,
        user_id: int,
        event_type: str,
        severity: AntiFraudSeverity = AntiFraudSeverity.LOW,
        giveaway_id: Optional[int] = None,
        details: Optional[str] = None,
        action_taken: str = "logged",
    ) -> AntiFraudEvent:
        ev = AntiFraudEvent(
            giveaway_id=giveaway_id,
            user_id=user_id,
            event_type=event_type,
            severity=severity,
            details=details,
            action_taken=action_taken,
        )
        session.add(ev)
        await session.flush()
        return ev

    @staticmethod
    async def check_referral_allowed(
        session: AsyncSession,
        giveaway_id: int,
        referrer_id: int,
        referred_id: int,
    ) -> tuple[bool, Optional[str]]:
        if referrer_id == referred_id:
            return False, "self_referral"

        existing = await session.scalar(
            select(Referral.id).where(
                Referral.giveaway_id == giveaway_id,
                Referral.referred_id == referred_id,
            )
        )
        if existing is not None:
            return False, "duplicate_referral"

        max_per_hour = await SettingsService.get_int(session, "antifraud_max_refs_per_hour", 20)
        if max_per_hour > 0:
            hour_ago = utcnow() - timedelta(hours=1)
            recent_count = await session.scalar(
                select(func.count(Referral.id)).where(
                    Referral.giveaway_id == giveaway_id,
                    Referral.referrer_id == referrer_id,
                    Referral.status == ReferralStatus.CONFIRMED,
                    Referral.created_at >= hour_ago,
                )
            ) or 0
            if recent_count >= max_per_hour:
                await AntiFraudService.log_event(
                    session,
                    user_id=referrer_id,
                    giveaway_id=giveaway_id,
                    event_type="referral_velocity_exceeded",
                    severity=AntiFraudSeverity.HIGH,
                    details=f"Confirmed in hour: {recent_count}",
                    action_taken="bonus_blocked",
                )
                return False, "velocity_limit"

        return True, None


@dataclass
class JoinResult:
    ok: bool
    already_joined: bool
    message: str
    participant: Optional[Participant] = None
    missing_sponsors: Optional[list[GiveawaySponsor]] = None


class ParticipantService:
    @staticmethod
    async def get_participant(
        session: AsyncSession,
        giveaway_id: int,
        user_id: int,
    ) -> Optional[Participant]:
        stmt = select(Participant).where(
            Participant.giveaway_id == giveaway_id,
            Participant.user_id == user_id,
        )
        return await session.scalar(stmt)

    @staticmethod
    async def register_participant(
        bot: Bot,
        session: AsyncSession,
        giveaway: Giveaway,
        user: User,
        referrer_id: Optional[int] = None,
    ) -> JoinResult:
        if giveaway.status != GiveawayStatus.ACTIVE:
            return JoinResult(False, False, "Этот розыгрыш уже неактивен.")

        if ensure_utc(giveaway.ends_at) <= utcnow():
            return JoinResult(False, False, "Время участия в розыгрыше уже истекло.")

        existing = await ParticipantService.get_participant(session, giveaway.id, user.id)
        if existing is not None:
            if existing.is_disqualified:
                return JoinResult(False, True, "Вы дисквалифицированы из этого розыгрыша.", participant=existing)
            return JoinResult(True, True, "Вы уже участвуете!", participant=existing)

        all_sub, missing = await SubscriptionService.check_user_subscriptions(
            bot, session, giveaway.id, user.id
        )
        if not all_sub:
            return JoinResult(
                False,
                False,
                "Подпишитесь на каналы спонсоров и нажмите «Проверить подписку».",
                missing_sponsors=missing,
            )

        valid_ref: Optional[Participant] = None
        if giveaway.referral_enabled and referrer_id is not None and referrer_id != user.id:
            ref_pt = await ParticipantService.get_participant(session, giveaway.id, referrer_id)
            if ref_pt is not None and not ref_pt.is_disqualified:
                valid_ref = ref_pt

        now = utcnow()
        participant = Participant(
            giveaway_id=giveaway.id,
            user_id=user.id,
            invited_by_user_id=valid_ref.user_id if valid_ref else None,
            base_chances=1,
            bonus_chances=0,
            subscription_verified_at=now,
            joined_at=now,
        )
        session.add(participant)
        await session.flush()

        if valid_ref is not None:
            allowed, reject_reason = await AntiFraudService.check_referral_allowed(
                session, giveaway.id, valid_ref.user_id, user.id
            )
            if allowed:
                bonus = max(1, giveaway.referral_bonus_chances)
                if giveaway.max_referral_chances is not None:
                    awarded = min(bonus, max(0, giveaway.max_referral_chances - valid_ref.bonus_chances))
                else:
                    awarded = bonus
                valid_ref.bonus_chances += awarded
                session.add(
                    Referral(
                        giveaway_id=giveaway.id,
                        referrer_id=valid_ref.user_id,
                        referred_id=user.id,
                        status=ReferralStatus.CONFIRMED,
                        chances_awarded=awarded,
                        confirmed_at=now,
                    )
                )
                if awarded > 0:
                    await NotificationService.send_user_message(
                        bot,
                        session,
                        valid_ref.user_id,
                        f"🎯 По вашей ссылке в розыгрыш «<b>{escape_html(giveaway.title)}</b>» пришёл друг!\n"
                        f"Начислено +{awarded} к шансам (всего: <b>{valid_ref.total_chances}</b>).",
                        giveaway_id=giveaway.id,
                        notification_type="referral_bonus",
                    )
            elif reject_reason not in ("self_referral", "duplicate_referral"):
                session.add(
                    Referral(
                        giveaway_id=giveaway.id,
                        referrer_id=valid_ref.user_id,
                        referred_id=user.id,
                        status=ReferralStatus.REJECTED,
                        chances_awarded=0,
                        rejection_reason=reject_reason,
                    )
                )
            await session.flush()

        return JoinResult(True, False, "✅ Вы успешно участвуете в розыгрыше!", participant=participant)

    @staticmethod
    async def list_participants(
        session: AsyncSession,
        giveaway_id: int,
        limit: int = 8,
        offset: int = 0,
    ) -> tuple[list[tuple[Participant, Optional[User]]], int]:
        total = await session.scalar(
            select(func.count(Participant.id)).where(Participant.giveaway_id == giveaway_id)
        ) or 0
        stmt = (
            select(Participant, User)
            .outerjoin(User, Participant.user_id == User.id)
            .where(Participant.giveaway_id == giveaway_id)
            .order_by(Participant.joined_at.desc())
            .limit(limit)
            .offset(offset)
        )
        rows = (await session.execute(stmt)).all()
        return [(row[0], row[1]) for row in rows], total

    @staticmethod
    async def toggle_disqualify(
        session: AsyncSession,
        participant_id: int,
        reason: Optional[str] = None,
    ) -> Optional[Participant]:
        participant = await session.get(Participant, participant_id)
        if participant is None:
            return None
        participant.is_disqualified = not participant.is_disqualified
        participant.disqualification_reason = reason if participant.is_disqualified else None
        await session.flush()
        return participant


class NotificationService:
    @staticmethod
    async def send_user_message(
        bot: Bot,
        session: AsyncSession,
        chat_id: int,
        text_msg: str,
        giveaway_id: Optional[int] = None,
        notification_type: str = "generic",
        reply_markup: Optional[InlineKeyboardMarkup] = None,
        reply_to_message_id: Optional[int] = None,
    ) -> bool:
        try:
            await bot.send_message(
                chat_id,
                text_msg,
                reply_markup=reply_markup,
                reply_to_message_id=reply_to_message_id,
                disable_web_page_preview=True,
            )
            session.add(
                NotificationLog(
                    giveaway_id=giveaway_id,
                    chat_id=chat_id,
                    notification_type=notification_type,
                    status=NotificationStatus.SENT,
                )
            )
            await session.flush()
            return True
        except TelegramForbiddenError as exc:
            user = await session.get(User, chat_id)
            if user is not None:
                user.is_bot_blocked = True
            session.add(
                NotificationLog(
                    giveaway_id=giveaway_id,
                    chat_id=chat_id,
                    notification_type=notification_type,
                    status=NotificationStatus.FAILED,
                    error_message=str(exc),
                )
            )
            await session.flush()
            return False
        except TelegramRetryAfter as exc:
            await asyncio.sleep(min(exc.retry_after, 5))
            try:
                await bot.send_message(
                    chat_id,
                    text_msg,
                    reply_markup=reply_markup,
                    disable_web_page_preview=True,
                )
                session.add(
                    NotificationLog(
                        giveaway_id=giveaway_id,
                        chat_id=chat_id,
                        notification_type=notification_type,
                        status=NotificationStatus.SENT,
                    )
                )
                await session.flush()
                return True
            except Exception as retry_exc:
                session.add(
                    NotificationLog(
                        giveaway_id=giveaway_id,
                        chat_id=chat_id,
                        notification_type=notification_type,
                        status=NotificationStatus.FAILED,
                        error_message=str(retry_exc),
                    )
                )
                await session.flush()
                return False
        except Exception as exc:
            session.add(
                NotificationLog(
                    giveaway_id=giveaway_id,
                    chat_id=chat_id,
                    notification_type=notification_type,
                    status=NotificationStatus.FAILED,
                    error_message=str(exc),
                )
            )
            await session.flush()
            return False

    @staticmethod
    async def notify_admins_donation(
        bot: Bot,
        session: AsyncSession,
        donor: User,
        amount: int,
    ) -> None:
        admins = await AdminService.list_admins(session)
        msg = (
            f"⭐ <b>Новый донат!</b>\n\n"
            f"От: {format_user_label(donor, donor.id)}\n"
            f"Сумма: <b>{amount} ⭐</b>"
        )
        for admin, _ in admins:
            await NotificationService.send_user_message(
                bot, session, admin.user_id, msg, notification_type="admin_donation"
            )
            await asyncio.sleep(0.05)

    @staticmethod
    async def notify_admins_sponsor(
        bot: Bot,
        session: AsyncSession,
        giveaway: Giveaway,
        sponsor: GiveawaySponsor,
        actor: Optional[User],
        reply_markup: Optional[InlineKeyboardMarkup] = None,
    ) -> None:
        admins = await AdminService.list_admins(session)
        header = "📩 <b>Заявка спонсора по ссылке</b>" if sponsor.pending_approval else "🤝 <b>Подключён спонсор по ссылке</b>"
        ref_str = (
            f"@{escape_html(sponsor.channel_username)}"
            if sponsor.channel_username
            else (escape_html(sponsor.invite_link) if sponsor.invite_link else f"<code>{sponsor.channel_id}</code>")
        )
        msg = (
            f"{header}\n\n"
            f"🎯 Розыгрыш: <b>#{giveaway.id} {escape_html(giveaway.title)}</b>\n"
            f"📢 Канал: <b>{escape_html(sponsor.channel_title)}</b> ({ref_str})\n"
            f"👤 От: {format_user_label(actor, sponsor.added_by)}"
        )
        for admin, _ in admins:
            await NotificationService.send_user_message(
                bot,
                session,
                admin.user_id,
                msg,
                giveaway_id=giveaway.id,
                notification_type="admin_sponsor_invite",
                reply_markup=reply_markup,
            )
            await asyncio.sleep(0.05)

    @staticmethod
    async def notify_draw_results(
        bot: Bot,
        session: AsyncSession,
        giveaway: Giveaway,
        winners: list[Winner],
        is_reroll: bool = False,
    ) -> None:
        notify_dm = await SettingsService.get_bool(session, "notify_winners_dm")
        notify_channel = await SettingsService.get_bool(session, "notify_channel_results")

        winner_lines: list[str] = []
        for win in sorted(winners, key=lambda item: item.position):
            user = await session.get(User, win.user_id)
            winner_lines.append(f"{win.position}. {format_user_label(user, win.user_id)}")

            if notify_dm:
                dm_text = (
                    f"🏆 <b>Поздравляем! Вы победили в розыгрыше!</b>\n\n"
                    f"🎯 {escape_html(giveaway.title)}\n"
                    f"🥇 Место: <b>#{win.position}</b>\n\n"
                    f"Организатор скоро свяжется с вами."
                )
                sent = await NotificationService.send_user_message(
                    bot,
                    session,
                    win.user_id,
                    dm_text,
                    giveaway_id=giveaway.id,
                    notification_type="winner_dm",
                )
                if sent:
                    win.notified_at = utcnow()
                await asyncio.sleep(0.05)

        if notify_channel:
            header = "🔄 <b>Повторные итоги розыгрыша</b>" if is_reroll else "🏆 <b>Итоги розыгрыша</b>"
            if winner_lines:
                channel_text = f"{header}\n\n<b>Победители:</b>\n" + "\n".join(winner_lines)
            else:
                channel_text = f"{header}\n\nПодходящих участников не нашлось."

            pubs = await GiveawayService.list_publications(session, giveaway.id)
            sent_channels: set[int] = set()
            for pub in pubs:
                if pub.channel_id in sent_channels:
                    continue
                sent_channels.add(pub.channel_id)
                ok = await NotificationService.send_user_message(
                    bot,
                    session,
                    pub.channel_id,
                    channel_text,
                    giveaway_id=giveaway.id,
                    notification_type="channel_results",
                    reply_to_message_id=pub.message_id,
                )
                if not ok:
                    await NotificationService.send_user_message(
                        bot,
                        session,
                        pub.channel_id,
                        channel_text,
                        giveaway_id=giveaway.id,
                        notification_type="channel_results",
                    )
                await asyncio.sleep(0.05)

            if giveaway.publish_channel_id and giveaway.publish_channel_id not in sent_channels:
                await NotificationService.send_user_message(
                    bot,
                    session,
                    giveaway.publish_channel_id,
                    channel_text,
                    giveaway_id=giveaway.id,
                    notification_type="channel_results",
                    reply_to_message_id=giveaway.publish_message_id,
                )

        await GiveawayService.refresh_published_button(bot, session, giveaway)

        admins = await AdminService.list_admins(session)
        summary = (
            f"{'🔄 Реролл' if is_reroll else '🏁 Итоги'}: "
            f"<b>{escape_html(giveaway.title)}</b>\n"
        )
        summary += "\n" + "\n".join(winner_lines) if winner_lines else "\nПобедители не выбраны."

        for admin, _ in admins:
            await NotificationService.send_user_message(
                bot,
                session,
                admin.user_id,
                summary,
                giveaway_id=giveaway.id,
                notification_type="admin_draw_summary",
            )
            await asyncio.sleep(0.05)

    @staticmethod
    async def broadcast_copy(bot: Bot, from_chat_id: int, message_id: int) -> tuple[int, int]:
        async with async_session_factory() as session:
            user_ids = list(
                (
                    await session.execute(
                        select(User.id).where(
                            User.is_banned.is_(False),
                            User.is_bot_blocked.is_(False),
                        )
                    )
                )
                .scalars()
                .all()
            )

        sent = 0
        failed = 0
        blocked_ids: list[int] = []

        for uid in user_ids:
            try:
                await bot.copy_message(chat_id=uid, from_chat_id=from_chat_id, message_id=message_id)
                sent += 1
                await asyncio.sleep(0.05)
            except TelegramRetryAfter as exc:
                await asyncio.sleep(exc.retry_after + 0.5)
                try:
                    await bot.copy_message(chat_id=uid, from_chat_id=from_chat_id, message_id=message_id)
                    sent += 1
                except Exception:
                    failed += 1
            except TelegramForbiddenError:
                failed += 1
                blocked_ids.append(uid)
            except Exception:
                failed += 1

        if blocked_ids:
            async with async_session_factory() as session:
                for uid in blocked_ids:
                    usr = await session.get(User, uid)
                    if usr is not None:
                        usr.is_bot_blocked = True
                await session.commit()

        return sent, failed


class WinnerService:
    @staticmethod
    async def list_winners(
        session: AsyncSession,
        giveaway_id: int,
        only_active: bool = True,
    ) -> list[tuple[Winner, Optional[User]]]:
        stmt = (
            select(Winner, User)
            .outerjoin(User, Winner.user_id == User.id)
            .where(Winner.giveaway_id == giveaway_id)
        )
        if only_active:
            stmt = stmt.where(Winner.status == WinnerStatus.ACTIVE)
        stmt = stmt.order_by(Winner.draw_round.desc(), Winner.position.asc())
        rows = (await session.execute(stmt)).all()
        return [(row[0], row[1]) for row in rows]

    @staticmethod
    def _weighted_pick_one(pool: list[Participant], rng: secrets.SystemRandom) -> Participant:
        weights = [max(1, p.total_chances) for p in pool]
        total_weight = sum(weights)
        threshold = rng.uniform(0, total_weight)
        cumulative = 0.0
        for participant, weight in zip(pool, weights):
            cumulative += weight
            if threshold <= cumulative:
                return participant
        return pool[-1]

    @staticmethod
    async def draw_winners(
        bot: Bot,
        session: AsyncSession,
        giveaway: Giveaway,
        draw_type: DrawType,
        drawn_by: Optional[int] = None,
        reroll_winner_id: Optional[int] = None,
    ) -> list[Winner]:
        if giveaway.status == GiveawayStatus.DRAWING:
            raise ValueError("Выбор победителей уже выполняется.")

        prev_status = giveaway.status
        giveaway.status = GiveawayStatus.DRAWING
        await session.flush()

        try:
            max_round = await session.scalar(
                select(func.max(Winner.draw_round)).where(Winner.giveaway_id == giveaway.id)
            ) or 0
            next_round = max_round + 1

            positions: list[int]
            if reroll_winner_id is not None:
                target = await session.get(Winner, reroll_winner_id)
                if target is None or target.giveaway_id != giveaway.id:
                    raise ValueError("Победитель не найден.")
                target.status = WinnerStatus.REROLLED
                positions = [target.position]
            elif draw_type == DrawType.REROLL:
                existing_active = (
                    await session.execute(
                        select(Winner).where(
                            Winner.giveaway_id == giveaway.id,
                            Winner.status == WinnerStatus.ACTIVE,
                        )
                    )
                ).scalars().all()
                for win in existing_active:
                    win.status = WinnerStatus.REROLLED
                positions = list(range(1, giveaway.winners_count + 1))
            else:
                active_count = await session.scalar(
                    select(func.count(Winner.id)).where(
                        Winner.giveaway_id == giveaway.id,
                        Winner.status == WinnerStatus.ACTIVE,
                    )
                ) or 0
                if active_count > 0:
                    raise ValueError("Победители уже выбраны. Используйте реролл.")
                positions = list(range(1, giveaway.winners_count + 1))

            excluded_ids = set(
                (
                    await session.execute(
                        select(Winner.user_id).where(Winner.giveaway_id == giveaway.id)
                    )
                ).scalars().all()
            )

            stmt = (
                select(Participant)
                .join(User, Participant.user_id == User.id)
                .where(
                    Participant.giveaway_id == giveaway.id,
                    Participant.is_disqualified.is_(False),
                    User.is_banned.is_(False),
                )
            )
            all_eligible = list((await session.execute(stmt)).scalars().all())
            pool = [p for p in all_eligible if p.user_id not in excluded_ids]

            recheck_subs = await SettingsService.get_bool(session, "recheck_subs_before_draw")
            rng = secrets.SystemRandom()
            created_winners: list[Winner] = []

            for pos in positions:
                chosen: Optional[Participant] = None
                while pool:
                    candidate = WinnerService._weighted_pick_one(pool, rng)
                    pool.remove(candidate)
                    if recheck_subs:
                        is_sub, _ = await SubscriptionService.check_user_subscriptions(
                            bot, session, giveaway.id, candidate.user_id
                        )
                        if not is_sub:
                            await AntiFraudService.log_event(
                                session,
                                user_id=candidate.user_id,
                                giveaway_id=giveaway.id,
                                event_type="unsubscribed_before_draw",
                                severity=AntiFraudSeverity.MEDIUM,
                                details="Отписался от спонсоров до итогов",
                                action_taken="skipped_in_draw",
                            )
                            continue
                    chosen = candidate
                    break

                if chosen is None:
                    break

                winner = Winner(
                    giveaway_id=giveaway.id,
                    participant_id=chosen.id,
                    user_id=chosen.user_id,
                    draw_round=next_round,
                    position=pos,
                    draw_type=draw_type,
                    status=WinnerStatus.ACTIVE,
                    drawn_by=drawn_by,
                )
                session.add(winner)
                created_winners.append(winner)

            giveaway.status = GiveawayStatus.COMPLETED
            giveaway.completed_at = utcnow()
            await session.flush()
            return created_winners
        except Exception:
            giveaway.status = prev_status
            await session.flush()
            raise


class StatisticsService:
    @staticmethod
    async def get_global_stats(session: AsyncSession) -> dict[str, int]:
        return {
            "users_total": await session.scalar(select(func.count(User.id))) or 0,
            "users_banned": await session.scalar(
                select(func.count(User.id)).where(User.is_banned.is_(True))
            ) or 0,
            "users_blocked": await session.scalar(
                select(func.count(User.id)).where(User.is_bot_blocked.is_(True))
            ) or 0,
            "giveaways_active": await session.scalar(
                select(func.count(Giveaway.id)).where(Giveaway.status == GiveawayStatus.ACTIVE)
            ) or 0,
            "giveaways_draft": await session.scalar(
                select(func.count(Giveaway.id)).where(Giveaway.status == GiveawayStatus.DRAFT)
            ) or 0,
            "giveaways_completed": await session.scalar(
                select(func.count(Giveaway.id)).where(Giveaway.status == GiveawayStatus.COMPLETED)
            ) or 0,
            "participants_total": await session.scalar(select(func.count(Participant.id))) or 0,
            "stars_total": int(
                await session.scalar(select(func.coalesce(func.sum(Donation.amount), 0))) or 0
            ),
            "channels_total": await session.scalar(
                select(func.count(BotChannel.channel_id)).where(BotChannel.bot_is_admin.is_(True))
            ) or 0,
        }

    @staticmethod
    async def get_giveaway_counts(session: AsyncSession, giveaway_id: int) -> dict[str, int]:
        participants_active = await session.scalar(
            select(func.count(Participant.id)).where(
                Participant.giveaway_id == giveaway_id,
                Participant.is_disqualified.is_(False),
            )
        ) or 0
        sponsors_count = await session.scalar(
            select(func.count(GiveawaySponsor.id)).where(
                GiveawaySponsor.giveaway_id == giveaway_id,
                GiveawaySponsor.is_active.is_(True),
                GiveawaySponsor.pending_approval.is_(False),
            )
        ) or 0
        sponsors_pending = await session.scalar(
            select(func.count(GiveawaySponsor.id)).where(
                GiveawaySponsor.giveaway_id == giveaway_id,
                GiveawaySponsor.pending_approval.is_(True),
            )
        ) or 0
        publications_count = await session.scalar(
            select(func.count(GiveawayPublication.id)).where(
                GiveawayPublication.giveaway_id == giveaway_id
            )
        ) or 0
        refs_confirmed = await session.scalar(
            select(func.count(Referral.id)).where(
                Referral.giveaway_id == giveaway_id,
                Referral.status == ReferralStatus.CONFIRMED,
            )
        ) or 0
        return {
            "participants": participants_active,
            "sponsors": sponsors_count,
            "sponsors_pending": sponsors_pending,
            "publications": publications_count,
            "referrals": refs_confirmed,
        }


class SchedulerService:
    def __init__(self, bot: Bot, interval_seconds: int = 20) -> None:
        self._bot = bot
        self._interval = interval_seconds
        self._task: Optional[asyncio.Task[None]] = None
        self._stop_event = asyncio.Event()

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop_event.clear()
            self._task = asyncio.create_task(self._loop(), name="giveaway_scheduler")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _loop(self) -> None:
        logger.info("Giveaway scheduler started")
        while not self._stop_event.is_set():
            try:
                await self._process_due_giveaways()
            except Exception as exc:
                logger.exception("Scheduler iteration error: %s", exc)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._interval)
            except asyncio.TimeoutError:
                continue

    async def _process_due_giveaways(self) -> None:
        now = utcnow()
        async with async_session_factory() as session:
            stmt = select(Giveaway.id).where(
                Giveaway.status == GiveawayStatus.ACTIVE,
                Giveaway.auto_draw.is_(True),
                Giveaway.ends_at <= now,
            )
            due_ids = list((await session.execute(stmt)).scalars().all())

        for gw_id in due_ids:
            async with async_session_factory() as session:
                try:
                    giveaway = await session.get(Giveaway, gw_id)
                    if (
                        giveaway is None
                        or giveaway.status != GiveawayStatus.ACTIVE
                        or not giveaway.auto_draw
                        or ensure_utc(giveaway.ends_at) > utcnow()
                    ):
                        continue

                    winners = await WinnerService.draw_winners(
                        self._bot,
                        session,
                        giveaway,
                        draw_type=DrawType.AUTO,
                    )
                    await session.commit()
                    await NotificationService.notify_draw_results(
                        self._bot,
                        session,
                        giveaway,
                        winners,
                        is_reroll=False,
                    )
                    await session.commit()
                    logger.info("Auto-draw completed for giveaway %s (%d winners)", gw_id, len(winners))
                except Exception as exc:
                    await session.rollback()
                    logger.exception("Auto-draw failed for giveaway %s: %s", gw_id, exc)