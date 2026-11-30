from __future__ import annotations

import asyncio
import html
import logging
import secrets
import string
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional
from zoneinfo import ZoneInfo

from aiogram import Bot
from aiogram.enums import ChatMemberStatus
from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy import desc, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    Admin,
    AdminRole,
    AntiFraudEvent,
    AntiFraudSeverity,
    BotSetting,
    Donation,
    DrawType,
    Giveaway,
    GiveawaySponsor,
    GiveawayStatus,
    MediaType,
    NotificationLog,
    NotificationStatus,
    Participant,
    Referral,
    ReferralStatus,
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
        raise ValueError("Формат: ДД.ММ.ГГГГ ЧЧ:ММ (например, 17.12.2026 10:00 или 17.12 10:00)")
    tz = get_zoneinfo(tz_name)
    if used_fmt == "%d.%m %H:%M":
        now_local = utcnow().astimezone(tz)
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


def build_deep_link(bot_username: str, public_code: str, referrer_id: Optional[int] = None) -> str:
    if referrer_id is not None:
        return f"https://t.me/{bot_username}?start=g_{public_code}_r_{referrer_id}"
    return f"https://t.me/{bot_username}?start=g_{public_code}"


def parse_start_payload(payload: Optional[str]) -> tuple[Optional[str], Optional[int]]:
    if not payload:
        return None, None
    cleaned = payload.strip()
    if not cleaned.startswith("g_"):
        return None, None
    parts = cleaned.split("_")
    if len(parts) == 2:
        return parts[1], None
    if len(parts) == 4 and parts[2] == "r" and parts[3].isdigit():
        return parts[1], int(parts[3])
    return None, None


def get_giveaway_post_html(giveaway: Giveaway) -> str:
    if giveaway.description:
        return giveaway.description
    return f"🎉 <b>{escape_html(giveaway.title)}</b>"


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
    ) -> Donation:
        donation = Donation(
            user_id=user_id,
            amount=amount,
            currency=currency,
            telegram_payment_charge_id=charge_id,
            payload=payload,
        )
        session.add(donation)
        await session.flush()
        return donation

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
    ) -> Giveaway:
        code = generate_public_code()
        while (
            await session.scalar(select(Giveaway.id).where(Giveaway.public_code == code))
        ) is not None:
            code = generate_public_code()

        giveaway = Giveaway(
            public_code=code,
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
    async def get_by_id(session: AsyncSession, giveaway_id: int) -> Optional[Giveaway]:
        return await session.get(Giveaway, giveaway_id)

    @staticmethod
    async def get_by_code(session: AsyncSession, public_code: str) -> Optional[Giveaway]:
        stmt = select(Giveaway).where(Giveaway.public_code == public_code)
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
    async def _channel_markup(
        bot: Bot,
        session: AsyncSession,
        giveaway: Giveaway,
    ) -> Optional[InlineKeyboardMarkup]:
        if giveaway.status != GiveawayStatus.ACTIVE:
            return None
        me = await bot.get_me()
        participants_count = await session.scalar(
            select(func.count(Participant.id)).where(
                Participant.giveaway_id == giveaway.id,
                Participant.is_disqualified.is_(False),
            )
        ) or 0
        deep_link = build_deep_link(me.username or "", giveaway.public_code)
        btn_label = f"🎉 Участвовать ({participants_count})" if participants_count > 0 else "🎉 Участвовать"
        return InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text=btn_label, url=deep_link)]]
        )

    @staticmethod
    async def publish_to_channel(
        bot: Bot,
        session: AsyncSession,
        giveaway: Giveaway,
        channel_ref: str | int,
    ) -> tuple[bool, str]:
        try:
            chat = await bot.get_chat(channel_ref)
        except Exception as exc:
            return False, f"Канал не найден или недоступен: {exc}"

        me = await bot.get_me()
        try:
            bot_member = await bot.get_chat_member(chat.id, me.id)
            if bot_member.status not in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR):
                return False, "Добавьте бота администратором в канал для публикации."
        except Exception as exc:
            return False, f"Не удалось проверить права бота в канале: {exc}"

        if giveaway.status == GiveawayStatus.DRAFT:
            giveaway.status = GiveawayStatus.ACTIVE
            await session.flush()

        post_html = get_giveaway_post_html(giveaway)
        markup = await GiveawayService._channel_markup(bot, session, giveaway)

        try:
            if giveaway.media_file_id and giveaway.media_type == MediaType.PHOTO:
                sent = await bot.send_photo(chat.id, giveaway.media_file_id, caption=post_html or None, reply_markup=markup)
            elif giveaway.media_file_id and giveaway.media_type == MediaType.VIDEO:
                sent = await bot.send_video(chat.id, giveaway.media_file_id, caption=post_html or None, reply_markup=markup)
            elif giveaway.media_file_id and giveaway.media_type == MediaType.ANIMATION:
                sent = await bot.send_animation(chat.id, giveaway.media_file_id, caption=post_html or None, reply_markup=markup)
            else:
                sent = await bot.send_message(chat.id, post_html, reply_markup=markup)
        except Exception as exc:
            return False, f"Ошибка публикации поста: {exc}"

        giveaway.publish_channel_id = chat.id
        giveaway.publish_message_id = sent.message_id
        await session.flush()
        return True, f"Пост опубликован в канале «{escape_html(chat.title or str(chat.id))}»."

    @staticmethod
    async def refresh_published_button(bot: Bot, session: AsyncSession, giveaway: Giveaway) -> bool:
        if not giveaway.publish_channel_id or not giveaway.publish_message_id:
            return False
        markup = await GiveawayService._channel_markup(bot, session, giveaway)
        try:
            await bot.edit_message_reply_markup(
                chat_id=giveaway.publish_channel_id,
                message_id=giveaway.publish_message_id,
                reply_markup=markup,
            )
            return True
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower():
                return True
            logger.warning("Failed to refresh button for giveaway %s: %s", giveaway.id, exc)
            return False
        except Exception as exc:
            logger.warning("Failed to refresh button for giveaway %s: %s", giveaway.id, exc)
            return False


class SponsorService:
    @staticmethod
    async def list_sponsors(
        session: AsyncSession,
        giveaway_id: int,
        only_active: bool = False,
    ) -> list[GiveawaySponsor]:
        stmt = select(GiveawaySponsor).where(GiveawaySponsor.giveaway_id == giveaway_id)
        if only_active:
            stmt = stmt.where(GiveawaySponsor.is_active.is_(True))
        stmt = stmt.order_by(GiveawaySponsor.position.asc(), GiveawaySponsor.id.asc())
        return list((await session.execute(stmt)).scalars().all())

    @staticmethod
    async def add_sponsor(
        bot: Bot,
        session: AsyncSession,
        giveaway_id: int,
        channel_ref: str | int,
        custom_link: Optional[str] = None,
    ) -> tuple[Optional[GiveawaySponsor], str]:
        try:
            chat = await bot.get_chat(channel_ref)
        except Exception as exc:
            return None, f"Не удалось получить данные канала: {exc}"

        me = await bot.get_me()
        try:
            member = await bot.get_chat_member(chat.id, me.id)
            if member.status not in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR):
                return None, "Добавьте бота администратором в канал-спонсор."
        except Exception as exc:
            return None, f"Бот не имеет доступа к каналу: {exc}"

        existing = await session.scalar(
            select(GiveawaySponsor).where(
                GiveawaySponsor.giveaway_id == giveaway_id,
                GiveawaySponsor.channel_id == chat.id,
            )
        )
        if existing is not None:
            return None, "Этот канал уже добавлен в спонсоры."

        invite_link = custom_link
        if not invite_link:
            if chat.username:
                invite_link = f"https://t.me/{chat.username}"
            elif chat.invite_link:
                invite_link = chat.invite_link
            else:
                try:
                    invite_link = await bot.export_chat_invite_link(chat.id)
                except Exception:
                    invite_link = None

        count = await session.scalar(
            select(func.count(GiveawaySponsor.id)).where(GiveawaySponsor.giveaway_id == giveaway_id)
        ) or 0

        sponsor = GiveawaySponsor(
            giveaway_id=giveaway_id,
            channel_id=chat.id,
            channel_username=chat.username,
            channel_title=chat.title or str(chat.id),
            invite_link=invite_link,
            is_active=True,
            position=count,
        )
        session.add(sponsor)
        await session.flush()
        return sponsor, f"Спонсор «{escape_html(sponsor.channel_title)}» добавлен."

    @staticmethod
    async def toggle_sponsor(session: AsyncSession, sponsor_id: int) -> Optional[GiveawaySponsor]:
        sponsor = await session.get(GiveawaySponsor, sponsor_id)
        if sponsor is None:
            return None
        sponsor.is_active = not sponsor.is_active
        await session.flush()
        return sponsor

    @staticmethod
    async def delete_sponsor(session: AsyncSession, sponsor_id: int) -> bool:
        sponsor = await session.get(GiveawaySponsor, sponsor_id)
        if sponsor is None:
            return False
        await session.delete(sponsor)
        await session.flush()
        return True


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

        missing: list[GiveawaySponsor] = []
        for sponsor in sponsors:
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
                if not is_sub:
                    missing.append(sponsor)
            except (TelegramBadRequest, TelegramForbiddenError) as exc:
                logger.warning("Subscription check failed for %s user %s: %s", sponsor.channel_id, user_id, exc)
                missing.append(sponsor)
            except TelegramRetryAfter as exc:
                await asyncio.sleep(exc.retry_after)
                try:
                    member = await bot.get_chat_member(sponsor.channel_id, user_id)
                    if member.status not in (
                        ChatMemberStatus.MEMBER,
                        ChatMemberStatus.ADMINISTRATOR,
                        ChatMemberStatus.CREATOR,
                    ):
                        missing.append(sponsor)
                except Exception:
                    missing.append(sponsor)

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
    ) -> bool:
        try:
            await bot.send_message(chat_id, text_msg)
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
            await asyncio.sleep(exc.retry_after)
            try:
                await bot.send_message(chat_id, text_msg)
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

        if notify_channel and giveaway.publish_channel_id:
            header = (
                f"🔄 <b>Повторные итоги розыгрыша</b>"
                if is_reroll
                else f"🏆 <b>Итоги розыгрыша</b>"
            )
            if winner_lines:
                channel_text = f"{header}\n\n<b>Победители:</b>\n" + "\n".join(winner_lines)
            else:
                channel_text = f"{header}\n\nПодходящих участников не нашлось."
            await NotificationService.send_user_message(
                bot,
                session,
                giveaway.publish_channel_id,
                channel_text,
                giveaway_id=giveaway.id,
                notification_type="channel_results",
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