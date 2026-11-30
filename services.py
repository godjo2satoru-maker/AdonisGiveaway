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
from sqlalchemy import desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    Admin,
    AdminRole,
    AntiFraudEvent,
    AntiFraudSeverity,
    BotSetting,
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
    "notify_referrer_bonus": "1",
}


def escape_html(value: str) -> str:
    return html.escape(value or "", quote=False)


def get_zoneinfo(tz_name: str) -> ZoneInfo:
    try:
        return ZoneInfo(tz_name)
    except Exception:
        return ZoneInfo("UTC")


def parse_local_datetime(text_value: str, tz_name: str) -> datetime:
    cleaned = text_value.strip()
    formats = ("%d.%m.%Y %H:%M", "%Y-%m-%d %H:%M", "%d.%m.%y %H:%M")
    parsed: Optional[datetime] = None
    for fmt in formats:
        try:
            parsed = datetime.strptime(cleaned, fmt)
            break
        except ValueError:
            continue
    if parsed is None:
        raise ValueError("Формат даты: ДД.ММ.ГГГГ ЧЧ:ММ (например, 25.12.2026 18:00)")
    local_dt = parsed.replace(tzinfo=get_zoneinfo(tz_name))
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


def build_giveaway_post_text(
    giveaway: Giveaway,
    tz_name: str,
    participants_count: Optional[int] = None,
) -> str:
    lines = [f"🎉 <b>{escape_html(giveaway.title)}</b>"]
    if giveaway.description:
        lines.append(f"\n{escape_html(giveaway.description)}")
    if giveaway.prizes_text:
        lines.append(f"\n🎁 <b>Призы:</b>\n{escape_html(giveaway.prizes_text)}")
    lines.append(f"\n🏆 <b>Победителей:</b> {giveaway.winners_count}")
    lines.append(f"⏰ <b>Итоги:</b> {format_local_datetime(giveaway.ends_at, tz_name)} ({escape_html(tz_name)})")
    if participants_count is not None:
        lines.append(f"👥 <b>Участников:</b> {participants_count}")
    if giveaway.referral_enabled:
        lines.append(f"🔗 <b>Реферальный бонус:</b> +{giveaway.referral_bonus_chances} шанс(а) за друга")
    return "\n".join(lines)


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


class GiveawayService:
    @staticmethod
    async def create(
        session: AsyncSession,
        created_by: int,
        title: str,
        description: str,
        prizes_text: str,
        winners_count: int,
        ends_at: datetime,
        media_file_id: Optional[str] = None,
        media_type: MediaType = MediaType.NONE,
        auto_draw: bool = True,
        referral_enabled: bool = True,
        referral_bonus_chances: int = 1,
        max_referral_chances: Optional[int] = None,
        status: GiveawayStatus = GiveawayStatus.DRAFT,
    ) -> Giveaway:
        code = generate_public_code()
        while (
            await session.scalar(select(Giveaway.id).where(Giveaway.public_code == code))
        ) is not None:
            code = generate_public_code()

        giveaway = Giveaway(
            public_code=code,
            title=title.strip(),
            description=description.strip(),
            prizes_text=prizes_text.strip(),
            media_file_id=media_file_id,
            media_type=media_type,
            winners_count=max(1, winners_count),
            status=status,
            ends_at=ensure_utc(ends_at),
            auto_draw=auto_draw,
            referral_enabled=referral_enabled,
            referral_bonus_chances=max(1, referral_bonus_chances),
            max_referral_chances=max_referral_chances,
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
                return False, "Бот должен быть администратором в канале для публикации."
        except Exception as exc:
            return False, f"Не удалось проверить права бота в канале: {exc}"

        tz_name = await SettingsService.get(session, "timezone")
        participants_count = await session.scalar(
            select(func.count(Participant.id)).where(
                Participant.giveaway_id == giveaway.id,
                Participant.is_disqualified.is_(False),
            )
        ) or 0
        post_text = build_giveaway_post_text(giveaway, tz_name, participants_count)
        deep_link = build_deep_link(me.username or "", giveaway.public_code)
        markup = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🎉 Участвовать в розыгрыше", url=deep_link)]
            ]
        )

        try:
            if giveaway.media_file_id and giveaway.media_type == MediaType.PHOTO:
                sent = await bot.send_photo(chat.id, giveaway.media_file_id, caption=post_text, reply_markup=markup)
            elif giveaway.media_file_id and giveaway.media_type == MediaType.VIDEO:
                sent = await bot.send_video(chat.id, giveaway.media_file_id, caption=post_text, reply_markup=markup)
            elif giveaway.media_file_id and giveaway.media_type == MediaType.ANIMATION:
                sent = await bot.send_animation(chat.id, giveaway.media_file_id, caption=post_text, reply_markup=markup)
            else:
                sent = await bot.send_message(chat.id, post_text, reply_markup=markup)
        except Exception as exc:
            return False, f"Ошибка публикации поста: {exc}"

        giveaway.publish_channel_id = chat.id
        giveaway.publish_message_id = sent.message_id
        if giveaway.status == GiveawayStatus.DRAFT:
            giveaway.status = GiveawayStatus.ACTIVE
        await session.flush()
        return True, f"Розыгрыш опубликован в канале «{escape_html(chat.title or str(chat.id))}»."

    @staticmethod
    async def refresh_published_post(bot: Bot, session: AsyncSession, giveaway: Giveaway) -> bool:
        if not giveaway.publish_channel_id or not giveaway.publish_message_id:
            return False
        me = await bot.get_me()
        tz_name = await SettingsService.get(session, "timezone")
        participants_count = await session.scalar(
            select(func.count(Participant.id)).where(
                Participant.giveaway_id == giveaway.id,
                Participant.is_disqualified.is_(False),
            )
        ) or 0
        post_text = build_giveaway_post_text(giveaway, tz_name, participants_count)
        if giveaway.status == GiveawayStatus.ACTIVE:
            deep_link = build_deep_link(me.username or "", giveaway.public_code)
            markup: Optional[InlineKeyboardMarkup] = InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="🎉 Участвовать в розыгрыше", url=deep_link)]
                ]
            )
        else:
            markup = None
            if giveaway.status == GiveawayStatus.COMPLETED:
                post_text += "\n\n🏁 <b>Розыгрыш завершён!</b>"
            elif giveaway.status == GiveawayStatus.CANCELLED:
                post_text += "\n\n🚫 <b>Розыгрыш отменён.</b>"

        try:
            if giveaway.media_type != MediaType.NONE and giveaway.media_file_id:
                await bot.edit_message_caption(
                    chat_id=giveaway.publish_channel_id,
                    message_id=giveaway.publish_message_id,
                    caption=post_text,
                    reply_markup=markup,
                )
            else:
                await bot.edit_message_text(
                    chat_id=giveaway.publish_channel_id,
                    message_id=giveaway.publish_message_id,
                    text=post_text,
                    reply_markup=markup,
                )
            return True
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower():
                return True
            logger.warning("Failed to refresh post for giveaway %s: %s", giveaway.id, exc)
            return False
        except Exception as exc:
            logger.warning("Failed to refresh post for giveaway %s: %s", giveaway.id, exc)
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
                return None, "Добавьте бота администратором в канал-спонсор, иначе проверка подписок не сработает."
        except Exception as exc:
            return None, f"Бот не имеет доступа к каналу-спонсору: {exc}"

        existing = await session.scalar(
            select(GiveawaySponsor).where(
                GiveawaySponsor.giveaway_id == giveaway_id,
                GiveawaySponsor.channel_id == chat.id,
            )
        )
        if existing is not None:
            return None, "Этот канал уже добавлен в спонсоры данного розыгрыша."

        invite_link = custom_link
        if not invite_link:
            if chat.username:
                invite_link = f"https://t.me/{chat.username}"
            elif chat.invite_link:
                invite_link = chat.invite_link
            else:
                try:
                    exported = await bot.export_chat_invite_link(chat.id)
                    invite_link = exported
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
                logger.warning(
                    "Subscription check failed for channel %s user %s: %s",
                    sponsor.channel_id,
                    user_id,
                    exc,
                )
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
            await AntiFraudService.log_event(
                session,
                user_id=referred_id,
                giveaway_id=giveaway_id,
                event_type="self_referral_attempt",
                severity=AntiFraudSeverity.MEDIUM,
                action_taken="rejected",
            )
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
                    details=f"Confirmed referrals in last hour: {recent_count} (limit {max_per_hour})",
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
    referrer_notified_id: Optional[int] = None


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
            return JoinResult(False, False, "Этот розыгрыш сейчас неактивен.")

        if ensure_utc(giveaway.ends_at) <= utcnow():
            return JoinResult(False, False, "Время приёма заявок в этом розыгрыше уже истекло.")

        existing = await ParticipantService.get_participant(session, giveaway.id, user.id)
        if existing is not None:
            if existing.is_disqualified:
                return JoinResult(False, True, "Вы дисквалифицированы из этого розыгрыша.", participant=existing)
            return JoinResult(True, True, "Вы уже участвуете в этом розыгрыше!", participant=existing)

        all_sub, missing = await SubscriptionService.check_user_subscriptions(
            bot, session, giveaway.id, user.id
        )
        if not all_sub:
            return JoinResult(
                False,
                False,
                "Для участия подпишитесь на все каналы спонсоров и нажмите «Проверить подписку».",
                missing_sponsors=missing,
            )

        valid_referrer_participant: Optional[Participant] = None
        if giveaway.referral_enabled and referrer_id is not None and referrer_id != user.id:
            ref_participant = await ParticipantService.get_participant(session, giveaway.id, referrer_id)
            if ref_participant is not None and not ref_participant.is_disqualified:
                valid_referrer_participant = ref_participant

        now = utcnow()
        participant = Participant(
            giveaway_id=giveaway.id,
            user_id=user.id,
            invited_by_user_id=valid_referrer_participant.user_id if valid_referrer_participant else None,
            base_chances=1,
            bonus_chances=0,
            subscription_verified_at=now,
            joined_at=now,
        )
        session.add(participant)
        await session.flush()

        referrer_to_notify: Optional[int] = None
        if valid_referrer_participant is not None:
            allowed, reject_reason = await AntiFraudService.check_referral_allowed(
                session, giveaway.id, valid_referrer_participant.user_id, user.id
            )
            if allowed:
                bonus = max(1, giveaway.referral_bonus_chances)
                if giveaway.max_referral_chances is not None:
                    remaining_cap = max(
                        0, giveaway.max_referral_chances - valid_referrer_participant.bonus_chances
                    )
                    awarded = min(bonus, remaining_cap)
                else:
                    awarded = bonus

                valid_referrer_participant.bonus_chances += awarded
                session.add(
                    Referral(
                        giveaway_id=giveaway.id,
                        referrer_id=valid_referrer_participant.user_id,
                        referred_id=user.id,
                        status=ReferralStatus.CONFIRMED,
                        chances_awarded=awarded,
                        confirmed_at=now,
                    )
                )
                if awarded > 0:
                    referrer_to_notify = valid_referrer_participant.user_id
            else:
                if reject_reason != "self_referral" and reject_reason != "duplicate_referral":
                    session.add(
                        Referral(
                            giveaway_id=giveaway.id,
                            referrer_id=valid_referrer_participant.user_id,
                            referred_id=user.id,
                            status=ReferralStatus.REJECTED,
                            chances_awarded=0,
                            rejection_reason=reject_reason,
                        )
                    )
            await session.flush()

        if referrer_to_notify is not None:
            if await SettingsService.get_bool(session, "notify_referrer_bonus"):
                await NotificationService.send_user_message(
                    bot,
                    session,
                    referrer_to_notify,
                    f"🔗 По вашей ссылке в розыгрыше <b>{escape_html(giveaway.title)}</b> "
                    f"зарегистрировался новый участник!\n"
                    f"Ваши текущие шансы: <b>{valid_referrer_participant.total_chances}</b>.",
                    giveaway_id=giveaway.id,
                    notification_type="referral_bonus",
                )

        return JoinResult(
            True,
            False,
            "Поздравляем! Вы успешно зарегистрированы в розыгрыше.",
            participant=participant,
            referrer_notified_id=referrer_to_notify,
        )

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
                    f"🎯 <b>Розыгрыш:</b> {escape_html(giveaway.title)}\n"
                    f"🥇 <b>Место:</b> #{win.position}\n"
                )
                if giveaway.prizes_text:
                    dm_text += f"🎁 <b>Призы:</b>\n{escape_html(giveaway.prizes_text)}\n"
                dm_text += "\nОжидайте связи от организатора для получения приза."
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
                f"🔄 <b>Повторные итоги розыгрыша «{escape_html(giveaway.title)}»</b>"
                if is_reroll
                else f"🏆 <b>Итоги розыгрыша «{escape_html(giveaway.title)}»</b>"
            )
            if winner_lines:
                channel_text = f"{header}\n\n<b>Победители:</b>\n" + "\n".join(winner_lines)
            else:
                channel_text = f"{header}\n\nК сожалению, подходящих участников не нашлось."
            await NotificationService.send_user_message(
                bot,
                session,
                giveaway.publish_channel_id,
                channel_text,
                giveaway_id=giveaway.id,
                notification_type="channel_results",
            )

        await GiveawayService.refresh_published_post(bot, session, giveaway)

        admins = await AdminService.list_admins(session)
        summary = (
            f"{'🔄 Реролл' if is_reroll else '🏁 Завершён'} розыгрыш "
            f"<b>{escape_html(giveaway.title)}</b> (ID {giveaway.id}).\n"
        )
        if winner_lines:
            summary += "\n<b>Победители:</b>\n" + "\n".join(winner_lines)
        else:
            summary += "\nПобедители не выбраны (нет подходящих участников)."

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
            raise ValueError("Выбор победителей для этого розыгрыша уже выполняется.")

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
                    raise ValueError("Указанный победитель не найден.")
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
                    raise ValueError("Победители уже выбраны. Используйте повторный розыгрыш (реролл).")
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
                                details="Кандидат отписался от спонсоров до подведения итогов",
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
            "referrals_confirmed": await session.scalar(
                select(func.count(Referral.id)).where(Referral.status == ReferralStatus.CONFIRMED)
            ) or 0,
            "antifraud_events": await session.scalar(select(func.count(AntiFraudEvent.id))) or 0,
        }

    @staticmethod
    async def get_giveaway_stats(session: AsyncSession, giveaway_id: int) -> dict[str, object]:
        participants_active = await session.scalar(
            select(func.count(Participant.id)).where(
                Participant.giveaway_id == giveaway_id,
                Participant.is_disqualified.is_(False),
            )
        ) or 0
        participants_disq = await session.scalar(
            select(func.count(Participant.id)).where(
                Participant.giveaway_id == giveaway_id,
                Participant.is_disqualified.is_(True),
            )
        ) or 0
        total_chances = await session.scalar(
            select(func.coalesce(func.sum(Participant.base_chances + Participant.bonus_chances), 0)).where(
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
        refs_rejected = await session.scalar(
            select(func.count(Referral.id)).where(
                Referral.giveaway_id == giveaway_id,
                Referral.status == ReferralStatus.REJECTED,
            )
        ) or 0
        antifraud_count = await session.scalar(
            select(func.count(AntiFraudEvent.id)).where(AntiFraudEvent.giveaway_id == giveaway_id)
        ) or 0
        winners_active = await session.scalar(
            select(func.count(Winner.id)).where(
                Winner.giveaway_id == giveaway_id,
                Winner.status == WinnerStatus.ACTIVE,
            )
        ) or 0

        top_refs_stmt = (
            select(
                Referral.referrer_id,
                func.count(Referral.id).label("cnt"),
                User,
            )
            .outerjoin(User, Referral.referrer_id == User.id)
            .where(
                Referral.giveaway_id == giveaway_id,
                Referral.status == ReferralStatus.CONFIRMED,
            )
            .group_by(Referral.referrer_id, User.id)
            .order_by(desc("cnt"))
            .limit(5)
        )
        top_referrers = [(row[0], row[1], row[2]) for row in (await session.execute(top_refs_stmt)).all()]

        return {
            "participants_active": participants_active,
            "participants_disq": participants_disq,
            "total_chances": int(total_chances),
            "sponsors_count": sponsors_count,
            "refs_confirmed": refs_confirmed,
            "refs_rejected": refs_rejected,
            "antifraud_count": antifraud_count,
            "winners_active": winners_active,
            "top_referrers": top_referrers,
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