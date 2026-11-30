from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import defaultdict
from datetime import timedelta
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional

from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)
from aiogram.filters import BaseFilter, Command, CommandObject, CommandStart
from aiogram.filters.callback_data import CallbackData
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    ErrorEvent,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    TelegramObject,
    Update,
)
from aiogram.types import User as TgUser
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    Admin,
    AdminRole,
    AntiFraudEvent,
    DrawType,
    Giveaway,
    GiveawaySponsor,
    GiveawayStatus,
    MediaType,
    Participant,
    Referral,
    ReferralStatus,
    User,
    Winner,
    WinnerStatus,
    async_session_factory,
    close_db,
    ensure_utc,
    export_database_backup,
    init_db,
    parse_backup_bytes,
    restore_database_backup,
    settings,
    setup_logging,
    sync_superadmins,
    utcnow,
)
from services import (
    AdminService,
    GiveawayService,
    NotificationService,
    ParticipantService,
    SchedulerService,
    SettingsService,
    SponsorService,
    StatisticsService,
    WinnerService,
    build_deep_link,
    build_giveaway_post_text,
    escape_html,
    format_local_datetime,
    format_user_label,
    parse_local_datetime,
    parse_start_payload,
)

logger = logging.getLogger(__name__)
PAGE_SIZE = 6
MAX_BACKUP_BYTES = 20 * 1024 * 1024


class AdminFilter(BaseFilter):
    async def __call__(
        self,
        event: Message | CallbackQuery,
        session: AsyncSession,
    ) -> bool:
        if event.from_user is None:
            return False
        return await AdminService.is_admin(session, event.from_user.id)


class SuperAdminFilter(BaseFilter):
    async def __call__(
        self,
        event: Message | CallbackQuery,
        session: AsyncSession,
    ) -> bool:
        if event.from_user is None:
            return False
        return await AdminService.is_superadmin(session, event.from_user.id)


class DbSessionMiddleware(BaseMiddleware):
    async def __call__(
        self,
        handler: Callable[[TelegramObject, dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: dict[str, Any],
    ) -> Any:
        async with async_session_factory() as session:
            data["session"] = session
            try:
                result = await handler(event, data)
                await session.commit()
                return result
            except Exception:
                await session.rollback()
                raise


class UserContextMiddleware(BaseMiddleware):
    async def __call__(
        self,
        handler: Callable[[TelegramObject, dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: dict[str, Any],
    ) -> Any:
        tg_user: Optional[TgUser] = data.get("event_from_user")
        session: Optional[AsyncSession] = data.get("session")

        if tg_user is None or session is None or tg_user.is_bot:
            return await handler(event, data)

        user = await session.get(User, tg_user.id)
        now = utcnow()
        if user is None:
            user = User(
                id=tg_user.id,
                username=tg_user.username,
                first_name=tg_user.first_name or "User",
                last_name=tg_user.last_name,
                is_bot_blocked=False,
                last_activity_at=now,
            )
            session.add(user)
            await session.flush()
        else:
            user.username = tg_user.username
            user.first_name = tg_user.first_name or user.first_name
            user.last_name = tg_user.last_name
            user.is_bot_blocked = False
            user.last_activity_at = now

        if user.is_banned and user.id not in settings.superadmin_ids:
            if isinstance(event, Update):
                if event.callback_query:
                    await event.callback_query.answer("Доступ ограничен.", show_alert=True)
                elif event.message:
                    await event.message.answer("Доступ к боту ограничен.")
            return None

        data["db_user"] = user
        return await handler(event, data)


class ThrottlingMiddleware(BaseMiddleware):
    def __init__(self, rate_limit: float = 0.4) -> None:
        self._rate_limit = rate_limit
        self._locks: dict[int, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._last_cb: dict[int, float] = {}

    async def __call__(
        self,
        handler: Callable[[TelegramObject, dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: dict[str, Any],
    ) -> Any:
        tg_user: Optional[TgUser] = data.get("event_from_user")
        if tg_user is None or tg_user.is_bot:
            return await handler(event, data)

        user_id = tg_user.id
        if isinstance(event, Update) and event.callback_query is not None:
            now = time.monotonic()
            if now - self._last_cb.get(user_id, 0.0) < self._rate_limit:
                try:
                    await event.callback_query.answer()
                except Exception:
                    pass
                return None
            self._last_cb[user_id] = now

        async with self._locks[user_id]:
            return await handler(event, data)


class CreateGiveawayState(StatesGroup):
    title = State()
    description = State()
    prizes = State()
    media = State()
    winners_count = State()
    ends_at = State()
    referral_bonus = State()


class EditGiveawayState(StatesGroup):
    value = State()
    media = State()


class PublishState(StatesGroup):
    channel = State()


class SponsorState(StatesGroup):
    channel = State()


class AdminManageState(StatesGroup):
    add_user = State()


class SettingEditState(StatesGroup):
    value = State()


class BackupState(StatesGroup):
    waiting_file = State()


class MenuCB(CallbackData, prefix="m"):
    section: str
    page: int = 1


class UserGwCB(CallbackData, prefix="ug"):
    action: str
    gw_id: int
    ref_id: int = 0


class AdminGwCB(CallbackData, prefix="ag"):
    action: str
    gw_id: int
    extra: str = ""
    page: int = 1


class SponsorCB(CallbackData, prefix="sp"):
    action: str
    gw_id: int
    sp_id: int = 0


class ParticipantCB(CallbackData, prefix="pt"):
    action: str
    gw_id: int
    pt_id: int = 0
    page: int = 1


class WinnerCB(CallbackData, prefix="wn"):
    action: str
    gw_id: int
    win_id: int = 0


class SettingCB(CallbackData, prefix="st"):
    action: str
    key: str = ""


class AdminRoleCB(CallbackData, prefix="ar"):
    action: str
    uid: int = 0


class BackupCB(CallbackData, prefix="bk"):
    action: str


STATUS_LABELS: dict[GiveawayStatus, str] = {
    GiveawayStatus.DRAFT: "📝 Черновик",
    GiveawayStatus.ACTIVE: "🟢 Активен",
    GiveawayStatus.DRAWING: "⏳ Выбор победителей",
    GiveawayStatus.COMPLETED: "🏁 Завершён",
    GiveawayStatus.CANCELLED: "🚫 Отменён",
}


async def safe_edit_or_send(
    target: Message | CallbackQuery,
    text_msg: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> None:
    if isinstance(target, CallbackQuery):
        msg = target.message
        if msg is not None:
            if msg.photo or msg.video or msg.animation or msg.document:
                try:
                    await msg.delete()
                except Exception:
                    pass
                await msg.answer(text_msg, reply_markup=reply_markup)
            else:
                try:
                    await msg.edit_text(text_msg, reply_markup=reply_markup)
                except TelegramBadRequest as exc:
                    if "message is not modified" not in str(exc).lower():
                        await msg.answer(text_msg, reply_markup=reply_markup)
        return
    await target.answer(text_msg, reply_markup=reply_markup)


def cancel_kb(back_section: str = "home") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="❌ Отмена", callback_data=MenuCB(section=back_section).pack())]
        ]
    )


def admin_main_kb(is_superadmin: bool) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="➕ Создать розыгрыш", callback_data=MenuCB(section="create").pack())],
        [
            InlineKeyboardButton(text="🎯 Активные", callback_data=MenuCB(section="active", page=1).pack()),
            InlineKeyboardButton(text="🏁 Завершённые", callback_data=MenuCB(section="completed", page=1).pack()),
        ],
        [
            InlineKeyboardButton(text="👥 Участники", callback_data=MenuCB(section="participants", page=1).pack()),
            InlineKeyboardButton(text="📢 Спонсоры", callback_data=MenuCB(section="sponsors", page=1).pack()),
        ],
        [
            InlineKeyboardButton(text="🔗 Рефералы", callback_data=MenuCB(section="referrals", page=1).pack()),
            InlineKeyboardButton(text="📊 Статистика", callback_data=MenuCB(section="stats").pack()),
        ],
        [
            InlineKeyboardButton(text="⚙️ Настройки", callback_data=MenuCB(section="settings").pack()),
            InlineKeyboardButton(text="🛡 Админы", callback_data=MenuCB(section="admins").pack()),
        ],
    ]
    if is_superadmin:
        rows.append(
            [InlineKeyboardButton(text="💾 Бэкап и восстановление БД", callback_data=BackupCB(action="menu").pack())]
        )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def pagination_row(section: str, page: int, total_pages: int) -> list[InlineKeyboardButton]:
    row: list[InlineKeyboardButton] = []
    if page > 1:
        row.append(InlineKeyboardButton(text="◀️", callback_data=MenuCB(section=section, page=page - 1).pack()))
    row.append(InlineKeyboardButton(text=f"{page}/{total_pages}", callback_data=MenuCB(section="noop").pack()))
    if page < total_pages:
        row.append(InlineKeyboardButton(text="▶️", callback_data=MenuCB(section=section, page=page + 1).pack()))
    return row


def user_giveaway_kb(
    giveaway: Giveaway,
    is_participant: bool,
    missing_sponsors: Optional[list[GiveawaySponsor]] = None,
    ref_id: int = 0,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []

    if missing_sponsors:
        for idx, sp in enumerate(missing_sponsors, start=1):
            if sp.invite_link:
                rows.append([InlineKeyboardButton(text=f"📢 Подписаться: {sp.channel_title}", url=sp.invite_link)])
            elif sp.channel_username:
                rows.append(
                    [InlineKeyboardButton(text=f"📢 Подписаться: {sp.channel_title}", url=f"https://t.me/{sp.channel_username}")]
                )
            else:
                rows.append(
                    [InlineKeyboardButton(text=f"📢 Канал #{idx}: {sp.channel_title}", callback_data=MenuCB(section="noop").pack())]
                )

    if giveaway.status == GiveawayStatus.ACTIVE:
        if not is_participant:
            btn_text = "✅ Проверить подписку" if missing_sponsors else "🎉 Участвовать"
            rows.append(
                [InlineKeyboardButton(text=btn_text, callback_data=UserGwCB(action="join", gw_id=giveaway.id, ref_id=ref_id).pack())]
            )
        else:
            if giveaway.referral_enabled:
                rows.append(
                    [InlineKeyboardButton(text="🔗 Моя реферальная ссылка", callback_data=UserGwCB(action="ref", gw_id=giveaway.id).pack())]
                )

    rows.append(
        [InlineKeyboardButton(text="📊 Информация и шансы", callback_data=UserGwCB(action="info", gw_id=giveaway.id).pack())]
    )
    rows.append(
        [InlineKeyboardButton(text="📋 Все активные розыгрыши", callback_data=UserGwCB(action="list", gw_id=0).pack())]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


router = Router(name="main_router")
admin_router = Router(name="admin_router")
admin_router.message.filter(AdminFilter())
admin_router.callback_query.filter(AdminFilter())


async def render_user_giveaway_card(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    user_id: int,
    ref_id: int = 0,
    missing_sponsors: Optional[list[GiveawaySponsor]] = None,
    notice: Optional[str] = None,
) -> None:
    tz_name = await SettingsService.get(session, "timezone")
    participants_count = await session.scalar(
        select(func.count(Participant.id)).where(
            Participant.giveaway_id == giveaway.id,
            Participant.is_disqualified.is_(False),
        )
    ) or 0
    participant = await ParticipantService.get_participant(session, giveaway.id, user_id)
    is_joined = participant is not None and not participant.is_disqualified

    text_body = build_giveaway_post_text(giveaway, tz_name, participants_count)
    text_body += f"\n📌 <b>Статус:</b> {STATUS_LABELS[giveaway.status]}"

    if participant is not None:
        if participant.is_disqualified:
            text_body += "\n\n🚫 Вы дисквалифицированы из этого розыгрыша."
        else:
            text_body += f"\n\n✅ <b>Вы участвуете!</b> Ваших шансов: <b>{participant.total_chances}</b>"

    if notice:
        text_body += f"\n\nℹ️ {notice}"

    markup = user_giveaway_kb(giveaway, is_joined, missing_sponsors, ref_id=ref_id)

    if isinstance(target, Message) and giveaway.media_file_id and giveaway.media_type != MediaType.NONE:
        try:
            if giveaway.media_type == MediaType.PHOTO:
                await target.answer_photo(giveaway.media_file_id, caption=text_body, reply_markup=markup)
                return
            if giveaway.media_type == MediaType.VIDEO:
                await target.answer_video(giveaway.media_file_id, caption=text_body, reply_markup=markup)
                return
            if giveaway.media_type == MediaType.ANIMATION:
                await target.answer_animation(giveaway.media_file_id, caption=text_body, reply_markup=markup)
                return
        except Exception:
            pass

    await safe_edit_or_send(target, text_body, reply_markup=markup)


async def render_user_active_list(
    target: Message | CallbackQuery,
    session: AsyncSession,
    db_user: User,
) -> None:
    items, _ = await GiveawayService.list_by_statuses(session, [GiveawayStatus.ACTIVE], limit=10, offset=0)
    is_adm = await AdminService.is_admin(session, db_user.id)

    lines = [f"Привет, <b>{escape_html(db_user.first_name)}</b>!"]
    rows: list[list[InlineKeyboardButton]] = []

    if items:
        lines.append("\n🎯 <b>Активные розыгрыши:</b>")
        for gw in items:
            rows.append(
                [InlineKeyboardButton(text=f"🎁 {gw.title}", callback_data=UserGwCB(action="open", gw_id=gw.id).pack())]
            )
    else:
        lines.append("\nСейчас нет активных розыгрышей.")

    if is_adm:
        rows.append([InlineKeyboardButton(text="🛠 Открыть админ-панель", callback_data=MenuCB(section="home").pack())])

    markup = InlineKeyboardMarkup(inline_keyboard=rows) if rows else None
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=markup)


@router.message(CommandStart())
async def cmd_start(
    message: Message,
    command: CommandObject,
    session: AsyncSession,
    db_user: User,
    state: FSMContext,
) -> None:
    await state.clear()
    code, ref_id = parse_start_payload(command.args)
    if code:
        giveaway = await GiveawayService.get_by_code(session, code)
        if giveaway is None:
            await message.answer("Розыгрыш не найден или был удалён.")
            return
        if ref_id and ref_id != db_user.id:
            await state.update_data(pending_ref={str(giveaway.id): ref_id})
        await render_user_giveaway_card(message, session, giveaway, db_user.id, ref_id=ref_id or 0)
        return

    await render_user_active_list(message, session, db_user)


@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext) -> None:
    await state.clear()
    await message.answer("Текущее действие отменено.")


@router.callback_query(UserGwCB.filter(F.action == "list"))
async def cb_user_list(
    callback: CallbackQuery,
    session: AsyncSession,
    db_user: User,
) -> None:
    await callback.answer()
    await render_user_active_list(callback, session, db_user)


@router.callback_query(UserGwCB.filter(F.action == "open"))
async def cb_user_open(
    callback: CallbackQuery,
    callback_data: UserGwCB,
    session: AsyncSession,
    db_user: User,
) -> None:
    await callback.answer()
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return
    await render_user_giveaway_card(callback, session, giveaway, db_user.id, ref_id=callback_data.ref_id)


@router.callback_query(UserGwCB.filter(F.action == "join"))
async def cb_user_join(
    callback: CallbackQuery,
    callback_data: UserGwCB,
    bot: Bot,
    session: AsyncSession,
    db_user: User,
    state: FSMContext,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return

    ref_id: Optional[int] = callback_data.ref_id or None
    if ref_id is None:
        fsm_data = await state.get_data()
        pending = fsm_data.get("pending_ref", {})
        if isinstance(pending, dict):
            ref_id = pending.get(str(giveaway.id))

    result = await ParticipantService.register_participant(bot, session, giveaway, db_user, referrer_id=ref_id)
    if not result.ok and result.missing_sponsors:
        await callback.answer("Подпишитесь на каналы спонсоров!", show_alert=True)
        await render_user_giveaway_card(
            callback,
            session,
            giveaway,
            db_user.id,
            ref_id=ref_id or 0,
            missing_sponsors=result.missing_sponsors,
            notice=result.message,
        )
        return

    if not result.ok:
        await callback.answer(result.message, show_alert=True)
        return

    await callback.answer(result.message, show_alert=not result.already_joined)
    if not result.already_joined:
        await GiveawayService.refresh_published_post(bot, session, giveaway)

    await render_user_giveaway_card(callback, session, giveaway, db_user.id, notice=result.message)


@router.callback_query(UserGwCB.filter(F.action == "ref"))
async def cb_user_ref(
    callback: CallbackQuery,
    callback_data: UserGwCB,
    bot: Bot,
    session: AsyncSession,
    db_user: User,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return
    if not giveaway.referral_enabled:
        await callback.answer("Реферальная система в этом розыгрыше отключена.", show_alert=True)
        return

    participant = await ParticipantService.get_participant(session, giveaway.id, db_user.id)
    if participant is None or participant.is_disqualified:
        await callback.answer("Сначала примите участие в розыгрыше.", show_alert=True)
        return

    invited_count = await session.scalar(
        select(func.count(Referral.id)).where(
            Referral.giveaway_id == giveaway.id,
            Referral.referrer_id == db_user.id,
            Referral.status == ReferralStatus.CONFIRMED,
        )
    ) or 0

    me = await bot.get_me()
    ref_link = build_deep_link(me.username or "", giveaway.public_code, referrer_id=db_user.id)
    cap_text = (
        f" (лимит бонусов: {giveaway.max_referral_chances})"
        if giveaway.max_referral_chances is not None
        else ""
    )
    text_msg = (
        f"🔗 <b>Реферальная программа — {escape_html(giveaway.title)}</b>\n\n"
        f"Приглашайте друзей по своей ссылке и получайте "
        f"<b>+{giveaway.referral_bonus_chances}</b> шанс(а) за каждого участника{cap_text}.\n\n"
        f"👥 Приглашено друзей: <b>{invited_count}</b>\n"
        f"🎟 Ваши шансы: <b>{participant.total_chances}</b> "
        f"(база: {participant.base_chances}, бонус: {participant.bonus_chances})\n\n"
        f"<b>Ваша ссылка:</b>\n<code>{ref_link}</code>"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="⬅️ Назад к розыгрышу", callback_data=UserGwCB(action="open", gw_id=giveaway.id).pack())]
        ]
    )
    await callback.answer()
    await safe_edit_or_send(callback, text_msg, reply_markup=kb)


@router.callback_query(UserGwCB.filter(F.action == "info"))
async def cb_user_info(
    callback: CallbackQuery,
    callback_data: UserGwCB,
    session: AsyncSession,
    db_user: User,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return

    stats = await StatisticsService.get_giveaway_stats(session, giveaway.id)
    participant = await ParticipantService.get_participant(session, giveaway.id, db_user.id)
    tz_name = await SettingsService.get(session, "timezone")

    lines = [
        f"📊 <b>Информация о розыгрыше «{escape_html(giveaway.title)}»</b>",
        f"\n📌 Статус: {STATUS_LABELS[giveaway.status]}",
        f"⏰ Итоги: {format_local_datetime(giveaway.ends_at, tz_name)} ({escape_html(tz_name)})",
        f"👥 Участников: <b>{stats['participants_active']}</b>",
        f"🎟 Всего шансов в пуле: <b>{stats['total_chances']}</b>",
        f"🏆 Победителей: <b>{giveaway.winners_count}</b>",
    ]
    if participant and not participant.is_disqualified and stats["total_chances"]:
        chance_pct = (participant.total_chances / int(stats["total_chances"])) * 100
        lines.append(f"\n🎫 Ваши шансы: <b>{participant.total_chances}</b> (~{chance_pct:.2f}%)")

    if giveaway.status == GiveawayStatus.COMPLETED:
        winners = await WinnerService.list_winners(session, giveaway.id, only_active=True)
        if winners:
            lines.append("\n🏆 <b>Победители:</b>")
            for win, usr in winners:
                lines.append(f"{win.position}. {format_user_label(usr, win.user_id)}")

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="⬅️ Назад", callback_data=UserGwCB(action="open", gw_id=giveaway.id).pack())]
        ]
    )
    await callback.answer()
    await safe_edit_or_send(callback, "\n".join(lines), reply_markup=kb)


async def render_admin_home(
    target: Message | CallbackQuery,
    session: AsyncSession,
    user_id: int,
) -> None:
    stats = await StatisticsService.get_global_stats(session)
    is_sa = await AdminService.is_superadmin(session, user_id)
    text_msg = (
        f"🛠 <b>Панель управления Giveaway-ботом</b>\n\n"
        f"🟢 Активных розыгрышей: <b>{stats['giveaways_active']}</b> (черновиков: {stats['giveaways_draft']})\n"
        f"🏁 Завершённых: <b>{stats['giveaways_completed']}</b>\n"
        f"👤 Пользователей: <b>{stats['users_total']}</b> | Участий: <b>{stats['participants_total']}</b>"
    )
    await safe_edit_or_send(target, text_msg, reply_markup=admin_main_kb(is_sa))


@admin_router.message(Command("admin"))
async def cmd_admin(message: Message, session: AsyncSession, state: FSMContext) -> None:
    await state.clear()
    await render_admin_home(message, session, message.from_user.id)


@admin_router.callback_query(MenuCB.filter(F.section == "noop"))
async def cb_noop(callback: CallbackQuery) -> None:
    await callback.answer()


@admin_router.callback_query(MenuCB.filter(F.section == "home"))
async def cb_admin_home(callback: CallbackQuery, session: AsyncSession, state: FSMContext) -> None:
    await state.clear()
    await callback.answer()
    await render_admin_home(callback, session, callback.from_user.id)


@admin_router.callback_query(MenuCB.filter(F.section == "create"))
async def cb_create_start(callback: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await state.set_state(CreateGiveawayState.title)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "➕ <b>Создание розыгрыша — Шаг 1/7</b>\n\nВведите <b>название</b> розыгрыша:",
        reply_markup=cancel_kb("home"),
    )


@admin_router.message(CreateGiveawayState.title)
async def st_create_title(message: Message, state: FSMContext) -> None:
    text_val = (message.text or "").strip()
    if len(text_val) < 2 or len(text_val) > 200:
        await message.answer("Название должно быть от 2 до 200 символов. Попробуйте ещё раз:", reply_markup=cancel_kb())
        return
    await state.update_data(title=text_val)
    await state.set_state(CreateGiveawayState.description)
    await message.answer(
        "➕ <b>Шаг 2/7</b>\n\nВведите <b>описание</b> розыгрыша (или отправьте <code>-</code> чтобы пропустить):",
        reply_markup=cancel_kb(),
    )


@admin_router.message(CreateGiveawayState.description)
async def st_create_description(message: Message, state: FSMContext) -> None:
    text_val = (message.text or "").strip()
    desc = "" if text_val == "-" else text_val
    await state.update_data(description=desc)
    await state.set_state(CreateGiveawayState.prizes)
    await message.answer(
        "➕ <b>Шаг 3/7</b>\n\nОпишите <b>призы</b> (например: 1 место — iPhone, 2 место — Telegram Premium):",
        reply_markup=cancel_kb(),
    )


@admin_router.message(CreateGiveawayState.prizes)
async def st_create_prizes(message: Message, state: FSMContext) -> None:
    text_val = (message.text or "").strip()
    prizes = "" if text_val == "-" else text_val
    await state.update_data(prizes_text=prizes)
    await state.set_state(CreateGiveawayState.media)
    await message.answer(
        "➕ <b>Шаг 4/7</b>\n\nОтправьте <b>фото, видео или GIF</b> для поста розыгрыша "
        "(или отправьте <code>-</code> без медиа):",
        reply_markup=cancel_kb(),
    )


@admin_router.message(CreateGiveawayState.media)
async def st_create_media(message: Message, state: FSMContext) -> None:
    media_file_id: Optional[str] = None
    media_type = MediaType.NONE

    if message.photo:
        media_file_id = message.photo[-1].file_id
        media_type = MediaType.PHOTO
    elif message.video:
        media_file_id = message.video.file_id
        media_type = MediaType.VIDEO
    elif message.animation:
        media_file_id = message.animation.file_id
        media_type = MediaType.ANIMATION
    elif (message.text or "").strip() == "-":
        media_file_id = None
        media_type = MediaType.NONE
    else:
        await message.answer(
            "Отправьте фото/видео/GIF или символ <code>-</code> чтобы пропустить:",
            reply_markup=cancel_kb(),
        )
        return

    await state.update_data(media_file_id=media_file_id, media_type=media_type.value)
    await state.set_state(CreateGiveawayState.winners_count)
    await message.answer(
        "➕ <b>Шаг 5/7</b>\n\nВведите <b>количество победителей</b> (целое число от 1 до 500):",
        reply_markup=cancel_kb(),
    )


@admin_router.message(CreateGiveawayState.winners_count)
async def st_create_winners(message: Message, state: FSMContext, session: AsyncSession) -> None:
    raw = (message.text or "").strip()
    if not raw.isdigit() or not (1 <= int(raw) <= 500):
        await message.answer("Введите целое число от 1 до 500:", reply_markup=cancel_kb())
        return
    await state.update_data(winners_count=int(raw))
    await state.set_state(CreateGiveawayState.ends_at)
    tz_name = await SettingsService.get(session, "timezone")
    example_dt = format_local_datetime(utcnow() + timedelta(days=3), tz_name)
    await message.answer(
        f"➕ <b>Шаг 6/7</b>\n\nВведите <b>дату и время завершения</b> в часовом поясе "
        f"<b>{escape_html(tz_name)}</b>.\nФормат: <code>ДД.ММ.ГГГГ ЧЧ:ММ</code>\n"
        f"Пример: <code>{example_dt}</code>",
        reply_markup=cancel_kb(),
    )


@admin_router.message(CreateGiveawayState.ends_at)
async def st_create_ends_at(message: Message, state: FSMContext, session: AsyncSession) -> None:
    tz_name = await SettingsService.get(session, "timezone")
    try:
        ends_utc = parse_local_datetime(message.text or "", tz_name)
    except ValueError as exc:
        await message.answer(str(exc), reply_markup=cancel_kb())
        return
    if ends_utc <= utcnow() + timedelta(minutes=1):
        await message.answer("Дата завершения должна быть в будущем. Введите снова:", reply_markup=cancel_kb())
        return

    await state.update_data(ends_at=ends_utc.isoformat())
    await state.set_state(CreateGiveawayState.referral_bonus)
    await message.answer(
        "➕ <b>Шаг 7/7</b>\n\nСколько <b>бонусных шансов</b> давать за каждого приглашённого друга?\n"
        "Введите число (например, <code>1</code>) или <code>0</code> чтобы отключить реферальную систему:",
        reply_markup=cancel_kb(),
    )


@admin_router.message(CreateGiveawayState.referral_bonus)
async def st_create_finish(message: Message, state: FSMContext, session: AsyncSession) -> None:
    raw = (message.text or "").strip()
    if not raw.isdigit() or int(raw) > 100:
        await message.answer("Введите целое число от 0 до 100:", reply_markup=cancel_kb())
        return

    bonus = int(raw)
    data = await state.get_data()
    await state.clear()

    from datetime import datetime

    giveaway = await GiveawayService.create(
        session=session,
        created_by=message.from_user.id,
        title=data["title"],
        description=data["description"],
        prizes_text=data["prizes_text"],
        media_file_id=data.get("media_file_id"),
        media_type=MediaType(data.get("media_type", MediaType.NONE.value)),
        winners_count=data["winners_count"],
        ends_at=datetime.fromisoformat(data["ends_at"]),
        auto_draw=True,
        referral_enabled=bonus > 0,
        referral_bonus_chances=max(1, bonus),
        status=GiveawayStatus.DRAFT,
    )
    await render_admin_giveaway_card(message, session, giveaway, notice="Розыгрыш создан как черновик! Добавьте спонсоров и опубликуйте его.")


async def render_admin_giveaway_list(
    target: Message | CallbackQuery,
    session: AsyncSession,
    section: str,
    statuses: list[GiveawayStatus],
    title_header: str,
    target_action: str,
    page: int = 1,
) -> None:
    offset = (page - 1) * PAGE_SIZE
    items, total = await GiveawayService.list_by_statuses(session, statuses, limit=PAGE_SIZE, offset=offset)
    total_pages = max(1, math.ceil(total / PAGE_SIZE))

    rows: list[list[InlineKeyboardButton]] = []
    for gw in items:
        badge = STATUS_LABELS[gw.status].split()[0]
        if target_action == "participants":
            cb = ParticipantCB(action="list", gw_id=gw.id, page=1).pack()
        elif target_action == "sponsors":
            cb = SponsorCB(action="list", gw_id=gw.id).pack()
        elif target_action == "referrals":
            cb = AdminGwCB(action="ref_menu", gw_id=gw.id).pack()
        else:
            cb = AdminGwCB(action="view", gw_id=gw.id).pack()
        rows.append([InlineKeyboardButton(text=f"{badge} #{gw.id} {gw.title[:32]}", callback_data=cb)])

    if total_pages > 1:
        rows.append(pagination_row(section, page, total_pages))
    rows.append([InlineKeyboardButton(text="⬅️ В главное меню", callback_data=MenuCB(section="home").pack())])

    text_msg = f"{title_header}\nВсего: <b>{total}</b>" if items else f"{title_header}\n\nСписок пуст."
    await safe_edit_or_send(target, text_msg, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(MenuCB.filter(F.section == "active"))
async def cb_admin_active(callback: CallbackQuery, callback_data: MenuCB, session: AsyncSession) -> None:
    await callback.answer()
    await render_admin_giveaway_list(
        callback,
        session,
        section="active",
        statuses=[GiveawayStatus.ACTIVE, GiveawayStatus.DRAFT, GiveawayStatus.DRAWING],
        title_header="🎯 <b>Активные розыгрыши и черновики</b>",
        target_action="view",
        page=callback_data.page,
    )


@admin_router.callback_query(MenuCB.filter(F.section == "completed"))
async def cb_admin_completed(callback: CallbackQuery, callback_data: MenuCB, session: AsyncSession) -> None:
    await callback.answer()
    await render_admin_giveaway_list(
        callback,
        session,
        section="completed",
        statuses=[GiveawayStatus.COMPLETED, GiveawayStatus.CANCELLED],
        title_header="🏁 <b>Завершённые и отменённые розыгрыши</b>",
        target_action="view",
        page=callback_data.page,
    )


@admin_router.callback_query(MenuCB.filter(F.section == "participants"))
async def cb_admin_participants_pick(callback: CallbackQuery, callback_data: MenuCB, session: AsyncSession) -> None:
    await callback.answer()
    await render_admin_giveaway_list(
        callback,
        session,
        section="participants",
        statuses=[GiveawayStatus.ACTIVE, GiveawayStatus.COMPLETED, GiveawayStatus.DRAFT],
        title_header="👥 <b>Участники — выберите розыгрыш</b>",
        target_action="participants",
        page=callback_data.page,
    )


@admin_router.callback_query(MenuCB.filter(F.section == "sponsors"))
async def cb_admin_sponsors_pick(callback: CallbackQuery, callback_data: MenuCB, session: AsyncSession) -> None:
    await callback.answer()
    await render_admin_giveaway_list(
        callback,
        session,
        section="sponsors",
        statuses=[GiveawayStatus.ACTIVE, GiveawayStatus.DRAFT],
        title_header="📢 <b>Спонсоры — выберите розыгрыш</b>",
        target_action="sponsors",
        page=callback_data.page,
    )


@admin_router.callback_query(MenuCB.filter(F.section == "referrals"))
async def cb_admin_referrals_pick(callback: CallbackQuery, callback_data: MenuCB, session: AsyncSession) -> None:
    await callback.answer()
    await render_admin_giveaway_list(
        callback,
        session,
        section="referrals",
        statuses=[GiveawayStatus.ACTIVE, GiveawayStatus.DRAFT, GiveawayStatus.COMPLETED],
        title_header="🔗 <b>Реферальная система — выберите розыгрыш</b>",
        target_action="referrals",
        page=callback_data.page,
    )


async def render_admin_giveaway_card(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    notice: Optional[str] = None,
) -> None:
    tz_name = await SettingsService.get(session, "timezone")
    stats = await StatisticsService.get_giveaway_stats(session, giveaway.id)
    lines = [
        f"🎯 <b>Розыгрыш #{giveaway.id}: {escape_html(giveaway.title)}</b>",
        f"📌 Статус: <b>{STATUS_LABELS[giveaway.status]}</b>",
        f"🔑 Код: <code>{giveaway.public_code}</code>",
        f"🏆 Победителей: <b>{giveaway.winners_count}</b> | Автовыбор: <b>{'Да' if giveaway.auto_draw else 'Нет'}</b>",
        f"⏰ Итоги: <b>{format_local_datetime(giveaway.ends_at, tz_name)}</b> ({escape_html(tz_name)})",
        f"👥 Участников: <b>{stats['participants_active']}</b> (шансов: {stats['total_chances']})",
        f"📢 Спонсоров: <b>{stats['sponsors_count']}</b> | 🔗 Рефералов: <b>{stats['refs_confirmed']}</b>",
        f"🖼 Медиа: <b>{giveaway.media_type.value}</b>",
    ]
    if giveaway.publish_channel_id:
        lines.append(f"📡 Опубликован в канале: <code>{giveaway.publish_channel_id}</code>")
    if notice:
        lines.append(f"\nℹ️ {notice}")

    rows: list[list[InlineKeyboardButton]] = []
    if giveaway.status in (GiveawayStatus.DRAFT, GiveawayStatus.ACTIVE):
        rows.append(
            [
                InlineKeyboardButton(text="✏️ Редактировать", callback_data=AdminGwCB(action="edit_menu", gw_id=giveaway.id).pack()),
                InlineKeyboardButton(text="📢 Спонсоры", callback_data=SponsorCB(action="list", gw_id=giveaway.id).pack()),
            ]
        )
        pub_label = "📡 Обновить пост" if giveaway.publish_channel_id else "📡 Опубликовать в канал"
        rows.append(
            [
                InlineKeyboardButton(text=pub_label, callback_data=AdminGwCB(action="publish", gw_id=giveaway.id).pack()),
                InlineKeyboardButton(text="🔗 Ссылка для участия", callback_data=AdminGwCB(action="link", gw_id=giveaway.id).pack()),
            ]
        )
        if giveaway.status == GiveawayStatus.DRAFT:
            rows.append(
                [InlineKeyboardButton(text="▶️ Активировать без канала", callback_data=AdminGwCB(action="activate", gw_id=giveaway.id).pack())]
            )
        if giveaway.status == GiveawayStatus.ACTIVE:
            rows.append(
                [InlineKeyboardButton(text="🎲 Выбрать победителей сейчас", callback_data=WinnerCB(action="draw_confirm", gw_id=giveaway.id).pack())]
            )

    rows.append(
        [
            InlineKeyboardButton(text="👥 Участники", callback_data=ParticipantCB(action="list", gw_id=giveaway.id, page=1).pack()),
            InlineKeyboardButton(text="🔗 Рефералы", callback_data=AdminGwCB(action="ref_menu", gw_id=giveaway.id).pack()),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(text="📊 Статистика", callback_data=AdminGwCB(action="stats", gw_id=giveaway.id).pack()),
            InlineKeyboardButton(text="🏆 Победители", callback_data=WinnerCB(action="list", gw_id=giveaway.id).pack()),
        ]
    )
    if giveaway.status in (GiveawayStatus.DRAFT, GiveawayStatus.ACTIVE):
        rows.append(
            [InlineKeyboardButton(text="🚫 Отменить розыгрыш", callback_data=AdminGwCB(action="cancel_gw", gw_id=giveaway.id).pack())]
        )

    back_sec = "completed" if giveaway.status in (GiveawayStatus.COMPLETED, GiveawayStatus.CANCELLED) else "active"
    rows.append([InlineKeyboardButton(text="⬅️ Назад к списку", callback_data=MenuCB(section=back_sec, page=1).pack())])
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(AdminGwCB.filter(F.action == "view"))
async def cb_admin_gw_view(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return
    await callback.answer()
    await render_admin_giveaway_card(callback, session, giveaway)


@admin_router.callback_query(AdminGwCB.filter(F.action == "activate"))
async def cb_admin_gw_activate(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return
    giveaway.status = GiveawayStatus.ACTIVE
    await session.flush()
    await callback.answer("Розыгрыш активирован!")
    await render_admin_giveaway_card(callback, session, giveaway, notice="Розыгрыш переведён в статус «Активен».")


@admin_router.callback_query(AdminGwCB.filter(F.action == "link"))
async def cb_admin_gw_link(callback: CallbackQuery, callback_data: AdminGwCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return
    me = await bot.get_me()
    link = build_deep_link(me.username or "", giveaway.public_code)
    await callback.answer()
    await render_admin_giveaway_card(callback, session, giveaway, notice=f"Прямая ссылка:\n<code>{link}</code>")


@admin_router.callback_query(AdminGwCB.filter(F.action == "cancel_gw"))
async def cb_admin_gw_cancel(callback: CallbackQuery, callback_data: AdminGwCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return
    giveaway.status = GiveawayStatus.CANCELLED
    await session.flush()
    await GiveawayService.refresh_published_post(bot, session, giveaway)
    await callback.answer("Розыгрыш отменён.")
    await render_admin_giveaway_card(callback, session, giveaway, notice="Розыгрыш отменён.")


@admin_router.callback_query(AdminGwCB.filter(F.action == "publish"))
async def cb_admin_gw_publish(
    callback: CallbackQuery,
    callback_data: AdminGwCB,
    bot: Bot,
    session: AsyncSession,
    state: FSMContext,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return

    if giveaway.publish_channel_id and giveaway.publish_message_id:
        ok = await GiveawayService.refresh_published_post(bot, session, giveaway)
        msg = "Опубликованный пост обновлён." if ok else "Не удалось обновить пост. Можно опубликовать заново."
        await callback.answer(msg, show_alert=not ok)
        await render_admin_giveaway_card(callback, session, giveaway, notice=msg)
        return

    await state.set_state(PublishState.channel)
    await state.update_data(gw_id=giveaway.id)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "📡 <b>Публикация розыгрыша в канал</b>\n\n"
        "Отправьте <code>@username</code> канала, его числовой ID (<code>-100...</code>) "
        "или перешлите любое сообщение из этого канала.\n"
        "Бот должен быть добавлен в канал как администратор.",
        reply_markup=cancel_kb("active"),
    )


@admin_router.message(PublishState.channel)
async def st_publish_channel(message: Message, state: FSMContext, bot: Bot, session: AsyncSession) -> None:
    data = await state.get_data()
    giveaway = await GiveawayService.get_by_id(session, data["gw_id"])
    if giveaway is None:
        await state.clear()
        await message.answer("Розыгрыш не найден.")
        return

    channel_ref: str | int
    if message.forward_from_chat is not None:
        channel_ref = message.forward_from_chat.id
    else:
        raw = (message.text or "").strip()
        if not raw:
            await message.answer("Укажите @username, ID канала или перешлите пост из канала:", reply_markup=cancel_kb("active"))
            return
        channel_ref = int(raw) if raw.lstrip("-").isdigit() else raw

    ok, info = await GiveawayService.publish_to_channel(bot, session, giveaway, channel_ref)
    if not ok:
        await message.answer(f"❌ {info}\n\nПопробуйте ещё раз:", reply_markup=cancel_kb("active"))
        return

    await state.clear()
    await render_admin_giveaway_card(message, session, giveaway, notice=f"✅ {info}")


@admin_router.callback_query(AdminGwCB.filter(F.action == "edit_menu"))
async def cb_edit_menu(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return
    await callback.answer()
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="📝 Название", callback_data=AdminGwCB(action="edit_f", gw_id=giveaway.id, extra="title").pack()),
                InlineKeyboardButton(text="📄 Описание", callback_data=AdminGwCB(action="edit_f", gw_id=giveaway.id, extra="description").pack()),
            ],
            [
                InlineKeyboardButton(text="🎁 Призы", callback_data=AdminGwCB(action="edit_f", gw_id=giveaway.id, extra="prizes_text").pack()),
                InlineKeyboardButton(text="🖼 Медиа", callback_data=AdminGwCB(action="edit_f", gw_id=giveaway.id, extra="media").pack()),
            ],
            [
                InlineKeyboardButton(text="🏆 Кол-во победителей", callback_data=AdminGwCB(action="edit_f", gw_id=giveaway.id, extra="winners_count").pack()),
                InlineKeyboardButton(text="⏰ Дата завершения", callback_data=AdminGwCB(action="edit_f", gw_id=giveaway.id, extra="ends_at").pack()),
            ],
            [
                InlineKeyboardButton(
                    text=f"🤖 Автовыбор: {'ВКЛ' if giveaway.auto_draw else 'ВЫКЛ'}",
                    callback_data=AdminGwCB(action="toggle_auto", gw_id=giveaway.id).pack(),
                )
            ],
            [InlineKeyboardButton(text="⬅️ Назад к розыгрышу", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())],
        ]
    )
    await safe_edit_or_send(callback, f"✏️ <b>Редактирование розыгрыша #{giveaway.id}</b>\n\nВыберите параметр:", reply_markup=kb)


@admin_router.callback_query(AdminGwCB.filter(F.action == "toggle_auto"))
async def cb_toggle_auto(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    giveaway.auto_draw = not giveaway.auto_draw
    await session.flush()
    await callback.answer("Сохранено")
    await cb_edit_menu(callback, callback_data, session)


@admin_router.callback_query(AdminGwCB.filter(F.action == "edit_f"))
async def cb_edit_field(callback: CallbackQuery, callback_data: AdminGwCB, state: FSMContext, session: AsyncSession) -> None:
    field = callback_data.extra
    await state.update_data(gw_id=callback_data.gw_id, field=field)
    await callback.answer()

    if field == "media":
        await state.set_state(EditGiveawayState.media)
        await safe_edit_or_send(
            callback,
            "Отправьте новое фото, видео или GIF (либо <code>-</code> чтобы удалить медиа):",
            reply_markup=cancel_kb("active"),
        )
        return

    await state.set_state(EditGiveawayState.value)
    prompts = {
        "title": "Введите новое <b>название</b> розыгрыша:",
        "description": "Введите новое <b>описание</b> (или <code>-</code> чтобы очистить):",
        "prizes_text": "Введите новый текст <b>призов</b> (или <code>-</code> чтобы очистить):",
        "winners_count": "Введите новое <b>количество победителей</b> (целое число от 1 до 500):",
        "ends_at": f"Введите новую <b>дату завершения</b> ({await SettingsService.get(session, 'timezone')}) в формате <code>ДД.ММ.ГГГГ ЧЧ:ММ</code>:",
        "ref_bonus": "Введите <b>бонус шансов за 1 реферала</b> (число от 1 до 100):",
        "ref_max": "Введите <b>максимум бонусных шансов</b> с рефералов (или <code>0</code> без лимита):",
    }
    await safe_edit_or_send(callback, prompts.get(field, "Введите новое значение:"), reply_markup=cancel_kb("active"))


@admin_router.message(EditGiveawayState.media)
async def st_edit_media(message: Message, state: FSMContext, bot: Bot, session: AsyncSession) -> None:
    data = await state.get_data()
    giveaway = await GiveawayService.get_by_id(session, data["gw_id"])
    if giveaway is None:
        await state.clear()
        return

    if message.photo:
        giveaway.media_file_id = message.photo[-1].file_id
        giveaway.media_type = MediaType.PHOTO
    elif message.video:
        giveaway.media_file_id = message.video.file_id
        giveaway.media_type = MediaType.VIDEO
    elif message.animation:
        giveaway.media_file_id = message.animation.file_id
        giveaway.media_type = MediaType.ANIMATION
    elif (message.text or "").strip() == "-":
        giveaway.media_file_id = None
        giveaway.media_type = MediaType.NONE
    else:
        await message.answer("Отправьте фото/видео/GIF или <code>-</code>:", reply_markup=cancel_kb("active"))
        return

    await session.flush()
    await state.clear()
    await render_admin_giveaway_card(message, session, giveaway, notice="Медиафайл обновлён.")


@admin_router.message(EditGiveawayState.value)
async def st_edit_value(message: Message, state: FSMContext, bot: Bot, session: AsyncSession) -> None:
    data = await state.get_data()
    giveaway = await GiveawayService.get_by_id(session, data["gw_id"])
    if giveaway is None:
        await state.clear()
        return

    field = data["field"]
    raw = (message.text or "").strip()

    if field == "title":
        if len(raw) < 2 or len(raw) > 200:
            await message.answer("Название должно быть от 2 до 200 символов:")
            return
        giveaway.title = raw
    elif field == "description":
        giveaway.description = "" if raw == "-" else raw
    elif field == "prizes_text":
        giveaway.prizes_text = "" if raw == "-" else raw
    elif field == "winners_count":
        if not raw.isdigit() or not (1 <= int(raw) <= 500):
            await message.answer("Введите целое число от 1 до 500:")
            return
        giveaway.winners_count = int(raw)
    elif field == "ends_at":
        tz_name = await SettingsService.get(session, "timezone")
        try:
            ends_utc = parse_local_datetime(raw, tz_name)
        except ValueError as exc:
            await message.answer(str(exc))
            return
        giveaway.ends_at = ends_utc
    elif field == "ref_bonus":
        if not raw.isdigit() or not (1 <= int(raw) <= 100):
            await message.answer("Введите число от 1 до 100:")
            return
        giveaway.referral_bonus_chances = int(raw)
    elif field == "ref_max":
        if not raw.isdigit():
            await message.answer("Введите целое число (0 — без лимита):")
            return
        val = int(raw)
        giveaway.max_referral_chances = None if val == 0 else val

    await session.flush()
    await GiveawayService.refresh_published_post(bot, session, giveaway)
    await state.clear()
    await render_admin_giveaway_card(message, session, giveaway, notice="Изменения сохранены.")


async def render_sponsors_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    notice: Optional[str] = None,
) -> None:
    sponsors = await SponsorService.list_sponsors(session, giveaway.id, only_active=False)
    lines = [f"📢 <b>Спонсоры розыгрыша #{giveaway.id}: {escape_html(giveaway.title)}</b>"]
    if not sponsors:
        lines.append("\nСпонсоры пока не добавлены. Участие доступно без проверки подписок.")
    else:
        lines.append("")
        for sp in sponsors:
            st = "🟢" if sp.is_active else "⚪️"
            uname = f"@{sp.channel_username}" if sp.channel_username else f"ID {sp.channel_id}"
            lines.append(f"{st} <b>{escape_html(sp.channel_title)}</b> ({escape_html(uname)})")
    if notice:
        lines.append(f"\nℹ️ {notice}")

    rows: list[list[InlineKeyboardButton]] = []
    for sp in sponsors:
        st_text = "Выкл" if sp.is_active else "Вкл"
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{'🟢' if sp.is_active else '⚪️'} {sp.channel_title[:22]} ({st_text})",
                    callback_data=SponsorCB(action="toggle", gw_id=giveaway.id, sp_id=sp.id).pack(),
                ),
                InlineKeyboardButton(
                    text="🗑",
                    callback_data=SponsorCB(action="del", gw_id=giveaway.id, sp_id=sp.id).pack(),
                ),
            ]
        )
    rows.append([InlineKeyboardButton(text="➕ Добавить спонсора", callback_data=SponsorCB(action="add", gw_id=giveaway.id).pack())])
    rows.append([InlineKeyboardButton(text="⬅️ Назад к розыгрышу", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())])
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(SponsorCB.filter(F.action == "list"))
async def cb_sponsor_list(callback: CallbackQuery, callback_data: SponsorCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return
    await callback.answer()
    await render_sponsors_menu(callback, session, giveaway)


@admin_router.callback_query(SponsorCB.filter(F.action == "add"))
async def cb_sponsor_add(callback: CallbackQuery, callback_data: SponsorCB, state: FSMContext) -> None:
    await state.set_state(SponsorState.channel)
    await state.update_data(gw_id=callback_data.gw_id)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "➕ <b>Добавление канала-спонсора</b>\n\n"
        "Отправьте <code>@username</code> канала, его ID (<code>-100...</code>) "
        "или перешлите сообщение из канала.\n"
        "Для приватного канала можно указать через пробел ссылку-приглашение: <code>-100123456 https://t.me/+...</code>\n\n"
        "Обязательно добавьте бота администратором в этот канал.",
        reply_markup=cancel_kb("sponsors"),
    )


@admin_router.message(SponsorState.channel)
async def st_sponsor_add(message: Message, state: FSMContext, bot: Bot, session: AsyncSession) -> None:
    data = await state.get_data()
    giveaway = await GiveawayService.get_by_id(session, data["gw_id"])
    if giveaway is None:
        await state.clear()
        return

    custom_link: Optional[str] = None
    channel_ref: str | int
    if message.forward_from_chat is not None:
        channel_ref = message.forward_from_chat.id
    else:
        parts = (message.text or "").strip().split()
        if not parts:
            await message.answer("Укажите @username, ID канала или перешлите пост:")
            return
        raw_ref = parts[0]
        channel_ref = int(raw_ref) if raw_ref.lstrip("-").isdigit() else raw_ref
        if len(parts) > 1 and parts[1].startswith("http"):
            custom_link = parts[1]

    sponsor, msg = await SponsorService.add_sponsor(bot, session, giveaway.id, channel_ref, custom_link=custom_link)
    if sponsor is None:
        await message.answer(f"❌ {msg}\n\nПопробуйте ещё раз:", reply_markup=cancel_kb("sponsors"))
        return

    await state.clear()
    await render_sponsors_menu(message, session, giveaway, notice=f"✅ {msg}")


@admin_router.callback_query(SponsorCB.filter(F.action == "toggle"))
async def cb_sponsor_toggle(callback: CallbackQuery, callback_data: SponsorCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await SponsorService.toggle_sponsor(session, callback_data.sp_id)
    await callback.answer("Статус спонсора изменён.")
    await render_sponsors_menu(callback, session, giveaway)


@admin_router.callback_query(SponsorCB.filter(F.action == "del"))
async def cb_sponsor_delete(callback: CallbackQuery, callback_data: SponsorCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await SponsorService.delete_sponsor(session, callback_data.sp_id)
    await callback.answer("Спонсор удалён.")
    await render_sponsors_menu(callback, session, giveaway)


async def render_participants_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    page: int = 1,
) -> None:
    offset = (page - 1) * PAGE_SIZE
    items, total = await ParticipantService.list_participants(session, giveaway.id, limit=PAGE_SIZE, offset=offset)
    total_pages = max(1, math.ceil(total / PAGE_SIZE))

    lines = [f"👥 <b>Участники — {escape_html(giveaway.title)}</b>\nВсего: <b>{total}</b>"]
    rows: list[list[InlineKeyboardButton]] = []

    for pt, usr in items:
        mark = "🚫" if pt.is_disqualified else "✅"
        name = usr.first_name if usr else str(pt.user_id)
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{mark} {name[:20]} | 🎟 {pt.total_chances}",
                    callback_data=ParticipantCB(action="detail", gw_id=giveaway.id, pt_id=pt.id, page=page).pack(),
                )
            ]
        )

    if total_pages > 1:
        nav: list[InlineKeyboardButton] = []
        if page > 1:
            nav.append(InlineKeyboardButton(text="◀️", callback_data=ParticipantCB(action="list", gw_id=giveaway.id, page=page - 1).pack()))
        nav.append(InlineKeyboardButton(text=f"{page}/{total_pages}", callback_data=MenuCB(section="noop").pack()))
        if page < total_pages:
            nav.append(InlineKeyboardButton(text="▶️", callback_data=ParticipantCB(action="list", gw_id=giveaway.id, page=page + 1).pack()))
        rows.append(nav)

    rows.append([InlineKeyboardButton(text="⬅️ Назад к розыгрышу", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())])
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(ParticipantCB.filter(F.action == "list"))
async def cb_participants_list(callback: CallbackQuery, callback_data: ParticipantCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer()
    await render_participants_menu(callback, session, giveaway, page=callback_data.page)


@admin_router.callback_query(ParticipantCB.filter(F.action == "detail"))
async def cb_participant_detail(callback: CallbackQuery, callback_data: ParticipantCB, session: AsyncSession) -> None:
    pt = await session.get(Participant, callback_data.pt_id)
    if pt is None:
        await callback.answer("Участник не найден.", show_alert=True)
        return
    usr = await session.get(User, pt.user_id)
    tz_name = await SettingsService.get(session, "timezone")
    refs_cnt = await session.scalar(
        select(func.count(Referral.id)).where(
            Referral.giveaway_id == pt.giveaway_id,
            Referral.referrer_id == pt.user_id,
            Referral.status == ReferralStatus.CONFIRMED,
        )
    ) or 0

    text_msg = (
        f"👤 <b>Карточка участника</b>\n\n"
        f"Пользователь: {format_user_label(usr, pt.user_id)}\n"
        f"Telegram ID: <code>{pt.user_id}</code>\n"
        f"Дата входа: {format_local_datetime(pt.joined_at, tz_name)}\n"
        f"Шансы: <b>{pt.total_chances}</b> (база: {pt.base_chances}, бонус: {pt.bonus_chances})\n"
        f"Приглашено друзей: <b>{refs_cnt}</b>\n"
        f"Статус: <b>{'🚫 Дисквалифицирован' if pt.is_disqualified else '✅ Активен'}</b>"
    )
    btn_text = "✅ Восстановить участие" if pt.is_disqualified else "🚫 Дисквалифицировать"
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=btn_text,
                    callback_data=ParticipantCB(action="disq", gw_id=pt.giveaway_id, pt_id=pt.id, page=callback_data.page).pack(),
                )
            ],
            [
                InlineKeyboardButton(
                    text="⬅️ К списку участников",
                    callback_data=ParticipantCB(action="list", gw_id=pt.giveaway_id, page=callback_data.page).pack(),
                )
            ],
        ]
    )
    await callback.answer()
    await safe_edit_or_send(callback, text_msg, reply_markup=kb)


@admin_router.callback_query(ParticipantCB.filter(F.action == "disq"))
async def cb_participant_disq(callback: CallbackQuery, callback_data: ParticipantCB, session: AsyncSession) -> None:
    pt = await ParticipantService.toggle_disqualify(session, callback_data.pt_id, reason="Дисквалифицирован администратором")
    if pt is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer("Статус участника обновлён.")
    await cb_participant_detail(callback, callback_data, session)


@admin_router.callback_query(AdminGwCB.filter(F.action == "ref_menu"))
async def cb_ref_menu(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    stats = await StatisticsService.get_giveaway_stats(session, giveaway.id)
    top_refs: list[tuple[int, int, Optional[User]]] = stats["top_referrers"]

    lines = [
        f"🔗 <b>Реферальная система — {escape_html(giveaway.title)}</b>\n",
        f"Статус: <b>{'🟢 Включена' if giveaway.referral_enabled else '⚪️ Отключена'}</b>",
        f"Бонус за 1 друга: <b>+{giveaway.referral_bonus_chances}</b> шанс(а)",
        f"Лимит бонусных шансов: <b>{giveaway.max_referral_chances if giveaway.max_referral_chances is not None else 'Без лимита'}</b>",
        f"\nПодтверждённых рефералов: <b>{stats['refs_confirmed']}</b>",
        f"Отклонённых антифродом: <b>{stats['refs_rejected']}</b>",
        f"Событий антифрода: <b>{stats['antifraud_count']}</b>",
    ]
    if top_refs:
        lines.append("\n🏅 <b>Топ рефереров:</b>")
        for idx, (uid, cnt, usr) in enumerate(top_refs, start=1):
            lines.append(f"{idx}. {format_user_label(usr, uid)} — <b>{cnt}</b>")

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="⚪️ Выключить" if giveaway.referral_enabled else "🟢 Включить",
                    callback_data=AdminGwCB(action="ref_toggle", gw_id=giveaway.id).pack(),
                )
            ],
            [
                InlineKeyboardButton(
                    text="✏️ Бонус за друга",
                    callback_data=AdminGwCB(action="edit_f", gw_id=giveaway.id, extra="ref_bonus").pack(),
                ),
                InlineKeyboardButton(
                    text="✏️ Лимит бонусов",
                    callback_data=AdminGwCB(action="edit_f", gw_id=giveaway.id, extra="ref_max").pack(),
                ),
            ],
            [InlineKeyboardButton(text="⬅️ Назад к розыгрышу", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())],
        ]
    )
    await callback.answer()
    await safe_edit_or_send(callback, "\n".join(lines), reply_markup=kb)


@admin_router.callback_query(AdminGwCB.filter(F.action == "ref_toggle"))
async def cb_ref_toggle(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    giveaway.referral_enabled = not giveaway.referral_enabled
    await session.flush()
    await callback.answer("Настройка сохранена.")
    await cb_ref_menu(callback, callback_data, session)


@admin_router.callback_query(WinnerCB.filter(F.action == "draw_confirm"))
async def cb_draw_confirm(callback: CallbackQuery, callback_data: WinnerCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Да, подвести итоги сейчас", callback_data=WinnerCB(action="draw_run", gw_id=giveaway.id).pack())],
            [InlineKeyboardButton(text="⬅️ Отмена", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())],
        ]
    )
    await callback.answer()
    await safe_edit_or_send(
        callback,
        f"🎲 <b>Ручной выбор победителей</b>\n\n"
        f"Вы уверены, что хотите завершить розыгрыш <b>«{escape_html(giveaway.title)}»</b> и выбрать "
        f"<b>{giveaway.winners_count}</b> победителя(ей) прямо сейчас?",
        reply_markup=kb,
    )


@admin_router.callback_query(WinnerCB.filter(F.action == "draw_run"))
async def cb_draw_run(callback: CallbackQuery, callback_data: WinnerCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    try:
        winners = await WinnerService.draw_winners(
            bot,
            session,
            giveaway,
            draw_type=DrawType.MANUAL,
            drawn_by=callback.from_user.id,
        )
    except ValueError as exc:
        await callback.answer(str(exc), show_alert=True)
        return

    await NotificationService.notify_draw_results(bot, session, giveaway, winners, is_reroll=False)
    await callback.answer(f"Выбрано победителей: {len(winners)}")
    await render_winners_menu(callback, session, giveaway, notice="Итоги подведены, уведомления отправлены.")


async def render_winners_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    notice: Optional[str] = None,
) -> None:
    winners = await WinnerService.list_winners(session, giveaway.id, only_active=True)
    lines = [f"🏆 <b>Победители — {escape_html(giveaway.title)}</b>"]
    rows: list[list[InlineKeyboardButton]] = []

    if not winners:
        lines.append("\nПобедители ещё не выбраны.")
    else:
        lines.append("")
        for win, usr in winners:
            lines.append(
                f"{win.position}. {format_user_label(usr, win.user_id)} "
                f"(раунд #{win.draw_round}, {win.draw_type.value})"
            )
            rows.append(
                [
                    InlineKeyboardButton(
                        text=f"🔄 Перевыбрать место #{win.position}",
                        callback_data=WinnerCB(action="reroll_one", gw_id=giveaway.id, win_id=win.id).pack(),
                    )
                ]
            )

    if notice:
        lines.append(f"\nℹ️ {notice}")

    if giveaway.status == GiveawayStatus.COMPLETED:
        rows.append(
            [InlineKeyboardButton(text="🔄 Перевыбрать ВСЕХ победителей", callback_data=WinnerCB(action="reroll_all", gw_id=giveaway.id).pack())]
        )
    rows.append([InlineKeyboardButton(text="⬅️ Назад к розыгрышу", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())])
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(WinnerCB.filter(F.action == "list"))
async def cb_winners_list(callback: CallbackQuery, callback_data: WinnerCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer()
    await render_winners_menu(callback, session, giveaway)


@admin_router.callback_query(WinnerCB.filter(F.action == "reroll_all"))
async def cb_reroll_all(callback: CallbackQuery, callback_data: WinnerCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    try:
        winners = await WinnerService.draw_winners(
            bot,
            session,
            giveaway,
            draw_type=DrawType.REROLL,
            drawn_by=callback.from_user.id,
        )
    except ValueError as exc:
        await callback.answer(str(exc), show_alert=True)
        return

    await NotificationService.notify_draw_results(bot, session, giveaway, winners, is_reroll=True)
    await callback.answer("Повторный розыгрыш выполнен!")
    await render_winners_menu(callback, session, giveaway, notice="Выполнен полный реролл победителей.")


@admin_router.callback_query(WinnerCB.filter(F.action == "reroll_one"))
async def cb_reroll_one(callback: CallbackQuery, callback_data: WinnerCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    try:
        winners = await WinnerService.draw_winners(
            bot,
            session,
            giveaway,
            draw_type=DrawType.REROLL,
            drawn_by=callback.from_user.id,
            reroll_winner_id=callback_data.win_id,
        )
    except ValueError as exc:
        await callback.answer(str(exc), show_alert=True)
        return

    if not winners:
        await callback.answer("Нет свободных участников для замены!", show_alert=True)
        await render_winners_menu(callback, session, giveaway, notice="Не осталось свободных участников для замены.")
        return

    await NotificationService.notify_draw_results(bot, session, giveaway, winners, is_reroll=True)
    await callback.answer("Победитель перевыбран!")
    await render_winners_menu(callback, session, giveaway, notice="Выбран новый победитель на замену.")


@admin_router.callback_query(MenuCB.filter(F.section == "stats"))
async def cb_global_stats(callback: CallbackQuery, session: AsyncSession) -> None:
    st = await StatisticsService.get_global_stats(session)
    db_kind = "SQLite" if settings.is_sqlite else "PostgreSQL"
    text_msg = (
        f"📊 <b>Общая статистика бота</b>\n\n"
        f"👤 Всего пользователей: <b>{st['users_total']}</b>\n"
        f"🔕 Заблокировали бота: <b>{st['users_blocked']}</b>\n"
        f"🟢 Активных розыгрышей: <b>{st['giveaways_active']}</b>\n"
        f"📝 Черновиков: <b>{st['giveaways_draft']}</b>\n"
        f"🏁 Завершённых: <b>{st['giveaways_completed']}</b>\n"
        f"🎟 Всего регистраций в розыгрышах: <b>{st['participants_total']}</b>\n"
        f"🔗 Подтверждённых рефералов: <b>{st['referrals_confirmed']}</b>\n"
        f"🛡 Событий антифрода: <b>{st['antifraud_events']}</b>\n"
        f"🗄 База данных: <b>{db_kind}</b>"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ В главное меню", callback_data=MenuCB(section="home").pack())]]
    )
    await callback.answer()
    await safe_edit_or_send(callback, text_msg, reply_markup=kb)


@admin_router.callback_query(AdminGwCB.filter(F.action == "stats"))
async def cb_gw_stats(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    st = await StatisticsService.get_giveaway_stats(session, giveaway.id)
    text_msg = (
        f"📊 <b>Статистика — {escape_html(giveaway.title)}</b>\n\n"
        f"👥 Активных участников: <b>{st['participants_active']}</b>\n"
        f"🚫 Дисквалифицированных: <b>{st['participants_disq']}</b>\n"
        f"🎟 Суммарно шансов: <b>{st['total_chances']}</b>\n"
        f"📢 Активных спонсоров: <b>{st['sponsors_count']}</b>\n"
        f"🔗 Подтверждённых рефералов: <b>{st['refs_confirmed']}</b>\n"
        f"⛔️ Отклонённых рефералов: <b>{st['refs_rejected']}</b>\n"
        f"🛡 Событий антифрода: <b>{st['antifraud_count']}</b>\n"
        f"🏆 Выбрано победителей: <b>{st['winners_active']}</b>"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад к розыгрышу", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())]]
    )
    await callback.answer()
    await safe_edit_or_send(callback, text_msg, reply_markup=kb)


async def render_settings_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    user_id: int,
    notice: Optional[str] = None,
) -> None:
    cfg = await SettingsService.get_all(session)
    is_sa = await AdminService.is_superadmin(session, user_id)

    def flag(k: str) -> str:
        return "🟢 ВКЛ" if cfg.get(k) == "1" else "⚪️ ВЫКЛ"

    text_msg = (
        f"⚙️ <b>Глобальные настройки бота</b>\n\n"
        f"🕒 Часовой пояс: <b>{escape_html(cfg['timezone'])}</b>\n"
        f"🛡 Антифрод (макс. рефералов в час): <b>{escape_html(cfg['antifraud_max_refs_per_hour'])}</b>\n"
        f"🔍 Перепроверка подписок перед итогом: <b>{flag('recheck_subs_before_draw')}</b>\n"
        f"📩 Уведомление победителям в ЛС: <b>{flag('notify_winners_dm')}</b>\n"
        f"📡 Публикация итогов в канал: <b>{flag('notify_channel_results')}</b>\n"
        f"🔗 Уведомление о реферальном бонусе: <b>{flag('notify_referrer_bonus')}</b>"
    )
    if notice:
        text_msg += f"\n\nℹ️ {notice}"

    rows = [
        [
            InlineKeyboardButton(text="🕒 Часовой пояс", callback_data=SettingCB(action="edit", key="timezone").pack()),
            InlineKeyboardButton(text="🛡 Лимит рефералов/ч", callback_data=SettingCB(action="edit", key="antifraud_max_refs_per_hour").pack()),
        ],
        [
            InlineKeyboardButton(
                text=f"Перепроверка подписок: {flag('recheck_subs_before_draw')}",
                callback_data=SettingCB(action="toggle", key="recheck_subs_before_draw").pack(),
            )
        ],
        [
            InlineKeyboardButton(
                text=f"Уведомления в ЛС: {flag('notify_winners_dm')}",
                callback_data=SettingCB(action="toggle", key="notify_winners_dm").pack(),
            )
        ],
        [
            InlineKeyboardButton(
                text=f"Итоги в канал: {flag('notify_channel_results')}",
                callback_data=SettingCB(action="toggle", key="notify_channel_results").pack(),
            )
        ],
        [
            InlineKeyboardButton(
                text=f"Уведомления о рефералах: {flag('notify_referrer_bonus')}",
                callback_data=SettingCB(action="toggle", key="notify_referrer_bonus").pack(),
            )
        ],
    ]
    if is_sa:
        rows.append([InlineKeyboardButton(text="💾 Бэкап и восстановление БД", callback_data=BackupCB(action="menu").pack())])
    rows.append([InlineKeyboardButton(text="⬅️ В главное меню", callback_data=MenuCB(section="home").pack())])
    await safe_edit_or_send(target, text_msg, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(MenuCB.filter(F.section == "settings"))
async def cb_settings_menu(callback: CallbackQuery, session: AsyncSession) -> None:
    await callback.answer()
    await render_settings_menu(callback, session, callback.from_user.id)


@admin_router.callback_query(SettingCB.filter(F.action == "toggle"))
async def cb_setting_toggle(callback: CallbackQuery, callback_data: SettingCB, session: AsyncSession) -> None:
    current = await SettingsService.get_bool(session, callback_data.key)
    await SettingsService.set(session, callback_data.key, "0" if current else "1", callback.from_user.id)
    await callback.answer("Сохранено")
    await render_settings_menu(callback, session, callback.from_user.id)


@admin_router.callback_query(SettingCB.filter(F.action == "edit"))
async def cb_setting_edit(callback: CallbackQuery, callback_data: SettingCB, state: FSMContext) -> None:
    await state.set_state(SettingEditState.value)
    await state.update_data(key=callback_data.key)
    await callback.answer()
    prompt = (
        "Введите название часового пояса (например, <code>Europe/Moscow</code>, <code>UTC</code>, <code>Asia/Almaty</code>):"
        if callback_data.key == "timezone"
        else "Введите максимальное число рефералов за 1 час (число, <code>0</code> — отключить лимит):"
    )
    await safe_edit_or_send(callback, prompt, reply_markup=cancel_kb("settings"))


@admin_router.message(SettingEditState.value)
async def st_setting_edit(message: Message, state: FSMContext, session: AsyncSession) -> None:
    data = await state.get_data()
    key = data["key"]
    raw = (message.text or "").strip()

    if key == "timezone":
        from zoneinfo import ZoneInfo

        try:
            ZoneInfo(raw)
        except Exception:
            await message.answer("Неизвестный часовой пояс. Пример: <code>Europe/Moscow</code>")
            return
    elif key == "antifraud_max_refs_per_hour":
        if not raw.isdigit():
            await message.answer("Введите целое число (0 — отключить):")
            return

    await SettingsService.set(session, key, raw, message.from_user.id)
    await state.clear()
    await render_settings_menu(message, session, message.from_user.id, notice="Настройка обновлена.")


async def render_admins_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    actor_id: int,
    notice: Optional[str] = None,
) -> None:
    admins = await AdminService.list_admins(session)
    is_sa = await AdminService.is_superadmin(session, actor_id)

    lines = ["🛡 <b>Администраторы бота</b>\n"]
    rows: list[list[InlineKeyboardButton]] = []
    for adm, usr in admins:
        role_icon = "👑" if adm.role == AdminRole.SUPERADMIN else "🔧"
        lines.append(f"{role_icon} {format_user_label(usr, adm.user_id)} — <i>{adm.role.value}</i>")
        if is_sa and adm.user_id not in settings.superadmin_ids and adm.user_id != actor_id:
            rows.append(
                [
                    InlineKeyboardButton(
                        text=f"🗑 Удалить {usr.first_name if usr else adm.user_id}",
                        callback_data=AdminRoleCB(action="del", uid=adm.user_id).pack(),
                    )
                ]
            )
    if notice:
        lines.append(f"\nℹ️ {notice}")

    if is_sa:
        rows.append([InlineKeyboardButton(text="➕ Добавить администратора", callback_data=AdminRoleCB(action="add").pack())])
    rows.append([InlineKeyboardButton(text="⬅️ В главное меню", callback_data=MenuCB(section="home").pack())])
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(MenuCB.filter(F.section == "admins"))
async def cb_admins_menu(callback: CallbackQuery, session: AsyncSession) -> None:
    await callback.answer()
    await render_admins_menu(callback, session, callback.from_user.id)


@admin_router.callback_query(AdminRoleCB.filter(F.action == "add"), SuperAdminFilter())
async def cb_admin_add(callback: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(AdminManageState.add_user)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "➕ <b>Добавление администратора</b>\n\n"
        "Отправьте числовой <b>Telegram ID</b> пользователя или перешлите любое его сообщение:",
        reply_markup=cancel_kb("admins"),
    )


@admin_router.message(AdminManageState.add_user, SuperAdminFilter())
async def st_admin_add(message: Message, state: FSMContext, session: AsyncSession) -> None:
    target_id: Optional[int] = None
    first_name = "Admin"
    username: Optional[str] = None

    if message.forward_from is not None:
        target_id = message.forward_from.id
        first_name = message.forward_from.first_name or "Admin"
        username = message.forward_from.username
    else:
        raw = (message.text or "").strip()
        if raw.isdigit():
            target_id = int(raw)

    if target_id is None:
        await message.answer("Укажите корректный числовой Telegram ID или перешлите сообщение пользователя:", reply_markup=cancel_kb("admins"))
        return

    await AdminService.add_admin(
        session,
        target_user_id=target_id,
        role=AdminRole.ADMIN,
        added_by=message.from_user.id,
        first_name=first_name,
        username=username,
    )
    await state.clear()
    await render_admins_menu(message, session, message.from_user.id, notice=f"Пользователь <code>{target_id}</code> назначен администратором.")


@admin_router.callback_query(AdminRoleCB.filter(F.action == "del"), SuperAdminFilter())
async def cb_admin_del(callback: CallbackQuery, callback_data: AdminRoleCB, session: AsyncSession) -> None:
    ok, msg = await AdminService.remove_admin(session, callback_data.uid, callback.from_user.id)
    await callback.answer(msg, show_alert=not ok)
    await render_admins_menu(callback, session, callback.from_user.id, notice=msg)


def backup_menu_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📥 Скачать бэкап БД", callback_data=BackupCB(action="download").pack())],
            [InlineKeyboardButton(text="📤 Восстановить БД из файла", callback_data=BackupCB(action="restore").pack())],
            [InlineKeyboardButton(text="⬅️ В главное меню", callback_data=MenuCB(section="home").pack())],
        ]
    )


async def send_backup_file(target: Message, session: AsyncSession) -> None:
    filename, archive_bytes, counts = await export_database_backup(session)
    total_rows = sum(counts.values())
    caption = (
        f"💾 <b>Резервная копия базы данных</b>\n\n"
        f"📦 Файл: <code>{filename}</code>\n"
        f"👤 Пользователей: <b>{counts.get('users', 0)}</b>\n"
        f"🎯 Розыгрышей: <b>{counts.get('giveaways', 0)}</b>\n"
        f"👥 Участников: <b>{counts.get('participants', 0)}</b>\n"
        f"🔗 Рефералов: <b>{counts.get('referrals', 0)}</b>\n"
        f"🏆 Победителей: <b>{counts.get('winners', 0)}</b>\n"
        f"📊 Всего записей: <b>{total_rows}</b>"
    )
    await target.answer_document(
        document=BufferedInputFile(archive_bytes, filename=filename),
        caption=caption,
        reply_markup=backup_menu_kb(),
    )


@admin_router.message(Command("backup"), SuperAdminFilter())
async def cmd_backup(message: Message, session: AsyncSession, state: FSMContext) -> None:
    await state.clear()
    await send_backup_file(message, session)


@admin_router.callback_query(BackupCB.filter(F.action == "menu"), SuperAdminFilter())
async def cb_backup_menu(callback: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await callback.answer()
    db_type = "SQLite" if settings.is_sqlite else "PostgreSQL"
    await safe_edit_or_send(
        callback,
        f"💾 <b>Бэкап и восстановление базы данных</b>\n\n"
        f"Текущая СУБД: <b>{db_type}</b>\n"
        f"Формат бэкапа универсальный (<code>.json.gz</code>) — подходит для переноса между SQLite и PostgreSQL.\n\n"
        f"Быстрая команда выгрузки: /backup",
        reply_markup=backup_menu_kb(),
    )


@admin_router.callback_query(BackupCB.filter(F.action == "download"), SuperAdminFilter())
async def cb_backup_download(callback: CallbackQuery, session: AsyncSession) -> None:
    await callback.answer("Формирую бэкап...")
    if callback.message is not None:
        await send_backup_file(callback.message, session)


@admin_router.callback_query(BackupCB.filter(F.action == "restore"), SuperAdminFilter())
async def cb_backup_restore_start(callback: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(BackupState.waiting_file)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "📤 <b>Восстановление базы данных</b>\n\n"
        "Отправьте файл бэкапа (<code>.json.gz</code> или <code>.json</code>), полученный ранее через /backup.\n\n"
        "⚠️ Перед перезаписью бот проверит файл и запросит финальное подтверждение.",
        reply_markup=cancel_kb("home"),
    )


@admin_router.message(BackupState.waiting_file, SuperAdminFilter())
async def st_backup_file_received(message: Message, bot: Bot, state: FSMContext) -> None:
    doc = message.document
    if doc is None:
        await message.answer("Отправьте именно файл бэкапа (документ <code>.json.gz</code> или <code>.json</code>):", reply_markup=cancel_kb("home"))
        return
    if doc.file_size and doc.file_size > MAX_BACKUP_BYTES:
        await message.answer("Файл слишком большой (лимит 20 МБ).", reply_markup=cancel_kb("home"))
        return

    file_buf = await bot.download(doc)
    if file_buf is None:
        await message.answer("Не удалось скачать файл из Telegram.", reply_markup=cancel_kb("home"))
        return
    raw_bytes = file_buf.read()

    try:
        _, counts = parse_backup_bytes(raw_bytes)
    except ValueError as exc:
        await message.answer(f"❌ Ошибка проверки файла: {escape_html(str(exc))}", reply_markup=cancel_kb("home"))
        return

    temp_path = Path("data") / f"pending_restore_{message.from_user.id}.bin"
    temp_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path.write_bytes(raw_bytes)
    await state.update_data(restore_path=str(temp_path))

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Подтвердить восстановление", callback_data=BackupCB(action="confirm").pack())],
            [InlineKeyboardButton(text="❌ Отмена", callback_data=BackupCB(action="cancel").pack())],
        ]
    )
    await message.answer(
        f"✅ <b>Файл бэкапа проверен!</b>\n\n"
        f"Внутри найдено:\n"
        f"• Пользователей: <b>{counts.get('users', 0)}</b>\n"
        f"• Администраторов: <b>{counts.get('admins', 0)}</b>\n"
        f"• Розыгрышей: <b>{counts.get('giveaways', 0)}</b>\n"
        f"• Спонсоров: <b>{counts.get('giveaway_sponsors', 0)}</b>\n"
        f"• Участников: <b>{counts.get('participants', 0)}</b>\n"
        f"• Рефералов: <b>{counts.get('referrals', 0)}</b>\n"
        f"• Победителей: <b>{counts.get('winners', 0)}</b>\n\n"
        f"⚠️ <b>Внимание:</b> текущие данные в БД будут полностью заменены данными из файла.",
        reply_markup=kb,
    )


@admin_router.callback_query(BackupCB.filter(F.action == "cancel"), SuperAdminFilter())
async def cb_backup_cancel(callback: CallbackQuery, state: FSMContext) -> None:
    data = await state.get_data()
    restore_path = data.get("restore_path")
    if restore_path:
        Path(restore_path).unlink(missing_ok=True)
    await state.clear()
    await callback.answer("Восстановление отменено.")
    await safe_edit_or_send(callback, "Восстановление базы данных отменено.", reply_markup=backup_menu_kb())


@admin_router.callback_query(BackupCB.filter(F.action == "confirm"), SuperAdminFilter())
async def cb_backup_confirm(callback: CallbackQuery, state: FSMContext, session: AsyncSession) -> None:
    data = await state.get_data()
    restore_path_str = data.get("restore_path")
    if not restore_path_str or not Path(restore_path_str).exists():
        await state.clear()
        await callback.answer("Файл для восстановления не найден. Загрузите его снова.", show_alert=True)
        return

    temp_path = Path(restore_path_str)
    try:
        raw_bytes = temp_path.read_bytes()
        payload, _ = parse_backup_bytes(raw_bytes)
        restored = await restore_database_backup(session, payload)
    except Exception as exc:
        logger.exception("Database restore failed: %s", exc)
        await callback.answer("Ошибка при восстановлении БД.", show_alert=True)
        await safe_edit_or_send(callback, f"❌ Ошибка восстановления: {escape_html(str(exc))}", reply_markup=backup_menu_kb())
        return
    finally:
        temp_path.unlink(missing_ok=True)
        await state.clear()

    await callback.answer("База данных восстановлена!")
    await safe_edit_or_send(
        callback,
        f"✅ <b>База данных успешно восстановлена!</b>\n\n"
        f"• Пользователей: <b>{restored.get('users', 0)}</b>\n"
        f"• Розыгрышей: <b>{restored.get('giveaways', 0)}</b>\n"
        f"• Участников: <b>{restored.get('participants', 0)}</b>\n"
        f"• Рефералов: <b>{restored.get('referrals', 0)}</b>\n"
        f"• Победителей: <b>{restored.get('winners', 0)}</b>",
        reply_markup=backup_menu_kb(),
    )


async def handle_error(event: ErrorEvent) -> bool:
    exc = event.exception
    if isinstance(exc, TelegramBadRequest) and "message is not modified" in str(exc).lower():
        return True
    if isinstance(exc, TelegramRetryAfter):
        logger.warning("Telegram flood limit: retry after %s sec", exc.retry_after)
        return True
    if isinstance(exc, TelegramForbiddenError):
        tg_user = None
        if event.update.message:
            tg_user = event.update.message.from_user
        elif event.update.callback_query:
            tg_user = event.update.callback_query.from_user
        if tg_user is not None:
            async with async_session_factory() as session:
                await session.execute(update(User).where(User.id == tg_user.id).values(is_bot_blocked=True))
                await session.commit()
        return True
    logger.exception("Unhandled update exception: %s", exc)
    return True


async def run() -> None:
    setup_logging(settings.log_level)
    logger.info("Starting Giveaway Bot")

    await init_db()
    await sync_superadmins()

    bot = Bot(
        token=settings.bot_token,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher(storage=MemoryStorage())
    dp.update.middleware(ThrottlingMiddleware(rate_limit=settings.throttle_rate))
    dp.update.middleware(DbSessionMiddleware())
    dp.update.middleware(UserContextMiddleware())
    dp.errors.register(handle_error)

    dp.include_router(admin_router)
    dp.include_router(router)

    scheduler = SchedulerService(bot, interval_seconds=20)
    scheduler.start()

    try:
        await bot.delete_webhook(drop_pending_updates=False)
        logger.info("Polling started")
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        await scheduler.stop()
        await bot.session.close()
        await close_db()
        logger.info("Bot stopped cleanly")


def main() -> None:
    try:
        asyncio.run(run())
    except (KeyboardInterrupt, SystemExit):
        pass


if __name__ == "__main__":
    main()