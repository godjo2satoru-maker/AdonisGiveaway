from __future__ import annotations

import asyncio
import logging
import math
import re
import time
from collections import defaultdict
from datetime import timedelta
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional
from urllib.parse import quote

from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatMemberStatus, ChatType, ParseMode
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)
from aiogram.filters import BaseFilter, Command, CommandObject, CommandStart, StateFilter
from aiogram.filters.callback_data import CallbackData
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BotCommand,
    BufferedInputFile,
    CallbackQuery,
    ChatMemberUpdated,
    ErrorEvent,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    KeyboardButtonRequestChat,
    LabeledPrice,
    Message,
    PreCheckoutQuery,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
    TelegramObject,
    Update,
)
from aiogram.types import User as TgUser
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    AdminRole,
    DrawType,
    Giveaway,
    GiveawaySponsor,
    GiveawayStatus,
    MediaType,
    Participant,
    Referral,
    ReferralStatus,
    User,
    async_session_factory,
    close_db,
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
    ChannelService,
    DonationService,
    GiveawayService,
    NotificationService,
    ParticipantService,
    SchedulerService,
    SettingsService,
    SponsorService,
    StatisticsService,
    UserService,
    WinnerService,
    build_deep_link,
    build_sponsor_invite_link,
    escape_html,
    extract_title_from_plain,
    format_local_datetime,
    format_user_label,
    get_bot_username,
    get_giveaway_post_html,
    is_user_chat_admin,
    parse_channel_input,
    parse_local_datetime,
    parse_start_payload,
    resolve_channel,
)

logger = logging.getLogger(__name__)
PAGE_SIZE = 8
MAX_BACKUP_BYTES = 20 * 1024 * 1024
MAX_STARS_AMOUNT = 100000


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
                elif event.pre_checkout_query:
                    await event.pre_checkout_query.answer(ok=False, error_message="Доступ ограничен.")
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
            if len(self._last_cb) > 5000:
                self._last_cb.clear()

        async with self._locks[user_id]:
            return await handler(event, data)


class CreateGiveawayState(StatesGroup):
    post = State()
    winners_count = State()
    ends_at = State()


class EditGiveawayState(StatesGroup):
    post = State()
    value = State()


class PublishState(StatesGroup):
    channel = State()


class PostLotState(StatesGroup):
    channel = State()


class SponsorState(StatesGroup):
    channel = State()


class SponsorOnboardingState(StatesGroup):
    channel = State()


class UserManageState(StatesGroup):
    search = State()
    direct_message = State()


class BroadcastState(StatesGroup):
    post = State()
    confirm = State()


class DonateState(StatesGroup):
    amount = State()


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


class PostLotCB(CallbackData, prefix="pl"):
    action: str
    gw_id: int
    ch_id: int = 0


class SponsorCB(CallbackData, prefix="sp"):
    action: str
    gw_id: int
    sp_id: int = 0


class SponsorInvCB(CallbackData, prefix="si"):
    action: str
    gw_id: int = 0
    ch_id: int = 0


class ParticipantCB(CallbackData, prefix="pt"):
    action: str
    gw_id: int
    pt_id: int = 0
    page: int = 1


class WinnerCB(CallbackData, prefix="wn"):
    action: str
    gw_id: int
    win_id: int = 0


class UsersCB(CallbackData, prefix="us"):
    action: str
    uid: int = 0
    page: int = 1


class DonateCB(CallbackData, prefix="dn"):
    action: str
    amount: int = 0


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
    GiveawayStatus.DRAWING: "⏳ Идёт выбор",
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
                await msg.answer(text_msg, reply_markup=reply_markup, disable_web_page_preview=True)
            else:
                try:
                    await msg.edit_text(text_msg, reply_markup=reply_markup, disable_web_page_preview=True)
                except TelegramBadRequest as exc:
                    if "message is not modified" not in str(exc).lower():
                        await msg.answer(text_msg, reply_markup=reply_markup, disable_web_page_preview=True)
        return
    await target.answer(text_msg, reply_markup=reply_markup, disable_web_page_preview=True)


def cancel_kb(back_section: str = "home") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="❌ Отмена", callback_data=MenuCB(section=back_section).pack())]
        ]
    )


def channel_picker_reply_kb(request_id: int = 101) -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [
                KeyboardButton(
                    text="📢 Выбрать мой канал",
                    request_chat=KeyboardButtonRequestChat(request_id=request_id, chat_is_channel=True),
                )
            ],
            [KeyboardButton(text="❌ Отмена")],
        ],
        resize_keyboard=True,
        one_time_keyboard=True,
    )


def admin_main_kb(is_superadmin: bool) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="➕ Новый розыгрыш", callback_data=MenuCB(section="create").pack())],
        [
            InlineKeyboardButton(text="🎁 Розыгрыши", callback_data=MenuCB(section="giveaways", page=1).pack()),
            InlineKeyboardButton(text="👥 Пользователи", callback_data=UsersCB(action="list", page=1).pack()),
        ],
        [
            InlineKeyboardButton(text="⭐ Донаты", callback_data=MenuCB(section="donations").pack()),
            InlineKeyboardButton(text="📢 Рассылка", callback_data=MenuCB(section="broadcast").pack()),
        ],
        [
            InlineKeyboardButton(text="📊 Статистика", callback_data=MenuCB(section="stats").pack()),
            InlineKeyboardButton(text="⚙️ Настройки", callback_data=MenuCB(section="settings").pack()),
        ],
        [
            InlineKeyboardButton(text="🛡 Админы", callback_data=MenuCB(section="admins").pack()),
            *(
                [InlineKeyboardButton(text="💾 Бэкап БД", callback_data=BackupCB(action="menu").pack())]
                if is_superadmin
                else []
            ),
        ],
        [InlineKeyboardButton(text="🏠 Меню пользователя", callback_data=MenuCB(section="user_home").pack())],
    ]
    return InlineKeyboardMarkup(inline_keyboard=rows)


def user_giveaway_kb(
    giveaway: Giveaway,
    is_participant: bool,
    participants_count: int,
    missing_sponsors: Optional[list[GiveawaySponsor]] = None,
    ref_id: int = 0,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []

    if missing_sponsors:
        for idx, sp in enumerate(missing_sponsors, start=1):
            if sp.invite_link:
                rows.append([InlineKeyboardButton(text=f"📢 {sp.channel_title[:36]}", url=sp.invite_link)])
            elif sp.channel_username:
                rows.append(
                    [
                        InlineKeyboardButton(
                            text=f"📢 {sp.channel_title[:36]}",
                            url=f"https://t.me/{sp.channel_username}",
                        )
                    ]
                )
            else:
                rows.append(
                    [
                        InlineKeyboardButton(
                            text=f"📢 Канал #{idx}: {sp.channel_title[:30]}",
                            callback_data=MenuCB(section="noop").pack(),
                        )
                    ]
                )

    if giveaway.status == GiveawayStatus.ACTIVE:
        if not is_participant:
            base = giveaway.button_text or "💎 Принять участие"
            btn_text = "✅ Проверить подписки" if missing_sponsors else f"{base} ({participants_count})"
            rows.append(
                [
                    InlineKeyboardButton(
                        text=btn_text,
                        callback_data=UserGwCB(action="join", gw_id=giveaway.id, ref_id=ref_id).pack(),
                    )
                ]
            )
        else:
            rows.append(
                [
                    InlineKeyboardButton(
                        text=f"✅ Вы участвуете ({participants_count})",
                        callback_data=MenuCB(section="noop").pack(),
                    )
                ]
            )
            if giveaway.referral_enabled:
                rows.append(
                    [
                        InlineKeyboardButton(
                            text=f"🎯 Пригласить друга (+{giveaway.referral_bonus_chances})",
                            callback_data=UserGwCB(action="ref", gw_id=giveaway.id).pack(),
                        )
                    ]
                )
    elif giveaway.status == GiveawayStatus.COMPLETED:
        rows.append(
            [
                InlineKeyboardButton(
                    text="🏆 Посмотреть победителей",
                    callback_data=UserGwCB(action="winners", gw_id=giveaway.id).pack(),
                )
            ]
        )

    rows.append([InlineKeyboardButton(text="🏠 Главная", callback_data=MenuCB(section="user_home").pack())])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def donate_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="⭐ 10", callback_data=DonateCB(action="pay", amount=10).pack()),
                InlineKeyboardButton(text="⭐ 50", callback_data=DonateCB(action="pay", amount=50).pack()),
                InlineKeyboardButton(text="⭐ 100", callback_data=DonateCB(action="pay", amount=100).pack()),
            ],
            [
                InlineKeyboardButton(text="⭐ 250", callback_data=DonateCB(action="pay", amount=250).pack()),
                InlineKeyboardButton(text="⭐ 500", callback_data=DonateCB(action="pay", amount=500).pack()),
                InlineKeyboardButton(text="⭐ 1000", callback_data=DonateCB(action="pay", amount=1000).pack()),
            ],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data=DonateCB(action="close").pack())],
        ]
    )


router = Router(name="main_router")
admin_router = Router(name="admin_router")
admin_router.message.filter(AdminFilter())
admin_router.callback_query.filter(AdminFilter())


async def send_giveaway_preview_post(
    message: Message,
    bot: Bot,
    session: AsyncSession,
    giveaway: Giveaway,
) -> None:
    post_html = get_giveaway_post_html(giveaway)
    markup = await GiveawayService.build_channel_markup(bot, session, giveaway, include_counter=False)
    if giveaway.media_file_id and giveaway.media_type == MediaType.PHOTO:
        await message.answer_photo(giveaway.media_file_id, caption=post_html or None, reply_markup=markup)
    elif giveaway.media_file_id and giveaway.media_type == MediaType.VIDEO:
        await message.answer_video(giveaway.media_file_id, caption=post_html or None, reply_markup=markup)
    elif giveaway.media_file_id and giveaway.media_type == MediaType.ANIMATION:
        await message.answer_animation(giveaway.media_file_id, caption=post_html or None, reply_markup=markup)
    else:
        await message.answer(post_html, reply_markup=markup, disable_web_page_preview=True)


async def send_postlot_channel_picker(
    target: Message | CallbackQuery,
    bot: Bot,
    session: AsyncSession,
    giveaway: Giveaway,
    user_id: int,
) -> None:
    channels = await ChannelService.list_channels_for_user(bot, session, user_id)
    bot_uname = await get_bot_username(bot)
    add_url = f"https://t.me/{bot_uname}?startchannel=true&admin=post_messages+edit_messages+invite_users"

    rows: list[list[InlineKeyboardButton]] = []
    for ch in channels:
        rows.append(
            [
                InlineKeyboardButton(
                    text=ch.title[:40],
                    callback_data=PostLotCB(action="pick", gw_id=giveaway.id, ch_id=ch.channel_id).pack(),
                )
            ]
        )

    rows.append(
        [
            InlineKeyboardButton(
                text="📝 Ввести ссылку / ID канала",
                callback_data=PostLotCB(action="manual", gw_id=giveaway.id).pack(),
            )
        ]
    )
    rows.append([InlineKeyboardButton(text="➕ Добавить бота в канал", url=add_url)])
    rows.append(
        [
            InlineKeyboardButton(
                text="🔄 Обновить список",
                callback_data=PostLotCB(action="refresh", gw_id=giveaway.id).pack(),
            ),
            InlineKeyboardButton(
                text="Отмена ❌",
                callback_data=PostLotCB(action="cancel", gw_id=giveaway.id).pack(),
            ),
        ]
    )

    text_msg = "ℹ️ <b>В какой канал опубликовать розыгрыш?</b>"
    if not channels:
        text_msg += (
            "\n\nЯ пока не вижу твоих каналов, где я администратор.\n"
            "Добавь меня в свой канал кнопкой ниже или нажми <b>«📝 Ввести ссылку / ID канала»</b>."
        )
    await safe_edit_or_send(target, text_msg, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


async def send_user_giveaway_post(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    user_id: int,
    ref_id: int = 0,
    missing_sponsors: Optional[list[GiveawaySponsor]] = None,
    edit_markup_only: bool = False,
) -> None:
    participants_count = await session.scalar(
        select(func.count(Participant.id)).where(
            Participant.giveaway_id == giveaway.id,
            Participant.is_disqualified.is_(False),
        )
    ) or 0
    participant = await ParticipantService.get_participant(session, giveaway.id, user_id)
    is_joined = participant is not None and not participant.is_disqualified
    markup = user_giveaway_kb(giveaway, is_joined, participants_count, missing_sponsors, ref_id=ref_id)

    if edit_markup_only and isinstance(target, CallbackQuery) and target.message is not None:
        try:
            await target.message.edit_reply_markup(reply_markup=markup)
            return
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower():
                return
        except Exception:
            pass

    post_html = get_giveaway_post_html(giveaway)
    msg_target = target.message if isinstance(target, CallbackQuery) else target
    if msg_target is None:
        return

    if isinstance(target, CallbackQuery):
        try:
            await target.message.delete()
        except Exception:
            pass

    if giveaway.media_file_id and giveaway.media_type != MediaType.NONE:
        try:
            if giveaway.media_type == MediaType.PHOTO:
                await msg_target.answer_photo(giveaway.media_file_id, caption=post_html or None, reply_markup=markup)
                return
            if giveaway.media_type == MediaType.VIDEO:
                await msg_target.answer_video(giveaway.media_file_id, caption=post_html or None, reply_markup=markup)
                return
            if giveaway.media_type == MediaType.ANIMATION:
                await msg_target.answer_animation(giveaway.media_file_id, caption=post_html or None, reply_markup=markup)
                return
        except Exception:
            pass

    await msg_target.answer(post_html, reply_markup=markup, disable_web_page_preview=True)


async def render_user_home(
    target: Message | CallbackQuery,
    session: AsyncSession,
    db_user: User,
) -> None:
    items, _ = await GiveawayService.list_by_statuses(session, [GiveawayStatus.ACTIVE], limit=10, offset=0)
    is_adm = await AdminService.is_admin(session, db_user.id)

    lines = [f"🎁 <b>Привет, {escape_html(db_user.first_name)}!</b>", "━━━━━━━━━━━━━━"]
    rows: list[list[InlineKeyboardButton]] = []

    if items:
        lines.append("Выбирай активный розыгрыш и участвуй:")
        for gw in items:
            rows.append(
                [
                    InlineKeyboardButton(
                        text=f"💎 {gw.title[:38]}",
                        callback_data=UserGwCB(action="open", gw_id=gw.id).pack(),
                    )
                ]
            )
    else:
        lines.append("Активных розыгрышей сейчас нет. Заглядывай позже!")

    rows.append(
        [
            InlineKeyboardButton(text="🎟 Мои участия", callback_data=MenuCB(section="user_my").pack()),
            InlineKeyboardButton(text="⭐ Донат Stars", callback_data=DonateCB(action="menu").pack()),
        ]
    )
    if is_adm:
        rows.append([InlineKeyboardButton(text="⚙️ Админ-панель", callback_data=MenuCB(section="home").pack())])

    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@router.my_chat_member()
async def on_my_chat_member(
    event: ChatMemberUpdated,
    bot: Bot,
    session: AsyncSession,
) -> None:
    if event.chat.type not in (ChatType.CHANNEL, ChatType.SUPERGROUP):
        return

    new_status = event.new_chat_member.status
    actor = event.from_user

    if new_status not in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR):
        await ChannelService.mark_bot_removed(session, event.chat.id)
        return

    resolved, _ = await resolve_channel(bot, event.chat.id)
    title = resolved.title if resolved else (event.chat.title or str(event.chat.id))
    username = resolved.username if resolved else event.chat.username
    invite_link = resolved.invite_link if resolved else None

    await ChannelService.upsert_channel(
        session=session,
        channel_id=event.chat.id,
        title=title,
        username=username,
        invite_link=invite_link,
        bot_is_admin=True,
        added_by=actor.id if actor else None,
    )

    if actor is None or actor.is_bot:
        return

    sp_sess = await SponsorService.get_sponsor_session(session, actor.id)
    if sp_sess is None:
        return

    gw = await GiveawayService.get_by_id(session, sp_sess.giveaway_id)
    if gw is None or not gw.sponsor_invite_active or gw.status in (GiveawayStatus.COMPLETED, GiveawayStatus.CANCELLED):
        await SponsorService.clear_sponsor_session(session, actor.id)
        return

    await SponsorService.save_sponsor_session(
        session=session,
        user_id=actor.id,
        giveaway_id=gw.id,
        channel_id=event.chat.id,
        channel_title=title,
        channel_username=username,
        invite_link=invite_link,
    )

    ref_txt = f"@{escape_html(username)}" if username else (escape_html(invite_link) if invite_link else f"<code>{event.chat.id}</code>")
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Подтвердить спонсорство", callback_data=SponsorInvCB(action="confirm", gw_id=gw.id).pack())],
            [InlineKeyboardButton(text="❌ Отмена", callback_data=SponsorInvCB(action="cancel", gw_id=gw.id).pack())],
        ]
    )
    try:
        await bot.send_message(
            actor.id,
            f"📢 <b>Канал найден!</b>\n"
            "━━━━━━━━━━━━━━\n"
            f"Канал: <b>{escape_html(title)}</b> ({ref_txt})\n"
            f"Розыгрыш: <b>#{gw.id} {escape_html(gw.title)}</b>\n\n"
            "Нажми кнопку ниже, чтобы подключить этот канал как спонсор:",
            reply_markup=kb,
            disable_web_page_preview=True,
        )
    except TelegramAPIError:
        pass


@router.message(Command("cancel"))
@router.message(F.text == "❌ Отмена")
async def cmd_cancel(message: Message, state: FSMContext, session: AsyncSession) -> None:
    await state.clear()
    if message.from_user:
        await SponsorService.clear_sponsor_session(session, message.from_user.id)
    await message.answer("Действие отменено.", reply_markup=ReplyKeyboardRemove())


@router.message(CommandStart())
async def cmd_start(
    message: Message,
    command: CommandObject,
    bot: Bot,
    session: AsyncSession,
    db_user: User,
    state: FSMContext,
) -> None:
    await state.clear()
    parsed = parse_start_payload(command.args)

    if parsed.kind == "sponsor" and parsed.sponsor_token:
        gw = await GiveawayService.get_by_sponsor_token(session, parsed.sponsor_token)
        if gw is None or not gw.sponsor_invite_active or gw.status in (GiveawayStatus.COMPLETED, GiveawayStatus.CANCELLED):
            await message.answer("❌ Ссылка для спонсоров недействительна или уже отключена.")
            return

        await SponsorService.save_sponsor_session(session, user_id=db_user.id, giveaway_id=gw.id)
        await state.set_state(SponsorOnboardingState.channel)
        await state.update_data(gw_id=gw.id)

        bot_uname = await get_bot_username(bot)
        add_url = f"https://t.me/{bot_uname}?startchannel=true&admin=invite_users+post_messages+edit_messages"
        user_channels = await ChannelService.list_channels_for_user(bot, session, db_user.id)
        tz_name = await SettingsService.get(session, "timezone")

        rows: list[list[InlineKeyboardButton]] = []
        for ch in user_channels:
            rows.append(
                [
                    InlineKeyboardButton(
                        text=f"📢 {ch.title[:36]}",
                        callback_data=SponsorInvCB(action="pick", gw_id=gw.id, ch_id=ch.channel_id).pack(),
                    )
                ]
            )
        rows.append([InlineKeyboardButton(text="➕ Добавить бота в канал", url=add_url)])
        rows.append([InlineKeyboardButton(text="❌ Отмена", callback_data=SponsorInvCB(action="cancel", gw_id=gw.id).pack())])

        await message.answer(
            f"🤝 <b>Приглашение стать спонсором</b>\n"
            "━━━━━━━━━━━━━━\n"
            f"🎯 Розыгрыш: <b>#{gw.id} {escape_html(gw.title)}</b>\n"
            f"⏰ Итоги: <b>{format_local_datetime(gw.ends_at, tz_name)}</b>\n\n"
            "<b>Как подключить свой канал:</b>\n"
            "1️⃣ Нажми <b>«➕ Добавить бота в канал»</b> и выдай права админа — бот сам найдёт канал!\n"
            "2️⃣ Либо выбери канал из списка выше / кнопкой <b>«📢 Выбрать мой канал»</b> внизу.\n"
            "3️⃣ Либо отправь ссылку <code>https://t.me/channel</code>, <code>@username</code> или перешли пост из канала.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
        )
        await message.answer("Можно выбрать канал кнопкой ниже 👇", reply_markup=channel_picker_reply_kb(102))
        return

    if parsed.kind == "giveaway" and parsed.giveaway_code:
        giveaway = await GiveawayService.get_by_code(session, parsed.giveaway_code)
        if giveaway is None:
            await message.answer("Розыгрыш не найден.")
            return
        ref_id = parsed.referrer_id if parsed.referrer_id and parsed.referrer_id != db_user.id else 0
        if ref_id:
            await state.update_data(pending_ref={str(giveaway.id): ref_id})
        await send_user_giveaway_post(message, session, giveaway, db_user.id, ref_id=ref_id)
        return

    await render_user_home(message, session, db_user)


@router.message(StateFilter("*"), F.text.regexp(r"^/?postlot[a-zA-Z0-9]+(?:@[A-Za-z0-9_]+)?$"))
async def cmd_postlot_code(
    message: Message,
    bot: Bot,
    session: AsyncSession,
    state: FSMContext,
) -> None:
    await state.clear()
    giveaway = await GiveawayService.get_by_post_code(session, message.text or "")
    if giveaway is None:
        await message.answer("❌ Розыгрыш по этому коду не найден.")
        return

    if giveaway.status in (GiveawayStatus.COMPLETED, GiveawayStatus.CANCELLED):
        await message.answer("🏁 Этот розыгрыш уже завершён или отменён.")
        return

    await send_giveaway_preview_post(message, bot, session, giveaway)
    await send_postlot_channel_picker(message, bot, session, giveaway, message.from_user.id)


@router.callback_query(PostLotCB.filter(F.action == "refresh"))
async def cb_postlot_refresh(
    callback: CallbackQuery,
    callback_data: PostLotCB,
    bot: Bot,
    session: AsyncSession,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return
    await callback.answer("Список обновлён")
    await send_postlot_channel_picker(callback, bot, session, giveaway, callback.from_user.id)


@router.callback_query(PostLotCB.filter(F.action == "cancel"))
async def cb_postlot_cancel(callback: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await callback.answer("Отменено")
    await safe_edit_or_send(callback, "❌ Публикация отменена.")


@router.callback_query(PostLotCB.filter(F.action == "pick"))
async def cb_postlot_pick(
    callback: CallbackQuery,
    callback_data: PostLotCB,
    bot: Bot,
    session: AsyncSession,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return

    ch = await ChannelService.get_channel(session, callback_data.ch_id)
    ch_title = ch.title if ch else str(callback_data.ch_id)
    if ch is None:
        resolved, err = await resolve_channel(bot, callback_data.ch_id)
        if err or resolved is None:
            await callback.answer("Канал недоступен.", show_alert=True)
            return
        ch_title = resolved.title

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Отмена ❌",
                    callback_data=PostLotCB(action="refresh", gw_id=giveaway.id).pack(),
                ),
                InlineKeyboardButton(
                    text="Публикуем ✅",
                    callback_data=PostLotCB(action="confirm", gw_id=giveaway.id, ch_id=callback_data.ch_id).pack(),
                ),
            ]
        ]
    )
    await callback.answer()
    await safe_edit_or_send(
        callback,
        f"ℹ️ Публикуем в канал - <i>{escape_html(ch_title)}</i>?",
        reply_markup=kb,
    )


@router.callback_query(PostLotCB.filter(F.action == "manual"))
async def cb_postlot_manual(
    callback: CallbackQuery,
    callback_data: PostLotCB,
    state: FSMContext,
) -> None:
    await state.set_state(PostLotState.channel)
    await state.update_data(gw_id=callback_data.gw_id)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "📝 Отправь ссылку на канал (<code>https://t.me/channel</code>), <code>@username</code>, ID (<code>-100...</code>) или перешли любой пост из канала.\n"
        "Бот и ты должны быть администраторами в этом канале.",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="⬅️ Назад к списку", callback_data=PostLotCB(action="refresh", gw_id=callback_data.gw_id).pack())]
            ]
        ),
    )
    if callback.message is not None:
        await callback.message.answer("Или выбери канал кнопкой ниже 👇", reply_markup=channel_picker_reply_kb(103))


@router.message(PostLotState.channel)
async def st_postlot_manual(
    message: Message,
    state: FSMContext,
    bot: Bot,
    session: AsyncSession,
) -> None:
    data = await state.get_data()
    giveaway = await GiveawayService.get_by_id(session, data.get("gw_id", 0))
    if giveaway is None:
        await state.clear()
        await message.answer("Розыгрыш не найден.", reply_markup=ReplyKeyboardRemove())
        return

    parsed = parse_channel_input(message)
    if parsed.error or parsed.chat_ref is None:
        await message.answer(f"❌ {parsed.error}")
        return

    resolved, err = await resolve_channel(bot, parsed.chat_ref, parsed.manual_invite_link)
    if err or resolved is None:
        await message.answer(f"❌ {err}")
        return

    if not resolved.bot_is_admin:
        await message.answer(
            f"❌ Бот ещё не администратор в канале <b>{escape_html(resolved.title)}</b>.\n"
            "Добавь бота в админы с правом публикации постов и отправь канал снова."
        )
        return

    user_is_ch_admin = await is_user_chat_admin(bot, resolved.chat_id, message.from_user.id)
    user_is_bot_admin = await AdminService.is_admin(session, message.from_user.id)
    if not user_is_ch_admin and not user_is_bot_admin:
        await message.answer("❌ Публиковать в канал может только его администратор.")
        return

    await ChannelService.upsert_channel(
        session=session,
        channel_id=resolved.chat_id,
        title=resolved.title,
        username=resolved.username,
        invite_link=resolved.invite_link,
        bot_is_admin=True,
        added_by=message.from_user.id,
    )
    await state.clear()

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Отмена ❌",
                    callback_data=PostLotCB(action="refresh", gw_id=giveaway.id).pack(),
                ),
                InlineKeyboardButton(
                    text="Публикуем ✅",
                    callback_data=PostLotCB(action="confirm", gw_id=giveaway.id, ch_id=resolved.chat_id).pack(),
                ),
            ]
        ]
    )
    await message.answer("Канал найден 👍", reply_markup=ReplyKeyboardRemove())
    await message.answer(
        f"ℹ️ Публикуем в канал - <i>{escape_html(resolved.title)}</i>?",
        reply_markup=kb,
    )


@router.callback_query(PostLotCB.filter(F.action == "confirm"))
async def cb_postlot_confirm(
    callback: CallbackQuery,
    callback_data: PostLotCB,
    bot: Bot,
    session: AsyncSession,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return

    if giveaway.status in (GiveawayStatus.COMPLETED, GiveawayStatus.CANCELLED):
        await callback.answer("Розыгрыш уже завершён.", show_alert=True)
        return

    user_is_ch_admin = await is_user_chat_admin(bot, callback_data.ch_id, callback.from_user.id)
    user_is_bot_admin = await AdminService.is_admin(session, callback.from_user.id)
    if not user_is_ch_admin and not user_is_bot_admin:
        await callback.answer("Вы не администратор этого канала.", show_alert=True)
        return

    ok, info = await GiveawayService.publish_to_channel(
        bot,
        session,
        giveaway,
        callback_data.ch_id,
        published_by=callback.from_user.id,
    )
    if not ok:
        await callback.answer("Ошибка публикации", show_alert=True)
        await safe_edit_or_send(callback, f"❌ {info}")
        return

    await callback.answer("✅ Опубликовано!")
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="📢 Опубликовать в ещё один канал",
                    callback_data=PostLotCB(action="refresh", gw_id=giveaway.id).pack(),
                )
            ]
        ]
    )
    await safe_edit_or_send(callback, f"✅ {info}", reply_markup=kb)


@router.callback_query(SponsorInvCB.filter(F.action == "cancel"))
async def cb_sponsor_inv_cancel(
    callback: CallbackQuery,
    state: FSMContext,
    session: AsyncSession,
) -> None:
    await state.clear()
    await SponsorService.clear_sponsor_session(session, callback.from_user.id)
    await callback.answer("Отменено")
    await safe_edit_or_send(callback, "❌ Подключение спонсорского канала отменено.")


@router.callback_query(SponsorInvCB.filter(F.action == "pick"))
async def cb_sponsor_inv_pick(
    callback: CallbackQuery,
    callback_data: SponsorInvCB,
    bot: Bot,
    session: AsyncSession,
) -> None:
    gw = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if gw is None or not gw.sponsor_invite_active:
        await callback.answer("Ссылка уже неактивна.", show_alert=True)
        return

    resolved, err = await resolve_channel(bot, callback_data.ch_id)
    if err or resolved is None or not resolved.bot_is_admin:
        await callback.answer("Бот должен быть админом в этом канале!", show_alert=True)
        return

    await SponsorService.save_sponsor_session(
        session=session,
        user_id=callback.from_user.id,
        giveaway_id=gw.id,
        channel_id=resolved.chat_id,
        channel_title=resolved.title,
        channel_username=resolved.username,
        invite_link=resolved.invite_link,
    )
    ref_txt = f"@{escape_html(resolved.username)}" if resolved.username else (escape_html(resolved.invite_link) if resolved.invite_link else f"<code>{resolved.chat_id}</code>")
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Подтвердить спонсорство", callback_data=SponsorInvCB(action="confirm", gw_id=gw.id).pack())],
            [InlineKeyboardButton(text="❌ Отмена", callback_data=SponsorInvCB(action="cancel", gw_id=gw.id).pack())],
        ]
    )
    await callback.answer()
    await safe_edit_or_send(
        callback,
        f"📢 <b>Проверь данные канала:</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"Канал: <b>{escape_html(resolved.title)}</b> ({ref_txt})\n"
        f"Розыгрыш: <b>#{gw.id} {escape_html(gw.title)}</b>",
        reply_markup=kb,
    )


@router.message(SponsorOnboardingState.channel)
async def st_sponsor_onboarding_channel(
    message: Message,
    state: FSMContext,
    bot: Bot,
    session: AsyncSession,
) -> None:
    data = await state.get_data()
    gw_id = data.get("gw_id")
    if not gw_id:
        await state.clear()
        return

    gw = await GiveawayService.get_by_id(session, gw_id)
    if gw is None or not gw.sponsor_invite_active:
        await state.clear()
        await SponsorService.clear_sponsor_session(session, message.from_user.id)
        await message.answer("❌ Ссылка для спонсоров уже неактивна.", reply_markup=ReplyKeyboardRemove())
        return

    parsed = parse_channel_input(message)
    if parsed.error or parsed.chat_ref is None:
        await message.answer(f"❌ {parsed.error}")
        return

    resolved, err = await resolve_channel(bot, parsed.chat_ref, parsed.manual_invite_link)
    if err or resolved is None:
        await message.answer(f"❌ {err}")
        return

    if not resolved.bot_is_admin:
        bot_uname = await get_bot_username(bot)
        add_url = f"https://t.me/{bot_uname}?startchannel=true&admin=invite_users+post_messages"
        await message.answer(
            f"⚠️ Бот ещё не администратор в канале <b>{escape_html(resolved.title)}</b>.\n"
            "Сначала добавь бота в админы канала — и он подхватит канал автоматически:",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="➕ Добавить бота в канал", url=add_url)]]
            ),
        )
        return

    user_ok = await is_user_chat_admin(bot, resolved.chat_id, message.from_user.id)
    bot_adm = await AdminService.is_admin(session, message.from_user.id)
    if not user_ok and not bot_adm:
        await message.answer("❌ Подключить канал может только его администратор.")
        return

    await SponsorService.save_sponsor_session(
        session=session,
        user_id=message.from_user.id,
        giveaway_id=gw.id,
        channel_id=resolved.chat_id,
        channel_title=resolved.title,
        channel_username=resolved.username,
        invite_link=resolved.invite_link,
    )

    ref_txt = f"@{escape_html(resolved.username)}" if resolved.username else (escape_html(resolved.invite_link) if resolved.invite_link else f"<code>{resolved.chat_id}</code>")
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Подтвердить спонсорство", callback_data=SponsorInvCB(action="confirm", gw_id=gw.id).pack())],
            [InlineKeyboardButton(text="❌ Отмена", callback_data=SponsorInvCB(action="cancel", gw_id=gw.id).pack())],
        ]
    )
    await message.answer("Канал проверен 👍", reply_markup=ReplyKeyboardRemove())
    await message.answer(
        f"📢 <b>Проверь данные канала:</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"Канал: <b>{escape_html(resolved.title)}</b> ({ref_txt})\n"
        f"Розыгрыш: <b>#{gw.id} {escape_html(gw.title)}</b>",
        reply_markup=kb,
        disable_web_page_preview=True,
    )


@router.callback_query(SponsorInvCB.filter(F.action == "confirm"))
async def cb_sponsor_inv_confirm(
    callback: CallbackQuery,
    bot: Bot,
    session: AsyncSession,
    db_user: User,
    state: FSMContext,
) -> None:
    sp_sess = await SponsorService.get_sponsor_session(session, db_user.id)
    if sp_sess is None or sp_sess.pending_channel_id is None:
        await callback.answer("Сначала добавь бота в канал или отправь ссылку.", show_alert=True)
        return

    gw = await GiveawayService.get_by_id(session, sp_sess.giveaway_id)
    if gw is None or not gw.sponsor_invite_active or gw.status in (GiveawayStatus.COMPLETED, GiveawayStatus.CANCELLED):
        await SponsorService.clear_sponsor_session(session, db_user.id)
        await state.clear()
        await callback.answer("Ссылка уже неактивна.", show_alert=True)
        await safe_edit_or_send(callback, "❌ Ссылка для спонсоров уже неактивна.")
        return

    pending_approval = not gw.sponsor_auto_approve
    sponsor, info = await SponsorService.add_sponsor(
        bot=bot,
        session=session,
        giveaway_id=gw.id,
        channel_ref=sp_sess.pending_channel_id,
        custom_link=sp_sess.pending_invite_link,
        added_by=db_user.id,
        via_invite=True,
        pending_approval=pending_approval,
    )
    if sponsor is None:
        await callback.answer("Ошибка подключения", show_alert=True)
        await safe_edit_or_send(callback, f"❌ {info}")
        return

    await SponsorService.clear_sponsor_session(session, db_user.id)
    await state.clear()
    await callback.answer("✅ Готово!")

    if pending_approval:
        await safe_edit_or_send(
            callback,
            f"⏳ <b>Заявка отправлена!</b>\n\n"
            f"Канал: <b>{escape_html(sponsor.channel_title)}</b>\n"
            "Организатор подтвердит подключение в ближайшее время.",
        )
        admin_kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="✅ Одобрить",
                        callback_data=SponsorCB(action="approve", gw_id=gw.id, sp_id=sponsor.id).pack(),
                    ),
                    InlineKeyboardButton(
                        text="❌ Отклонить",
                        callback_data=SponsorCB(action="reject", gw_id=gw.id, sp_id=sponsor.id).pack(),
                    ),
                ]
            ]
        )
    else:
        await safe_edit_or_send(
            callback,
            f"✅ <b>Канал «{escape_html(sponsor.channel_title)}» подключён!</b>\n\n"
            f"Теперь участники розыгрыша <b>#{gw.id} {escape_html(gw.title)}</b> обязаны быть подписаны на твой канал.",
        )
        admin_kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="🎁 К розыгрышу",
                        callback_data=AdminGwCB(action="view", gw_id=gw.id).pack(),
                    ),
                    InlineKeyboardButton(
                        text="🗑 Удалить",
                        callback_data=SponsorCB(action="del", gw_id=gw.id, sp_id=sponsor.id).pack(),
                    ),
                ]
            ]
        )

    await NotificationService.notify_admins_sponsor(bot, session, gw, sponsor, db_user, reply_markup=admin_kb)


@router.callback_query(MenuCB.filter(F.section == "noop"))
async def cb_noop(callback: CallbackQuery) -> None:
    await callback.answer()


@router.callback_query(MenuCB.filter(F.section == "user_home"))
async def cb_user_home(
    callback: CallbackQuery,
    state: FSMContext,
    session: AsyncSession,
    db_user: User,
) -> None:
    await state.clear()
    await callback.answer()
    await render_user_home(callback, session, db_user)


@router.callback_query(MenuCB.filter(F.section == "user_my"))
async def cb_user_my(callback: CallbackQuery, session: AsyncSession, db_user: User) -> None:
    rows_db = (
        await session.execute(
            select(Participant, Giveaway)
            .join(Giveaway, Giveaway.id == Participant.giveaway_id)
            .where(Participant.user_id == db_user.id)
            .order_by(Participant.joined_at.desc())
            .limit(15)
        )
    ).all()

    lines = ["🎟 <b>Мои участия</b>", "━━━━━━━━━━━━━━"]
    kb_rows: list[list[InlineKeyboardButton]] = []
    if not rows_db:
        lines.append("Вы ещё не участвуете ни в одном розыгрыше.")
    else:
        for part, gw in rows_db:
            icon = STATUS_LABELS[gw.status].split()[0]
            lines.append(f"{icon} <b>#{gw.id}</b> {escape_html(gw.title)} — шансов: <b>{part.total_chances}</b>")
            kb_rows.append(
                [
                    InlineKeyboardButton(
                        text=f"{icon} {gw.title[:36]}",
                        callback_data=UserGwCB(action="open", gw_id=gw.id).pack(),
                    )
                ]
            )

    kb_rows.append([InlineKeyboardButton(text="🏠 Главная", callback_data=MenuCB(section="user_home").pack())])
    await callback.answer()
    await safe_edit_or_send(callback, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=kb_rows))


@router.message(Command("donate"))
async def cmd_donate(message: Message, state: FSMContext) -> None:
    await state.set_state(DonateState.amount)
    await message.answer(
        "⭐ <b>Поддержать донатом (Telegram Stars)</b>\n"
        "━━━━━━━━━━━━━━\n"
        "Выбери сумму ниже или просто напиши в чат <b>любое число звёзд</b> (от 1 до 100 000):",
        reply_markup=donate_kb(),
    )


@router.callback_query(DonateCB.filter(F.action == "menu"))
async def cb_donate_menu(callback: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(DonateState.amount)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "⭐ <b>Поддержать донатом (Telegram Stars)</b>\n"
        "━━━━━━━━━━━━━━\n"
        "Выбери сумму ниже или просто напиши в чат <b>любое число звёзд</b> (от 1 до 100 000):",
        reply_markup=donate_kb(),
    )


@router.callback_query(DonateCB.filter(F.action == "close"))
async def cb_donate_close(callback: CallbackQuery, state: FSMContext, session: AsyncSession, db_user: User) -> None:
    await state.clear()
    await callback.answer()
    await render_user_home(callback, session, db_user)


async def send_stars_invoice(message: Message, user_id: int, amount: int) -> None:
    await message.answer_invoice(
        title="Поддержка проекта ⭐",
        description=f"Добровольный донат на {amount} Telegram Stars",
        payload=f"donate:{user_id}:{amount}",
        provider_token="",
        currency="XTR",
        prices=[LabeledPrice(label=f"Донат {amount} ⭐", amount=amount)],
    )


@router.callback_query(DonateCB.filter(F.action == "pay"))
async def cb_donate_pay(callback: CallbackQuery, callback_data: DonateCB, state: FSMContext) -> None:
    await state.clear()
    await callback.answer()
    if callback.message is not None:
        await send_stars_invoice(callback.message, callback.from_user.id, callback_data.amount)


@router.message(DonateState.amount)
async def st_donate_custom_amount(message: Message, state: FSMContext) -> None:
    raw = (message.text or "").strip()
    if not raw.isdigit() or not (1 <= int(raw) <= MAX_STARS_AMOUNT):
        await message.answer(
            f"Введи целое число звёзд от 1 до {MAX_STARS_AMOUNT} (или выбери кнопкой выше):",
            reply_markup=donate_kb(),
        )
        return
    amount = int(raw)
    await state.clear()
    await send_stars_invoice(message, message.from_user.id, amount)


@router.pre_checkout_query()
async def on_pre_checkout(pre_checkout_query: PreCheckoutQuery) -> None:
    await pre_checkout_query.answer(ok=True)


@router.message(F.successful_payment)
async def on_successful_payment(
    message: Message,
    bot: Bot,
    session: AsyncSession,
    db_user: User,
) -> None:
    payment = message.successful_payment
    if payment is None:
        return
    amount = payment.total_amount
    _, created = await DonationService.record_donation(
        session=session,
        user_id=db_user.id,
        amount=amount,
        currency=payment.currency,
        charge_id=payment.telegram_payment_charge_id,
        payload=payment.invoice_payload,
    )
    await message.answer(f"🙏 <b>Спасибо за донат в {amount} ⭐!</b>\nТвоя поддержка очень ценна.")
    if created:
        await NotificationService.notify_admins_donation(bot, session, db_user, amount)


@router.callback_query(UserGwCB.filter(F.action == "open"))
async def cb_user_open(
    callback: CallbackQuery,
    callback_data: UserGwCB,
    session: AsyncSession,
    db_user: User,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Розыгрыш не найден.", show_alert=True)
        return
    await callback.answer()
    await send_user_giveaway_post(callback, session, giveaway, db_user.id, ref_id=callback_data.ref_id)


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
        await send_user_giveaway_post(
            callback,
            session,
            giveaway,
            db_user.id,
            ref_id=ref_id or 0,
            missing_sponsors=result.missing_sponsors,
            edit_markup_only=True,
        )
        return

    if not result.ok:
        await callback.answer(result.message, show_alert=True)
        return

    await callback.answer(result.message, show_alert=True)
    if not result.already_joined:
        GiveawayService.schedule_button_refresh(bot, giveaway.id)

    await send_user_giveaway_post(callback, session, giveaway, db_user.id, edit_markup_only=True)


@router.callback_query(UserGwCB.filter(F.action == "ref"))
async def cb_user_ref(
    callback: CallbackQuery,
    callback_data: UserGwCB,
    bot: Bot,
    session: AsyncSession,
    db_user: User,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None or not giveaway.referral_enabled:
        await callback.answer("Реферальная система отключена.", show_alert=True)
        return
    participant = await ParticipantService.get_participant(session, giveaway.id, db_user.id)
    if participant is None:
        await callback.answer("Сначала примите участие.", show_alert=True)
        return

    invited = await session.scalar(
        select(func.count(Referral.id)).where(
            Referral.giveaway_id == giveaway.id,
            Referral.referrer_id == db_user.id,
            Referral.status == ReferralStatus.CONFIRMED,
        )
    ) or 0
    bot_uname = await get_bot_username(bot)
    link = build_deep_link(bot_uname, giveaway.public_code, referrer_id=db_user.id)
    share_url = f"https://t.me/share/url?url={quote(link)}&text={quote('Участвуй в розыгрыше!')}"
    await callback.answer()
    if callback.message is not None:
        await callback.message.answer(
            f"🎯 <b>Ваша реферальная ссылка:</b>\n"
            f"<code>{link}</code>\n\n"
            f"Приглашено: <b>{invited}</b> | Ваши шансы: <b>{participant.total_chances}</b>",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="📤 Поделиться ссылкой", url=share_url)]]
            ),
        )


@router.callback_query(UserGwCB.filter(F.action == "winners"))
async def cb_user_winners(callback: CallbackQuery, callback_data: UserGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    winners = await WinnerService.list_winners(session, giveaway.id, only_active=True)
    await callback.answer()
    lines = [f"🏆 <b>Победители — {escape_html(giveaway.title)}</b>", "━━━━━━━━━━━━━━"]
    if winners:
        for win, usr in winners:
            lines.append(f"<b>{win.position} место</b> — {format_user_label(usr, win.user_id)}")
    else:
        lines.append("Победители не выбраны.")
    if callback.message is not None:
        await callback.message.answer("\n".join(lines))


async def render_admin_home(
    target: Message | CallbackQuery,
    session: AsyncSession,
    user_id: int,
) -> None:
    st = await StatisticsService.get_global_stats(session)
    is_sa = await AdminService.is_superadmin(session, user_id)
    text_msg = (
        "⚙️ <b>Панель управления</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"🎁 Активных: <b>{st['giveaways_active']}</b> | Черновиков: <b>{st['giveaways_draft']}</b> | Завершённых: <b>{st['giveaways_completed']}</b>\n"
        f"👥 Пользователей: <b>{st['users_total']}</b> | Участий: <b>{st['participants_total']}</b>\n"
        f"📢 Каналов бота: <b>{st['channels_total']}</b> | ⭐ Донаты: <b>{st['stars_total']} ⭐</b>"
    )
    await safe_edit_or_send(target, text_msg, reply_markup=admin_main_kb(is_sa))


@admin_router.message(Command("admin"))
async def cmd_admin(message: Message, session: AsyncSession, state: FSMContext) -> None:
    await state.clear()
    await render_admin_home(message, session, message.from_user.id)


@admin_router.callback_query(MenuCB.filter(F.section == "home"))
async def cb_admin_home(callback: CallbackQuery, session: AsyncSession, state: FSMContext) -> None:
    await state.clear()
    await callback.answer()
    await render_admin_home(callback, session, callback.from_user.id)


@admin_router.callback_query(MenuCB.filter(F.section == "create"))
async def cb_create_start(callback: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await state.set_state(CreateGiveawayState.post)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "➕ <b>Новый розыгрыш — Шаг 1/3</b>\n"
        "━━━━━━━━━━━━━━\n"
        "Закинь готовый пост: <b>фото, видео или GIF с текстом</b> (или просто текст).\n"
        "Всё форматирование (жирный, курсив, встроенные ссылки) сохранится 1 в 1.",
        reply_markup=cancel_kb("home"),
    )


def extract_post_payload(message: Message) -> tuple[Optional[str], MediaType, str, str, Optional[str]]:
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

    plain = message.caption if media_type != MediaType.NONE else message.text
    post_html = message.html_text or ""
    if media_type == MediaType.NONE and not post_html.strip():
        return None, MediaType.NONE, "", "", "Отправь фото/видео/GIF с текстом или текстовый пост."
    if media_type != MediaType.NONE and len(plain or "") > 1024:
        return None, MediaType.NONE, "", "", f"Подпись слишком длинная ({len(plain or '')}/1024 симв.)."
    if media_type == MediaType.NONE and len(plain or "") > 4096:
        return None, MediaType.NONE, "", "", f"Текст слишком длинный ({len(plain or '')}/4096 симв.)."

    title = extract_title_from_plain(plain)
    return media_file_id, media_type, post_html, title, None


@admin_router.message(CreateGiveawayState.post)
async def st_create_post(message: Message, state: FSMContext) -> None:
    media_file_id, media_type, post_html, title, err = extract_post_payload(message)
    if err:
        await message.answer(f"❌ {err}", reply_markup=cancel_kb())
        return

    await state.update_data(
        media_file_id=media_file_id,
        media_type=media_type.value,
        post_html=post_html,
        title=title,
    )
    await state.set_state(CreateGiveawayState.winners_count)
    await message.answer(
        "➕ <b>Шаг 2/3</b>\n\nСколько будет <b>победителей</b>? (например: <code>9</code>)",
        reply_markup=cancel_kb(),
    )


@admin_router.message(CreateGiveawayState.winners_count)
async def st_create_winners(message: Message, state: FSMContext, session: AsyncSession) -> None:
    raw = (message.text or "").strip()
    if not raw.isdigit() or not (1 <= int(raw) <= 500):
        await message.answer("Введи число от 1 до 500:", reply_markup=cancel_kb())
        return
    await state.update_data(winners_count=int(raw))
    await state.set_state(CreateGiveawayState.ends_at)
    tz_name = await SettingsService.get(session, "timezone")
    example = format_local_datetime(utcnow() + timedelta(days=7), tz_name)
    await message.answer(
        f"➕ <b>Шаг 3/3</b>\n\nКогда подвести <b>итоги</b> ({escape_html(tz_name)})?\n\n"
        f"Примеры:\n"
        f"• <code>17.12 10:00</code>\n"
        f"• <code>{example}</code>\n"
        f"• <code>+30m</code>, <code>+6h</code>, <code>+7d</code>",
        reply_markup=cancel_kb(),
    )


@admin_router.message(CreateGiveawayState.ends_at)
async def st_create_finish(message: Message, state: FSMContext, session: AsyncSession) -> None:
    tz_name = await SettingsService.get(session, "timezone")
    try:
        ends_utc = parse_local_datetime(message.text or "", tz_name)
    except ValueError as exc:
        await message.answer(str(exc), reply_markup=cancel_kb())
        return
    if ends_utc <= utcnow() + timedelta(minutes=1):
        await message.answer("Дата должна быть в будущем. Введи снова:", reply_markup=cancel_kb())
        return

    data = await state.get_data()
    await state.clear()

    giveaway = await GiveawayService.create_from_post(
        session=session,
        created_by=message.from_user.id,
        title=data["title"],
        post_html=data["post_html"],
        winners_count=data["winners_count"],
        ends_at=ends_utc,
        media_file_id=data.get("media_file_id"),
        media_type=MediaType(data.get("media_type", MediaType.NONE.value)),
        status=GiveawayStatus.DRAFT,
    )
    await render_admin_giveaway_card(
        message,
        session,
        giveaway,
        notice=f"Готово! Код публикации: <code>/{giveaway.post_code}</code>",
    )


@admin_router.callback_query(MenuCB.filter(F.section == "giveaways"))
async def cb_admin_giveaways(callback: CallbackQuery, callback_data: MenuCB, session: AsyncSession) -> None:
    await callback.answer()
    page = callback_data.page
    statuses = [
        GiveawayStatus.ACTIVE,
        GiveawayStatus.DRAFT,
        GiveawayStatus.DRAWING,
        GiveawayStatus.COMPLETED,
        GiveawayStatus.CANCELLED,
    ]
    items, total = await GiveawayService.list_by_statuses(session, statuses, limit=PAGE_SIZE, offset=(page - 1) * PAGE_SIZE)
    total_pages = max(1, math.ceil(total / PAGE_SIZE))

    rows: list[list[InlineKeyboardButton]] = []
    for gw in items:
        icon = STATUS_LABELS[gw.status].split()[0]
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{icon} #{gw.id} {gw.title[:34]}",
                    callback_data=AdminGwCB(action="view", gw_id=gw.id).pack(),
                )
            ]
        )

    if total_pages > 1:
        nav: list[InlineKeyboardButton] = []
        if page > 1:
            nav.append(InlineKeyboardButton(text="◀️", callback_data=MenuCB(section="giveaways", page=page - 1).pack()))
        nav.append(InlineKeyboardButton(text=f"{page}/{total_pages}", callback_data=MenuCB(section="noop").pack()))
        if page < total_pages:
            nav.append(InlineKeyboardButton(text="▶️", callback_data=MenuCB(section="giveaways", page=page + 1).pack()))
        rows.append(nav)

    rows.append([InlineKeyboardButton(text="➕ Новый розыгрыш", callback_data=MenuCB(section="create").pack())])
    rows.append([InlineKeyboardButton(text="⬅️ Меню", callback_data=MenuCB(section="home").pack())])

    text_msg = f"🎁 <b>Розыгрыши</b> (всего: {total})" if items else "🎁 <b>Розыгрыши</b>\n\nПока пусто."
    await safe_edit_or_send(callback, text_msg, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


async def render_admin_giveaway_card(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    notice: Optional[str] = None,
) -> None:
    await GiveawayService.ensure_codes(session, giveaway)
    tz_name = await SettingsService.get(session, "timezone")
    cnt = await StatisticsService.get_giveaway_counts(session, giveaway.id)
    pending_note = f" (+{cnt['sponsors_pending']} ⏳)" if cnt["sponsors_pending"] else ""

    lines = [
        f"🎁 <b>#{giveaway.id} {escape_html(giveaway.title)}</b>",
        "━━━━━━━━━━━━━━",
        f"Статус: <b>{STATUS_LABELS[giveaway.status]}</b>",
        f"🏆 Победителей: <b>{giveaway.winners_count}</b> | ⏰ Итоги: <b>{format_local_datetime(giveaway.ends_at, tz_name)}</b>",
        f"👥 Участников: <b>{cnt['participants']}</b> | 📢 Спонсоров: <b>{cnt['sponsors']}{pending_note}</b>",
        f"📡 Опубликовано в каналах: <b>{cnt['publications']}</b>",
        f"📋 Код публикации: <code>/{giveaway.post_code}</code>",
        f"🤖 Автоитоги: <b>{'Да' if giveaway.auto_draw else 'Нет'}</b> | 🔗 Рефералы: <b>{'Да' if giveaway.referral_enabled else 'Нет'}</b>",
    ]
    if notice:
        lines.append(f"\nℹ️ {notice}")

    rows: list[list[InlineKeyboardButton]] = []
    if giveaway.status in (GiveawayStatus.DRAFT, GiveawayStatus.ACTIVE):
        rows.append(
            [
                InlineKeyboardButton(text="🚀 Опубликовать", callback_data=AdminGwCB(action="publish", gw_id=giveaway.id).pack()),
                InlineKeyboardButton(text="📋 Код поста", callback_data=AdminGwCB(action="postcode", gw_id=giveaway.id).pack()),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"📢 Спонсоры ({cnt['sponsors']})",
                    callback_data=SponsorCB(action="list", gw_id=giveaway.id).pack(),
                ),
                InlineKeyboardButton(
                    text="🔗 Ссылка спонсорам",
                    callback_data=AdminGwCB(action="sp_link", gw_id=giveaway.id).pack(),
                ),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"👥 Участники ({cnt['participants']})",
                    callback_data=ParticipantCB(action="list", gw_id=giveaway.id, page=1).pack(),
                ),
                InlineKeyboardButton(
                    text="👁 Предпросмотр",
                    callback_data=AdminGwCB(action="preview", gw_id=giveaway.id).pack(),
                ),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(text="✏️ Заменить пост", callback_data=AdminGwCB(action="edit_post", gw_id=giveaway.id).pack()),
                InlineKeyboardButton(text="⚙️ Параметры", callback_data=AdminGwCB(action="params", gw_id=giveaway.id).pack()),
            ]
        )
        if giveaway.status == GiveawayStatus.DRAFT:
            rows.append(
                [InlineKeyboardButton(text="▶️ Активировать (без публикации)", callback_data=AdminGwCB(action="activate", gw_id=giveaway.id).pack())]
            )
        else:
            rows.append(
                [
                    InlineKeyboardButton(text="🎲 Подвести итоги", callback_data=WinnerCB(action="draw_confirm", gw_id=giveaway.id).pack()),
                    InlineKeyboardButton(text="🔄 Обновить кнопку", callback_data=AdminGwCB(action="refresh_btn", gw_id=giveaway.id).pack()),
                ]
            )
        rows.append([InlineKeyboardButton(text="🚫 Отменить розыгрыш", callback_data=AdminGwCB(action="cancel_gw", gw_id=giveaway.id).pack())])
    else:
        rows.append(
            [
                InlineKeyboardButton(text="🏆 Победители / Реролл", callback_data=WinnerCB(action="list", gw_id=giveaway.id).pack()),
                InlineKeyboardButton(
                    text=f"👥 Участники ({cnt['participants']})",
                    callback_data=ParticipantCB(action="list", gw_id=giveaway.id, page=1).pack(),
                ),
            ]
        )

    rows.append([InlineKeyboardButton(text="⬅️ К розыгрышам", callback_data=MenuCB(section="giveaways", page=1).pack())])
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(AdminGwCB.filter(F.action == "view"))
async def cb_gw_view(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession, state: FSMContext) -> None:
    await state.clear()
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer()
    await render_admin_giveaway_card(callback, session, giveaway)


@admin_router.callback_query(AdminGwCB.filter(F.action == "postcode"))
async def cb_gw_postcode(
    callback: CallbackQuery,
    callback_data: AdminGwCB,
    bot: Bot,
    session: AsyncSession,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await GiveawayService.ensure_codes(session, giveaway)
    bot_uname = await get_bot_username(bot)
    direct_link = build_deep_link(bot_uname, giveaway.public_code)
    code_cmd = f"/{giveaway.post_code}"
    share_txt = (
        f"Отправь боту @{bot_uname} этот код, чтобы выложить розыгрыш в свой канал:\n"
        f"{code_cmd}"
    )
    share_url = f"https://t.me/share/url?url={quote(f'https://t.me/{bot_uname}')}&text={quote(share_txt)}"

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📤 Переслать код партнёру", url=share_url)],
            [InlineKeyboardButton(text="🚀 Выложить сейчас", callback_data=AdminGwCB(action="publish", gw_id=giveaway.id).pack())],
            [InlineKeyboardButton(text="⬅️ К розыгрышу", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())],
        ]
    )
    await callback.answer()
    await safe_edit_or_send(
        callback,
        f"📋 <b>Код публикации розыгрыша #{giveaway.id}</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"Нажми чтобы скопировать и отправь боту:\n\n"
        f"<code>{code_cmd}</code>\n\n"
        "Бот покажет готовый пост с кнопкой и предложит выбрать канал → <b>«Публикуем ✅»</b>.\n\n"
        f"🔗 Прямая ссылка на участие:\n<code>{direct_link}</code>",
        reply_markup=kb,
    )


@admin_router.callback_query(AdminGwCB.filter(F.action == "preview"))
async def cb_gw_preview(callback: CallbackQuery, callback_data: AdminGwCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None or callback.message is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer()
    await send_giveaway_preview_post(callback.message, bot, session, giveaway)


@admin_router.callback_query(AdminGwCB.filter(F.action == "activate"))
async def cb_gw_activate(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    giveaway.status = GiveawayStatus.ACTIVE
    await session.flush()
    await callback.answer("Активирован!")
    await render_admin_giveaway_card(callback, session, giveaway, notice="Розыгрыш активен.")


@admin_router.callback_query(AdminGwCB.filter(F.action == "refresh_btn"))
async def cb_gw_refresh_btn(callback: CallbackQuery, callback_data: AdminGwCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    ok = await GiveawayService.refresh_published_button(bot, session, giveaway)
    await callback.answer("✅ Кнопка в каналах обновлена!" if ok else "Нет опубликованных постов.", show_alert=True)


@admin_router.callback_query(AdminGwCB.filter(F.action == "cancel_gw"))
async def cb_gw_cancel(callback: CallbackQuery, callback_data: AdminGwCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    giveaway.status = GiveawayStatus.CANCELLED
    await session.flush()
    await GiveawayService.refresh_published_button(bot, session, giveaway)
    await callback.answer("Отменён.")
    await render_admin_giveaway_card(callback, session, giveaway, notice="Розыгрыш отменён.")


@admin_router.callback_query(AdminGwCB.filter(F.action == "publish"))
async def cb_gw_publish(
    callback: CallbackQuery,
    callback_data: AdminGwCB,
    bot: Bot,
    session: AsyncSession,
) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer()
    if callback.message is not None:
        await send_giveaway_preview_post(callback.message, bot, session, giveaway)
        await send_postlot_channel_picker(callback.message, bot, session, giveaway, callback.from_user.id)


async def render_sponsor_link_menu(
    target: Message | CallbackQuery,
    bot: Bot,
    session: AsyncSession,
    giveaway: Giveaway,
) -> None:
    await GiveawayService.ensure_codes(session, giveaway)
    bot_uname = await get_bot_username(bot)
    link = build_sponsor_invite_link(bot_uname, giveaway.sponsor_invite_token or "")
    share_txt = f"Стань спонсором розыгрыша «{giveaway.title}» — перейди и подключи свой канал в 2 клика:"
    share_url = f"https://t.me/share/url?url={quote(link)}&text={quote(share_txt)}"

    via_cnt = await session.scalar(
        select(func.count(GiveawaySponsor.id)).where(
            GiveawaySponsor.giveaway_id == giveaway.id,
            GiveawaySponsor.via_invite.is_(True),
        )
    ) or 0

    status_txt = "🟢 Активна" if giveaway.sponsor_invite_active else "🔴 Отключена"
    auto_txt = "ВКЛ (добавляются сразу)" if giveaway.sponsor_auto_approve else "ВЫКЛ (через твоё одобрение)"

    text_msg = (
        f"🔗 <b>Реферальная ссылка для спонсоров</b>\n"
        f"🎯 Розыгрыш: <b>#{giveaway.id} {escape_html(giveaway.title)}</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"Статус ссылки: {status_txt}\n"
        f"Авто-приём: <b>{auto_txt}</b>\n"
        f"Подключено по ссылке: <b>{via_cnt}</b>\n\n"
        f"Отправь эту ссылку людям — они зайдут, добавят бота в свой канал и подтвердят спонсорство:\n\n"
        f"<code>{link}</code>"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📤 Отправить спонсору", url=share_url)],
            [
                InlineKeyboardButton(
                    text=f"⚡ Авто-приём: {'ВКЛ' if giveaway.sponsor_auto_approve else 'ВЫКЛ'}",
                    callback_data=AdminGwCB(action="sp_auto", gw_id=giveaway.id).pack(),
                )
            ],
            [
                InlineKeyboardButton(
                    text="🔴 Отключить" if giveaway.sponsor_invite_active else "🟢 Включить",
                    callback_data=AdminGwCB(action="sp_toggle", gw_id=giveaway.id).pack(),
                ),
                InlineKeyboardButton(
                    text="🔄 Новая ссылка",
                    callback_data=AdminGwCB(action="sp_regen", gw_id=giveaway.id).pack(),
                ),
            ],
            [InlineKeyboardButton(text="⬅️ К розыгрышу", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())],
        ]
    )
    await safe_edit_or_send(target, text_msg, reply_markup=kb)


@admin_router.callback_query(AdminGwCB.filter(F.action == "sp_link"))
async def cb_gw_sp_link(callback: CallbackQuery, callback_data: AdminGwCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer()
    await render_sponsor_link_menu(callback, bot, session, giveaway)


@admin_router.callback_query(AdminGwCB.filter(F.action == "sp_auto"))
async def cb_gw_sp_auto(callback: CallbackQuery, callback_data: AdminGwCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    giveaway.sponsor_auto_approve = not giveaway.sponsor_auto_approve
    await session.flush()
    await callback.answer("Режим обновлён")
    await render_sponsor_link_menu(callback, bot, session, giveaway)


@admin_router.callback_query(AdminGwCB.filter(F.action == "sp_toggle"))
async def cb_gw_sp_toggle(callback: CallbackQuery, callback_data: AdminGwCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    giveaway.sponsor_invite_active = not giveaway.sponsor_invite_active
    await session.flush()
    await callback.answer("Статус обновлён")
    await render_sponsor_link_menu(callback, bot, session, giveaway)


@admin_router.callback_query(AdminGwCB.filter(F.action == "sp_regen"))
async def cb_gw_sp_regen(callback: CallbackQuery, callback_data: AdminGwCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await GiveawayService.regenerate_sponsor_token(session, giveaway)
    await callback.answer("🔄 Сгенерирована новая ссылка!", show_alert=True)
    await render_sponsor_link_menu(callback, bot, session, giveaway)


@admin_router.callback_query(AdminGwCB.filter(F.action == "edit_post"))
async def cb_gw_edit_post(callback: CallbackQuery, callback_data: AdminGwCB, state: FSMContext) -> None:
    await state.set_state(EditGiveawayState.post)
    await state.update_data(gw_id=callback_data.gw_id)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "✏️ Отправь новый готовый пост (фото/видео/GIF с текстом или просто текст):",
        reply_markup=cancel_kb("giveaways"),
    )


@admin_router.message(EditGiveawayState.post)
async def st_gw_edit_post(message: Message, state: FSMContext, session: AsyncSession) -> None:
    data = await state.get_data()
    giveaway = await GiveawayService.get_by_id(session, data["gw_id"])
    if giveaway is None:
        await state.clear()
        return

    media_file_id, media_type, post_html, title, err = extract_post_payload(message)
    if err:
        await message.answer(f"❌ {err}")
        return

    giveaway.media_file_id = media_file_id
    giveaway.media_type = media_type
    giveaway.description = post_html
    giveaway.title = title
    await session.flush()
    await state.clear()
    await render_admin_giveaway_card(message, session, giveaway, notice="Пост обновлён.")


@admin_router.callback_query(AdminGwCB.filter(F.action == "params"))
async def cb_gw_params(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer()
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🏆 Победителей",
                    callback_data=AdminGwCB(action="edit_val", gw_id=giveaway.id, extra="winners").pack(),
                ),
                InlineKeyboardButton(
                    text="⏰ Дата итогов",
                    callback_data=AdminGwCB(action="edit_val", gw_id=giveaway.id, extra="ends_at").pack(),
                ),
            ],
            [
                InlineKeyboardButton(
                    text="🔘 Текст кнопки",
                    callback_data=AdminGwCB(action="edit_val", gw_id=giveaway.id, extra="btn").pack(),
                ),
                InlineKeyboardButton(
                    text=f"🎯 Реф. бонус (+{giveaway.referral_bonus_chances})",
                    callback_data=AdminGwCB(action="edit_val", gw_id=giveaway.id, extra="ref_bonus").pack(),
                ),
            ],
            [
                InlineKeyboardButton(
                    text=f"🤖 Автоитоги: {'ВКЛ' if giveaway.auto_draw else 'ВЫКЛ'}",
                    callback_data=AdminGwCB(action="toggle_auto", gw_id=giveaway.id).pack(),
                ),
                InlineKeyboardButton(
                    text=f"🔗 Рефералы: {'ВКЛ' if giveaway.referral_enabled else 'ВЫКЛ'}",
                    callback_data=AdminGwCB(action="toggle_ref", gw_id=giveaway.id).pack(),
                ),
            ],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())],
        ]
    )
    await safe_edit_or_send(
        callback,
        f"⚙️ <b>Параметры розыгрыша #{giveaway.id}</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"🔘 Кнопка на посте: <b>{escape_html(giveaway.button_text)}</b>",
        reply_markup=kb,
    )


@admin_router.callback_query(AdminGwCB.filter(F.action == "toggle_auto"))
async def cb_gw_toggle_auto(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    giveaway.auto_draw = not giveaway.auto_draw
    await session.flush()
    await callback.answer("Сохранено")
    await cb_gw_params(callback, callback_data, session)


@admin_router.callback_query(AdminGwCB.filter(F.action == "toggle_ref"))
async def cb_gw_toggle_ref(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    giveaway.referral_enabled = not giveaway.referral_enabled
    await session.flush()
    await callback.answer("Сохранено")
    await cb_gw_params(callback, callback_data, session)


@admin_router.callback_query(AdminGwCB.filter(F.action == "edit_val"))
async def cb_gw_edit_val(callback: CallbackQuery, callback_data: AdminGwCB, state: FSMContext, session: AsyncSession) -> None:
    await state.set_state(EditGiveawayState.value)
    await state.update_data(gw_id=callback_data.gw_id, field=callback_data.extra)
    await callback.answer()
    tz_name = await SettingsService.get(session, "timezone")
    prompts = {
        "winners": "🏆 Введи новое количество победителей (1–500):",
        "ends_at": f"⏰ Введи новую дату итогов ({escape_html(tz_name)}), например <code>17.12 10:00</code> или <code>+2h</code>:",
        "btn": "🔘 Введи новый текст кнопки на посте (до 40 символов), например <code>💎 Принять участие</code>:",
        "ref_bonus": "🎯 Введи число бонусных шансов за 1 приглашённого друга (1–20):",
    }
    await safe_edit_or_send(callback, prompts.get(callback_data.extra, "Введи значение:"), reply_markup=cancel_kb("giveaways"))


@admin_router.message(EditGiveawayState.value)
async def st_gw_edit_val(message: Message, state: FSMContext, bot: Bot, session: AsyncSession) -> None:
    data = await state.get_data()
    giveaway = await GiveawayService.get_by_id(session, data["gw_id"])
    if giveaway is None:
        await state.clear()
        return

    raw = (message.text or "").strip()
    field = data["field"]
    if field == "winners":
        if not raw.isdigit() or not (1 <= int(raw) <= 500):
            await message.answer("Введи число от 1 до 500:")
            return
        giveaway.winners_count = int(raw)
    elif field == "ends_at":
        tz_name = await SettingsService.get(session, "timezone")
        try:
            giveaway.ends_at = parse_local_datetime(raw, tz_name)
        except ValueError as exc:
            await message.answer(str(exc))
            return
    elif field == "btn":
        if not raw or len(raw) > 40:
            await message.answer("Текст кнопки должен быть от 1 до 40 символов:")
            return
        giveaway.button_text = raw
        GiveawayService.schedule_button_refresh(bot, giveaway.id)
    elif field == "ref_bonus":
        if not raw.isdigit() or not (1 <= int(raw) <= 20):
            await message.answer("Введи число от 1 до 20:")
            return
        giveaway.referral_bonus_chances = int(raw)

    await session.flush()
    await state.clear()
    await render_admin_giveaway_card(message, session, giveaway, notice="Сохранено.")


async def render_sponsors_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    notice: Optional[str] = None,
) -> None:
    sponsors = await SponsorService.list_sponsors(session, giveaway.id, only_active=False, include_pending=True)
    lines = [f"📢 <b>Спонсоры — {escape_html(giveaway.title)}</b>", "━━━━━━━━━━━━━━"]
    if not sponsors:
        lines.append("Спонсоры не добавлены (проверка подписок отключена).")
    else:
        for idx, sp in enumerate(sponsors, start=1):
            st = "⏳" if sp.pending_approval else ("🟢" if sp.is_active else "⚪️")
            tag = " [по ссылке]" if sp.via_invite else ""
            ref = f" @{escape_html(sp.channel_username)}" if sp.channel_username else ""
            lines.append(f"{idx}. {st} <b>{escape_html(sp.channel_title)}</b>{ref}{tag}")
    if notice:
        lines.append(f"\nℹ️ {notice}")

    rows: list[list[InlineKeyboardButton]] = []
    for sp in sponsors:
        if sp.pending_approval:
            rows.append(
                [
                    InlineKeyboardButton(
                        text=f"✅ Одобрить {sp.channel_title[:20]}",
                        callback_data=SponsorCB(action="approve", gw_id=giveaway.id, sp_id=sp.id).pack(),
                    ),
                    InlineKeyboardButton(
                        text="❌",
                        callback_data=SponsorCB(action="reject", gw_id=giveaway.id, sp_id=sp.id).pack(),
                    ),
                ]
            )
        else:
            rows.append(
                [
                    InlineKeyboardButton(
                        text=f"{'🟢' if sp.is_active else '⚪️'} {sp.channel_title[:26]}",
                        callback_data=SponsorCB(action="toggle", gw_id=giveaway.id, sp_id=sp.id).pack(),
                    ),
                    InlineKeyboardButton(
                        text="🗑",
                        callback_data=SponsorCB(action="del", gw_id=giveaway.id, sp_id=sp.id).pack(),
                    ),
                ]
            )
    rows.append(
        [
            InlineKeyboardButton(text="➕ Добавить канал", callback_data=SponsorCB(action="add", gw_id=giveaway.id).pack()),
            InlineKeyboardButton(text="🔗 Ссылка спонсорам", callback_data=AdminGwCB(action="sp_link", gw_id=giveaway.id).pack()),
        ]
    )
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())])
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(SponsorCB.filter(F.action == "list"))
async def cb_sponsor_list(callback: CallbackQuery, callback_data: SponsorCB, session: AsyncSession, state: FSMContext) -> None:
    await state.clear()
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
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
        "➕ <b>Добавление спонсора</b>\n"
        "━━━━━━━━━━━━━━\n"
        "Отправь любой из вариантов:\n"
        "• Ссылку: <code>https://t.me/channel</code>\n"
        "• Username: <code>@channel</code>\n"
        "• ID: <code>-1001234567890</code> (для приватного можно дописать ссылку через пробел)\n"
        "• Или просто перешли любой пост из канала.\n\n"
        "Бот должен быть админом в этом канале.",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="❌ Отмена", callback_data=SponsorCB(action="list", gw_id=callback_data.gw_id).pack())]
            ]
        ),
    )


@admin_router.message(SponsorState.channel)
async def st_sponsor_add(message: Message, state: FSMContext, bot: Bot, session: AsyncSession) -> None:
    data = await state.get_data()
    giveaway = await GiveawayService.get_by_id(session, data["gw_id"])
    if giveaway is None:
        await state.clear()
        return

    parsed = parse_channel_input(message)
    if parsed.error or parsed.chat_ref is None:
        await message.answer(
            f"❌ {parsed.error}",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="❌ Отмена", callback_data=SponsorCB(action="list", gw_id=giveaway.id).pack())]]
            ),
        )
        return

    sponsor, msg = await SponsorService.add_sponsor(
        bot,
        session,
        giveaway.id,
        parsed.chat_ref,
        custom_link=parsed.manual_invite_link,
        added_by=message.from_user.id,
    )
    if sponsor is None:
        await message.answer(
            f"❌ {msg}",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="❌ Отмена", callback_data=SponsorCB(action="list", gw_id=giveaway.id).pack())]]
            ),
        )
        return

    await state.clear()
    await render_sponsors_menu(message, session, giveaway, notice=f"✅ {msg}")


@admin_router.callback_query(SponsorCB.filter(F.action == "approve"))
async def cb_sponsor_approve(callback: CallbackQuery, callback_data: SponsorCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    sponsor = await SponsorService.approve_sponsor(session, callback_data.sp_id)
    if giveaway is None or sponsor is None:
        await callback.answer("Не найдено.", show_alert=True)
        return
    await callback.answer("✅ Спонсор одобрен!")
    if sponsor.added_by:
        await NotificationService.send_user_message(
            bot,
            session,
            sponsor.added_by,
            f"✅ Твой канал <b>{escape_html(sponsor.channel_title)}</b> одобрен и подключён как спонсор к розыгрышу <b>#{giveaway.id}</b>!",
            giveaway_id=giveaway.id,
            notification_type="sponsor_approved",
        )
    await render_sponsors_menu(callback, session, giveaway, notice=f"Спонсор «{escape_html(sponsor.channel_title)}» одобрен.")


@admin_router.callback_query(SponsorCB.filter(F.action == "reject"))
async def cb_sponsor_reject(callback: CallbackQuery, callback_data: SponsorCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    sponsor = await SponsorService.delete_sponsor(session, callback_data.sp_id)
    if sponsor is None:
        await callback.answer("Не найдено.", show_alert=True)
        return
    await callback.answer("❌ Заявка отклонена.")
    if sponsor.added_by:
        await NotificationService.send_user_message(
            bot,
            session,
            sponsor.added_by,
            f"❌ Заявка канала <b>{escape_html(sponsor.channel_title)}</b> в спонсоры розыгрыша <b>#{callback_data.gw_id}</b> отклонена.",
            giveaway_id=callback_data.gw_id,
            notification_type="sponsor_rejected",
        )
    if giveaway is not None:
        await render_sponsors_menu(callback, session, giveaway, notice="Заявка отклонена.")
    else:
        await safe_edit_or_send(callback, "❌ Заявка отклонена.")


@admin_router.callback_query(SponsorCB.filter(F.action == "toggle"))
async def cb_sponsor_toggle(callback: CallbackQuery, callback_data: SponsorCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await SponsorService.toggle_sponsor(session, callback_data.sp_id)
    await callback.answer("Обновлено")
    await render_sponsors_menu(callback, session, giveaway)


@admin_router.callback_query(SponsorCB.filter(F.action == "del"))
async def cb_sponsor_delete(callback: CallbackQuery, callback_data: SponsorCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await SponsorService.delete_sponsor(session, callback_data.sp_id)
    await callback.answer("Удалён")
    await render_sponsors_menu(callback, session, giveaway)


async def render_participants_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    page: int = 1,
) -> None:
    items, total = await ParticipantService.list_participants(session, giveaway.id, limit=PAGE_SIZE, offset=(page - 1) * PAGE_SIZE)
    total_pages = max(1, math.ceil(total / PAGE_SIZE))

    lines = [f"👥 <b>Участники — {escape_html(giveaway.title)}</b>\nВсего: <b>{total}</b>"]
    rows: list[list[InlineKeyboardButton]] = []
    for pt, usr in items:
        mark = "🚫" if pt.is_disqualified else "✅"
        name = usr.first_name if usr else str(pt.user_id)
        uname = f" @{usr.username}" if usr and usr.username else ""
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{mark} {name[:16]}{uname[:14]} (🎟{pt.total_chances})",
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

    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())])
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
        await callback.answer("Не найден.", show_alert=True)
        return
    usr = await session.get(User, pt.user_id)
    tz_name = await SettingsService.get(session, "timezone")
    text_msg = (
        f"👤 <b>Участник розыгрыша</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"{format_user_label(usr, pt.user_id)}\n"
        f"ID: <code>{pt.user_id}</code>\n"
        f"Вход: {format_local_datetime(pt.joined_at, tz_name)}\n"
        f"Шансов: <b>{pt.total_chances}</b>\n"
        f"Статус: <b>{'🚫 Дисквалифицирован' if pt.is_disqualified else '✅ Участвует'}</b>"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ Вернуть" if pt.is_disqualified else "🚫 Дисквалифицировать",
                    callback_data=ParticipantCB(action="disq", gw_id=pt.giveaway_id, pt_id=pt.id, page=callback_data.page).pack(),
                ),
                InlineKeyboardButton(
                    text="👤 Профиль юзера",
                    callback_data=UsersCB(action="view", uid=pt.user_id, page=1).pack(),
                ),
            ],
            [
                InlineKeyboardButton(
                    text="⬅️ К участникам",
                    callback_data=ParticipantCB(action="list", gw_id=pt.giveaway_id, page=callback_data.page).pack(),
                )
            ],
        ]
    )
    await callback.answer()
    await safe_edit_or_send(callback, text_msg, reply_markup=kb)


@admin_router.callback_query(ParticipantCB.filter(F.action == "disq"))
async def cb_participant_disq(callback: CallbackQuery, callback_data: ParticipantCB, session: AsyncSession) -> None:
    pt = await ParticipantService.toggle_disqualify(session, callback_data.pt_id, reason="Администратором")
    if pt is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer("Обновлено")
    await cb_participant_detail(callback, callback_data, session)


@admin_router.callback_query(WinnerCB.filter(F.action == "draw_confirm"))
async def cb_draw_confirm(callback: CallbackQuery, callback_data: WinnerCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Подвести итоги сейчас", callback_data=WinnerCB(action="draw_run", gw_id=giveaway.id).pack())],
            [InlineKeyboardButton(text="⬅️ Отмена", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())],
        ]
    )
    await callback.answer()
    await safe_edit_or_send(
        callback,
        f"🎲 Завершить <b>{escape_html(giveaway.title)}</b> и выбрать <b>{giveaway.winners_count}</b> победителя(ей) прямо сейчас?",
        reply_markup=kb,
    )


@admin_router.callback_query(WinnerCB.filter(F.action == "draw_run"))
async def cb_draw_run(callback: CallbackQuery, callback_data: WinnerCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    try:
        winners = await WinnerService.draw_winners(bot, session, giveaway, draw_type=DrawType.MANUAL, drawn_by=callback.from_user.id)
    except ValueError as exc:
        await callback.answer(str(exc), show_alert=True)
        return

    await NotificationService.notify_draw_results(bot, session, giveaway, winners, is_reroll=False)
    await callback.answer(f"Выбрано: {len(winners)}")
    await render_winners_menu(callback, session, giveaway, notice="Итоги подведены.")


async def render_winners_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    notice: Optional[str] = None,
) -> None:
    winners = await WinnerService.list_winners(session, giveaway.id, only_active=True)
    lines = [f"🏆 <b>Победители — {escape_html(giveaway.title)}</b>", "━━━━━━━━━━━━━━"]
    rows: list[list[InlineKeyboardButton]] = []

    if not winners:
        lines.append("Победители ещё не выбраны.")
    else:
        for win, usr in winners:
            lines.append(f"<b>{win.position} место</b> — {format_user_label(usr, win.user_id)}")
            rows.append(
                [
                    InlineKeyboardButton(
                        text=f"🔄 Реролл места #{win.position}",
                        callback_data=WinnerCB(action="reroll_one", gw_id=giveaway.id, win_id=win.id).pack(),
                    )
                ]
            )
    if notice:
        lines.append(f"\nℹ️ {notice}")

    if giveaway.status == GiveawayStatus.COMPLETED:
        rows.append([InlineKeyboardButton(text="🔄 Реролл ВСЕХ", callback_data=WinnerCB(action="reroll_all", gw_id=giveaway.id).pack())])
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())])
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
        winners = await WinnerService.draw_winners(bot, session, giveaway, draw_type=DrawType.REROLL, drawn_by=callback.from_user.id)
    except ValueError as exc:
        await callback.answer(str(exc), show_alert=True)
        return

    await NotificationService.notify_draw_results(bot, session, giveaway, winners, is_reroll=True)
    await callback.answer("Реролл выполнен!")
    await render_winners_menu(callback, session, giveaway, notice="Все победители перевыбраны.")


@admin_router.callback_query(WinnerCB.filter(F.action == "reroll_one"))
async def cb_reroll_one(callback: CallbackQuery, callback_data: WinnerCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    try:
        winners = await WinnerService.draw_winners(
            bot, session, giveaway, draw_type=DrawType.REROLL, drawn_by=callback.from_user.id, reroll_winner_id=callback_data.win_id
        )
    except ValueError as exc:
        await callback.answer(str(exc), show_alert=True)
        return
    if not winners:
        await callback.answer("Нет свободных участников для замены.", show_alert=True)
        return
    await NotificationService.notify_draw_results(bot, session, giveaway, winners, is_reroll=True)
    await callback.answer("Победитель заменён!")
    await render_winners_menu(callback, session, giveaway, notice="Выбран новый победитель.")


async def render_users_list(
    target: Message | CallbackQuery,
    session: AsyncSession,
    page: int = 1,
    search_query: Optional[str] = None,
) -> None:
    items, total = await UserService.list_users(session, limit=PAGE_SIZE, offset=(page - 1) * PAGE_SIZE, search_query=search_query)
    total_pages = max(1, math.ceil(total / PAGE_SIZE))

    header = f"👥 <b>Пользователи</b> (найдено: {total})" if search_query else f"👥 <b>Пользователи бота</b> (всего: {total})"
    rows: list[list[InlineKeyboardButton]] = []
    for usr in items:
        mark = "🚫" if usr.is_banned else ("🔕" if usr.is_bot_blocked else "👤")
        uname = f" @{usr.username}" if usr.username else ""
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{mark} {usr.first_name[:16]}{uname[:14]}",
                    callback_data=UsersCB(action="view", uid=usr.id, page=page).pack(),
                )
            ]
        )

    if total_pages > 1 and not search_query:
        nav: list[InlineKeyboardButton] = []
        if page > 1:
            nav.append(InlineKeyboardButton(text="◀️", callback_data=UsersCB(action="list", page=page - 1).pack()))
        nav.append(InlineKeyboardButton(text=f"{page}/{total_pages}", callback_data=MenuCB(section="noop").pack()))
        if page < total_pages:
            nav.append(InlineKeyboardButton(text="▶️", callback_data=UsersCB(action="list", page=page + 1).pack()))
        rows.append(nav)

    rows.append([InlineKeyboardButton(text="🔍 Поиск (ID / @username)", callback_data=UsersCB(action="search").pack())])
    if search_query:
        rows.append([InlineKeyboardButton(text="📋 Показать всех", callback_data=UsersCB(action="list", page=1).pack())])
    rows.append([InlineKeyboardButton(text="⬅️ Меню", callback_data=MenuCB(section="home").pack())])

    text_msg = header if items else f"{header}\n\nНикого не найдено."
    await safe_edit_or_send(target, text_msg, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(UsersCB.filter(F.action == "list"))
async def cb_users_list(callback: CallbackQuery, callback_data: UsersCB, session: AsyncSession, state: FSMContext) -> None:
    await state.clear()
    await callback.answer()
    await render_users_list(callback, session, page=callback_data.page)


@admin_router.callback_query(UsersCB.filter(F.action == "search"))
async def cb_users_search(callback: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(UserManageState.search)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "🔍 Введи <b>Telegram ID</b>, <code>@username</code> или имя пользователя:",
        reply_markup=cancel_kb("home"),
    )


@admin_router.message(UserManageState.search)
async def st_users_search(message: Message, state: FSMContext, session: AsyncSession) -> None:
    query = (message.text or "").strip()
    await state.clear()
    await render_users_list(message, session, page=1, search_query=query)


async def render_user_profile(
    target: Message | CallbackQuery,
    session: AsyncSession,
    user_id: int,
    page: int = 1,
    notice: Optional[str] = None,
) -> None:
    profile = await UserService.get_user_profile(session, user_id)
    if profile is None:
        await safe_edit_or_send(target, "Пользователь не найден.", reply_markup=cancel_kb("home"))
        return

    usr: User = profile["user"]
    tz_name = await SettingsService.get(session, "timezone")
    status_str = "🚫 Забанен" if usr.is_banned else ("🔕 Заблокировал бота" if usr.is_bot_blocked else "🟢 Активен")

    lines = [
        "👤 <b>Профиль пользователя</b>",
        "━━━━━━━━━━━━━━",
        f"Имя: {format_user_label(usr, usr.id)}",
        f"ID: <code>{usr.id}</code>",
        f"Статус: <b>{status_str}</b>",
        f"Регистрация: {format_local_datetime(usr.created_at, tz_name)}",
        f"Активность: {format_local_datetime(usr.last_activity_at, tz_name)}",
        f"\n🎯 Участий: <b>{profile['joined_cnt']}</b> | 🏆 Побед: <b>{profile['wins_cnt']}</b>",
        f"🔗 Приглашено друзей: <b>{profile['refs_cnt']}</b>",
        f"⭐ Донаты: <b>{profile['stars_sum']} ⭐</b> ({profile['donations_cnt']} шт.)",
    ]
    if notice:
        lines.append(f"\nℹ️ {notice}")

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ Разбанить" if usr.is_banned else "🚫 Забанить",
                    callback_data=UsersCB(action="ban", uid=usr.id, page=page).pack(),
                ),
                InlineKeyboardButton(
                    text="✉️ Написать в ЛС",
                    callback_data=UsersCB(action="dm", uid=usr.id, page=page).pack(),
                ),
            ],
            [InlineKeyboardButton(text="⬅️ К пользователям", callback_data=UsersCB(action="list", page=page).pack())],
        ]
    )
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=kb)


@admin_router.callback_query(UsersCB.filter(F.action == "view"))
async def cb_user_view(callback: CallbackQuery, callback_data: UsersCB, session: AsyncSession) -> None:
    await callback.answer()
    await render_user_profile(callback, session, callback_data.uid, page=callback_data.page)


@admin_router.callback_query(UsersCB.filter(F.action == "ban"))
async def cb_user_ban(callback: CallbackQuery, callback_data: UsersCB, session: AsyncSession) -> None:
    ok, msg = await UserService.toggle_ban(session, callback_data.uid)
    await callback.answer(msg, show_alert=not ok)
    await render_user_profile(callback, session, callback_data.uid, page=callback_data.page, notice=msg)


@admin_router.callback_query(UsersCB.filter(F.action == "dm"))
async def cb_user_dm(callback: CallbackQuery, callback_data: UsersCB, state: FSMContext) -> None:
    await state.set_state(UserManageState.direct_message)
    await state.update_data(target_uid=callback_data.uid, page=callback_data.page)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        f"✉️ Отправь сообщение (текст или медиа) для пользователя <code>{callback_data.uid}</code>:",
        reply_markup=cancel_kb("home"),
    )


@admin_router.message(UserManageState.direct_message)
async def st_user_dm(message: Message, state: FSMContext, session: AsyncSession) -> None:
    data = await state.get_data()
    uid = data["target_uid"]
    page = data.get("page", 1)
    await state.clear()

    try:
        await message.copy_to(chat_id=uid)
        notice = "✅ Сообщение доставлено."
    except TelegramAPIError as exc:
        notice = f"❌ Не удалось доставить: {escape_html(str(exc))}"
    await render_user_profile(message, session, uid, page=page, notice=notice)


@admin_router.callback_query(MenuCB.filter(F.section == "broadcast"))
async def cb_broadcast_start(callback: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(BroadcastState.post)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "📢 <b>Рассылка пользователям</b>\n"
        "━━━━━━━━━━━━━━\n"
        "Отправь сообщение (текст, фото, видео или GIF), которое нужно разослать по всей базе:",
        reply_markup=cancel_kb("home"),
    )


@admin_router.message(BroadcastState.post)
async def st_broadcast_post(message: Message, state: FSMContext) -> None:
    await state.update_data(bc_chat_id=message.chat.id, bc_msg_id=message.message_id)
    await state.set_state(BroadcastState.confirm)
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🚀 Отправить всем", callback_data=MenuCB(section="broadcast_go").pack())],
            [InlineKeyboardButton(text="❌ Отмена", callback_data=MenuCB(section="home").pack())],
        ]
    )
    await message.answer("Подтверждаешь запуск рассылки этого сообщения?", reply_markup=kb)


@admin_router.callback_query(MenuCB.filter(F.section == "broadcast_go"), StateFilter(BroadcastState.confirm))
async def cb_broadcast_go(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    data = await state.get_data()
    await state.clear()
    await callback.answer("Рассылка запущена!")
    await safe_edit_or_send(callback, "⏳ Идёт рассылка...")

    sent, failed = await NotificationService.broadcast_copy(bot, data["bc_chat_id"], data["bc_msg_id"])
    kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Меню", callback_data=MenuCB(section="home").pack())]]
    )
    await safe_edit_or_send(
        callback,
        f"✅ <b>Рассылка завершена!</b>\n\nДоставлено: <b>{sent}</b>\nОшибок / блок: <b>{failed}</b>",
        reply_markup=kb,
    )


@admin_router.callback_query(MenuCB.filter(F.section == "donations"))
async def cb_admin_donations(callback: CallbackQuery, session: AsyncSession) -> None:
    summary = await DonationService.get_summary(session, limit=10)
    tz_name = await SettingsService.get(session, "timezone")

    lines = [
        "⭐ <b>Донаты (Telegram Stars)</b>",
        "━━━━━━━━━━━━━━",
        f"Всего собрано: <b>{summary['total_stars']} ⭐</b>",
        f"Оплат: <b>{summary['total_count']}</b> | Донатеров: <b>{summary['unique_donors']}</b>",
    ]
    top_donors = summary["top_donors"]
    if top_donors:
        lines.append("\n🏅 <b>Топ донатеров:</b>")
        for idx, (uid, amt, usr) in enumerate(top_donors, start=1):
            lines.append(f"{idx}. {format_user_label(usr, uid)} — <b>{amt} ⭐</b>")

    recent = summary["recent"]
    if recent:
        lines.append("\n🕒 <b>Последние донаты:</b>")
        for don, usr in recent:
            lines.append(
                f"• {format_user_label(usr, don.user_id)} — <b>{don.amount} ⭐</b> ({format_local_datetime(don.created_at, tz_name)})"
            )

    kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Меню", callback_data=MenuCB(section="home").pack())]]
    )
    await callback.answer()
    await safe_edit_or_send(callback, "\n".join(lines), reply_markup=kb)


@admin_router.callback_query(MenuCB.filter(F.section == "stats"))
async def cb_global_stats(callback: CallbackQuery, session: AsyncSession) -> None:
    st = await StatisticsService.get_global_stats(session)
    db_kind = "SQLite" if settings.is_sqlite else "PostgreSQL"
    text_msg = (
        "📊 <b>Статистика</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"👤 Пользователей: <b>{st['users_total']}</b> (бан: {st['users_banned']}, блок: {st['users_blocked']})\n"
        f"🟢 Активных розыгрышей: <b>{st['giveaways_active']}</b> (черновиков: {st['giveaways_draft']})\n"
        f"🏁 Завершённых: <b>{st['giveaways_completed']}</b>\n"
        f"🎟 Всего участий: <b>{st['participants_total']}</b>\n"
        f"📢 Каналов бота: <b>{st['channels_total']}</b>\n"
        f"⭐ Всего донатов: <b>{st['stars_total']} ⭐</b>\n"
        f"🗄 БД: <b>{db_kind}</b>"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Меню", callback_data=MenuCB(section="home").pack())]]
    )
    await callback.answer()
    await safe_edit_or_send(callback, text_msg, reply_markup=kb)


async def render_settings_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    notice: Optional[str] = None,
) -> None:
    cfg = await SettingsService.get_all(session)

    def flag(k: str) -> str:
        return "🟢 ВКЛ" if cfg.get(k) == "1" else "⚪️ ВЫКЛ"

    text_msg = (
        "⚙️ <b>Настройки</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"🕒 Часовой пояс: <b>{escape_html(cfg['timezone'])}</b>\n"
        f"🔍 Перепроверка подписок перед итогом: <b>{flag('recheck_subs_before_draw')}</b>\n"
        f"📩 Писать победителям в ЛС: <b>{flag('notify_winners_dm')}</b>\n"
        f"📡 Публиковать итоги в канал: <b>{flag('notify_channel_results')}</b>"
    )
    if notice:
        text_msg += f"\n\nℹ️ {notice}"

    rows = [
        [InlineKeyboardButton(text="🕒 Изменить часовой пояс", callback_data=SettingCB(action="edit", key="timezone").pack())],
        [
            InlineKeyboardButton(
                text=f"Перепроверка подписок: {flag('recheck_subs_before_draw')}",
                callback_data=SettingCB(action="toggle", key="recheck_subs_before_draw").pack(),
            )
        ],
        [
            InlineKeyboardButton(
                text=f"Писать победителям в ЛС: {flag('notify_winners_dm')}",
                callback_data=SettingCB(action="toggle", key="notify_winners_dm").pack(),
            )
        ],
        [
            InlineKeyboardButton(
                text=f"Итоги в канал: {flag('notify_channel_results')}",
                callback_data=SettingCB(action="toggle", key="notify_channel_results").pack(),
            )
        ],
        [InlineKeyboardButton(text="⬅️ Меню", callback_data=MenuCB(section="home").pack())],
    ]
    await safe_edit_or_send(target, text_msg, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(MenuCB.filter(F.section == "settings"))
async def cb_settings_menu(callback: CallbackQuery, session: AsyncSession) -> None:
    await callback.answer()
    await render_settings_menu(callback, session)


@admin_router.callback_query(SettingCB.filter(F.action == "toggle"))
async def cb_setting_toggle(callback: CallbackQuery, callback_data: SettingCB, session: AsyncSession) -> None:
    current = await SettingsService.get_bool(session, callback_data.key)
    await SettingsService.set(session, callback_data.key, "0" if current else "1", callback.from_user.id)
    await callback.answer("Сохранено")
    await render_settings_menu(callback, session)


@admin_router.callback_query(SettingCB.filter(F.action == "edit"))
async def cb_setting_edit(callback: CallbackQuery, callback_data: SettingCB, state: FSMContext) -> None:
    await state.set_state(SettingEditState.value)
    await state.update_data(key=callback_data.key)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "Введи часовой пояс (например: <code>Europe/Moscow</code>, <code>UTC</code>, <code>Asia/Almaty</code>):",
        reply_markup=cancel_kb("settings"),
    )


@admin_router.message(SettingEditState.value)
async def st_setting_edit(message: Message, state: FSMContext, session: AsyncSession) -> None:
    from zoneinfo import ZoneInfo

    data = await state.get_data()
    raw = (message.text or "").strip()
    try:
        ZoneInfo(raw)
    except Exception:
        await message.answer("Неизвестный часовой пояс. Пример: <code>Europe/Moscow</code>")
        return

    await SettingsService.set(session, data["key"], raw, message.from_user.id)
    await state.clear()
    await render_settings_menu(message, session, notice="Сохранено.")


async def render_admins_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    actor_id: int,
    notice: Optional[str] = None,
) -> None:
    admins = await AdminService.list_admins(session)
    is_sa = await AdminService.is_superadmin(session, actor_id)

    lines = ["🛡 <b>Администраторы</b>", "━━━━━━━━━━━━━━"]
    rows: list[list[InlineKeyboardButton]] = []
    for adm, usr in admins:
        role_icon = "👑" if adm.role == AdminRole.SUPERADMIN else "🔧"
        lines.append(f"{role_icon} {format_user_label(usr, adm.user_id)}")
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
        rows.append([InlineKeyboardButton(text="➕ Добавить админа", callback_data=AdminRoleCB(action="add").pack())])
    rows.append([InlineKeyboardButton(text="⬅️ Меню", callback_data=MenuCB(section="home").pack())])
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
        "➕ Отправь <b>Telegram ID</b> пользователя или перешли его сообщение:",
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
    elif (message.text or "").strip().isdigit():
        target_id = int(message.text.strip())

    if target_id is None:
        await message.answer("Укажи числовой ID или перешли сообщение:", reply_markup=cancel_kb("admins"))
        return

    await AdminService.add_admin(session, target_id, AdminRole.ADMIN, message.from_user.id, first_name, username)
    await state.clear()
    await render_admins_menu(message, session, message.from_user.id, notice=f"Админ <code>{target_id}</code> добавлен.")


@admin_router.callback_query(AdminRoleCB.filter(F.action == "del"), SuperAdminFilter())
async def cb_admin_del(callback: CallbackQuery, callback_data: AdminRoleCB, session: AsyncSession) -> None:
    ok, msg = await AdminService.remove_admin(session, callback_data.uid, callback.from_user.id)
    await callback.answer(msg, show_alert=not ok)
    await render_admins_menu(callback, session, callback.from_user.id, notice=msg)


def backup_menu_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📥 Скачать бэкап", callback_data=BackupCB(action="download").pack())],
            [InlineKeyboardButton(text="📤 Восстановить из файла", callback_data=BackupCB(action="restore").pack())],
            [InlineKeyboardButton(text="⬅️ Меню", callback_data=MenuCB(section="home").pack())],
        ]
    )


async def send_backup_file(target: Message, session: AsyncSession) -> None:
    filename, archive_bytes, counts = await export_database_backup(session)
    caption = (
        f"💾 <b>Бэкап БД</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"👤 Юзеров: <b>{counts.get('users', 0)}</b>\n"
        f"🎁 Розыгрышей: <b>{counts.get('giveaways', 0)}</b>\n"
        f"👥 Участников: <b>{counts.get('participants', 0)}</b>\n"
        f"⭐ Донатов: <b>{counts.get('donations', 0)}</b>"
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
        f"💾 <b>Бэкап и восстановление БД</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"СУБД: <b>{db_type}</b>\n"
        "Быстрая выгрузка: /backup",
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
        "📤 Отправь файл бэкапа (<code>.json.gz</code> или <code>.json</code>):",
        reply_markup=cancel_kb("home"),
    )


@admin_router.message(BackupState.waiting_file, SuperAdminFilter())
async def st_backup_file_received(message: Message, bot: Bot, state: FSMContext) -> None:
    doc = message.document
    if doc is None:
        await message.answer("Отправь именно файл бэкапа:", reply_markup=cancel_kb("home"))
        return
    if doc.file_size and doc.file_size > MAX_BACKUP_BYTES:
        await message.answer("Файл больше 20 МБ.", reply_markup=cancel_kb("home"))
        return

    file_buf = await bot.download(doc)
    if file_buf is None:
        await message.answer("Не удалось скачать файл.", reply_markup=cancel_kb("home"))
        return
    raw_bytes = file_buf.read()

    try:
        _, counts = parse_backup_bytes(raw_bytes)
    except ValueError as exc:
        await message.answer(f"❌ Ошибка файла: {escape_html(str(exc))}", reply_markup=cancel_kb("home"))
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
        f"✅ <b>Файл проверен!</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"• Юзеров: <b>{counts.get('users', 0)}</b>\n"
        f"• Розыгрышей: <b>{counts.get('giveaways', 0)}</b>\n"
        f"• Участников: <b>{counts.get('participants', 0)}</b>\n"
        f"• Донатов: <b>{counts.get('donations', 0)}</b>\n\n"
        "⚠️ Текущая база будет заменена данными из файла.",
        reply_markup=kb,
    )


@admin_router.callback_query(BackupCB.filter(F.action == "cancel"), SuperAdminFilter())
async def cb_backup_cancel(callback: CallbackQuery, state: FSMContext) -> None:
    data = await state.get_data()
    if data.get("restore_path"):
        Path(data["restore_path"]).unlink(missing_ok=True)
    await state.clear()
    await callback.answer("Отменено")
    await safe_edit_or_send(callback, "Восстановление отменено.", reply_markup=backup_menu_kb())


@admin_router.callback_query(BackupCB.filter(F.action == "confirm"), SuperAdminFilter())
async def cb_backup_confirm(callback: CallbackQuery, state: FSMContext, session: AsyncSession) -> None:
    data = await state.get_data()
    restore_path_str = data.get("restore_path")
    if not restore_path_str or not Path(restore_path_str).exists():
        await state.clear()
        await callback.answer("Файл не найден, загрузи заново.", show_alert=True)
        return

    temp_path = Path(restore_path_str)
    try:
        payload, _ = parse_backup_bytes(temp_path.read_bytes())
        restored = await restore_database_backup(session, payload)
    except Exception as exc:
        logger.exception("Database restore failed: %s", exc)
        await callback.answer("Ошибка восстановления.", show_alert=True)
        await safe_edit_or_send(callback, f"❌ Ошибка: {escape_html(str(exc))}", reply_markup=backup_menu_kb())
        return
    finally:
        temp_path.unlink(missing_ok=True)
        await state.clear()

    await callback.answer("Готово!")
    await safe_edit_or_send(
        callback,
        f"✅ <b>База восстановлена!</b>\n"
        f"Юзеров: <b>{restored.get('users', 0)}</b> | Розыгрышей: <b>{restored.get('giveaways', 0)}</b> | Донатов: <b>{restored.get('donations', 0)}</b>",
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

    await bot.set_my_commands(
        [
            BotCommand(command="start", description="Главное меню"),
            BotCommand(command="donate", description="Поддержать донатом (Stars)"),
            BotCommand(command="admin", description="Админ-панель"),
            BotCommand(command="backup", description="Бэкап базы данных"),
            BotCommand(command="cancel", description="Отменить действие"),
        ]
    )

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