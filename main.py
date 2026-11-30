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
    LabeledPrice,
    Message,
    PreCheckoutQuery,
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
    escape_html,
    extract_title_from_plain,
    format_local_datetime,
    format_user_label,
    get_giveaway_post_html,
    parse_local_datetime,
    parse_start_payload,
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


class SponsorState(StatesGroup):
    channel = State()


class UserManageState(StatesGroup):
    search = State()
    direct_message = State()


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
            InlineKeyboardButton(text="🎯 Розыгрыши", callback_data=MenuCB(section="giveaways", page=1).pack()),
            InlineKeyboardButton(text="👥 Пользователи", callback_data=UsersCB(action="list", page=1).pack()),
        ],
        [
            InlineKeyboardButton(text="⭐ Донаты", callback_data=MenuCB(section="donations").pack()),
            InlineKeyboardButton(text="📊 Статистика", callback_data=MenuCB(section="stats").pack()),
        ],
        [
            InlineKeyboardButton(text="⚙️ Настройки", callback_data=MenuCB(section="settings").pack()),
            InlineKeyboardButton(text="🛡 Админы", callback_data=MenuCB(section="admins").pack()),
        ],
    ]
    if is_superadmin:
        rows.append(
            [InlineKeyboardButton(text="💾 Бэкап БД", callback_data=BackupCB(action="menu").pack())]
        )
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
                rows.append([InlineKeyboardButton(text=f"📢 {sp.channel_title}", url=sp.invite_link)])
            elif sp.channel_username:
                rows.append(
                    [InlineKeyboardButton(text=f"📢 {sp.channel_title}", url=f"https://t.me/{sp.channel_username}")]
                )
            else:
                rows.append(
                    [InlineKeyboardButton(text=f"📢 Канал #{idx}: {sp.channel_title}", callback_data=MenuCB(section="noop").pack())]
                )

    if giveaway.status == GiveawayStatus.ACTIVE:
        if not is_participant:
            btn_text = "✅ Проверить подписку" if missing_sponsors else f"🎉 Участвовать ({participants_count})"
            rows.append(
                [InlineKeyboardButton(text=btn_text, callback_data=UserGwCB(action="join", gw_id=giveaway.id, ref_id=ref_id).pack())]
            )
        else:
            rows.append(
                [InlineKeyboardButton(text=f"✅ Вы участвуете ({participants_count})", callback_data=MenuCB(section="noop").pack())]
            )
            if giveaway.referral_enabled:
                rows.append(
                    [InlineKeyboardButton(text="🔗 Пригласить друга (+шанс)", callback_data=UserGwCB(action="ref", gw_id=giveaway.id).pack())]
                )
    elif giveaway.status == GiveawayStatus.COMPLETED:
        rows.append(
            [InlineKeyboardButton(text="🏆 Посмотреть победителей", callback_data=UserGwCB(action="winners", gw_id=giveaway.id).pack())]
        )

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
            [InlineKeyboardButton(text="❌ Закрыть", callback_data=DonateCB(action="close").pack())],
        ]
    )


router = Router(name="main_router")
admin_router = Router(name="admin_router")
admin_router.message.filter(AdminFilter())
admin_router.callback_query.filter(AdminFilter())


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

    await msg_target.answer(post_html, reply_markup=markup)


async def render_user_home(
    target: Message | CallbackQuery,
    session: AsyncSession,
    db_user: User,
) -> None:
    items, _ = await GiveawayService.list_by_statuses(session, [GiveawayStatus.ACTIVE], limit=10, offset=0)
    is_adm = await AdminService.is_admin(session, db_user.id)

    lines = [f"Привет, <b>{escape_html(db_user.first_name)}</b>!"]
    rows: list[list[InlineKeyboardButton]] = []

    if items:
        lines.append("\n🎯 Активные розыгрыши:")
        for gw in items:
            rows.append(
                [InlineKeyboardButton(text=f"🎁 {gw.title[:36]}", callback_data=UserGwCB(action="open", gw_id=gw.id).pack())]
            )
    else:
        lines.append("\nАктивных розыгрышей сейчас нет.")

    rows.append([InlineKeyboardButton(text="⭐ Поддержать донатом", callback_data=DonateCB(action="menu").pack())])
    if is_adm:
        rows.append([InlineKeyboardButton(text="🛠 Админ-панель", callback_data=MenuCB(section="home").pack())])

    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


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
            await message.answer("Розыгрыш не найден.")
            return
        if ref_id and ref_id != db_user.id:
            await state.update_data(pending_ref={str(giveaway.id): ref_id})
        await send_user_giveaway_post(message, session, giveaway, db_user.id, ref_id=ref_id or 0)
        return

    await render_user_home(message, session, db_user)


@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext) -> None:
    await state.clear()
    await message.answer("Действие отменено.")


@router.message(Command("donate"))
async def cmd_donate(message: Message, state: FSMContext) -> None:
    await state.set_state(DonateState.amount)
    await message.answer(
        "⭐ <b>Поддержать донатом (Telegram Stars)</b>\n\n"
        "Выберите сумму ниже или просто напишите в чат <b>любое число звёзд</b> (от 1 до 100 000):",
        reply_markup=donate_kb(),
    )


@router.callback_query(DonateCB.filter(F.action == "menu"))
async def cb_donate_menu(callback: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(DonateState.amount)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "⭐ <b>Поддержать донатом (Telegram Stars)</b>\n\n"
        "Выберите сумму ниже или просто напишите в чат <b>любое число звёзд</b> (от 1 до 100 000):",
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
            f"Введите целое число звёзд от 1 до {MAX_STARS_AMOUNT} (или выберите кнопкой выше):",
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
    await DonationService.record_donation(
        session=session,
        user_id=db_user.id,
        amount=amount,
        currency=payment.currency,
        charge_id=payment.telegram_payment_charge_id,
        payload=payment.invoice_payload,
    )
    await message.answer(f"🙏 <b>Спасибо за донат в {amount} ⭐!</b>\nВаша поддержка очень ценна.")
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
        await GiveawayService.refresh_published_button(bot, session, giveaway)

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
        await callback.answer("Реферальная система недоступна.", show_alert=True)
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
    me = await bot.get_me()
    link = build_deep_link(me.username or "", giveaway.public_code, referrer_id=db_user.id)
    await callback.answer()
    if callback.message is not None:
        await callback.message.answer(
            f"🔗 <b>Ваша реферальная ссылка:</b>\n<code>{link}</code>\n\n"
            f"Приглашено: <b>{invited}</b> | Ваши шансы: <b>{participant.total_chances}</b>"
        )


@router.callback_query(UserGwCB.filter(F.action == "winners"))
async def cb_user_winners(callback: CallbackQuery, callback_data: UserGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    winners = await WinnerService.list_winners(session, giveaway.id, only_active=True)
    await callback.answer()
    lines = [f"🏆 <b>Победители — {escape_html(giveaway.title)}</b>\n"]
    if winners:
        for win, usr in winners:
            lines.append(f"{win.position}. {format_user_label(usr, win.user_id)}")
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
        f"🛠 <b>Админ-панель</b>\n\n"
        f"🎯 Активных: <b>{st['giveaways_active']}</b> | Черновиков: <b>{st['giveaways_draft']}</b> | Завершённых: <b>{st['giveaways_completed']}</b>\n"
        f"👥 Пользователей: <b>{st['users_total']}</b> | Участий: <b>{st['participants_total']}</b>\n"
        f"⭐ Собрано звёзд: <b>{st['stars_total']}</b>"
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
    await state.set_state(CreateGiveawayState.post)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "➕ <b>Новый розыгрыш — Шаг 1/3</b>\n\n"
        "Закинь готовый пост: <b>фото, видео или GIF с текстом</b> (или просто текст).\n"
        "Всё форматирование (жирный, курсив, ссылки) сохранится 1 в 1.",
        reply_markup=cancel_kb("home"),
    )


def extract_post_payload(message: Message) -> tuple[Optional[str], MediaType, str, str]:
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
    title = extract_title_from_plain(plain)
    return media_file_id, media_type, post_html, title


@admin_router.message(CreateGiveawayState.post)
async def st_create_post(message: Message, state: FSMContext) -> None:
    media_file_id, media_type, post_html, title = extract_post_payload(message)
    if media_type == MediaType.NONE and not post_html.strip():
        await message.answer("Отправь фото/видео/GIF с текстом или текстовый пост:", reply_markup=cancel_kb())
        return

    await state.update_data(
        media_file_id=media_file_id,
        media_type=media_type.value,
        post_html=post_html,
        title=title,
    )
    await state.set_state(CreateGiveawayState.winners_count)
    await message.answer(
        "➕ <b>Шаг 2/3</b>\n\nСколько <b>победителей</b>? (например: <code>9</code>)",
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
        f"➕ <b>Шаг 3/3</b>\n\nКогда <b>итоги</b> ({escape_html(tz_name)})?\n"
        f"Пример: <code>{example}</code> или <code>17.12 10:00</code>",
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
    await render_admin_giveaway_card(message, session, giveaway, notice="Готово! Можно сразу публиковать в канал.")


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
            [InlineKeyboardButton(text=f"{icon} #{gw.id} {gw.title[:34]}", callback_data=AdminGwCB(action="view", gw_id=gw.id).pack())]
        )

    if total_pages > 1:
        nav: list[InlineKeyboardButton] = []
        if page > 1:
            nav.append(InlineKeyboardButton(text="◀️", callback_data=MenuCB(section="giveaways", page=page - 1).pack()))
        nav.append(InlineKeyboardButton(text=f"{page}/{total_pages}", callback_data=MenuCB(section="noop").pack()))
        if page < total_pages:
            nav.append(InlineKeyboardButton(text="▶️", callback_data=MenuCB(section="giveaways", page=page + 1).pack()))
        rows.append(nav)

    rows.append([InlineKeyboardButton(text="➕ Создать розыгрыш", callback_data=MenuCB(section="create").pack())])
    rows.append([InlineKeyboardButton(text="⬅️ Меню", callback_data=MenuCB(section="home").pack())])

    text_msg = f"🎯 <b>Розыгрыши</b> (всего: {total})" if items else "🎯 <b>Розыгрыши</b>\n\nПока пусто."
    await safe_edit_or_send(callback, text_msg, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


async def render_admin_giveaway_card(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    notice: Optional[str] = None,
) -> None:
    tz_name = await SettingsService.get(session, "timezone")
    cnt = await StatisticsService.get_giveaway_counts(session, giveaway.id)
    lines = [
        f"🎯 <b>#{giveaway.id} {escape_html(giveaway.title)}</b>",
        f"Статус: <b>{STATUS_LABELS[giveaway.status]}</b>",
        f"🏆 Победителей: <b>{giveaway.winners_count}</b> | ⏰ Итоги: <b>{format_local_datetime(giveaway.ends_at, tz_name)}</b>",
        f"👥 Участников: <b>{cnt['participants']}</b> | 📢 Спонсоров: <b>{cnt['sponsors']}</b>",
        f"🤖 Автоитоги: <b>{'Да' if giveaway.auto_draw else 'Нет'}</b> | 🔗 Рефералы: <b>{'Да' if giveaway.referral_enabled else 'Нет'}</b>",
    ]
    if giveaway.publish_channel_id:
        lines.append(f"📡 Канал: <code>{giveaway.publish_channel_id}</code>")
    if notice:
        lines.append(f"\nℹ️ {notice}")

    rows: list[list[InlineKeyboardButton]] = []
    if giveaway.status in (GiveawayStatus.DRAFT, GiveawayStatus.ACTIVE):
        pub_text = "📡 Опубликовать заново" if giveaway.publish_channel_id else "📡 Опубликовать в канал"
        rows.append([InlineKeyboardButton(text=pub_text, callback_data=AdminGwCB(action="publish", gw_id=giveaway.id).pack())])
        if giveaway.status == GiveawayStatus.DRAFT:
            rows.append([InlineKeyboardButton(text="▶️ Активировать (без канала)", callback_data=AdminGwCB(action="activate", gw_id=giveaway.id).pack())])
        rows.append(
            [
                InlineKeyboardButton(text=f"📢 Спонсоры ({cnt['sponsors']})", callback_data=SponsorCB(action="list", gw_id=giveaway.id).pack()),
                InlineKeyboardButton(text=f"👥 Участники ({cnt['participants']})", callback_data=ParticipantCB(action="list", gw_id=giveaway.id, page=1).pack()),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(text="✏️ Заменить пост", callback_data=AdminGwCB(action="edit_post", gw_id=giveaway.id).pack()),
                InlineKeyboardButton(text="⚙️ Параметры", callback_data=AdminGwCB(action="params", gw_id=giveaway.id).pack()),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(text="👁 Предпросмотр", callback_data=AdminGwCB(action="preview", gw_id=giveaway.id).pack()),
                InlineKeyboardButton(text="🔗 Ссылка", callback_data=AdminGwCB(action="link", gw_id=giveaway.id).pack()),
            ]
        )
        if giveaway.status == GiveawayStatus.ACTIVE:
            rows.append([InlineKeyboardButton(text="🎲 Выбрать победителей сейчас", callback_data=WinnerCB(action="draw_confirm", gw_id=giveaway.id).pack())])
        rows.append([InlineKeyboardButton(text="🚫 Отменить розыгрыш", callback_data=AdminGwCB(action="cancel_gw", gw_id=giveaway.id).pack())])
    else:
        rows.append(
            [
                InlineKeyboardButton(text="🏆 Победители / Реролл", callback_data=WinnerCB(action="list", gw_id=giveaway.id).pack()),
                InlineKeyboardButton(text=f"👥 Участники ({cnt['participants']})", callback_data=ParticipantCB(action="list", gw_id=giveaway.id, page=1).pack()),
            ]
        )

    rows.append([InlineKeyboardButton(text="⬅️ К розыгрышам", callback_data=MenuCB(section="giveaways", page=1).pack())])
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(AdminGwCB.filter(F.action == "view"))
async def cb_gw_view(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer()
    await render_admin_giveaway_card(callback, session, giveaway)


@admin_router.callback_query(AdminGwCB.filter(F.action == "preview"))
async def cb_gw_preview(callback: CallbackQuery, callback_data: AdminGwCB, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None or callback.message is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    await callback.answer()
    post_html = get_giveaway_post_html(giveaway)
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🎉 Участвовать", callback_data=MenuCB(section="noop").pack())]])
    if giveaway.media_file_id and giveaway.media_type == MediaType.PHOTO:
        await callback.message.answer_photo(giveaway.media_file_id, caption=post_html or None, reply_markup=kb)
    elif giveaway.media_file_id and giveaway.media_type == MediaType.VIDEO:
        await callback.message.answer_video(giveaway.media_file_id, caption=post_html or None, reply_markup=kb)
    elif giveaway.media_file_id and giveaway.media_type == MediaType.ANIMATION:
        await callback.message.answer_animation(giveaway.media_file_id, caption=post_html or None, reply_markup=kb)
    else:
        await callback.message.answer(post_html, reply_markup=kb)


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


@admin_router.callback_query(AdminGwCB.filter(F.action == "link"))
async def cb_gw_link(callback: CallbackQuery, callback_data: AdminGwCB, bot: Bot, session: AsyncSession) -> None:
    giveaway = await GiveawayService.get_by_id(session, callback_data.gw_id)
    if giveaway is None:
        await callback.answer("Не найден.", show_alert=True)
        return
    me = await bot.get_me()
    link = build_deep_link(me.username or "", giveaway.public_code)
    await callback.answer()
    await render_admin_giveaway_card(callback, session, giveaway, notice=f"Ссылка:\n<code>{link}</code>")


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
async def cb_gw_publish(callback: CallbackQuery, callback_data: AdminGwCB, state: FSMContext) -> None:
    await state.set_state(PublishState.channel)
    await state.update_data(gw_id=callback_data.gw_id)
    await callback.answer()
    await safe_edit_or_send(
        callback,
        "📡 <b>Публикация в канал</b>\n\n"
        "Отправь <code>@username</code> канала, ID (<code>-100...</code>) или перешли любой пост из канала.\n"
        "Бот должен быть админом в канале.",
        reply_markup=cancel_kb("giveaways"),
    )


@admin_router.message(PublishState.channel)
async def st_gw_publish(message: Message, state: FSMContext, bot: Bot, session: AsyncSession) -> None:
    data = await state.get_data()
    giveaway = await GiveawayService.get_by_id(session, data["gw_id"])
    if giveaway is None:
        await state.clear()
        return

    channel_ref: str | int
    if message.forward_from_chat is not None:
        channel_ref = message.forward_from_chat.id
    else:
        raw = (message.text or "").strip()
        if not raw:
            await message.answer("Отправь @username, ID канала или перешли пост:", reply_markup=cancel_kb("giveaways"))
            return
        channel_ref = int(raw) if raw.lstrip("-").isdigit() else raw

    ok, info = await GiveawayService.publish_to_channel(bot, session, giveaway, channel_ref)
    if not ok:
        await message.answer(f"❌ {info}\n\nПопробуй ещё раз:", reply_markup=cancel_kb("giveaways"))
        return

    await state.clear()
    await render_admin_giveaway_card(message, session, giveaway, notice=f"✅ {info}")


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

    media_file_id, media_type, post_html, title = extract_post_payload(message)
    if media_type == MediaType.NONE and not post_html.strip():
        await message.answer("Отправь пост с медиа или текстом:")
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
                InlineKeyboardButton(text="🏆 Победителей", callback_data=AdminGwCB(action="edit_val", gw_id=giveaway.id, extra="winners").pack()),
                InlineKeyboardButton(text="⏰ Дата итогов", callback_data=AdminGwCB(action="edit_val", gw_id=giveaway.id, extra="ends_at").pack()),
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
    await safe_edit_or_send(callback, f"⚙️ <b>Параметры розыгрыша #{giveaway.id}</b>", reply_markup=kb)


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
    prompt = (
        "Введи новое количество победителей (1–500):"
        if callback_data.extra == "winners"
        else f"Введи новую дату итогов ({escape_html(tz_name)}), например <code>17.12.2026 10:00</code>:"
    )
    await safe_edit_or_send(callback, prompt, reply_markup=cancel_kb("giveaways"))


@admin_router.message(EditGiveawayState.value)
async def st_gw_edit_val(message: Message, state: FSMContext, session: AsyncSession) -> None:
    data = await state.get_data()
    giveaway = await GiveawayService.get_by_id(session, data["gw_id"])
    if giveaway is None:
        await state.clear()
        return

    raw = (message.text or "").strip()
    if data["field"] == "winners":
        if not raw.isdigit() or not (1 <= int(raw) <= 500):
            await message.answer("Введи число от 1 до 500:")
            return
        giveaway.winners_count = int(raw)
    else:
        tz_name = await SettingsService.get(session, "timezone")
        try:
            giveaway.ends_at = parse_local_datetime(raw, tz_name)
        except ValueError as exc:
            await message.answer(str(exc))
            return

    await session.flush()
    await state.clear()
    await render_admin_giveaway_card(message, session, giveaway, notice="Сохранено.")


async def render_sponsors_menu(
    target: Message | CallbackQuery,
    session: AsyncSession,
    giveaway: Giveaway,
    notice: Optional[str] = None,
) -> None:
    sponsors = await SponsorService.list_sponsors(session, giveaway.id, only_active=False)
    lines = [f"📢 <b>Спонсоры — {escape_html(giveaway.title)}</b>"]
    if not sponsors:
        lines.append("\nСпонсоры не добавлены (проверка подписок отключена).")
    else:
        lines.append("")
        for sp in sponsors:
            st = "🟢" if sp.is_active else "⚪️"
            lines.append(f"{st} {escape_html(sp.channel_title)}")
    if notice:
        lines.append(f"\nℹ️ {notice}")

    rows: list[list[InlineKeyboardButton]] = []
    for sp in sponsors:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{'🟢' if sp.is_active else '⚪️'} {sp.channel_title[:24]}",
                    callback_data=SponsorCB(action="toggle", gw_id=giveaway.id, sp_id=sp.id).pack(),
                ),
                InlineKeyboardButton(
                    text="🗑",
                    callback_data=SponsorCB(action="del", gw_id=giveaway.id, sp_id=sp.id).pack(),
                ),
            ]
        )
    rows.append([InlineKeyboardButton(text="➕ Добавить канал", callback_data=SponsorCB(action="add", gw_id=giveaway.id).pack())])
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data=AdminGwCB(action="view", gw_id=giveaway.id).pack())])
    await safe_edit_or_send(target, "\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(SponsorCB.filter(F.action == "list"))
async def cb_sponsor_list(callback: CallbackQuery, callback_data: SponsorCB, session: AsyncSession) -> None:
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
        "➕ Отправь <code>@username</code> канала, ID (<code>-100...</code>) или перешли пост из канала.\n"
        "Для приватного канала можно дописать ссылку через пробел.\n"
        "Бот должен быть админом в этом канале.",
        reply_markup=cancel_kb("giveaways"),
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
            await message.answer("Укажи @username, ID или перешли пост:")
            return
        channel_ref = int(parts[0]) if parts[0].lstrip("-").isdigit() else parts[0]
        if len(parts) > 1 and parts[1].startswith("http"):
            custom_link = parts[1]

    sponsor, msg = await SponsorService.add_sponsor(bot, session, giveaway.id, channel_ref, custom_link=custom_link)
    if sponsor is None:
        await message.answer(f"❌ {msg}", reply_markup=cancel_kb("giveaways"))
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
                    text=f"{mark} {name[:16]}{uname[:14]}",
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
        f"👤 <b>Участник розыгрыша</b>\n\n"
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
    lines = [f"🏆 <b>Победители — {escape_html(giveaway.title)}</b>"]
    rows: list[list[InlineKeyboardButton]] = []

    if not winners:
        lines.append("\nПобедители ещё не выбраны.")
    else:
        lines.append("")
        for win, usr in winners:
            lines.append(f"{win.position}. {format_user_label(usr, win.user_id)}")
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
        f"👤 <b>Профиль пользователя</b>\n",
        f"Имя: {format_user_label(usr, usr.id)}",
        f"ID: <code>{usr.id}</code>",
        f"Статус: <b>{status_str}</b>",
        f"Регистрация: {format_local_datetime(usr.created_at, tz_name)}",
        f"Активность: {format_local_datetime(usr.last_activity_at, tz_name)}",
        f"\n🎯 Участий в розыгрышах: <b>{profile['joined_cnt']}</b>",
        f"🏆 Побед: <b>{profile['wins_cnt']}</b>",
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
        f"✉️ Напиши сообщение для пользователя <code>{callback_data.uid}</code>:",
        reply_markup=cancel_kb("home"),
    )


@admin_router.message(UserManageState.direct_message)
async def st_user_dm(message: Message, state: FSMContext, bot: Bot, session: AsyncSession) -> None:
    data = await state.get_data()
    uid = data["target_uid"]
    page = data.get("page", 1)
    text_val = message.html_text or ""
    await state.clear()

    if not text_val.strip():
        await render_user_profile(message, session, uid, page=page, notice="Пустое сообщение не отправлено.")
        return

    sent = await NotificationService.send_user_message(bot, session, uid, text_val, notification_type="admin_dm")
    notice = "✅ Сообщение отправлено." if sent else "❌ Не удалось доставить (бот заблокирован пользователем)."
    await render_user_profile(message, session, uid, page=page, notice=notice)


@admin_router.callback_query(MenuCB.filter(F.section == "donations"))
async def cb_admin_donations(callback: CallbackQuery, session: AsyncSession) -> None:
    summary = await DonationService.get_summary(session, limit=10)
    tz_name = await SettingsService.get(session, "timezone")

    lines = [
        f"⭐ <b>Донаты (Telegram Stars)</b>\n",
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
            lines.append(f"• {format_user_label(usr, don.user_id)} — <b>{don.amount} ⭐</b> ({format_local_datetime(don.created_at, tz_name)})")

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
        f"📊 <b>Статистика</b>\n\n"
        f"👤 Пользователей: <b>{st['users_total']}</b> (забанено: {st['users_banned']}, блок: {st['users_blocked']})\n"
        f"🟢 Активных розыгрышей: <b>{st['giveaways_active']}</b> (черновиков: {st['giveaways_draft']})\n"
        f"🏁 Завершённых: <b>{st['giveaways_completed']}</b>\n"
        f"🎟 Всего участий: <b>{st['participants_total']}</b>\n"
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
        f"⚙️ <b>Настройки</b>\n\n"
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

    lines = ["🛡 <b>Администраторы</b>\n"]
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
        f"💾 <b>Бэкап БД</b>\n\n"
        f"👤 Юзеров: <b>{counts.get('users', 0)}</b>\n"
        f"🎯 Розыгрышей: <b>{counts.get('giveaways', 0)}</b>\n"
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
        f"💾 <b>Бэкап и восстановление БД</b>\n\nСУБД: <b>{db_type}</b>\nКоманда выгрузки: /backup",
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
        f"✅ <b>Файл проверен!</b>\n\n"
        f"• Юзеров: <b>{counts.get('users', 0)}</b>\n"
        f"• Розыгрышей: <b>{counts.get('giveaways', 0)}</b>\n"
        f"• Участников: <b>{counts.get('participants', 0)}</b>\n"
        f"• Донатов: <b>{counts.get('donations', 0)}</b>\n\n"
        f"⚠️ Текущая база будет заменена данными из файла.",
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