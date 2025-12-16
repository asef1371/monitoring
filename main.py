"""
ربات مانیتورینگ وب‌سایت - نسخه بهینه شده با Circuit Breaker
"""

import os
import logging
import asyncio
import traceback
from datetime import datetime
from functools import wraps
from asyncio import Lock
from typing import Optional, Dict, Any

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, KeyboardButton
from telegram.ext import Application, CommandHandler, MessageHandler, CallbackQueryHandler, ConversationHandler, \
    filters, ContextTypes
from telegram.error import Forbidden, BadRequest
from telegram.request import HTTPXRequest
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from urllib.parse import urlparse

from config import Config
from database import Database
from monitoring import WebsiteMonitor
from seo_analyzer import SEOAnalyzer
from notification import NotificationManager
from utils import is_channel_member, get_jalali_date, format_duration

# لاگینگ
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO,
    handlers=[logging.FileHandler('monitoring_bot.log', encoding='utf-8'), logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

# وضعیت‌های Conversation
AWAITING_URL, AWAITING_NAME, AWAITING_INTERVAL = range(3)

# Rate Limiter with sliding window and auto cleanup
from collections import defaultdict
import time
import random

user_rate_limit = defaultdict(list)
user_rate_limit_lock = Lock()


async def cleanup_rate_limits():
    """پاکسازی محدودیت‌های منقضی شده"""
    now = time.time()
    async with user_rate_limit_lock:
        for user_id in list(user_rate_limit.keys()):
            user_rate_limit[user_id] = [t for t in user_rate_limit[user_id] if
                                        now - t < 3600]  # حفظ داده‌های 1 ساعت اخیر
            if not user_rate_limit[user_id]:
                del user_rate_limit[user_id]


def rate_limit(max_calls: int = 5, period: int = 60):
    def decorator(func):
        @wraps(func)
        async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
            user_id = update.effective_user.id
            now = time.time()

            async with user_rate_limit_lock:
                # پاکسازی خودکار با احتمال 1 درصد در هر درخواست
                if random.random() < 0.01:
                    await cleanup_rate_limits()

                # استفاده از sliding window
                window_start = now - period
                user_rate_limit[user_id] = [t for t in user_rate_limit[user_id] if t > window_start]

                if len(user_rate_limit[user_id]) >= max_calls:
                    remaining = int(period - (now - user_rate_limit[user_id][0]))
                    await update.effective_message.reply_text(
                        f"⚠️ محدودیت درخواست!\nلطفاً {remaining} ثانیه صبر کنید."
                    )
                    return

                user_rate_limit[user_id].append(now)
                return await func(update, context)

        return wrapper

    return decorator


def check_subscription(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        user_id = update.effective_user.id
        db = context.bot_data['db']
        user_db = db.get_user(user_id)
        if not user_db:
            await update.message.reply_text("⚠️ لطفاً ابتدا /start را بزنید.")
            return
        allowed_free = os.getenv('ALLOWED_FREE_USERS', '').split(',')
        if str(user_id) in allowed_free:
            return await func(update, context)
        if not db.has_active_subscription(user_db['id']):
            await update.message.reply_text(Config.messages.NEED_SUBSCRIPTION)
            return
        return await func(update, context)

    return wrapper


def safe_callback(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        try:
            return await func(update, context)
        except ValueError as e:
            logger.error(f"Validation error در {func.__name__}: {e}")
            if update.callback_query:
                await update.callback_query.answer("❌ داده نامعتبر!")
        except Exception as e:
            logger.error(f"خطا در {func.__name__}: {e}\n{traceback.format_exc()}")
            if update.callback_query:
                await update.callback_query.answer("⚠️ خطایی رخ داد!")

    return wrapper


def validate_website_id(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        query = update.callback_query
        try:
            website_id = int(query.data.split('_')[-1])
            db: Database = context.bot_data['db']
            website = db.get_website(website_id)
            if not website:
                await query.answer("❌ سایت یافت نشد!")
                return
            user_db = db.get_user(update.effective_user.id)
            if website['user_id'] != user_db['id']:
                await query.answer("⚠️ دسترسی غیرمجاز!")
                return
            context.chat_data['current_website_id'] = website_id
            return await func(update, context)
        except (ValueError, IndexError) as e:
            logger.error(f"Invalid website_id در {query.data}: {e}")
            await query.answer("❌ شناسه نامعتبر!")

    return wrapper


def admin_only(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        if update.effective_user.id not in Config.telegram.admin_ids:
            await update.message.reply_text("⛔ **دسترسی محدود!**\n\nشما ادمین نیستید.", parse_mode='Markdown')
            return
        return await func(update, context)

    return wrapper


# ==================== Cache System ====================

class Cache:
    """
    سیستم کش با قابلیت TTL و حداکثر اندازه
    """

    def __init__(self, max_size: int = 1000, default_ttl: int = 300):
        self._cache = {}
        self._max_size = max_size
        self._default_ttl = default_ttl
        self._lock = asyncio.Lock()

    async def get(self, key: str) -> Any:
        """دریافت مقدار از کش با در نظر گرفتن TTL"""
        async with self._lock:
            if key in self._cache:
                value, expiry = self._cache[key]
                if expiry > time.time():
                    return value
                del self._cache[key]
        return None

    async def set(self, key: str, value: Any, ttl: int = None) -> None:
        """ذخیره مقدار در کش با TTL"""
        async with self._lock:
            # پاکسازی موارد منقضی شده
            if random.random() < 0.1:  # 10% chance
                await self._cleanup()

            # اگر کش پر است، قدیمی‌ترین مورد را حذف کن
            if len(self._cache) >= self._max_size:
                oldest_key = min(self._cache.items(), key=lambda x: x[1][1])[0]
                del self._cache[oldest_key]

            expiry = time.time() + (ttl if ttl is not None else self._default_ttl)
            self._cache[key] = (value, expiry)

    async def delete(self, key: str) -> None:
        """حذف یک مورد از کش"""
        async with self._lock:
            self._cache.pop(key, None)

    async def _cleanup(self) -> None:
        """پاکسازی موارد منقضی شده"""
        now = time.time()
        keys_to_delete = [
            k for k, (_, exp) in self._cache.items()
            if exp <= now
        ]
        for k in keys_to_delete:
            del self._cache[k]


# ==================== Security Functions ====================

def validate_url_security(url: str) -> tuple[bool, str]:
    """
    اعتبارسنجی امنیتی URL
    returns: (is_valid, error_message)
    """
    try:
        # حذف فضای خالی و نرمال‌سازی URL
        url = url.strip().lower()

        # بررسی طول URL
        if len(url) > Config.security.max_url_length:
            return False, f"❌ URL بیش از حد طولانی است! (حداکثر {Config.security.max_url_length} کاراکتر)"

        # پارس و اعتبارسنجی URL
        parsed = urlparse(url)

        # بررسی پروتکل
        if not parsed.scheme or parsed.scheme not in Config.security.allowed_schemes:
            return False, "❌ پروتکل نامعتبر! فقط http و https مجاز هستند."

        # بررسی دامنه
        if not parsed.netloc:
            return False, "❌ دامنه نامعتبر است!"

        # بررسی کاراکترهای غیرمجاز
        illegal_chars = '<>"{}|\\^`'
        if any(char in url for char in illegal_chars):
            return False, "❌ URL حاوی کاراکترهای غیرمجاز است!"

        # بررسی دامنه‌های مسدود
        if Config.security.is_blocked_domain(parsed.netloc):
            return False, Config.messages.ERROR_BLOCKED_DOMAIN

        # بررسی ساختار دامنه با regex
        import re
        if not re.match(r'^[\w\-\.]+\.[a-z]{2,}$', parsed.netloc):
            return False, "❌ ساختار دامنه نامعتبر است!"

        return True, ""

    except Exception as e:
        logger.error(f"خطا در اعتبارسنجی URL: {str(e)}")
        return False, "❌ URL نامعتبر است!"


# ==================== Helper Functions ====================

def get_admin_keyboard():
    return ReplyKeyboardMarkup([
        [KeyboardButton("📊 آمار سیستم"), KeyboardButton("📋 درخواست‌ها")],
        [KeyboardButton("👥 کاربران فعال"), KeyboardButton("💰 درآمد")],
        [KeyboardButton("📨 ارسال همگانی"), KeyboardButton("❓ راهنما")],
        [KeyboardButton("🏠 منوی اصلی")]
    ], resize_keyboard=True)


def get_main_keyboard():
    return ReplyKeyboardMarkup([
        [KeyboardButton("➕ افزودن سایت"), KeyboardButton("📋 لیست سایت‌ها")],
        [KeyboardButton("📊 گزارش آماری"), KeyboardButton("⚙️ تنظیمات")],
        [KeyboardButton("💎 خرید و تمدید سرویس"), KeyboardButton("📜 مشاهده پلن")],
        [KeyboardButton("❓ راهنما")]
    ], resize_keyboard=True)


async def safe_edit_message(query, text: str, reply_markup=None, max_length: int = 4096, parse_mode=None):
    try:
        await query.edit_message_text(text[:max_length], reply_markup=reply_markup, parse_mode=parse_mode)
    except BadRequest as e:
        if "message is not modified" not in str(e):
            logger.error(f"خطا در edit_message: {e}")
            await query.message.reply_text(text, reply_markup=reply_markup, parse_mode=parse_mode)
    except Exception as e:
        logger.error(f"خطای غیرمنتظره در edit_message: {e}")


def paginate_list(items: list, page: int = 1, per_page: int = 10):
    total_pages = (len(items) + per_page - 1) // per_page
    start = (page - 1) * per_page
    return items[start:start + per_page], total_pages


# ==================== Command Handlers ====================

@rate_limit(max_calls=3, period=10)
async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    db: Database = context.bot_data['db']
    try:
        db.add_user(chat_id=user.id, username=user.username, first_name=user.first_name)
        user_db = db.get_user(user.id)
        if user_db and db.has_active_subscription(user_db['id']):
            await update.message.reply_text(Config.messages.WELCOME, reply_markup=get_main_keyboard())
        else:
            keyboard = [[InlineKeyboardButton("🛒 خرید اشتراک", callback_data='buy_subscription')],
                        [InlineKeyboardButton("🎁 تست رایگان", callback_data='free_trial')]]
            await update.message.reply_text(Config.messages.SUBSCRIPTION_WELCOME,
                                            reply_markup=InlineKeyboardMarkup(keyboard))
        logger.info(f"✅ کاربر {user.username or user.id} استارت زد")
    except Exception as e:
        logger.error(f"خطا در start: {e}")
        await update.message.reply_text("⚠️ خطایی رخ داد. لطفاً دوباره تلاش کنید.")


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    help_text = Config.messages.HELP.format(max_sites=Config.monitoring.max_websites_per_user,
                                            min_interval=Config.monitoring.min_check_interval,
                                            max_interval=Config.monitoring.max_check_interval)
    if query:
        await query.answer()
        await safe_edit_message(query, help_text)
    else:
        await update.message.reply_text(help_text, reply_markup=get_main_keyboard())


# ==================== Add Website Flow ====================

@check_subscription
@rate_limit(max_calls=5, period=60)
async def add_website_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query:
        await query.answer()
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)
    if db.count_user_websites(user_db['id']) >= Config.monitoring.max_websites_per_user:
        msg = Config.messages.ERROR_MAX_WEBSITES.format(max=Config.monitoring.max_websites_per_user)
        if query:
            await safe_edit_message(query, msg)
        else:
            await update.message.reply_text(msg)
        return ConversationHandler.END
    msg = "🔗 لطفاً آدرس کامل سایت را وارد کنید:\n\nمثال: https://example.com\n\nبرای لغو: /cancel"
    if query:
        await safe_edit_message(query, msg)
    else:
        await update.message.reply_text(msg)
    return AWAITING_URL


@check_subscription
async def receive_url(update: Update, context: ContextTypes.DEFAULT_TYPE):
    url = update.message.text.strip()

    try:
        # اعتبارسنجی امنیتی URL با حداکثر امنیت
        is_valid, error_message = validate_url_security(url)
        if not is_valid:
            await update.message.reply_text(error_message)
            return AWAITING_URL

        # اگر URL معتبر است، ذخیره و ادامه
        context.user_data['new_website_url'] = url
        await update.message.reply_text(
            f"✅ آدرس ثبت شد: {url}\n\n📝 حالا یک نام دلخواه وارد کنید:\n\nمثال: سایت شرکت\n\nبرای لغو: /cancel")
        return AWAITING_NAME

    except Exception as e:
        logger.error(f"خطا در پردازش URL: {str(e)}")
        await update.message.reply_text("❌ خطایی رخ داد. لطفاً دوباره تلاش کنید.")
        return AWAITING_URL


async def receive_name(update: Update, context: ContextTypes.DEFAULT_TYPE):
    name = update.message.text.strip()
    if len(name) < 2 or len(name) > Config.security.max_website_name_length:
        await update.message.reply_text(f"❌ نام باید بین 2 تا {Config.security.max_website_name_length} کاراکتر باشد!")
        return AWAITING_NAME
    context.user_data['new_website_name'] = name
    keyboard = [[InlineKeyboardButton("5 دقیقه", callback_data='interval_5'),
                 InlineKeyboardButton("10 دقیقه", callback_data='interval_10')],
                [InlineKeyboardButton("15 دقیقه", callback_data='interval_15'),
                 InlineKeyboardButton("30 دقیقه", callback_data='interval_30')],
                [InlineKeyboardButton("60 دقیقه", callback_data='interval_60')]]
    await update.message.reply_text(f"✅ نام ثبت شد: {name}\n\n⏱ فرکانس بررسی را انتخاب کنید:",
                                    reply_markup=InlineKeyboardMarkup(keyboard))
    return AWAITING_INTERVAL


@safe_callback
async def receive_interval(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    try:
        interval = int(query.data.split('_')[1])
    except (ValueError, IndexError):
        await query.answer("❌ مقدار نامعتبر!")
        return ConversationHandler.END
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)
    url = context.user_data.get('new_website_url')
    name = context.user_data.get('new_website_name')
    if not url or not name:
        await safe_edit_message(query, "❌ اطلاعات ناقص است. لطفاً دوباره تلاش کنید.")
        context.user_data.clear()
        return ConversationHandler.END
    try:
        async with user_rate_limit_lock:
            db.add_website(user_id=user_db['id'], url=url, name=name, check_interval=interval)
        context.user_data.clear()
        await safe_edit_message(query,
                                Config.messages.SUCCESS_WEBSITE_ADDED.format(name=name, url=url, interval=interval))
        await query.message.reply_text("✅ برای ادامه از کیبورد استفاده کنید.", reply_markup=get_main_keyboard())
        logger.info(f"✅ سایت {name} توسط {update.effective_user.username or update.effective_user.id} اضافه شد")
    except Exception as e:
        logger.error(f"خطا در ثبت سایت: {e}")
        await safe_edit_message(query, "❌ خطا در ثبت سایت! لطفاً دوباره تلاش کنید.")
        context.user_data.clear()
    return ConversationHandler.END


async def cancel_conversation(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.clear()
    await update.message.reply_text("❌ عملیات لغو شد.", reply_markup=get_main_keyboard())
    return ConversationHandler.END


# ==================== List & Details ====================

@check_subscription
@safe_callback
async def list_websites(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query:
        await query.answer()

    db: Database = context.bot_data['db']
    website_cache: Cache = context.bot_data['website_cache']
    user_cache: Cache = context.bot_data['user_cache']

    # سعی در دریافت اطلاعات کاربر از کش
    user_cache_key = f"user_{update.effective_user.id}"
    user_db = await user_cache.get(user_cache_key)
    if not user_db:
        user_db = db.get_user(update.effective_user.id)
        if user_db:
            await user_cache.set(user_cache_key, user_db)

    # سعی در دریافت لیست سایت‌ها از کش
    websites_cache_key = f"websites_{user_db['id']}"
    websites = await website_cache.get(websites_cache_key)
    if not websites:
        websites = db.get_user_websites(user_db['id'])
        if websites:
            await website_cache.set(websites_cache_key, websites, ttl=60)  # کش برای 1 دقیقه

    if not websites:
        msg = Config.messages.INFO_NO_WEBSITES
        if query:
            await safe_edit_message(query, msg)
        else:
            await update.message.reply_text(msg, reply_markup=get_main_keyboard())
        return
    page = context.chat_data.get('websites_page', 1)
    paginated, total_pages = paginate_list(websites, page, 10)
    msg = f"📋 لیست سایت‌های شما (صفحه {page}/{total_pages}):\n\n"
    for i, site in enumerate(paginated, 1 + (page - 1) * 10):
        status = "✅" if site['is_monitoring'] else "⏸"
        msg += f"{i}. {status} {site['name']}\n   🔗 {site['url'][:40]}...\n\n"
    keyboard = [[InlineKeyboardButton(f"🔍 {site['name'][:20]}", callback_data=f"detail_{site['id']}")] for site in
                paginated]
    nav_row = []
    if page > 1:
        nav_row.append(InlineKeyboardButton("⬅️ قبلی", callback_data=f"page_{page - 1}"))
    if page < total_pages:
        nav_row.append(InlineKeyboardButton("➡️ بعدی", callback_data=f"page_{page + 1}"))
    if nav_row:
        keyboard.append(nav_row)
    if query:
        await safe_edit_message(query, msg, InlineKeyboardMarkup(keyboard))
    else:
        await update.message.reply_text(msg, reply_markup=InlineKeyboardMarkup(keyboard))


@safe_callback
@validate_website_id
async def show_website_detail(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    website_id = context.chat_data['current_website_id']
    db: Database = context.bot_data['db']
    website = db.get_website(website_id)
    latest = db.get_latest_result(website_id)
    uptime = db.get_uptime_stats(website_id, hours=24)
    msg = f"📊 جزئیات: {website['name']}\n{'=' * 30}\n\n🔗 آدرس: {website['url']}\n⏱ فرکانس: هر {website['check_interval']} دقیقه\n📡 وضعیت: {'✅ فعال' if website['is_monitoring'] else '⏸ غیرفعال'}\n\n"
    if latest:
        status = "🟢 آنلاین" if latest['is_online'] else "🔴 آفلاین"
        msg += f"وضعیت فعلی: {status}\n"
        if latest['is_online']:
            msg += f"⚡ زمان پاسخ: {latest['response_time']:.2f}s\n📊 کد: {latest['status_code']}\n"
            if latest.get('ssl_valid') is not None:
                msg += f"SSL: {'🔒 معتبر' if latest['ssl_valid'] else '⚠️ نامعتبر'}\n"
        else:
            error_msg = latest.get('error_message', 'نامشخص')
            if error_msg:
                msg += f"⚠️ خطا: {error_msg[:100]}\n"
        try:
            msg += f"🕐 آخرین چک: {datetime.fromisoformat(latest['timestamp']).strftime('%Y/%m/%d %H:%M')}\n\n"
        except:
            msg += "\n"
    if uptime:
        msg += f"📈 آمار 24 ساعت:\n   Uptime: {uptime['uptime_percent']:.1f}%\n   میانگین: {uptime['avg_response_time']:.2f}s\n   تعداد چک: {uptime['total_checks']}\n"
    keyboard = [[InlineKeyboardButton("🔄 چک الان", callback_data=f"check_{website_id}"),
                 InlineKeyboardButton("🔍 SEO", callback_data=f"seo_{website_id}")], [
                    InlineKeyboardButton("⏸ توقف" if website['is_monitoring'] else "▶️ شروع",
                                         callback_data=f"toggle_{website_id}"),
                    InlineKeyboardButton("🗑 حذف", callback_data=f"delete_{website_id}")],
                [InlineKeyboardButton("🔙 بازگشت", callback_data='list_websites')]]
    await safe_edit_message(query, msg, InlineKeyboardMarkup(keyboard))


# ==================== Actions ====================

@safe_callback
@validate_website_id
@rate_limit(max_calls=3, period=30)
async def check_now(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer("🔄 در حال بررسی...")
    website_id = context.chat_data['current_website_id']
    db: Database = context.bot_data['db']
    monitor: WebsiteMonitor = context.bot_data['monitor']
    website = db.get_website(website_id)
    try:
        result = await asyncio.get_event_loop().run_in_executor(None, monitor.check_website, website['url'])
        db.save_monitoring_result(website_id, result)
        db.update_last_checked(website_id)
        msg = f"نتیجه بررسی {website['name']}:\n\nوضعیت: {'🟢 آنلاین' if result['is_online'] else '🔴 آفلاین'}\n"
        msg += f"⚡ زمان پاسخ: {result['response_time']:.2f}s\n📊 کد: {result['status_code']}\n" if result[
            'is_online'] else f"⚠️ خطا: {result.get('error_message', 'نامشخص')}\n"
        keyboard = [[InlineKeyboardButton("🔙 بازگشت", callback_data=f"detail_{website_id}")]]
        await safe_edit_message(query, msg, InlineKeyboardMarkup(keyboard))
    except Exception as e:
        logger.error(f"خطا در check_now: {e}")
        await query.answer("❌ خطا در بررسی!")


@safe_callback
@validate_website_id
@rate_limit(max_calls=2, period=60)
async def analyze_seo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer("🔍 در حال تحلیل...")
    website_id = context.chat_data['current_website_id']
    db: Database = context.bot_data['db']
    seo: SEOAnalyzer = context.bot_data['seo_analyzer']
    website = db.get_website(website_id)
    try:
        result = await asyncio.get_event_loop().run_in_executor(None, seo.analyze, website['url'])
        db.save_seo_result(website_id, result)
        keyboard = [[InlineKeyboardButton("🔙 بازگشت", callback_data=f"detail_{website_id}")]]
        await safe_edit_message(query, seo.format_report(result, website['name']), InlineKeyboardMarkup(keyboard))
    except Exception as e:
        logger.error(f"خطا در analyze_seo: {e}")
        await query.answer("❌ خطا در تحلیل!")


@safe_callback
@validate_website_id
async def toggle_monitoring(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    website_id = context.chat_data['current_website_id']
    db: Database = context.bot_data['db']
    website = db.get_website(website_id)
    new_status = not website['is_monitoring']
    db.toggle_monitoring(website_id, new_status)
    await query.answer(f"{'▶️' if new_status else '⏸'} مانیتورینگ {'فعال' if new_status else 'غیرفعال'} شد")
    await show_website_detail(update, context)


@safe_callback
@validate_website_id
async def delete_website(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    website_id = context.chat_data['current_website_id']
    keyboard = [[InlineKeyboardButton("✅ بله، حذف شود", callback_data=f"confirm_delete_{website_id}"),
                 InlineKeyboardButton("❌ خیر", callback_data=f"detail_{website_id}")]]
    await safe_edit_message(query, "⚠️ آیا مطمئن هستید؟\n\nتمام تاریخچه حذف می‌شود.", InlineKeyboardMarkup(keyboard))


@safe_callback
@validate_website_id
async def confirm_delete(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    website_id = context.chat_data['current_website_id']
    db: Database = context.bot_data['db']
    website = db.get_website(website_id)
    user_db = db.get_user(update.effective_user.id)
    if db.delete_website(website_id, user_db['id']):
        await safe_edit_message(query, f"🗑 سایت '{website['name']}' حذف شد.")
        logger.info(
            f"🗑 سایت {website['name']} توسط {update.effective_user.username or update.effective_user.id} حذف شد")
    else:
        await query.answer("❌ خطا در حذف!")


# ==================== Stats & Settings ====================

@check_subscription
@safe_callback
async def show_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query:
        await query.answer()
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)
    websites = db.get_user_websites(user_db['id'])
    if not websites:
        msg = "📊 شما هنوز سایتی ندارید!"
        if query:
            await safe_edit_message(query, msg)
        else:
            await update.message.reply_text(msg, reply_markup=get_main_keyboard())
        return
    msg = "📊 آمار کلی:\n\n"
    total_online = total_response = count_with_data = 0
    for site in websites:
        latest = db.get_latest_result(site['id'])
        uptime = db.get_uptime_stats(site['id'], 24)
        msg += f"{'✅' if site['is_monitoring'] else '⏸'} {site['name']}\n"
        if latest:
            if latest['is_online']:
                total_online += 1
            msg += f"   {'🟢' if latest['is_online'] else '🔴'} "
            if uptime:
                msg += f"Uptime: {uptime['uptime_percent']:.1f}% | Avg: {uptime['avg_response_time']:.2f}s\n"
                total_response += uptime['avg_response_time']
                count_with_data += 1
            else:
                msg += "بدون داده\n"
        else:
            msg += "   ❓ هنوز چک نشده\n"
        msg += "\n"
    msg += f"━━━━━━━━━━━━━━━━\n📈 خلاصه:\n   📊 کل: {len(websites)}\n   🟢 آنلاین: {total_online}\n   🔴 آفلاین: {len(websites) - total_online}\n"
    if count_with_data > 0:
        msg += f"   ⚡ میانگین پاسخ: {total_response / count_with_data:.2f}s\n"
    keyboard = [[InlineKeyboardButton("🔙 بازگشت", callback_data='list_websites')]]
    if query:
        await safe_edit_message(query, msg, InlineKeyboardMarkup(keyboard))
    else:
        await update.message.reply_text(msg, reply_markup=InlineKeyboardMarkup(keyboard))


@safe_callback
async def settings_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query:
        await query.answer()
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)
    subscription_status = subscription_text = "❌ غیرفعال"
    if db.has_active_subscription(user_db['id']):
        sub_info = db.get_subscription_info(user_db['id'])
        if sub_info:
            subscription_status = "✅ فعال"
            subscription_text = f"\n📅 تاریخ انقضا: {sub_info.get('expiry_date', 'نامشخص')}"
    msg = f"⚙️ **تنظیمات**\n\n💎 اشتراک: {subscription_status}{subscription_text}\n🔔 نوتیفیکیشن‌ها: {'✅ فعال' if user_db['notifications_enabled'] else '⏸ غیرفعال'}\n\nاز دکمه‌های زیر استفاده کنید:"
    keyboard = [[InlineKeyboardButton("🛒 مدیریت اشتراک", callback_data='buy_subscription')], [
        InlineKeyboardButton("🔕 غیرفعال کردن" if user_db['notifications_enabled'] else "🔔 فعال کردن",
                             callback_data='toggle_notifications')],
                [InlineKeyboardButton("🔙 بازگشت", callback_data='start')]]
    if query:
        await safe_edit_message(query, msg, InlineKeyboardMarkup(keyboard))
    else:
        await update.message.reply_text(msg, reply_markup=InlineKeyboardMarkup(keyboard))


@safe_callback
async def toggle_notifications(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)
    new_status = not user_db['notifications_enabled']
    db.toggle_notifications(update.effective_user.id, new_status)
    await query.answer(f"{'🔔' if new_status else '🔕'} نوتیفیکیشن {'فعال' if new_status else 'غیرفعال'} شد")
    await settings_menu(update, context)


@safe_callback
async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)
    if user_db and db.has_active_subscription(user_db['id']):
        await safe_edit_message(query, Config.messages.WELCOME)
        await query.message.reply_text("✅ برای ادامه از کیبورد استفاده کنید.", reply_markup=get_main_keyboard())
    else:
        keyboard = [[InlineKeyboardButton("🛒 خرید اشتراک", callback_data='buy_subscription')],
                    [InlineKeyboardButton("🎁 تست رایگان", callback_data='free_trial')]]
        await safe_edit_message(query, Config.messages.SUBSCRIPTION_WELCOME, InlineKeyboardMarkup(keyboard))


# ==================== Subscription Handlers ====================

@safe_callback
async def free_trial(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)
    if user_db['trial_used']:
        keyboard = [[InlineKeyboardButton("🔙 بازگشت", callback_data='start')]]
        await safe_edit_message(query,
                                "❌ شما قبلاً از تست رایگان استفاده کردید.\n\nبرای ادامه استفاده، لطفاً اشتراک خریداری کنید.",
                                InlineKeyboardMarkup(keyboard))
        return
    if await is_channel_member(context.bot, Config.CHANNEL_ID, update.effective_user.id):
        if db.activate_trial(user_db['id']):
            await safe_edit_message(query, Config.messages.TRIAL_ACTIVATED)
            await query.message.reply_text(Config.messages.WELCOME, reply_markup=get_main_keyboard())
        else:
            await safe_edit_message(query, "❌ خطا در فعال‌سازی تست.")
    else:
        keyboard = [[InlineKeyboardButton("✅ عضو شدم", callback_data='check_membership')],
                    [InlineKeyboardButton("🔙 بازگشت", callback_data='start')]]
        await safe_edit_message(query, Config.messages.JOIN_CHANNEL_REQUIRED, InlineKeyboardMarkup(keyboard))


@safe_callback
async def buy_subscription(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)

    # اطلاعات اشتراک فعلی
    current_plan_info = ""
    if user_db and db.has_active_subscription(user_db['id']):
        sub_info = db.get_subscription_info(user_db['id'])
        if sub_info:
            current_plan_info = (
                f"\n🌟 **اشتراک فعلی شما**\n"
                f"━━━━━━━━━━━━━━━\n"
                f"• نوع: {sub_info.get('subscription_type_text', 'نامشخص')}\n"
                f"• روزهای باقیمانده: {sub_info.get('days_remaining', 0)} روز\n"
                f"• تاریخ انقضا: {sub_info.get('expiry_date', 'نامشخص')}\n"
            )

    # دریافت شماره کارت از env
    card_number = os.getenv('shomare_kart', 'شماره کارت تنظیم نشده')

    # تهیه لیست پلن‌ها با توضیحات
    plans_description = "\n\n💎 **پلن‌های اشتراک**\n━━━━━━━━━━━━━━━"
    for plan, info in Config.SUBSCRIPTION_PLANS.items():
        plans_description += f"\n\n🔸 **{info['label']}**\n"
        plans_description += f"💰 قیمت: {info['price']:,} تومان\n"
        plans_description += f"⏱ مدت: {info['duration_days']} روز"

    msg = (
        f"💎 **راهنمای خرید اشتراک**\n"
        f"━━━━━━━━━━━━━━━\n\n"
        f"💳 **اطلاعات پرداخت:**\n"
        f"شماره کارت:\n"
        f"{card_number}\n"
        f"به نام: ناصر سلطان پور\n\n"
        f"🆔 شناسه شما: {update.effective_user.id}\n\n"
        f"📝 **مراحل خرید:**\n"
        f"1️⃣ یکی از پلن‌های زیر را انتخاب کنید\n"
        f"2️⃣ مبلغ را به شماره کارت بالا واریز کنید\n"
        f"3️⃣ از رسید پرداخت اسکرین‌شات بگیرید\n"
        f"4️⃣ اسکرین‌شات را به همراه این پیام خود به پشتیبانی ارسال کنید\n"
        f"🔦⃣ نیاز نیست دکمه پلن رو بزنید فقط کافیه اسکرین را به همراه این پیام به پشتیبانی بفرستید\n"
        f"✨ **ویژگی‌های تمام پلن‌ها:**\n"
        f"• مانیتورینگ نامحدود سایت\n"
        f"• هشدارهای لحظه‌ای\n"
        f"• تحلیل SEO\n"
        f"• پشتیبانی 24/7"
    )

    # ساخت دکمه‌های پلن‌ها
    keyboard = []
    # دکمه‌های پلن در دو ستون
    plan_buttons = []
    for plan, info in Config.SUBSCRIPTION_PLANS.items():
        button = InlineKeyboardButton(
            f"💎 {info['label']} - {info['price']:,} تومان",
            callback_data=f'plan_{plan}'
        )
        plan_buttons.append(button)
        if len(plan_buttons) == 2:  # هر دو دکمه در یک ردیف
            keyboard.append(plan_buttons)
            plan_buttons = []
    if plan_buttons:  # اگر دکمه‌ای باقی مانده
        keyboard.append(plan_buttons)

    # دکمه تمدید برای کاربران دارای اشتراک
    if user_db and db.has_active_subscription(user_db['id']):
        keyboard.append([InlineKeyboardButton("🔄 تمدید اشتراک فعلی", callback_data='extend_current')])


    # دکمه‌های پشتیبانی و بازگشت
    keyboard.extend([
        [InlineKeyboardButton("👨‍💻 ارتباط با پشتیبانی", url="https://t.me/poshtibanmonitor")],
        [InlineKeyboardButton("❓ سوالات متداول", callback_data='faq_subscription')],
        [InlineKeyboardButton("🏠 بازگشت به منوی اصلی", callback_data='start')]
    ])

    if query:
        await safe_edit_message(query, msg, InlineKeyboardMarkup(keyboard), parse_mode=None)
    else:
        await update.message.reply_text(msg, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='HTML')


@safe_callback
async def select_plan(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    try:
        plan = query.data.split('_')[1]
        plan_info = Config.SUBSCRIPTION_PLANS.get(plan)
        if not plan_info:
            await query.answer("❌ پلن نامعتبر!")
            return

        # دریافت شماره کارت از env
        card_number = os.getenv('shomare_kart', 'شماره کارت تنظیم نشده')

        msg = (
            f"💎 **{plan_info['label']}**\n\n"
            f"💰 قیمت: {plan_info['price']:,} تومان\n"
            f"⏰ مدت: {plan_info['duration_days']} روز\n\n"
            f"📝 **امکانات این پلن:**\n"
            f"• مانیتورینگ نامحدود سایت\n"
            f"• هشدارهای لحظه‌ای\n"
            f"• تحلیل SEO\n"
            f"• پشتیبانی 24/7\n\n"
            f"💳 **اطلاعات پرداخت:**\n"
            f"شماره کارت:\n"
            f"`{card_number}`\n"
            f"به نام: محمد آصف سلطان‌پور\n\n"
            f"🆔 شناسه شما: `{update.effective_user.id}`\n\n"
            f"📱 **مراحل خرید:**\n"
            f"1️⃣ مبلغ {plan_info['price']:,} تومان را به شماره کارت بالا واریز کنید\n"
            f"2️⃣ از رسید پرداخت اسکرین‌شات بگیرید\n"
            f"3️⃣ اسکرین‌شات را به همراه شناسه خود به پشتیبانی ارسال کنید\n"
            f"4️⃣ پس از تایید، اشتراک شما فعال خواهد شد\n\n"
            f"⚡️ فعال‌سازی معمولاً کمتر از 5 دقیقه انجام می‌شود"
        )

        keyboard = [
            [InlineKeyboardButton("👨‍💻 ارسال رسید به پشتیبانی", url="https://t.me/poshtibanmonitor")],
            [InlineKeyboardButton("🔙 بازگشت به پلن‌ها", callback_data='buy_subscription')],
            [InlineKeyboardButton("🏠 بازگشت به منو", callback_data='start')]
        ]
        await safe_edit_message(query, msg, InlineKeyboardMarkup(keyboard), parse_mode=None)
    except Exception as e:
        logger.error(f"خطا در select_plan: {e}")
        await query.answer("❌ خطایی رخ داد!")


@safe_callback
async def extend_current_subscription(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)

    if not user_db or not db.has_active_subscription(user_db['id']):
        await query.answer("❌ شما اشتراک فعال ندارید!")
        return

    sub_info = db.get_subscription_info(user_db['id'])
    if not sub_info:
        await query.answer("❌ خطا در دریافت اطلاعات اشتراک!")
        return

    current_plan = sub_info.get('subscription_type', 'basic')
    days_left = sub_info.get('days_remaining', 0)

    # Get card number from env
    card_number = os.getenv('shomare_kart', 'شماره کارت تنظیم نشده')

    msg = f"🔄 **تمدید اشتراک**\n\n"
    msg += f"💫 اشتراک فعلی:\n"
    msg += f"• نوع: {sub_info.get('subscription_type_text', 'نامشخص')}\n"
    msg += f"• روزهای باقیمانده: {days_left} روز\n"
    msg += f"• تاریخ انقضا: {sub_info.get('expiry_date', 'نامشخص')}\n\n"
    msg += f"💳 **شماره کارت:**\n`{card_number}`\n\n"
    msg += f"🆔 شناسه شما: `{update.effective_user.id}`\n\n"
    msg += "⚠️ لطفاً پس از واریز:\n"
    msg += "1. از رسید پرداخت اسکرین‌شات بگیرید\n"
    msg += "2. اسکرین‌شات را به همراه شناسه خود به پشتیبانی ارسال کنید"

    keyboard = [
        [InlineKeyboardButton("👨‍💻 پشتیبانی", url="https://t.me/poshtibanmonitor")],
        [InlineKeyboardButton("🔙 بازگشت", callback_data='buy_subscription')]
    ]

    await safe_edit_message(query, msg, InlineKeyboardMarkup(keyboard), parse_mode=None)


@safe_callback
async def check_membership(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer("🔄 در حال چک عضویت...")
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)
    if await is_channel_member(context.bot, Config.CHANNEL_ID, update.effective_user.id):
        if db.activate_trial(user_db['id']):
            await safe_edit_message(query, Config.messages.TRIAL_ACTIVATED)
            await query.message.reply_text(Config.messages.WELCOME, reply_markup=get_main_keyboard())
        else:
            await safe_edit_message(query, "❌ خطا در فعال‌سازی تست.")
    else:
        keyboard = [[InlineKeyboardButton("✅ عضو شدم", callback_data='check_membership')],
                    [InlineKeyboardButton("🔙 بازگشت", callback_data='start')]]
        await safe_edit_message(query,
                                f"⚠️ هنوز عضو کانال نیستید!\n\nلطفاً ابتدا در کانال {Config.CHANNEL_ID} عضو شوید و سپس دوباره امتحان کنید.",
                                InlineKeyboardMarkup(keyboard))


async def buy_subscription_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    db: Database = context.bot_data['db']
    user_db = db.get_user(update.effective_user.id)
    keyboard = [[InlineKeyboardButton(f"💎 {info['label']} - {info['price']:,} تومان", callback_data=f'plan_{plan}')] for
                plan, info in Config.SUBSCRIPTION_PLANS.items()]
    msg = "🛒 **خرید اشتراک**\n\n"
    if user_db and db.has_active_subscription(user_db['id']):
        sub_info = db.get_subscription_info(user_db['id'])
        if sub_info:
            msg += f"✅ اشتراک فعال شما:\n📅 تاریخ انقضا: {sub_info.get('expiry_date', 'نامشخص')}\n\nبرای تمدید یا ارتقا، یکی از پلن‌های زیر را انتخاب کنید:\n\n"
    else:
        msg += Config.messages.SUBSCRIPTION_OPTIONS + "\n\n"
    await update.message.reply_text(msg, reply_markup=InlineKeyboardMarkup(keyboard))


# ==================== Admin Commands ====================

@admin_only
async def send_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if len(context.args) == 0:
        await update.message.reply_text(
            "📨 **ارسال پیام همگانی**\n\n"
            "برای ارسال پیام به همه کاربران از دستور زیر استفاده کنید:\n"
            "`/broadcast متن پیام`",
            parse_mode='Markdown'
        )
        return

    message_text = ' '.join(context.args)
    db: Database = context.bot_data['db']
    users = db.get_all_users()
    success = failed = 0

    await update.message.reply_text("🔄 در حال ارسال پیام همگانی...")

    for user in users:
        try:
            await context.bot.send_message(
                chat_id=user['chat_id'],
                text=f"📢 **پیام از طرف مدیریت:**\n\n{message_text}",
                parse_mode='Markdown'
            )
            success += 1
        except Exception as e:
            failed += 1
            logger.error(f"خطا در ارسال پیام به {user['chat_id']}: {e}")

    await update.message.reply_text(
        f"✅ نتیجه ارسال همگانی:\n\n"
        f"✓ موفق: {success}\n"
        f"❌ ناموفق: {failed}"
    )


# --- NEW ADMIN COMMANDS FOR CIRCUIT BREAKER ---
@admin_only
async def circuit_stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """نمایش آمار Circuit Breaker"""
    monitor: WebsiteMonitor = context.bot_data['monitor']
    stats = monitor.get_circuit_stats()

    msg = f"""🔌 **آمار Circuit Breaker**
📊 **کلی:**
- کل circuits: {stats['total_circuits']}
- باز: {stats['open_circuits']} 🔴
- نیمه‌باز: {stats['half_open_circuits']} 🟡
- بسته: {stats['closed_circuits']} 🟢

📈 **عملکرد:**
- کل چک‌ها: {stats['total_checks']:,}
- بلاک شده: {stats['total_blocks']:,}
- نرخ بلاک: {stats['block_rate']:.1f}%"""

    await update.message.reply_text(msg, parse_mode='Markdown')


@admin_only
async def reset_circuit_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """ریست کردن circuit یک سایت"""
    if len(context.args) < 1:
        await update.message.reply_text(
            "استفاده: `/reset_circuit <url>` یا `/reset_circuit all`",
            parse_mode='Markdown'
        )
        return

    monitor: WebsiteMonitor = context.bot_data['monitor']
    url = context.args[0]

    if url.lower() == 'all':
        monitor.reset_circuit()
        await update.message.reply_text("✅ همه circuits ریست شدن")
    else:
        monitor.reset_circuit(url)
        await update.message.reply_text(f"✅ Circuit برای {url} ریست شد")


# ----------------------------------------------

@admin_only
async def admin_user_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    db: Database = context.bot_data['db']
    active_users = db.get_all_active_users()

    msg = "👥 **آمار کاربران فعال**\n\n"
    total_sites = total_active_sites = 0

    for user in active_users[:40]:  # نمایش 10 کاربر برتر
        sites = db.get_user_websites(user['id'])
        active_sites = len([s for s in sites if s['is_monitoring']])
        total_sites += len(sites)
        total_active_sites += active_sites

        sub_info = db.get_subscription_info(user['id'])
        sub_status = "✅" if sub_info and db.has_active_subscription(user['id']) else "❌"

        msg += f"{sub_status} {user['first_name'] or 'کاربر'} (@{user['username'] or 'بدون یوزرنیم'})\n"
        msg += f"🔹 سایت‌ها: {len(sites)} (فعال: {active_sites})\n\n"

    msg += f"📊 **مجموع:**\n"
    msg += f"• کاربران فعال: {len(active_users)}\n"
    msg += f"• کل سایت‌ها: {total_sites}\n"
    msg += f"• سایت‌های فعال: {total_active_sites}"

    keyboard = [[InlineKeyboardButton("🔄 بروزرسانی", callback_data='refresh_user_stats')]]
    await update.message.reply_text(msg, reply_markup=InlineKeyboardMarkup(keyboard))


@admin_only
async def admin_income_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    db: Database = context.bot_data['db']
    stats = db.get_subscription_stats()

    msg = "💰 **آمار درآمد**\n\n"
    msg += f"📅 **امروز:**\n"
    msg += f"• تعداد: {stats['today_count']}\n"
    msg += f"• مبلغ: {stats['today_amount']:,} تومان\n\n"

    msg += f"📆 **این ماه:**\n"
    msg += f"• تعداد: {stats['month_count']}\n"
    msg += f"• مبلغ: {stats['month_amount']:,} تومان\n\n"

    msg += f"📊 **کل:**\n"
    msg += f"• تعداد: {stats['total_count']}\n"
    msg += f"• مبلغ: {stats['total_amount']:,} تومان"

    keyboard = [[InlineKeyboardButton("🔄 بروزرسانی", callback_data='refresh_income')]]
    await update.message.reply_text(msg, reply_markup=InlineKeyboardMarkup(keyboard))


async def myid_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    db: Database = context.bot_data['db']
    user_db = db.get_user(user.id)

    # بخش اطلاعات اشتراک
    subscription_info = ""
    sub_status = "❌ بدون اشتراک"
    if user_db and db.has_active_subscription(user_db['id']):
        sub_info = db.get_subscription_info(user_db['id'])
        if sub_info:
            sub_status = "✅ فعال"
            subscription_info = (
                f"\n💎 **جزئیات اشتراک:**\n"
                f"• نوع: {sub_info['subscription_type_text']}\n"
                f"• انقضا: {sub_info['expiry_date']}\n"
                f"• باقیمانده: {sub_info.get('days_remaining', 0)} روز"
            )

    # دریافت شماره کارت از env
    card_number = os.getenv('shomare_kart', 'شماره کارت تنظیم نشده')

    msg = (
        f"👤 **اطلاعات کاربری شما**\n"
        f"━━━━━━━━━━━━━━━\n"
        f"🆔 شناسه شما: `{user.id}`\n"
        f"👨‍💼 نام: {user.first_name or 'نامشخص'}\n"
        f"📱 یوزرنیم: @{user.username or 'ندارد'}\n"
        f"💫 وضعیت اشتراک: {sub_status}\n"
        f"{subscription_info}\n\n"
        f"💎 **راهنمای خرید اشتراک:**\n"
        f"1️⃣ از بخش «خرید اشتراک» پلن مورد نظر را انتخاب کنید\n"
        f"2️⃣ مبلغ را به شماره کارت زیر واریز کنید:\n"
        f"`{card_number}`\n"
        f"3️⃣ رسید را به همراه شناسه `{user.id}` به پشتیبانی ارسال کنید"
    )

    keyboard = [[InlineKeyboardButton("👨‍💻 پشتیبانی", url="https://t.me/poshtibanmonitor")],
                [InlineKeyboardButton("🛒 خرید اشتراک", callback_data="buy_subscription")]]

    await update.message.reply_text(msg, reply_markup=InlineKeyboardMarkup(keyboard))


@admin_only
async def activate_user_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    db: Database = context.bot_data['db']
    if len(context.args) != 2:
        keyboard = [[InlineKeyboardButton("📊 آمار اشتراک‌ها", callback_data='admin_stats')],
                    [InlineKeyboardButton("❓ راهنما", callback_data='admin_help')]]
        await update.message.reply_text(
            "❌ **فرمت نادرست!**\n\n**استفاده:**\n`/activate_user <chat_id> <days>`\n\n**مثال:**\n`/activate_user 123456789 30`\n\n• `chat_id`: شناسه عددی کاربر\n• `days`: تعداد روز (1 تا 3650)\n\n💡 کاربر می‌تونه با `/myid` شناسه‌اش رو بگیره.",
            parse_mode='Markdown', reply_markup=InlineKeyboardMarkup(keyboard))
        return
    try:
        target_chat_id, days = int(context.args[0]), int(context.args[1])
        if days < 1 or days > 3650:
            await update.message.reply_text("❌ تعداد روز باید بین **1 تا 3650** باشد!", parse_mode='Markdown')
            return
        target_user = db.get_user(target_chat_id)
        if not target_user:
            keyboard = [[InlineKeyboardButton("🔍 جستجو دوباره", callback_data='admin_search')]]
            await update.message.reply_text(
                f"❌ **کاربر یافت نشد!**\n\n🆔 Chat ID: `{target_chat_id}`\n\n⚠️ کاربر باید حداقل یک بار `/start` زده باشد.",
                parse_mode='Markdown', reply_markup=InlineKeyboardMarkup(keyboard))
            return
        user_info = db.get_detailed_user_info(target_chat_id)
        current_status = "ندارد"
        if user_info and user_info['subscription_type'] != 'none' and user_info['subscription_end']:
            try:
                current_status = f"{user_info['subscription_status']} تا {get_jalali_date(datetime.fromisoformat(user_info['subscription_end']))}"
            except:
                current_status = user_info['subscription_status']
        keyboard = [
            [InlineKeyboardButton("✅ تایید و فعال‌سازی", callback_data=f'admin_confirm_{target_chat_id}_{days}'),
             InlineKeyboardButton("❌ لغو", callback_data='admin_cancel')]]
        confirmation_msg = f"🔄 **تایید فعال‌سازی**\n\n👤 **کاربر:**\n• نام: {target_user['first_name'] or 'نامشخص'}\n• یوزرنیم: @{target_user['username'] or 'ندارد'}\n• Chat ID: `{target_chat_id}`\n\n💎 **اشتراک فعلی:** {current_status}\n\n➕ **اشتراک جدید:**\n• مدت: {days} روز\n"
        try:
            from datetime import timedelta
            if user_info and user_info['subscription_end']:
                end_date = datetime.fromisoformat(user_info['subscription_end'])
                new_end = (end_date if end_date > datetime.now() else datetime.now()) + timedelta(days=days)
                confirmation_msg += f"• انقضا: {get_jalali_date(new_end)}\n"
                confirmation_msg += f"\n{'✨ اشتراک فعلی **تمدید** می‌شود.' if end_date > datetime.now() else '🆕 اشتراک **جدید** فعال می‌شود.'}"
            else:
                confirmation_msg += f"• انقضا: {get_jalali_date(datetime.now() + timedelta(days=days))}\n\n🎉 **اولین اشتراک** کاربر است."
        except:
            pass
        await update.message.reply_text(confirmation_msg, parse_mode='Markdown',
                                        reply_markup=InlineKeyboardMarkup(keyboard))
    except ValueError:
        await update.message.reply_text(
            "❌ `chat_id` و `days` باید **عدد** باشند!\n\nمثال صحیح: `/activate_user 123456789 30`",
            parse_mode='Markdown')
    except Exception as e:
        logger.error(f"خطا در activate_user_command: {e}")
        await update.message.reply_text("❌ خطایی رخ داد! جزئیات در لاگ ثبت شد.")


@safe_callback
async def admin_confirm_activation(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    try:
        parts = query.data.split('_')
        target_chat_id, days = int(parts[2]), int(parts[3])
        db: Database = context.bot_data['db']
        target_user = db.get_user(target_chat_id)
        if not target_user:
            await safe_edit_message(query, "❌ کاربر یافت نشد!")
            return
        if db.activate_manual(target_user['id'], days, admin_id=update.effective_user.id):
            try:
                from datetime import timedelta
                sub_info = db.get_subscription_info(target_user['id'])
                expiry_text = f"{get_jalali_date(datetime.fromisoformat(sub_info['subscription_end']))} ({format_duration(sub_info['days_remaining'])} باقی‌مانده)"
            except:
                expiry_text = "محاسبه نشد"
            await safe_edit_message(query,
                                    f"✅ **فعال‌سازی موفق!**\n\n👤 کاربر: {target_user['first_name'] or 'نامشخص'}\n🆔 Chat ID: `{target_chat_id}`\n⏰ مدت: {days} روز\n📅 انقضا: {expiry_text}\n\n✉️ در حال ارسال پیام به کاربر...",
                                    parse_mode='Markdown')
            try:
                await context.bot.send_message(target_chat_id,
                                               f"🎉 **اشتراک شما فعال شد!**\n\n💎 **جزئیات:**\n• مدت: {days} روز\n• انقضا: {expiry_text}\n\n✅ از همین الان می‌تونید از تمام امکانات ربات استفاده کنید!\n\n🚀 برای شروع: /start",
                                               parse_mode='Markdown', reply_markup=get_main_keyboard())
                await query.message.reply_text("✅ کاربر هم مطلع شد!")
            except Forbidden:
                await query.message.reply_text("⚠️ کاربر ربات رو بلاک کرده! اشتراک فعال شد ولی نتونستم بهش پیام بدم.")
            except Exception as e:
                logger.warning(f"نتونستم به کاربر پیام بدم: {e}")
                await query.message.reply_text("⚠️ اشتراک فعال شد ولی خطا در ارسال پیام به کاربر.")
            logger.info(
                f"✅ ادمین {update.effective_user.username or update.effective_user.id} اشتراک {days} روزه رو برای {target_chat_id} فعال کرد")
        else:
            await safe_edit_message(query, "❌ **خطا در فعال‌سازی!**\n\nلطفاً دوباره تلاش کنید.")
    except Exception as e:
        logger.error(f"خطا در admin_confirm_activation: {e}")
        await query.answer("❌ خطایی رخ داد!")


@admin_only
async def user_info_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    db: Database = context.bot_data['db']
    if len(context.args) != 1 and not update.callback_query:
        await update.message.reply_text(
            "❌ **فرمت نادرست!**\n\nاستفاده: `/user_info <chat_id>`\nمثال: `/user_info 123456789`",
            parse_mode='Markdown')
        return

    try:
        if update.callback_query:
            target_chat_id = int(update.callback_query.data.split('_')[2])
        else:
            target_chat_id = int(context.args[0])
        user_info = db.get_detailed_user_info(target_chat_id)
        if not user_info:
            await update.message.reply_text(f"❌ کاربر با chat_id `{target_chat_id}` یافت نشد!", parse_mode='Markdown')
            return
        msg = f"👤 **اطلاعات کاربر**\n{'=' * 30}\n\n🆔 Chat ID: `{user_info['chat_id']}`\n👨‍💼 نام: {user_info['first_name'] or 'نامشخص'}\n"
        if user_info.get('username'):
            msg += f"📱 یوزرنیم: @{user_info['username']}\n"
        try:
            if user_info.get('subscription_status'):
                msg += f"\n💎 **اشتراک:**\n• وضعیت: {user_info.get('subscription_status')}\n• نوع: {user_info.get('subscription_type', 'نامشخص')}\n"
                if user_info.get('subscription_start'):
                    try:
                        msg += f"• شروع: {get_jalali_date(datetime.fromisoformat(user_info['subscription_start']))}\n"
                    except:
                        msg += f"• شروع: {user_info['subscription_start'][:10]}\n"
                if user_info.get('subscription_end'):
                    try:
                        msg += f"• انقضا: {get_jalali_date(datetime.fromisoformat(user_info['subscription_end']))}\n"
                        if user_info.get('days_remaining') is not None:
                            msg += f"• باقی‌مانده: {format_duration(user_info['days_remaining'])}\n"
                    except:
                        msg += f"• انقضا: {user_info['subscription_end'][:10]}\n"
        except:
            pass
        msg += f"\n📊 **آمار:**\n• سایت‌ها: {user_info.get('total_websites', 0)}\n• فعال: {user_info.get('active_websites', 0)}\n"
        try:
            msg += f"• عضویت: {get_jalali_date(datetime.fromisoformat(user_info.get('created_at')), with_time=True)}\n"
        except:
            if user_info.get('created_at'):
                msg += f"• عضویت: {str(user_info.get('created_at'))[:16]}\n"
        msg += f"\n⚙️ **وضعیت:**\n• فعال: {'✅' if user_info.get('is_active') else '❌'}\n• مسدود: {'🚫 بله' if user_info.get('is_banned') else '✅ خیر'}\n• نوتیف: {'🔔 فعال' if user_info.get('notifications_enabled') else '🔕 غیرفعال'}\n"

        # Quick activation buttons
        quick_buttons = [
            [InlineKeyboardButton("➕ 30 روز", callback_data=f'quick_activate_{user_info["chat_id"]}_30'),
             InlineKeyboardButton("➕ 90 روز", callback_data=f'quick_activate_{user_info["chat_id"]}_90')],
            [InlineKeyboardButton("➕ 180 روز", callback_data=f'quick_activate_{user_info["chat_id"]}_180'),
             InlineKeyboardButton("➕ 365 روز", callback_data=f'quick_activate_{user_info["chat_id"]}_365')]
        ]

        keyboard = [
            [InlineKeyboardButton("➕ فعال‌سازی/تمدید", callback_data=f'show_quick_activate_{user_info["chat_id"]}')],
            [InlineKeyboardButton("💬 ارسال پیام", callback_data=f'send_message_{user_info["chat_id"]}'),
             InlineKeyboardButton("🚫 مسدود/رفع", callback_data=f'toggle_ban_{user_info["chat_id"]}')],
            [InlineKeyboardButton("📊 آمار سایت‌ها", callback_data=f'user_sites_{user_info["chat_id"]}')],
            [InlineKeyboardButton("🔙 بازگشت", callback_data='admin_menu')]
        ]

        # If showing quick activation menu
        if update.callback_query and update.callback_query.data.startswith('show_quick_activate_'):
            keyboard = quick_buttons + [
                [InlineKeyboardButton("🔙 بازگشت", callback_data=f'user_info_{user_info["chat_id"]}')]]
        await update.message.reply_text(msg, parse_mode='Markdown', reply_markup=InlineKeyboardMarkup(keyboard))
    except ValueError:
        await update.message.reply_text("❌ chat_id باید عدد باشه!\n\nمثال: `/user_info 123456789`",
                                        parse_mode='Markdown')
    except Exception as e:
        logger.error(f"خطا در user_info_command: {e}")
        await update.message.reply_text("❌ خطایی رخ داد!")


@admin_only
async def admin_menu_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("🔧 **منوی مدیریت**\n\nاز دکمه‌های زیر استفاده کنید:",
                                    reply_markup=get_admin_keyboard(), parse_mode='Markdown')


@admin_only
async def admin_stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    db: Database = context.bot_data['db']
    try:
        stats = db.get_all_subscriptions_stats()
        general_stats = db.get_statistics()
        msg = f"📊 **آمار کلی سیستم**\n{'=' * 30}\n\n👥 **کاربران:**\n• کل: {stats.get('total_users', 0)}\n• رایگان: {stats.get('free_users', 0)}\n• تست: {stats.get('trial_users', 0)}\n• پولی: {stats.get('paid_users', 0)}\n\n💎 **اشتراک‌ها:**\n• فعال: {stats.get('active_subscriptions', 0)}\n• منقضی: {stats.get('expired_subscriptions', 0)}\n\n🌐 **سایت‌ها:**\n• کل: {general_stats.total_websites}\n• در حال مانیتور: {general_stats.active_websites}\n\n🔍 **بررسی‌ها:**\n• کل: {general_stats.total_checks:,}\n\n💾 **دیتابیس:**\n• حجم: {general_stats.database_size_mb} MB\n"
        keyboard = [[InlineKeyboardButton("🔄 بروزرسانی", callback_data='admin_stats_refresh')]]
        await update.message.reply_text(msg, parse_mode='Markdown', reply_markup=InlineKeyboardMarkup(keyboard))
    except Exception as e:
        logger.error(f"خطا در admin_stats_command: {e}")
        await update.message.reply_text("❌ خطا در دریافت آمار!")


@safe_callback
async def admin_stats_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer("🔄 در حال بروزرسانی...")
    await admin_stats_command(update, context)


@safe_callback
async def admin_cancel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    await safe_edit_message(query, "❌ عملیات لغو شد.")


@safe_callback
async def admin_help_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    help_text = "🔧 **راهنمای دستورات ادمین**\n━━━━━━━━━━━━━━━━━━━━━\n\n**فعال‌سازی اشتراک:**\n`/activate_user <chat_id> <days>`\nمثال: `/activate_user 123456789 30`\n\n**اطلاعات کاربر:**\n`/user_info <chat_id>`\nمثال: `/user_info 123456789`\n\n**آمار سیستم:**\n`/admin_stats`\n\n**نکات:**\n• کاربر با `/myid` chat_id خودش رو می‌گیره\n• days می‌تونه 1 تا 3650 باشه\n• اگر کاربر اشتراک فعال داشته باشه، تمدید میشه\n• بعد از فعال‌سازی، کاربر مطلع میشه\n\n💡 برای پشتیبانی: @poshtibanmonitor"
    await safe_edit_message(query, help_text, parse_mode='Markdown')


# ==================== Error Handler ====================

async def error_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        error = context.error
        logger.error(f"❌ خطا: {error}\n{traceback.format_exc()}")
        if isinstance(error, Forbidden):
            logger.warning(f"کاربر {update.effective_user.id if update else 'unknown'} ربات را بلاک کرده")
            return
        if isinstance(error, BadRequest) and "message is not modified" in str(error):
            return
        if update and update.effective_chat:
            try:
                await context.bot.send_message(update.effective_chat.id,
                                               "⚠️ خطایی رخ داد. لطفاً دوباره تلاش کنید.\n\nاگر مشکل ادامه داشت با پشتیبانی تماس بگیرید.")
            except:
                pass
    except Exception as e:
        logger.critical(f"💥 خطا در error_handler: {e}")


# ==================== Auto Monitoring ====================

class MonitoringResult:
    """کلاس نگهداری نتایج مانیتورینگ"""

    def __init__(self, site_id: int, result: dict, alerts: list, error: str = None):
        self.site_id = site_id
        self.result = result
        self.alerts = alerts
        self.error = error
        self.timestamp = datetime.now()


async def monitor_website_with_retry(monitor: WebsiteMonitor, site: dict, max_retries: int = 3) -> MonitoringResult:
    """چک کردن وب‌سایت با قابلیت retry"""
    for attempt in range(max_retries):
        try:
            # استفاده از timeout برای هر تلاش
            timeout = Config.monitoring.request_timeout * (attempt + 1)  # افزایش timeout در هر تلاش
            result = await asyncio.wait_for(
                asyncio.get_event_loop().run_in_executor(None, monitor.check_website, site['url']),
                timeout=timeout
            )
            return MonitoringResult(site['id'], result, [])
        except asyncio.TimeoutError:
            if attempt == max_retries - 1:
                return MonitoringResult(
                    site['id'],
                    {'is_online': False, 'error_message': 'Timeout'},
                    [],
                    f"Timeout after {max_retries} attempts"
                )
            await asyncio.sleep(2 ** attempt)  # Exponential backoff
        except Exception as e:
            if attempt == max_retries - 1:
                return MonitoringResult(
                    site['id'],
                    {'is_online': False, 'error_message': str(e)},
                    [],
                    f"Error after {max_retries} attempts: {str(e)}"
                )
            await asyncio.sleep(2 ** attempt)


async def process_monitoring_result(
        db: Database,
        monitor: WebsiteMonitor,  # اضافه کردن پارامتر monitor
        notif: NotificationManager,
        site: dict,
        result: MonitoringResult
) -> None:
    """پردازش نتایج مانیتورینگ و ارسال نوتیفیکیشن"""
    try:
        if result.error:
            logger.error(f"❌ خطا در چک {site['name']}: {result.error}")
            # return را حذف کردم تا حتی با error هم ادامه بده

        # ذخیره نتیجه در دیتابیس
        previous = db.get_latest_result(site['id'])
        db.save_monitoring_result(site['id'], result.result)
        db.update_last_checked(site['id'])

        # تحلیل نتایج و تولید هشدارها
        thresholds = {
            'slow_response': Config.alert.slow_response_threshold,
            'ssl_warning_days': Config.alert.ssl_warning_days
        }

        alerts = monitor.analyze_response(result.result, thresholds)
        if previous:
            alerts.extend(monitor.compare_results(result.result, previous))

        # ارسال نوتیفیکیشن‌ها
        if alerts and site['notifications_enabled']:
            for alert in alerts:
                alert_id = None  # تعریف اولیه
                try:
                    alert_id = db.create_alert(
                        website_id=site['id'],
                        alert_type=alert['type'],
                        message=alert['message'],
                        severity=alert['severity']
                    )
                    success = await notif.send_alert(
                        chat_id=site['chat_id'],
                        website_name=site['name'],
                        url=site['url'],
                        alert=alert,
                        website_id=site['id']  # ✅✅✅ این خط حتما اضافه شود
                    )
                    db.mark_alert_sent(alert_id, success)
                except Exception as e:
                    logger.error(f"خطا در ارسال alert برای {site['name']}: {str(e)}")
                    if alert_id:  # چک کردن که alert_id وجود داره
                        db.mark_alert_sent(alert_id, False)

        status = "✅" if result.result['is_online'] else "❌"
        response_time = result.result.get('response_time', 0)
        logger.info(f"{status} {site['name']} - {response_time:.2f}s")

    except Exception as e:
        logger.error(f"❌ خطا در پردازش نتایج {site['name']}: {str(e)}")
        import traceback
        logger.error(traceback.format_exc())


async def monitor_all_websites(context: ContextTypes.DEFAULT_TYPE):
    """مانیتورینگ همه سایت‌ها با مدیریت خطا و پایداری بهتر"""
    db: Database = context.bot_data['db']
    monitor: WebsiteMonitor = context.bot_data['monitor']
    notif: NotificationManager = context.bot_data['notification_manager']

    try:
        websites = db.get_all_active_websites()

        # --- NEW: Cleanup circuits غیرفعال ---
        active_urls = {site['url'] for site in websites}
        monitor.cleanup_circuits(active_urls)

        # --- NEW: لاگ آمار ---
        stats = monitor.get_circuit_stats()
        if stats.get('open_circuits', 0) > 0:
            logger.warning(
                f"⚠️ {stats['open_circuits']} circuits باز هستن "
                f"(از {stats['total_circuits']} تا)"
            )
        # -------------------------------------

        total_sites = len(websites)
        logger.info(f"🔄 شروع مانیتورینگ {total_sites} سایت...")

        # محدودیت تعداد درخواست‌های همزمان
        semaphore = asyncio.Semaphore(Config.monitoring.max_concurrent_checks or 5)

        # تقسیم سایت‌ها به گروه‌های کوچکتر برای مدیریت بهتر منابع
        chunk_size = 10
        success_count = error_count = 0

        for i in range(0, total_sites, chunk_size):
            chunk = websites[i:i + chunk_size]

            async def check_site(site):
                async with semaphore:
                    # بررسی فاصله زمانی از آخرین چک
                    if site['last_checked']:
                        last = datetime.fromisoformat(site['last_checked'])
                        if (datetime.now() - last).total_seconds() / 60 < site['check_interval']:
                            return

                    # چک سایت با قابلیت retry
                    result = await monitor_website_with_retry(monitor, site)

                    # پردازش نتایج
                    await process_monitoring_result(db, monitor, notif, site, result)

                    return not bool(result.error)  # برگرداندن وضعیت موفقیت

            # اجرای همزمان چک‌ها در هر گروه
            results = await asyncio.gather(
                *[check_site(site) for site in chunk],
                return_exceptions=True
            )

            # محاسبه آمار
            for result in results:
                if isinstance(result, bool):
                    if result:
                        success_count += 1
                    else:
                        error_count += 1
                else:
                    error_count += 1

            # گزارش پیشرفت
            processed = min((i + chunk_size), total_sites)
            logger.info(f"پیشرفت: {processed}/{total_sites} - موفق: {success_count}, خطا: {error_count}")

        logger.info(
            f"✅ مانیتورینگ تکمیل شد - "
            f"کل: {total_sites}, "
            f"موفق: {success_count}, "
            f"خطا: {error_count}"
        )

    except Exception as e:
        logger.error(f"💥 خطای کلی در مانیتورینگ: {str(e)}\n{traceback.format_exc()}")
        # سعی در اطلاع‌رسانی به ادمین
        try:
            admin_ids = Config.telegram.admin_ids[:1]  # فقط به اولین ادمین
            if admin_ids:
                await context.bot.send_message(
                    admin_ids[0],
                    f"⚠️ خطای سیستمی در مانیتورینگ:\n{str(e)[:200]}"
                )
        except:
            pass  # نادیده گرفتن خطای ارسال پیام به ادمین


async def health_check(context: ContextTypes.DEFAULT_TYPE):
    try:
        stats = context.bot_data['db'].get_statistics()
        logger.info(
            f"💚 Health Check: Users={stats.active_users}/{stats.total_users}, Sites={stats.active_websites}/{stats.total_websites}, Checks={stats.total_checks}, DB={stats.database_size_mb}MB")
        if stats.database_size_mb > 500:
            logger.warning(f"⚠️ حجم دیتابیس بالاست: {stats.database_size_mb}MB")
    except Exception as e:
        logger.error(f"❌ خطا در health check: {e}")


async def cleanup_old_data(context: ContextTypes.DEFAULT_TYPE):
    try:
        db: Database = context.bot_data['db']
        deleted = db.cleanup_old_results(days=30)
        logger.info(f"🧹 پاکسازی: {deleted} رکورد قدیمی حذف شد")
        db.vacuum()
        logger.info("🧹 دیتابیس بهینه‌سازی شد")
    except Exception as e:
        logger.error(f"❌ خطا در cleanup: {e}")


async def check_subscription_expiry(context: ContextTypes.DEFAULT_TYPE):
    try:
        db: Database = context.bot_data['db']
        expiring_users = db.get_expiring_subscriptions(
            days_threshold=3)  # Get users whose subscription expires in 3 days
        for user in expiring_users:
            try:
                sub_info = db.get_subscription_info(user['id'])
                if not sub_info:
                    continue

                days_left = sub_info.get('days_remaining', 0)
                expiry_date = sub_info.get('expiry_date', 'نامشخص')

                msg = f"⚠️ **هشدار انقضای اشتراک**\n\n"
                msg += f"💫 اشتراک شما {days_left} روز دیگر به پایان می‌رسد.\n"
                msg += f"📅 تاریخ انقضا: {expiry_date}\n\n"
                msg += "🔄 برای تمدید اشتراک و جلوگیری از قطع سرویس، از دکمه‌های زیر استفاده کنید."

                keyboard = [
                    [InlineKeyboardButton("🛒 خرید/تمدید اشتراک", callback_data='buy_subscription')],
                    [InlineKeyboardButton("👨‍💻 پشتیبانی", url="https://t.me/poshtibanmonitor")]
                ]

                await context.bot.send_message(
                    chat_id=user['chat_id'],
                    text=msg,
                    reply_markup=InlineKeyboardMarkup(keyboard),
                    parse_mode='Markdown'
                )
                logger.info(f"✅ اخطار انقضا برای {user['chat_id']} ارسال شد")
            except Exception as e:
                logger.error(f"❌ خطا در ارسال اخطار انقضا به {user['chat_id']}: {e}")
    except Exception as e:
        logger.error(f"❌ خطا در check_subscription_expiry: {e}")


# ==================== Main ====================

def main():
    try:
        Config.validate()
        logger.info("✅ تنظیمات معتبر است")
        logger.info(Config.get_info())
    except Exception as e:
        logger.critical(f"💥 خطا در تنظیمات: {e}")
        return

    try:
        # راه‌اندازی کامپوننت‌های اصلی
        db = Database(Config.database.path)
        monitor = WebsiteMonitor(timeout=Config.monitoring.request_timeout, max_retries=Config.monitoring.max_retries)
        seo_analyzer = SEOAnalyzer(timeout=Config.monitoring.request_timeout)

        # راه‌اندازی سیستم کش
        website_cache = Cache(max_size=1000, default_ttl=300)  # 5 دقیقه TTL
        user_cache = Cache(max_size=500, default_ttl=600)  # 10 دقیقه TTL
        stats_cache = Cache(max_size=100, default_ttl=60)  # 1 دقیقه TTL

        logger.info("✅ اجزا راه‌اندازی شدند")
    except Exception as e:
        logger.critical(f"💥 خطا در راه‌اندازی اجزا: {e}")
        return

    try:
        application = Application.builder().token(Config.telegram.bot_token).concurrent_updates(True).build()
        application.bot_data.update({
            'db': db,
            'monitor': monitor,
            'seo_analyzer': seo_analyzer,
            'notification_manager': NotificationManager(application.bot),
            'website_cache': website_cache,
            'user_cache': user_cache,
            'stats_cache': stats_cache
        })
        logger.info("✅ Application ساخته شد")
    except Exception as e:
        logger.critical(f"💥 خطا در ساخت Application: {e}")
        return

    try:
        add_conv = ConversationHandler(
            entry_points=[CallbackQueryHandler(add_website_start, pattern='^add_website'),
                          CommandHandler('add', add_website_start),
                          MessageHandler(filters.Regex('^➕ افزودن سایت'), add_website_start)],
            states={AWAITING_URL: [MessageHandler(filters.TEXT & ~filters.COMMAND, receive_url)],
                    AWAITING_NAME: [MessageHandler(filters.TEXT & ~filters.COMMAND, receive_name)],
                    AWAITING_INTERVAL: [CallbackQueryHandler(receive_interval, pattern='^interval_')]},
            fallbacks=[CommandHandler('cancel', cancel_conversation)],
            per_chat=True,
            per_user=True,
            allow_reentry=True,
            conversation_timeout=90
        )

        application.add_handler(CommandHandler('start', start_command))
        application.add_handler(CommandHandler('help', help_command))
        application.add_handler(CommandHandler('list', list_websites))
        application.add_handler(add_conv)
        application.add_handler(CommandHandler('myid', myid_command))
        application.add_handler(MessageHandler(filters.Regex('^💎 خرید و تمدید سرویس$'), myid_command))
        application.add_handler(CommandHandler('activate_user', activate_user_command))
        application.add_handler(CommandHandler('user_info', user_info_command))
        application.add_handler(CommandHandler('admin_stats', admin_stats_command))
        application.add_handler(CallbackQueryHandler(admin_confirm_activation, pattern='^admin_confirm_'))
        application.add_handler(CallbackQueryHandler(admin_stats_callback, pattern='^admin_stats'))
        application.add_handler(CallbackQueryHandler(admin_cancel_callback, pattern='^admin_cancel'))
        application.add_handler(CallbackQueryHandler(admin_help_callback, pattern='^admin_help'))
        application.add_handler(CallbackQueryHandler(free_trial, pattern='^free_trial$'))
        application.add_handler(CallbackQueryHandler(buy_subscription, pattern='^buy_subscription$'))
        application.add_handler(CallbackQueryHandler(select_plan, pattern='^plan_'))
        application.add_handler(CallbackQueryHandler(check_membership, pattern='^check_membership$'))
        application.add_handler(CallbackQueryHandler(extend_current_subscription, pattern='^extend_current$'))
        application.add_handler(CallbackQueryHandler(help_command, pattern='^help'))
        application.add_handler(CallbackQueryHandler(list_websites, pattern='^list_websites'))
        application.add_handler(CallbackQueryHandler(show_website_detail, pattern='^detail_'))
        application.add_handler(CallbackQueryHandler(check_now, pattern='^check_'))
        application.add_handler(CallbackQueryHandler(analyze_seo, pattern='^seo_'))
        application.add_handler(CallbackQueryHandler(toggle_monitoring, pattern=r'^toggle_\d+'))
        application.add_handler(CallbackQueryHandler(delete_website, pattern='^delete_'))
        application.add_handler(CallbackQueryHandler(confirm_delete, pattern='^confirm_delete_'))
        application.add_handler(CallbackQueryHandler(show_stats, pattern='^show_stats'))
        application.add_handler(CallbackQueryHandler(settings_menu, pattern='^settings'))
        application.add_handler(CallbackQueryHandler(toggle_notifications, pattern='^toggle_notifications'))
        application.add_handler(CallbackQueryHandler(button_handler, pattern='^start'))
        application.add_handler(CallbackQueryHandler(lambda u, c: (
            c.chat_data.update({'websites_page': int(u.callback_query.data.split('_')[1])}), list_websites(u, c))[-1],
                                                     pattern='^page_'))
        application.add_handler(MessageHandler(filters.Regex('^📋 لیست سایت‌ها'), list_websites))
        application.add_handler(MessageHandler(filters.Regex('^📊 گزارش آماری'), show_stats))
        application.add_handler(MessageHandler(filters.Regex('^⚙️ تنظیمات'), settings_menu))
        application.add_handler(MessageHandler(filters.Regex('^❓ راهنما'), help_command))
        application.add_handler(MessageHandler(filters.Regex('^📜 مشاهده پلن$'), buy_subscription_message))

        # Admin menu handlers
        application.add_handler(CommandHandler('admin', admin_menu_command))
        application.add_handler(MessageHandler(filters.Regex('^👥 آمار کاربران$'), user_info_command))
        application.add_handler(MessageHandler(filters.Regex('^📊 آمار سیستم$'), admin_stats_command))
        application.add_handler(MessageHandler(filters.Regex('^➕ فعال‌سازی کاربر$'), activate_user_command))
        application.add_handler(MessageHandler(filters.Regex('^🔍 اطلاعات کاربر$'), user_info_command))
        application.add_handler(MessageHandler(filters.Regex('^🏠 منوی اصلی$'),
                                               lambda u, c: u.message.reply_text("✅ به منوی اصلی بازگشتید.",
                                                                                 reply_markup=get_main_keyboard())))

        # Admin handlers
        application.add_handler(CommandHandler('broadcast', send_broadcast))
        application.add_handler(MessageHandler(filters.Regex('^📨 ارسال همگانی$'), send_broadcast))
        application.add_handler(MessageHandler(filters.Regex('^👥 کاربران فعال$'), admin_user_stats))
        application.add_handler(MessageHandler(filters.Regex('^💰 درآمد$'), admin_income_stats))
        application.add_handler(CallbackQueryHandler(admin_user_stats, pattern='^refresh_user_stats$'))
        application.add_handler(CallbackQueryHandler(admin_income_stats, pattern='^refresh_income$'))

        # --- NEW HANDLERS FOR CIRCUIT BREAKER ---
        application.add_handler(CommandHandler('circuit_stats', circuit_stats_command))
        application.add_handler(CommandHandler('reset_circuit', reset_circuit_command))
        # ----------------------------------------

        # Quick activation handlers
        application.add_handler(CallbackQueryHandler(
            lambda u, c: user_info_command(u, c), pattern='^show_quick_activate_'))
        application.add_handler(CallbackQueryHandler(
            lambda u, c: activate_user_command(u, c), pattern='^quick_activate_'))
        application.add_handler(CallbackQueryHandler(
            lambda u, c: user_info_command(u, c), pattern='^user_info_'))

        application.add_error_handler(error_handler)
        logger.info("✅ Handlers ثبت شدند")
    except Exception as e:
        logger.critical(f"💥 خطا در ثبت handlers: {e}")
        return

    try:
        scheduler = AsyncIOScheduler()
        scheduler.add_job(monitor_all_websites, trigger=IntervalTrigger(minutes=5), args=[application],
                          id='monitor_job', name='مانیتورینگ خودکار', replace_existing=True)
        scheduler.add_job(health_check, trigger=IntervalTrigger(hours=1), args=[application], id='health_check',
                          name='Health Check', replace_existing=True)
        scheduler.add_job(cleanup_old_data, trigger=IntervalTrigger(days=1), args=[application], id='cleanup',
                          name='پاکسازی روزانه', replace_existing=True)
        scheduler.add_job(check_subscription_expiry, trigger=IntervalTrigger(hours=12), args=[application],
                          id='subscription_check', name='بررسی انقضای اشتراک', replace_existing=True)
        scheduler.start()
        logger.info("✅ Scheduler راه‌اندازی شد")
    except Exception as e:
        logger.critical(f"💥 خطا در Scheduler: {e}")
        return

    logger.info("=" * 60)
    logger.info("🤖 ربات مانیتورینگ وب‌سایت شروع به کار کرد")
    logger.info("📊 مانیتورینگ: هر 5 دقیقه")
    logger.info("💚 Health Check: هر 1 ساعت")
    logger.info("🧹 Cleanup: روزانه")
    logger.info("✅ آماده دریافت پیام...")
    logger.info("=" * 60)

    try:
        application.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True, poll_interval=1.0,
                                timeout=30)
    except KeyboardInterrupt:
        logger.info("⚠️ ربات توسط کاربر متوقف شد")
    except Exception as e:
        logger.critical(f"💥 خطای کلی: {e}\n{traceback.format_exc()}")
    finally:
        try:
            scheduler.shutdown(wait=False)
            db.close_connection()
            logger.info("🛑 ربات متوقف شد")
        except:
            pass


if __name__ == '__main__':
    main()