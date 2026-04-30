"""
ShopManager.py — управление жизненным циклом магазинов.

Вынесено из HostMain, чтобы избежать double-import проблемы:
HostMain.py запускается как __main__, поэтому прямой импорт из него
создаёт отдельный модуль с shop_dp = None (и боты не работают).
"""
import asyncio
import logging

from aiogram import Bot, Dispatcher, BaseMiddleware
from SHOP.config import _current_admins
from SHOP.database import _current_schema

logger = logging.getLogger(__name__)

# ─── Реестр магазинов: token → (schema, owner_id) ───
_shop_registry: dict[str, tuple[str, int]] = {}

# ─── Задачи polling для каждого магазина ───
_shop_tasks: dict[str, asyncio.Task] = {}

# Единый Dispatcher для всех shop-ботов (устанавливается в HostMain.main())
shop_dp: Dispatcher | None = None


class UnifiedShopMiddleware(BaseMiddleware):
    """
    Устанавливает правильную схему и список администраторов
    для каждого входящего обновления, исходя из токена бота.
    """
    async def __call__(self, handler, event, data):
        bot: Bot = data.get("bot")
        if bot and bot.token in _shop_registry:
            schema, owner_id = _shop_registry[bot.token]
            _current_schema.set(schema)
            from HostConfig import ADMINS
            _current_admins.set([owner_id] + list(ADMINS))
        return await handler(event, data)


async def start_shop_bot(token: str, owner_id: int, schema: str,
                         bot: Bot | None = None):
    """
    Запускает polling для одного магазина как asyncio-задачу.
    Использует feed_update() вместо start_polling(), чтобы корректно
    работать с несколькими магазинами на одном Dispatcher.
    """
    if schema in _shop_tasks and not _shop_tasks[schema].done():
        return

    # Инициализируем схему в БД (создаём таблицы при первом запуске)
    from SHOP.database import create_pool as shop_setup
    _current_schema.set(schema)
    try:
        await shop_setup(schema)
    except Exception as e:
        logger.error(f"Ошибка инициализации схемы {schema}: {e}")
        return

    if bot is None:
        try:
            bot = Bot(token=token)
        except Exception as e:
            logger.error(f"Неверный токен магазина {schema}: {e}")
            return

    _shop_registry[token] = (schema, owner_id)

    async def _poll():
        # Сбрасываем webhook (иначе get_updates вернёт ошибку 409)
        try:
            await bot.delete_webhook(drop_pending_updates=False)
        except Exception as e:
            logger.warning(f"delete_webhook {schema}: {e}")

        logger.info(f"Запущен магазин {schema} (owner={owner_id})")
        offset: int | None = None
        allowed_updates = ["message", "callback_query"]

        try:
            while True:
                try:
                    updates = await bot.get_updates(
                        offset=offset,
                        timeout=30,
                        allowed_updates=allowed_updates)
                except asyncio.CancelledError:
                    return
                except Exception as e:
                    logger.error(f"get_updates {schema}: {e}")
                    await asyncio.sleep(5)
                    continue

                for update in updates:
                    offset = update.update_id + 1
                    try:
                        await shop_dp.feed_update(bot, update)
                    except asyncio.CancelledError:
                        return
                    except Exception as e:
                        logger.error(f"feed_update {schema}: {e}")
        finally:
            try:
                await bot.session.close()
            except Exception:
                pass
            _shop_registry.pop(token, None)
            _shop_tasks.pop(schema, None)
            logger.info(f"Магазин {schema} остановлен")

    task = asyncio.create_task(_poll(), name=f"shop:{schema}")
    _shop_tasks[schema] = task


async def stop_shop_bot(schema: str):
    """Останавливает polling-задачу магазина."""
    task = _shop_tasks.pop(schema, None)
    if task and not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
