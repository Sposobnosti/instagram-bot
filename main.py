"""
Instagram Auto-Reply Bot (Direct messages + Comments)
Работает через официальный Instagram Graph API (Meta for Developers).

Требования:
- Instagram Business/Creator аккаунт, привязанный к Facebook-странице
- Приложение в Meta for Developers с продуктами: Instagram Graph API, Webhooks
- Page Access Token с правами: instagram_manage_messages, instagram_manage_comments

Запуск:
    uvicorn main:app --host 0.0.0.0 --port 8000

За HTTPS и проксирование запросов на этот порт отвечает ваш веб-сервер
(nginx / Beget панель) — см. README.md.
"""

import asyncio
import json
import logging
import os
import random
import re
import time
from pathlib import Path

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, RedirectResponse

from config import (
    has_reel_text,
    TRIAL_GROUPS,
    SITE_API_URL,
    SITE_TRIAL_KEY,
    trial_after_text,
    trial_after_parts,
    TRIAL_ASK_EMAIL,
    TRIAL_FAIL,
    VERIFY_TOKEN,
    PAGE_ACCESS_TOKEN,
    IG_USER_ID,
    GRAPH_API_VERSION,
    get_dm_text,
    COMMENT_REPLY_VARIANTS,
    COMMENT_REPLY_BY_GROUP,
    REPLY_COOLDOWN_SECONDS,
    TELEGRAM_ALERT_BOT_TOKEN,
    TELEGRAM_ALERT_CHAT_ID,
    UPTIMEROBOT_API_KEY,
    CRON_SECRET,
    UPTIME_ALERT_COOLDOWN_SECONDS,
    RENDER_DEPLOY_HOOK_URL,
    RENDER_API_KEY,
    RENDER_SERVICE_ID,
    TOKEN_REFRESH_INTERVAL_SECONDS,
    CHANNEL_WELCOME_LINK,
    CHAKRY_LINK,
    match_trigger_group,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("instagram_bot")

app = FastAPI(title="Instagram Auto-Reply Bot")

# Временная диагностика — покажет в логах длину и начало/конец токена,
# чтобы проверить, не обрезался ли он при вставке в переменные окружения.
# Не раскрывает токен целиком.
if PAGE_ACCESS_TOKEN:
    _masked = f"{PAGE_ACCESS_TOKEN[:8]}...{PAGE_ACCESS_TOKEN[-6:]}"
    logger.info(
        "Диагностика токена: длина=%d символов, вид=%s",
        len(PAGE_ACCESS_TOKEN),
        _masked,
    )
else:
    logger.warning("IG_PAGE_ACCESS_TOKEN пустой!")

# Новый Instagram API с бизнес-логином работает через graph.instagram.com,
# а не через graph.facebook.com — это важно, иначе запросы будут падать
# с ошибками авторизации даже с правильным токеном.
GRAPH_API_BASE = f"https://graph.instagram.com/{GRAPH_API_VERSION}"
AUTH_HEADERS = {"Authorization": f"Bearer {PAGE_ACCESS_TOKEN}"}


# ---------------------------------------------------------------------------
# Защита от спама: не отвечаем одному и тому же человеку чаще, чем раз в
# REPLY_COOLDOWN_SECONDS (по умолчанию — 1 час), даже если он присылает
# триггерное слово много раз подряд. Хранится в памяти процесса — это
# сбрасывается при перезапуске сервиса, но для защиты от спама в течение
# дня этого достаточно и не требует внешней базы данных.
# ---------------------------------------------------------------------------
_last_reply_at: dict[str, float] = {}

# ---------------------------------------------------------------------------
# Дедупликация по ID события (mid сообщения / ID комментария). Meta может
# присылать одно и то же событие webhook повторно, если не получила
# быстрый ответ 200 OK вовремя — без этой проверки два одинаковых
# события, пришедшие почти одновременно, могли бы оба пройти проверку
# кулдауна (гонка) и оба отправить ответ (с разными случайными вариантами
# текста, отсюда и "два ответа на один и тот же триггер").
# ---------------------------------------------------------------------------
_processed_event_ids: dict[str, float] = {}

# ---------------------------------------------------------------------------
# Навсегда запоминаем, кому какая группа триггеров (послание/способности/
# чакры) уже отправлялась — в отличие от _last_reply_at (которая чистится
# по возрасту), эта запись НЕ пруnится по времени: если человек уже получил
# ответ на "послание", он не получит его повторно никогда, даже через год,
# сколько бы раз он ни писал это слово снова.
# ---------------------------------------------------------------------------
_sent_trigger_groups: dict[str, float] = {}

# ---------------------------------------------------------------------------
# Сохранение состояния (кулдаунов и обработанных ID) на диск — без этого
# перезапуск процесса (например, из-за временного сбоя авторизации у
# Meta) обнулял бы всю защиту от повторов, и накопленные повторные
# доставки webhook могли бы прорваться разом как "новые" сообщения.
# ---------------------------------------------------------------------------
STATE_FILE_PATH = Path(__file__).parent / "bot_state.json"
# Храним записи не дольше 30 дней, чтобы файл не рос бесконечно.
STATE_MAX_AGE_SECONDS = 30 * 24 * 3600


def _load_state() -> None:
    global _last_reply_at, _processed_event_ids, _sent_trigger_groups
    if not STATE_FILE_PATH.exists():
        return
    try:
        with open(STATE_FILE_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        _last_reply_at.update(data.get("last_reply_at", {}))
        _processed_event_ids.update(data.get("processed_event_ids", {}))
        _sent_trigger_groups.update(data.get("sent_trigger_groups", {}))
        logging.getLogger("instagram_bot").info(
            "Состояние загружено с диска: %d кулдаунов, %d обработанных событий, %d навсегда-отправленных триггеров",
            len(_last_reply_at),
            len(_processed_event_ids),
            len(_sent_trigger_groups),
        )
    except Exception as e:
        logging.getLogger("instagram_bot").warning("Не удалось загрузить состояние с диска: %s", e)


def _save_state() -> None:
    now = time.time()
    # Чистим устаревшие записи перед сохранением, чтобы файл не рос вечно.
    # _sent_trigger_groups НЕ чистим по возрасту — она должна храниться
    # навсегда, иначе через 30 дней человек снова получил бы то же
    # сообщение при повторном упоминании триггерного слова.
    _last_reply_at_pruned = {k: v for k, v in _last_reply_at.items() if now - v < STATE_MAX_AGE_SECONDS}
    _processed_event_ids_pruned = {k: v for k, v in _processed_event_ids.items() if now - v < STATE_MAX_AGE_SECONDS}
    _last_reply_at.clear()
    _last_reply_at.update(_last_reply_at_pruned)
    _processed_event_ids.clear()
    _processed_event_ids.update(_processed_event_ids_pruned)

    try:
        with open(STATE_FILE_PATH, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "last_reply_at": _last_reply_at,
                    "processed_event_ids": _processed_event_ids,
                    "sent_trigger_groups": _sent_trigger_groups,
                },
                f,
            )
    except Exception as e:
        logging.getLogger("instagram_bot").warning("Не удалось сохранить состояние на диск: %s", e)


_load_state()


def already_processed(event_id: str) -> bool:
    return event_id in _processed_event_ids


def mark_processed(event_id: str) -> None:
    _processed_event_ids[event_id] = time.time()
    _save_state()


def is_on_cooldown(user_id: str, cooldown_seconds: int = REPLY_COOLDOWN_SECONDS) -> bool:
    last = _last_reply_at.get(user_id)
    if last is None:
        return False
    return (time.time() - last) < cooldown_seconds


def mark_replied(user_id: str) -> None:
    _last_reply_at[user_id] = time.time()
    _save_state()


# ---------------------------------------------------------------------------
# Постоянное хранилище (Upstash Redis через REST API).
# Диск на Render эфемерный: bot_state.json стирается при КАЖДОМ редеплое
# (а редеплой происходил при каждом продлении токена). Из-за этого:
#   1) пропадала запись "кому уже отправляли" — человек снова получал то же
#      сообщение на те же слова;
#   2) пропадала дата последнего продления токена — бот считал, что токен
#      не продлевался никогда, и продлевал его снова (раз в сутки, т.к.
#      Instagram разрешает продление не чаще, чем раз в 24 часа).
# Теперь эти данные хранятся в Upstash Redis и переживают любые редеплои.
# Если переменные UPSTASH_* не заданы — бот работает по-старому (только
# память + bot_state.json), ничего не ломается.
# ---------------------------------------------------------------------------
UPSTASH_URL = os.getenv("UPSTASH_REDIS_REST_URL", "").rstrip("/")
UPSTASH_TOKEN = os.getenv("UPSTASH_REDIS_REST_TOKEN", "")
KV_ENABLED = bool(UPSTASH_URL and UPSTASH_TOKEN)

if KV_ENABLED:
    logger.info("Постоянное хранилище Upstash Redis подключено")
else:
    logger.warning(
        "UPSTASH_REDIS_REST_URL/UPSTASH_REDIS_REST_TOKEN не заданы — история отправок "
        "и дата продления токена будут сбрасываться при каждом редеплое на Render"
    )


async def _kv(*command):
    """Выполняет одну команду Redis через REST API Upstash. Возвращает
    поле result из ответа или None при ошибке/отключённом хранилище."""
    if not KV_ENABLED:
        return None
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.post(
                UPSTASH_URL,
                json=[str(part) for part in command],
                headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"},
            )
        if resp.status_code == 200:
            return resp.json().get("result")
        logger.error("Upstash вернул ошибку %s: %s", resp.status_code, resp.text)
    except httpx.HTTPError as e:
        logger.error("Сетевая ошибка при обращении к Upstash: %s", e)
    return None


async def already_sent_trigger_group(key: str) -> bool:
    """True, если этому человеку уже когда-либо отправлялось сообщение
    по этой группе триггеров (послание/способности/чакры) — навсегда,
    без ограничения по времени и независимо от редеплоев."""
    if key in _sent_trigger_groups:
        return True
    if await _kv("EXISTS", f"sent:{key}") == 1:
        # Кэшируем в памяти, чтобы не ходить в Redis повторно за тем же ключом
        _sent_trigger_groups[key] = time.time()
        return True
    return False


async def mark_trigger_group_sent(key: str) -> None:
    now = time.time()
    _sent_trigger_groups[key] = now
    _save_state()
    await _kv("SET", f"sent:{key}", int(now))


async def get_last_token_refresh() -> float:
    """Время последнего успешного продления токена (unix-время). Берётся
    максимум из памяти и из Redis — Redis переживает редеплои."""
    last = _last_reply_at.get("token_refresh", 0)
    stored = await _kv("GET", "token_refresh_at")
    if stored:
        try:
            last = max(last, float(stored))
        except ValueError:
            pass
    return last


async def set_last_token_refresh() -> None:
    mark_replied("token_refresh")
    await _kv("SET", "token_refresh_at", int(time.time()))


# ---------------------------------------------------------------------------
# 1. Верификация webhook (Meta делает GET-запрос при подключении в кабинете)
# ---------------------------------------------------------------------------
@app.get("/webhook")
async def verify_webhook(request: Request):
    params = request.query_params
    mode = params.get("hub.mode")
    token = params.get("hub.verify_token")
    challenge = params.get("hub.challenge")

    if mode == "subscribe" and token == VERIFY_TOKEN:
        logger.info("Webhook успешно верифицирован")
        return Response(content=challenge, media_type="text/plain")

    logger.warning("Верификация webhook не пройдена: неверный токен")
    return Response(status_code=403)


# ---------------------------------------------------------------------------
# 2. Приём событий (новые сообщения Direct и комментарии)
# ---------------------------------------------------------------------------
@app.post("/webhook")
async def receive_webhook(request: Request):
    body = await request.json()
    logger.info("Получено событие: %s", body)

    # Отвечаем Meta сразу, а обрабатываем в фоне: иначе при потоке комментариев
    # ответ задерживается, и Meta начинает повторять или придерживать события.
    task = asyncio.create_task(process_webhook(body))
    _bg_tasks.add(task)
    task.add_done_callback(_bg_tasks.discard)
    return Response(status_code=200)


_bg_tasks: set = set()
_in_flight: set = set()


async def process_webhook(body: dict):
    try:
        for entry in body.get("entry", []):
            # --- Direct-сообщения ---
            for messaging_event in entry.get("messaging", []):
                await handle_direct_message(messaging_event)

            # --- Комментарии под постами / рилс ---
            for change in entry.get("changes", []):
                if change.get("field") == "comments":
                    await handle_comment(change.get("value", {}))
    except Exception as e:
        # Любая непредвиденная ошибка при обработке НЕ должна приводить
        # к ответу 500 — иначе Meta сочтёт доставку неудачной и пришлёт
        # то же самое событие повторно, что может привести к повторной
        # отправке ответов пользователю. Логируем и всё равно отвечаем 200.
        logger.error("Необработанная ошибка при обработке webhook-события: %s", e, exc_info=True)


# ---------------------------------------------------------------------------
# Пробные практики (ПОЛЕ, СОН…): запоминаем, кто написал слово, ждём почту,
# открываем доступ на сайте и отправляем второе сообщение.
# ---------------------------------------------------------------------------
_trial_pending: dict = {}
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
TG_RE = re.compile(r"(?:t\.me/|telegram\.me/|@)([A-Za-z0-9_]{4,32})")


async def trial_remember(user_id: str | None, username: str | None, group: str):
    val = json.dumps({"g": group, "u": username or ""})
    for k in ([f"trial:{user_id}"] if user_id else []) + ([f"trial:u:{username.lower()}"] if username else []):
        _trial_pending[k] = val
        await _kv("SET", k, val, "EX", 14 * 86400)


async def _trial_get(key: str):
    v = _trial_pending.get(key) or await _kv("GET", key)
    try:
        return json.loads(v) if v else None
    except Exception:
        return None


async def get_ig_username(igsid: str) -> str | None:
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            r = await client.get(f"{GRAPH_API_BASE}/{igsid}", params={"fields": "username"}, headers=AUTH_HEADERS)
        if r.status_code == 200:
            return r.json().get("username")
    except httpx.HTTPError:
        pass
    return None


async def trial_lookup(sender_id: str, by_username: bool = True):
    """Ждём ли мы от этого человека почту: (данные, ключи для удаления) или (None, [])."""
    d = await _trial_get(f"trial:{sender_id}")
    if d:
        keys = [f"trial:{sender_id}"] + ([f"trial:u:{d['u'].lower()}"] if d.get("u") else [])
        return d, keys
    if not by_username:
        return None, []
    un = await get_ig_username(sender_id)
    if un:
        d = await _trial_get(f"trial:u:{un.lower()}")
        if d:
            d["u"] = d.get("u") or un
            return d, [f"trial:u:{un.lower()}", f"trial:{sender_id}"]
    return None, []


async def trial_forget(keys):
    for k in keys:
        _trial_pending.pop(k, None)
        await _kv("DEL", k)


async def trial_handle_dm(sender_id: str, text: str) -> bool:
    """True — сообщение обработано как ответ с почтой (или напоминание прислать почту)."""
    # по нику ищем, только если в сообщении есть почта — чтобы не дёргать Instagram на каждое сообщение
    d, keys = await trial_lookup(sender_id, by_username=bool(EMAIL_RE.search(text)))
    if not d:
        # Почта пришла, но мы не нашли, по какому слову человек писал, —
        # не теряем: сообщаем Владу, чтобы открыл вручную.
        m0 = EMAIL_RE.search(text)
        if m0 and not match_trigger_group(text):
            un = await get_ig_username(sender_id)
            logger.warning("Почта без ожидания пробной практики: %s (%s)", m0.group(0), un)
            await send_telegram_alert(f"📩 Instagram: человек прислал почту, но бот не понял, к какой практике.\n"
                                      f"Почта: {m0.group(0)}\nInstagram: @{un or sender_id}\nТекст: {text[:300]}\n"
                                      "Если писал ПОЛЕ или СОН — открой практику вручную.")
        return False
    group = d.get("g")
    m = EMAIL_RE.search(text)
    if not m and match_trigger_group(text):
        # Человек написал другое кодовое слово (например «послание») —
        # отвечаем на него как обычно, а практика ждёт почту дальше.
        return False
    if not m:
        # один раз мягко просим почту, если человек ответил без неё
        nk = f"trialnudge:{sender_id}"
        if not await already_sent_trigger_group(nk) and len(text) < 300:
            await mark_trigger_group_sent(nk)
            await send_direct_message(sender_id, {"text": TRIAL_ASK_EMAIL})
            return True
        return False
    email = m.group(0).strip(".").lower()
    rest = (text[:m.start()] + " " + text[m.end():]).strip()
    tg = TG_RE.search(rest)
    contact = ("@" + tg.group(1)) if tg else re.sub(r"\s+", " ", rest).strip(" ,.;:-")[:80]
    res = None
    if SITE_TRIAL_KEY:
        try:
            async with httpx.AsyncClient(timeout=20.0) as client:
                r = await client.post(f"{SITE_API_URL}/api/trial", headers={"X-Trial-Key": SITE_TRIAL_KEY},
                                      json={"code": group, "email": email, "contact": contact, "ig": d.get("u") or ""})
            if r.status_code == 200 and r.json().get("ok"):
                res = r.json()
            else:
                logger.error("Сайт не открыл пробную практику: %s %s", r.status_code, r.text[:300])
        except Exception as e:
            logger.error("Ошибка запроса к сайту (пробная практика): %s", e)
    await send_typing_indicator(sender_id)
    if res:
        await trial_forget(keys)
        ok_all = True
        for i, part in enumerate(trial_after_parts(group, res)):
            if i:
                await asyncio.sleep(1.5)
            ok_all = (await send_direct_message(sender_id, {"text": part})) and ok_all
        if not ok_all:
            await send_telegram_alert(f"⚠️ Instagram «{(group or '').upper()}»: доступ открыт, но сообщение человеку не дошло.\n"
                                      f"Instagram: @{d.get('u') or sender_id}\nПочта: {email}\nКод: {res.get('code') or '—'}\nНапиши ему вручную.")
    else:
        await send_direct_message(sender_id, {"text": TRIAL_FAIL})
        await send_telegram_alert(f"⚠️ Instagram «{(group or '').upper()}»: не удалось открыть практику автоматически.\n"
                                  f"Почта: {email}\nКонтакт: {contact or '—'}\nInstagram: @{d.get('u') or '—'}\nОткрой вручную в панели.")
        await trial_forget(keys)
    return True


# ---------------------------------------------------------------------------
# Обработка Direct-сообщений
# ---------------------------------------------------------------------------
async def handle_direct_message(event: dict):
    sender_id = event.get("sender", {}).get("id")
    message = event.get("message", {})

    # Эхо собственных сообщений. Если Влад сам отправил человеку текст с кодовым
    # словом и просьбой о почте — запоминаем, чтобы почту бот обработал сам.
    if message.get("is_echo"):
        to_id = (event.get("recipient") or {}).get("id")
        etext = message.get("text") or ""
        if to_id and "вашу почту" in etext:
            g = match_trigger_group(etext)
            if g in TRIAL_GROUPS and not await _trial_get(f"trial:{to_id}"):
                await trial_remember(to_id, None, g)
        return
    if not sender_id:
        return

    # Защита от повторной доставки одного и того же webhook-события от
    # Meta — проверяем сразу, до любой другой логики.
    mid = message.get("mid")
    if mid and already_processed(mid):
        logger.info("Сообщение %s уже обработано (повторная доставка), пропускаем", mid)
        return

    text = message.get("text")
    if not text:
        return

    if mid:
        mark_processed(mid)  # сразу: обработка идёт в фоне, повтор не должен пройти

    logger.info("Новое сообщение в Direct от %s: %s", sender_id, text)

    # Человек отвечает почтой на сообщение про пробную практику (ПОЛЕ, СОН…)
    if await trial_handle_dm(sender_id, text):
        return

    # Определяем, к какой группе триггеров относится текст (послание /
    # способности / чакры), и отвечаем только если сработала хотя бы одна.
    # Это защищает от того, чтобы бот отвечал шаблоном на любое сообщение.
    group = match_trigger_group(text)
    if not group:
        logger.info("Сообщение не совпало с триггерами, пропускаем: %s", text)
        return

    # Кулдаун считается отдельно для каждой темы (послание/способности/
    # чакры) — если человек уже получил ответ на "послание", это не
    # мешает ему сразу же получить ответ на "чакры" или "способности".
    # При этом по каждой теме сообщение отправляется только ОДИН РАЗ
    # НАВСЕГДА — а не раз в час: если ответ уже был отправлен раньше
    # (хоть месяц назад), повторно он не придёт, сколько бы раз человек
    # ни писал триггерное слово снова.
    cooldown_key = f"{sender_id}:{group}"
    lock = cooldown_key.rsplit(":", 1)[0] + (":link" if group in SAME_LINK_GROUPS else f":{group}")
    if lock in _in_flight:
        return
    _in_flight.add(lock)
    try:
        if await already_got_link(sender_id, group):
            logger.info("Пользователю %s уже отправляли сообщение по теме %s ранее, повторно не шлём", sender_id, group)
            return
        if group in TRIAL_GROUPS:
            await trial_remember(sender_id, None, group)
        await send_typing_indicator(sender_id)
        ok, err = await send_with_retry({"id": sender_id}, build_dm_message(group))
        if ok:
            await mark_trigger_group_sent(cooldown_key)
        else:
            await alert_not_delivered(None, sender_id, text, err)
    finally:
        _in_flight.discard(lock)


# Темы, которые ведут на одну и ту же ссылку (тест). Получил по одному слову —
# по другому слову из этой же группы ссылка повторно не приходит (Влад, 30.12.2026).
SAME_LINK_GROUPS = ("poslanie", "sposobnosti")


async def already_got_link(user_id: str, group: str) -> bool:
    groups = SAME_LINK_GROUPS if group in SAME_LINK_GROUPS else (group,)
    for g in groups:
        if await already_sent_trigger_group(f"{user_id}:{g}"):
            return True
    return False


async def send_with_retry(recipient: dict, message: dict) -> tuple:
    """Отправка в личку с повторами. Возвращает (дошло, текст ошибки)."""
    err = ""
    for pause in (0, 5, 30):
        if pause:
            await asyncio.sleep(pause)
        try:
            async with httpx.AsyncClient(timeout=20.0) as client:
                r = await client.post(f"{GRAPH_API_BASE}/{IG_USER_ID}/messages",
                                      json={"recipient": recipient, "message": message}, headers=AUTH_HEADERS)
        except (httpx.ConnectError, httpx.ConnectTimeout) as e:
            err = f"сеть: {e!r}"
            continue
        except httpx.HTTPError as e:
            # Запрос ушёл, ответа нет: сообщение могло дойти, повтор дал бы дубль.
            err = f"нет ответа Instagram: {e!r}"
            break
        if r.status_code == 200:
            return True, ""
        err = r.text[:300]
        logger.error("Личка не отправлена (%s): %s", recipient, r.text)
        try:
            e = r.json().get("error", {})
        except Exception:
            e = {}
        # Повторяем только временные сбои и лимиты, постоянный отказ — нет смысла
        if not (r.status_code >= 500 or r.status_code == 429 or e.get("is_transient") or e.get("code") in (1, 2, 4, 17, 32, 613)):
            break
    return False, err


async def alert_not_delivered(username, user_id, text, err):
    # Не чаще раза в 10 минут, чтобы при общем сбое не засыпать Telegram
    if is_on_cooldown("dm_fail_alert", 600):
        return
    mark_replied("dm_fail_alert")
    try:
        who = username or await get_ig_username(user_id) or user_id
        await send_telegram_alert(f"Instagram: сообщение в личку НЕ дошло.\nКому: @{who}\nНаписал: {text[:200]}\nПричина: {err}")
    except Exception as e:
        logger.error("Не удалось отправить алерт: %s", e)


_reel_captions: dict[str, str] = {}


async def get_reel_caption(media_id: str | None) -> str:
    """Подпись рилса, под которым оставили комментарий (с кэшем). При любой
    ошибке — пустая строка: тогда уйдёт общий текст, ответ не теряется."""
    if not media_id:
        return ""
    if media_id in _reel_captions:
        return _reel_captions[media_id]
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            r = await client.get(f"{GRAPH_API_BASE}/{media_id}", params={"fields": "caption"}, headers=AUTH_HEADERS)
        if r.status_code == 200:
            _reel_captions[media_id] = r.json().get("caption") or ""
            return _reel_captions[media_id]
        logger.error("Не удалось получить подпись рилса %s: %s", media_id, r.text[:200])
    except Exception as e:
        logger.error("Ошибка при получении подписи рилса %s: %s", media_id, e)
    return ""


def build_dm_message(group: str, caption: str | None = None) -> dict:
    """
    Собирает тело сообщения для Direct под конкретную группу триггера —
    случайный вариант текста из DM_TEXT_VARIANTS в config.py, чтобы при
    пересылках между друзьями сообщения не были дословно одинаковыми.
    Button Template (кнопка вместо текстовой ссылки) не рендерится для
    Instagram API с Instagram Login — Instagram показывает его как
    обычный текст без кнопки. Поэтому используется простой текст со
    ссылкой — Instagram сам делает такие ссылки кликабельными в Direct.
    """
    return {"text": get_dm_text(group, caption)}


async def send_typing_indicator(recipient_id: str):
    """
    Отправляет статус "печатает..." и делает небольшую паузу перед
    реальным ответом — так ответ выглядит более похожим на живого
    человека, а не на мгновенный автоответ бота.
    """
    url = f"{GRAPH_API_BASE}/{IG_USER_ID}/messages"
    payload = {
        "recipient": {"id": recipient_id},
        "sender_action": "typing_on",
    }

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, json=payload, headers=AUTH_HEADERS)
            if resp.status_code != 200:
                # Не критично, если индикатор не отправился — просто продолжаем
                # без него, не блокируя основной ответ.
                logger.warning("Не удалось отправить индикатор печати: %s", resp.text)
    except httpx.HTTPError as e:
        # Сетевая ошибка (таймаут и т.п.) не должна ронять весь обработчик
        # webhook — иначе Meta получит 500 и будет повторно слать то же
        # событие, что приводит к дублирующим ответам.
        logger.warning("Сетевая ошибка при отправке индикатора печати: %s", e)

    await asyncio.sleep(random.uniform(1.5, 2.5))


async def send_direct_message(recipient_id: str, message: dict):
    url = f"{GRAPH_API_BASE}/{IG_USER_ID}/messages"
    payload = {
        "recipient": {"id": recipient_id},
        "message": message,
    }

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, json=payload, headers=AUTH_HEADERS)
            if resp.status_code != 200:
                logger.error("Ошибка отправки Direct-сообщения: %s", resp.text)
                return False
            logger.info("Ответ в Direct отправлен пользователю %s", recipient_id)
            return True
    except httpx.HTTPError as e:
        # Сетевая ошибка не должна ронять обработчик webhook — иначе Meta
        # получит 500 и повторно пришлёт то же событие, вызывая дубли.
        logger.error("Сетевая ошибка при отправке Direct-сообщения: %s", e)
        return False


# ---------------------------------------------------------------------------
# Обработка комментариев
# ---------------------------------------------------------------------------
async def handle_comment(value: dict):
    comment_id = value.get("id")
    text = value.get("text")
    from_data = value.get("from", {})
    from_user = from_data.get("id")
    from_username = from_data.get("username")

    if not comment_id or not text:
        return

    # Защита от повторной доставки одного и того же webhook-события от
    # Meta — проверяем сразу, до остальной логики.
    if already_processed(comment_id):
        logger.info("Комментарий %s уже обработан (повторная доставка), пропускаем", comment_id)
        return

    # Явная защита от зацикливания: если комментарий оставлен самим
    # аккаунтом бота (например, это наш же ответ), не обрабатываем его,
    # независимо от того, что там написано.
    if from_user == IG_USER_ID:
        logger.info("Комментарий от самого бота, пропускаем: %s", text)
        return

    logger.info("Новый комментарий %s: %s", comment_id, text)

    # Как и в Direct — отвечаем только на комментарии, похожие на запрос
    # послания/способностей/чакр (включая нечёткие формулировки), а не на
    # любой комментарий подряд.
    group = match_trigger_group(text)
    if not group:
        logger.info("Комментарий не совпал с триггерами, пропускаем: %s", text)
        return

    mark_processed(comment_id)

    # Кулдаун считается отдельно для каждой темы — комментарий про "чакры"
    # не блокируется предыдущим ответом на "послание" от того же человека.
    # По каждой теме ответ отправляется только ОДИН РАЗ НАВСЕГДА, а не раз
    # в час — повторный комментарий/сообщение с тем же триггером после
    # уже отправленного ответа игнорируется.
    cooldown_key = f"{from_user}:{group}"
    if await already_got_link(from_user, group):
        logger.info("Пользователю %s уже отправляли ответ по теме %s ранее, повторно не отвечаем", from_user, group)
        return

    lock = cooldown_key.rsplit(":", 1)[0] + (":link" if group in SAME_LINK_GROUPS else f":{group}")
    if lock in _in_flight:
        return
    _in_flight.add(lock)
    try:
        if group in TRIAL_GROUPS:
            await trial_remember(from_user, from_username, group)
        # Если для этого слова есть текст под конкретный рилс — смотрим, под каким рилсом комментарий.
        caption = await get_reel_caption((value.get("media") or {}).get("id")) if has_reel_text(group) else ""
        # Сначала личка (Private Reply по ID комментария), и только если дошло —
        # пишем под комментарием «ответил в личку» и запоминаем, что человек получил.
        ok, err = await send_with_retry({"comment_id": comment_id}, build_dm_message(group, caption))
        if ok:
            await mark_trigger_group_sent(cooldown_key)
            await reply_to_comment(comment_id, build_comment_reply(text, from_username, group))
        else:
            await alert_not_delivered(from_username, from_user, text, err)
    finally:
        _in_flight.discard(lock)


def build_comment_reply(incoming_text: str, username: str | None = None, group: str | None = None) -> str:
    """
    Случайно выбирает один из нескольких вариантов ответа (см.
    COMMENT_REPLY_VARIANTS в config.py), чтобы под разными постами не
    повторялся один и тот же текст — это не выглядит как спам-бот.
    Если известен username автора комментария, добавляет упоминание
    @username в начало — тогда человек получает уведомление, что ему
    ответили, а не просто видит безадресный комментарий.
    """
    # Для «послания» — «записал тебя / ты в очереди», для остальных тем —
    # просто «ответил в личку», без обещания очереди.
    reply = random.choice(COMMENT_REPLY_BY_GROUP.get(group) or COMMENT_REPLY_VARIANTS)
    if username:
        reply = f"@{username} {reply}"
    return reply


async def reply_to_comment(comment_id: str, text: str):
    url = f"{GRAPH_API_BASE}/{comment_id}/replies"
    payload = {"message": text}

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, json=payload, headers=AUTH_HEADERS)
            if resp.status_code != 200:
                logger.error("Ошибка ответа на комментарий: %s", resp.text)
            else:
                logger.info("Ответ на комментарий %s отправлен", comment_id)
    except httpx.HTTPError as e:
        logger.error("Сетевая ошибка при ответе на комментарий %s: %s", comment_id, e)


async def send_private_reply_to_comment(comment_id: str, message: dict):
    """
    Private Reply — отправляет сообщение в Direct тому, кто оставил
    комментарий, используя ID комментария вместо ID пользователя.
    Meta разрешает это даже без предварительной переписки, но только
    один раз на комментарий и в течение 7 дней с момента комментария.
    """
    url = f"{GRAPH_API_BASE}/{IG_USER_ID}/messages"
    payload = {
        "recipient": {"comment_id": comment_id},
        "message": message,
    }

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, json=payload, headers=AUTH_HEADERS)
            if resp.status_code != 200:
                logger.error("Ошибка Private Reply на комментарий %s: %s", comment_id, resp.text)
            else:
                logger.info("Private Reply отправлен по комментарию %s", comment_id)
    except httpx.HTTPError as e:
        logger.error("Сетевая ошибка при Private Reply на комментарий %s: %s", comment_id, e)


@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    # Временный переключатель для тестирования мониторинга — если
    # включён (переменная окружения FORCE_HEALTH_DOWN=true), health-check
    # намеренно отдаёт ошибку 500, имитируя реальное падение сервиса,
    # хотя сам процесс продолжает работать (и может отправить Telegram-
    # алерт). Не забудьте выключить после теста.
    if os.getenv("FORCE_HEALTH_DOWN", "").lower() == "true":
        return Response(status_code=500, content='{"status":"forced_down_for_testing"}')
    return {"status": "ok", "version": "2026-12-31-muzyka-1"}


# ---------------------------------------------------------------------------
# Редиректы на своём домене вместо прямых ссылок на t.me в текстах,
# которые видит клиент (см. CHANNEL_REDIRECT_LINK / CHAKRY_REDIRECT_LINK в
# config.py). Instagram заметно чаще делает кликабельной ссылку на сайт,
# чем прямую ссылку на конкурирующий мессенджер, поэтому в DM-сообщениях
# используется адрес этого сервера, а он уже 301-редиректит на реальный
# t.me-канал.
# ---------------------------------------------------------------------------
@app.get("/go/channel")
async def go_channel():
    return RedirectResponse(url=CHANNEL_WELCOME_LINK, status_code=301)


@app.get("/go/chakry")
async def go_chakry():
    return RedirectResponse(url=CHAKRY_LINK, status_code=301)


async def send_telegram_alert(text: str):
    if not TELEGRAM_ALERT_BOT_TOKEN or not TELEGRAM_ALERT_CHAT_ID:
        logger.warning("TELEGRAM_ALERT_BOT_TOKEN/TELEGRAM_ALERT_CHAT_ID не настроены, алерт не отправлен")
        return

    telegram_url = f"https://api.telegram.org/bot{TELEGRAM_ALERT_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_ALERT_CHAT_ID,
        "text": f"⚠️ {text}",
    }

    async with httpx.AsyncClient() as client:
        resp = await client.post(telegram_url, json=payload)
        if resp.status_code != 200:
            logger.error("Не удалось отправить алерт в Telegram: %s", resp.text)
        else:
            logger.info("Алерт отправлен в Telegram")


async def check_token_health() -> bool:
    """
    Проверяет, что IG_PAGE_ACCESS_TOKEN всё ещё рабочий — делает лёгкий
    запрос к Graph API, не влияющий ни на что (просто читает базовую
    информацию об аккаунте). Возвращает True, если токен в порядке.
    """
    url = f"{GRAPH_API_BASE}/{IG_USER_ID}"
    params = {"fields": "id"}

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(url, params=params, headers=AUTH_HEADERS)
    except httpx.HTTPError as e:
        logger.warning("Сетевая ошибка при проверке токена: %s", e)
        return True  # Не считаем сетевой сбой поводом слать алерт про токен

    if resp.status_code == 200:
        return True

    logger.error("Проверка токена не прошла: %s %s", resp.status_code, resp.text)
    return False


async def refresh_ig_token() -> str | None:
    """
    Продлевает текущий IG_PAGE_ACCESS_TOKEN ещё на 60 дней через
    официальный эндпоинт Instagram (graph.instagram.com/refresh_access_token).
    Токену для обновления должно быть не менее 24 часов, а сам он должен
    быть ещё действующим (не истёкшим) — поэтому важно обновлять заранее,
    а не после того как токен уже умер.
    """
    url = "https://graph.instagram.com/refresh_access_token"
    params = {"grant_type": "ig_refresh_token", "access_token": PAGE_ACCESS_TOKEN}

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(url, params=params)
    except httpx.HTTPError as e:
        logger.error("Сетевая ошибка при обновлении токена Instagram: %s", e)
        return None

    if resp.status_code != 200:
        logger.error("Не удалось обновить токен Instagram: %s", resp.text)
        return None

    new_token = resp.json().get("access_token")
    if new_token:
        logger.info("Токен Instagram успешно продлён")
    return new_token


async def update_render_env_var(new_token: str) -> bool:
    """
    Прописывает новый токен в переменную окружения IG_PAGE_ACCESS_TOKEN
    прямо на Render через Render API. Это необходимо, потому что диск на
    Render эфемерный — если просто держать новый токен в памяти процесса
    или в bot_state.json, он потеряется при следующем рестарте/редеплое,
    и бот снова окажется со старым (истёкшим) токеном из переменных
    окружения. Запись через API — единственный способ, чтобы обновление
    токена пережило перезапуск сервиса.
    Запись новой переменной окружения на Render сама по себе запускает
    автоматический передеплой сервиса с уже новым значением.
    """
    if not RENDER_API_KEY or not RENDER_SERVICE_ID:
        logger.warning(
            "RENDER_API_KEY/RENDER_SERVICE_ID не заданы — новый токен Instagram "
            "НЕ сохранён на Render, только продлён у Meta"
        )
        return False

    url = f"https://api.render.com/v1/services/{RENDER_SERVICE_ID}/env-vars/IG_PAGE_ACCESS_TOKEN"
    headers = {
        "Authorization": f"Bearer {RENDER_API_KEY}",
        "Content-Type": "application/json",
    }

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.put(url, headers=headers, json={"value": new_token})
    except httpx.HTTPError as e:
        logger.error("Сетевая ошибка при сохранении токена на Render: %s", e)
        return False

    if resp.status_code in (200, 201):
        logger.info("Новый токен Instagram сохранён в переменных окружения на Render")
        return True

    logger.error("Render API отклонил обновление переменной: %s %s", resp.status_code, resp.text)
    return False


async def maybe_refresh_ig_token():
    """
    Вызывается из /alerts/check-uptime (который и так дёргается внешним
    cron каждые 5-10 минут) — раз в TOKEN_REFRESH_INTERVAL_SECONDS (по
    умолчанию 45 дней) пытается заранее продлить токен Instagram, пока он
    ещё живой, чтобы не доводить до ситуации "токен умер, бот молчит".
    """
    last_refresh = await get_last_token_refresh()
    if time.time() - last_refresh < TOKEN_REFRESH_INTERVAL_SECONDS:
        return

    new_token = await refresh_ig_token()
    if not new_token:
        # Не отмечаем время продления — попробуем снова при следующей
        # проверке, а не ждать ещё 45 дней после неудачной попытки.
        return

    # Запоминаем время продления ДО записи токена на Render: запись
    # переменной запускает редеплой, и процесс может быть остановлен
    # раньше, чем успеет сохранить отметку.
    await set_last_token_refresh()
    saved = await update_render_env_var(new_token)

    if saved:
        await send_telegram_alert(
            "Токен Instagram автоматически продлён и сохранён на Render ✅\n"
            "Сервис сам передеплоится с новым токеном."
        )
    else:
        await send_telegram_alert(
            "Токен Instagram продлён у Meta, но НЕ удалось сохранить его на Render "
            "(проверьте RENDER_API_KEY / RENDER_SERVICE_ID).\n\n"
            f"Новый токен (обновите IG_PAGE_ACCESS_TOKEN на Render вручную):\n{new_token}"
        )


@app.get("/alerts/refresh-token-now")
async def refresh_token_now(request: Request):
    """
    Форсированное обновление токена Instagram прямо сейчас, в обход
    обычного интервала в TOKEN_REFRESH_INTERVAL_SECONDS (45 дней).
    Нужно, например, сразу после того как вы вручную сгенерировали новый
    токен и хотите, чтобы бот сразу же встроил цикл автообновления и
    сохранил его на Render, не дожидаясь следующего планового окна.
    Защищено тем же секретом, что и /alerts/check-uptime.

    Важно: сам эндпоинт ПРОДЛЕВАЕТ уже существующий действующий токен —
    он не создаёт токен с нуля. Если текущий IG_PAGE_ACCESS_TOKEN уже
    истёк (именно об этом было сообщение "больше не работает"), сначала
    нужно вручную сгенерировать новый через Meta for Developers →
    Instagram business login → Generate token и прописать его в
    IG_PAGE_ACCESS_TOKEN на Render — а уже потом дёрнуть этот эндпоинт,
    чтобы он подхватил цикл автопродления.
    """
    secret = request.query_params.get("secret")
    if not CRON_SECRET or secret != CRON_SECRET:
        logger.warning("Отклонён запрос на /alerts/refresh-token-now — неверный или отсутствующий secret")
        return Response(status_code=403)

    new_token = await refresh_ig_token()
    if not new_token:
        return {
            "status": "failed",
            "detail": (
                "Не удалось продлить токен — скорее всего текущий IG_PAGE_ACCESS_TOKEN "
                "уже истёк или ему меньше 24 часов. Сгенерируйте новый токен вручную "
                "через Meta for Developers и повторите."
            ),
        }

    await set_last_token_refresh()  # сбрасываем обычный 45-дневный таймер от этого момента
    saved = await update_render_env_var(new_token)

    if saved:
        await send_telegram_alert("Токен Instagram обновлён вручную и сохранён на Render ✅")
        return {"status": "ok", "saved_to_render": True}

    await send_telegram_alert(
        "Токен Instagram продлён у Meta, но НЕ удалось сохранить его на Render "
        "(проверьте RENDER_API_KEY / RENDER_SERVICE_ID).\n\n"
        f"Новый токен (обновите IG_PAGE_ACCESS_TOKEN на Render вручную):\n{new_token}"
    )
    return {"status": "ok", "saved_to_render": False, "access_token": new_token}


@app.get("/alerts/check-uptime")
async def check_uptime(request: Request):
    """
    Вызывается по расписанию внешним cron-сервисом (например,
    cron-job.org каждые 5-10 минут). Сам спрашивает статус монитора
    через бесплатный UptimeRobot API — и если монитор "упал", шлёт
    алерт в Telegram. Не зависит от платных Alert Contacts UptimeRobot.
    Заодно проверяет, не протух ли IG_PAGE_ACCESS_TOKEN — эта проблема
    не показывается в обычном /health, но реально ломает ответы бота.
    """
    secret = request.query_params.get("secret")
    if not CRON_SECRET or secret != CRON_SECRET:
        logger.warning("Отклонён запрос на /alerts/check-uptime — неверный или отсутствующий secret")
        return Response(status_code=403)

    # --- Проверка токена Instagram ---
    token_ok = await check_token_health()
    if not token_ok:
        if not is_on_cooldown("token_alert", cooldown_seconds=UPTIME_ALERT_COOLDOWN_SECONDS):
            await send_telegram_alert(
                "Токен Instagram (IG_PAGE_ACCESS_TOKEN) больше не работает!\n\n"
                "Сгенерируйте новый: Meta for Developers → Instagram business login → "
                "Generate token, затем обновите переменную IG_PAGE_ACCESS_TOKEN на Render."
            )
            mark_replied("token_alert")
    else:
        # Токен ещё жив — пробуем заранее продлить его, пока не поздно,
        # чтобы вообще не доходить до ситуации "токен умер".
        await maybe_refresh_ig_token()
    await check_music_token()

    if not UPTIMEROBOT_API_KEY:
        logger.warning("UPTIMEROBOT_API_KEY не настроен, проверка пропущена")
        return {"status": "skipped", "reason": "no api key", "token_ok": token_ok}

    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.post(
            "https://api.uptimerobot.com/v2/getMonitors",
            data={
                "api_key": UPTIMEROBOT_API_KEY,
                "format": "json",
            },
        )

    if resp.status_code != 200:
        logger.error("Ошибка запроса к UptimeRobot API: %s", resp.text)
        return {"status": "error", "detail": "uptimerobot api request failed", "token_ok": token_ok}

    data = resp.json()
    monitors = data.get("monitors", [])

    # Статусы UptimeRobot: 2 = up, 8 = seems down, 9 = down.
    down_monitors = [m for m in monitors if m.get("status") in (8, 9)]

    if not down_monitors:
        return {"status": "ok", "monitors_checked": len(monitors), "token_ok": token_ok}

    if is_on_cooldown("uptime_alert", cooldown_seconds=UPTIME_ALERT_COOLDOWN_SECONDS):
        logger.info("Алерт об аптайме на кулдауне, повторно не отправляем")
        return {"status": "down_but_on_cooldown", "token_ok": token_ok}

    names = ", ".join(m.get("friendly_name", "monitor") for m in down_monitors)
    alert_text = f"Сервис недоступен: {names}"
    if RENDER_DEPLOY_HOOK_URL:
        alert_text += f"\n\n🔄 Перезапустить:\n{RENDER_DEPLOY_HOOK_URL}"
    await send_telegram_alert(alert_text)
    mark_replied("uptime_alert")

    return {"status": "alert_sent", "down_monitors": names}


# ---------------------------------------------------------------------------
# Публикация рилсов (обычных и пробных) по расписанию.
# Видео и обложки лежат на VPS и доступны Meta по https://proraskritie.com/...
# (через Cloudflare). Очередь и время публикации живут на VPS: скрипт
# /root/reels/publisher.py раз в 5 минут вызывает этот эндпоинт.
# Защита — тот же общий ключ, что и для пробных практик (X-Trial-Key).
# ---------------------------------------------------------------------------
# Музыка из библиотеки Instagram доступна только через вход Facebook (graph.facebook.com),
# поэтому рилс с музыкой идёт по отдельному ключу FB_MUSIC_TOKEN. Нет ключа или музыка не
# встала: рилс с голосом выходит без неё, рилс с audio.required=true не выходит (ошибка "audio").
FB_MUSIC_TOKEN = os.getenv("FB_MUSIC_TOKEN", "").strip()
FB_GRAPH_BASE = "https://graph.facebook.com/v25.0"
FB_IG_USER_ID = os.getenv("FB_IG_USER_ID", "17841477654304893")


def _vol(v, default: int) -> int:
    try:
        return max(1, min(100, int(v)))
    except (TypeError, ValueError):
        return default


async def _reel_container(c, base: str, uid: str, headers: dict, params: dict, wait: int = 900) -> dict:
    """Создаёт контейнер рилса и ждёт обработки. Ничего не публикует."""
    params = dict(params)
    location_used, location_error = params.get("location_id"), None
    r = await c.post(f"{base}/{uid}/media", data=params, headers=headers)
    if r.status_code != 200 and "location_id" in params:
        location_used, location_error = None, r.text[:400]
        logger.warning("Рилс: место не принято, пробую без него: %s", location_error)
        params.pop("location_id")
        r = await c.post(f"{base}/{uid}/media", data=params, headers=headers)
    if r.status_code != 200:
        logger.error("Рилс: контейнер не создан: %s", r.text[:500])
        return {"ok": False, "step": "container", "error": r.text[:800]}
    cid = r.json().get("id")
    deadline = time.time() + wait
    while True:
        await asyncio.sleep(10)
        s = await c.get(f"{base}/{cid}", params={"fields": "status_code,status"}, headers=headers)
        status = s.json() if s.status_code == 200 else {"http": s.status_code, "body": s.text[:300]}
        sc = status.get("status_code")
        if sc == "FINISHED":
            return {"ok": True, "container": cid, "location_id": location_used, "location_error": location_error}
        if sc in ("ERROR", "EXPIRED") or time.time() > deadline:
            logger.error("Рилс: обработка не удалась: %s", status)
            return {"ok": False, "step": "processing", "container": cid, "status": status}


@app.post("/reels/publish")
async def reels_publish(request: Request):
    if not SITE_TRIAL_KEY or request.headers.get("X-Trial-Key") != SITE_TRIAL_KEY:
        return Response(status_code=403)
    d = await request.json()
    params = {
        "media_type": "REELS",
        "video_url": d["video_url"],
        "caption": d.get("caption", ""),
        "share_to_feed": "true" if d.get("share_to_feed", True) else "false",
    }
    if d.get("cover_url"):
        params["cover_url"] = d["cover_url"]
    if d.get("thumb_offset") is not None:
        params["thumb_offset"] = str(int(d["thumb_offset"]))
    if d.get("trial") in ("MANUAL", "SS_PERFORMANCE"):
        params["trial_params"] = json.dumps({"graduation_strategy": d["trial"]})
    # Место (ID страницы Facebook с адресом). Не примут место — рилс всё равно выйдет, просто без него.
    if d.get("location_id"):
        params["location_id"] = str(d["location_id"])
    audio = d.get("audio") or {}
    audio_used, audio_error, box = None, None, None
    base, uid, headers = GRAPH_API_BASE, IG_USER_ID, AUTH_HEADERS
    async with httpx.AsyncClient(timeout=120.0) as c:
        if audio.get("audio_id"):
            if not FB_MUSIC_TOKEN:
                audio_error = "нет ключа FB_MUSIC_TOKEN"
            else:
                fb_headers = {"Authorization": f"Bearer {FB_MUSIC_TOKEN}"}
                conf = {"audio_id": str(audio["audio_id"]), "audio_volume": _vol(audio.get("audio_volume"), 12),
                        "video_volume": _vol(audio.get("video_volume"), 100)}
                try:
                    box = await _reel_container(c, FB_GRAPH_BASE, FB_IG_USER_ID, fb_headers,
                                                {**params, "audio_configuration": json.dumps(conf)}, wait=300)
                except httpx.HTTPError as e:
                    box = {"ok": False, "step": "container", "error": f"сеть: {type(e).__name__}"}
                if box["ok"]:
                    audio_used, base, uid, headers = conf, FB_GRAPH_BASE, FB_IG_USER_ID, fb_headers
                else:
                    audio_error = str(box.get("error") or box.get("status"))[:400]
                    box = None
            if audio_error:
                logger.warning("Рилс: музыка не встала: %s", audio_error)
                if audio.get("required"):
                    return JSONResponse({"ok": False, "step": "audio", "error": audio_error}, status_code=400)
        if box is None:
            box = await _reel_container(c, base, uid, headers, params)
            if not box["ok"]:
                return JSONResponse(box, status_code=400)
        cid = box["container"]
        extra = {"location_id": box["location_id"], "location_error": box["location_error"],
                 "audio": audio_used, "audio_error": audio_error}
        if d.get("dry_run"):
            # Проверка без публикации: контейнер создан и обработан, не публикуем (сам истечёт через 24 ч)
            return {"ok": True, "dry_run": True, "container": cid, **extra}
        p = await c.post(f"{base}/{uid}/media_publish", data={"creation_id": cid}, headers=headers)
        if p.status_code != 200:
            logger.error("Рилс: публикация не удалась: %s", p.text[:500])
            return JSONResponse({"ok": False, "step": "publish", "container": cid, "error": p.text[:800]}, status_code=400)
        mid = p.json().get("id")
        q = await c.get(f"{base}/{mid}", params={"fields": "permalink"}, headers=headers)
        link = q.json().get("permalink") if q.status_code == 200 else None
        logger.info("Рилс опубликован: %s %s (trial=%s, музыка=%s)", mid, link, d.get("trial"), audio_used)
        return {"ok": True, "media_id": mid, "permalink": link, "trial": d.get("trial"), **extra}


@app.get("/reels/audio")
async def reels_audio(request: Request, q: str = "", type: str = "music"):
    """Поиск песен для рилсов (только чтение). Без q — что сейчас популярно."""
    if not SITE_TRIAL_KEY or request.headers.get("X-Trial-Key") != SITE_TRIAL_KEY:
        return Response(status_code=403)
    if not FB_MUSIC_TOKEN:
        return JSONResponse({"ok": False, "error": "нет ключа FB_MUSIC_TOKEN"}, status_code=400)
    params = {"audio_type": "original_sound" if type == "original_sound" else "music", "user_id": FB_IG_USER_ID}
    if q:
        params["search_query"] = q
    async with httpx.AsyncClient(timeout=30.0) as c:
        r = await c.get(f"{FB_GRAPH_BASE}/ig_audio", params=params, headers={"Authorization": f"Bearer {FB_MUSIC_TOKEN}"})
    if r.status_code != 200:
        return JSONResponse({"ok": False, "error": r.text[:600]}, status_code=400)
    keys = ("audio_id", "title", "display_artist", "ig_username", "duration_in_ms", "audio_type", "download_url")
    return {"ok": True, "audio": [{k: x.get(k) for k in keys if x.get(k)} for x in r.json().get("audio", [])]}


@app.get("/admin/status")
async def admin_status(request: Request):
    """Работает ли личка и до какого дня жив ключ музыки. Переписку не показывает."""
    if not SITE_TRIAL_KEY or request.headers.get("X-Trial-Key") != SITE_TRIAL_KEY:
        return Response(status_code=403)
    async with httpx.AsyncClient(timeout=30.0) as c:
        r = await c.get(f"{GRAPH_API_BASE}/me/conversations", params={"platform": "instagram", "limit": 1}, headers=AUTH_HEADERS)
    out = {"direct_ok": r.status_code == 200}
    if r.status_code != 200:
        out["direct_error"] = r.text[:400]
    out["music"] = await music_token_info()
    return out


async def music_token_info() -> dict:
    if not FB_MUSIC_TOKEN:
        return {"set": False}
    try:
        async with httpx.AsyncClient(timeout=20.0) as c:
            r = await c.get(f"{FB_GRAPH_BASE}/debug_token", params={"input_token": FB_MUSIC_TOKEN},
                            headers={"Authorization": f"Bearer {FB_MUSIC_TOKEN}"})
        x = r.json()
        if r.status_code != 200:
            code = (x.get("error") or {}).get("code")
            return {"set": True, "valid": False if code == 190 else None, "error": r.text[:300]}
        x = x.get("data", {})
        exp = [t for t in (x.get("expires_at"), x.get("data_access_expires_at")) if t]
        return {"set": True, "valid": x.get("is_valid"), "days_left": int((min(exp) - time.time()) // 86400) if exp else None,
                "scopes": x.get("scopes")}
    except Exception as e:
        return {"set": True, "valid": None, "error": type(e).__name__}


async def check_music_token():
    """Раз в сутки: предупредить Влада, если ключ музыки умер или кончается в ближайшую неделю."""
    if not FB_MUSIC_TOKEN or is_on_cooldown("music_token_check", cooldown_seconds=86400):
        return
    mark_replied("music_token_check")
    i = await music_token_info()
    left = i.get("days_left")
    if i.get("valid") is False or (left is not None and left <= 7):
        state = "не работает" if i.get("valid") is False else f"закончится через {left} дн."
        await send_telegram_alert(f"Ключ музыки для рилсов {state}. Рилсы с голосом выйдут без музыки. Напишите Claude: «обнови ключ музыки».")


# ---------------------------------------------------------------------------
# Статистика рилсов (только чтение) — для аналитики команды.
# ---------------------------------------------------------------------------
@app.get("/reels/stats")
async def reels_stats(request: Request, limit: int = 30):
    if not SITE_TRIAL_KEY or request.headers.get("X-Trial-Key") != SITE_TRIAL_KEY:
        return Response(status_code=403)
    fields = "id,caption,timestamp,permalink,media_type,media_product_type,like_count,comments_count,thumbnail_url"
    out = []
    async with httpx.AsyncClient(timeout=60.0) as c:
        r = await c.get(f"{GRAPH_API_BASE}/{IG_USER_ID}/media", params={"fields": fields, "limit": min(limit, 100)}, headers=AUTH_HEADERS)
        if r.status_code != 200:
            return JSONResponse({"ok": False, "error": r.text[:800]}, status_code=400)
        for m in r.json().get("data", []):
            item = {k: m.get(k) for k in ("id", "timestamp", "permalink", "media_product_type", "like_count", "comments_count")}
            item["caption"] = (m.get("caption") or "")[:160]
            if m.get("media_product_type") == "REELS":
                q = await c.get(f"{GRAPH_API_BASE}/{m['id']}/insights",
                                params={"metric": "views,reach,saved,shares,total_interactions,ig_reels_avg_watch_time,ig_reels_video_view_total_time"},
                                headers=AUTH_HEADERS)
                if q.status_code == 200:
                    item["insights"] = {x["name"]: (x.get("values") or [{}])[0].get("value") for x in q.json().get("data", [])}
                else:
                    item["insights_error"] = q.text[:200]
            out.append(item)
    return {"ok": True, "media": out}


@app.get("/account/posts")
async def account_posts(request: Request):
    """Подписи своих постов целиком: «Поток» учится по ним стилю. Только чтение."""
    if not SITE_TRIAL_KEY or request.headers.get("X-Trial-Key") != SITE_TRIAL_KEY:
        return Response(status_code=403)
    out, name, after = [], "", None
    async with httpx.AsyncClient(timeout=60.0) as c:
        r = await c.get(f"{GRAPH_API_BASE}/{IG_USER_ID}", params={"fields": "username"}, headers=AUTH_HEADERS)
        if r.status_code == 200:
            name = r.json().get("username") or ""
        for _ in range(5):
            q = {"fields": "caption,timestamp", "limit": 100}
            if after:
                q["after"] = after
            r = await c.get(f"{GRAPH_API_BASE}/{IG_USER_ID}/media", params=q, headers=AUTH_HEADERS)
            if r.status_code != 200:
                if out:
                    break
                return JSONResponse({"ok": False, "error": r.text[:300]}, status_code=400)
            d = r.json()
            out += [{"timestamp": m.get("timestamp"), "caption": m["caption"]} for m in d.get("data", []) if m.get("caption")]
            pg = d.get("paging") or {}
            after = (pg.get("cursors") or {}).get("after") if pg.get("next") else None
            if not after:
                break
    return {"ok": True, "username": name, "posts": out}


@app.get("/account/stats")
async def account_stats(request: Request):
    """Аудитория для раздела «Рост» в «Потоке»: подписчики, кто и откуда, охват по дням.
    Только чтение. Ключ тот же, что у /reels/stats."""
    if not SITE_TRIAL_KEY or request.headers.get("X-Trial-Key") != SITE_TRIAL_KEY:
        return Response(status_code=403)
    out = {"ok": True, "errors": {}}
    async with httpx.AsyncClient(timeout=60.0) as c:
        r = await c.get(f"{GRAPH_API_BASE}/{IG_USER_ID}", params={"fields": "followers_count,media_count,username"}, headers=AUTH_HEADERS)
        if r.status_code == 200:
            out.update({k: r.json().get(k) for k in ("followers_count", "media_count", "username")})
        else:
            out["errors"]["profile"] = r.text[:300]
        demo = {}
        for b in ("age", "gender", "city", "country"):
            q = await c.get(f"{GRAPH_API_BASE}/{IG_USER_ID}/insights",
                            params={"metric": "follower_demographics", "period": "lifetime", "metric_type": "total_value", "breakdown": b},
                            headers=AUTH_HEADERS)
            if q.status_code != 200:
                out["errors"]["demo_" + b] = q.text[:300]
                continue
            rows = {}
            for x in q.json().get("data", []):
                for bd in ((x.get("total_value") or {}).get("breakdowns") or []):
                    for res in bd.get("results") or []:
                        key = ",".join(res.get("dimension_values") or [])
                        rows[key] = res.get("value")
            demo[b] = rows
        out["demographics"] = demo
        q = await c.get(f"{GRAPH_API_BASE}/{IG_USER_ID}/insights", params={"metric": "reach,follower_count", "period": "day", "since": int(time.time()) - 29 * 86400, "until": int(time.time())}, headers=AUTH_HEADERS)
        if q.status_code == 200:
            out["daily"] = {x["name"]: [{"d": (v.get("end_time") or "")[:10], "v": v.get("value")} for v in x.get("values") or []] for x in q.json().get("data", [])}
        else:
            out["errors"]["daily"] = q.text[:300]
    return out


# ---------------------------------------------------------------------------
# Повторная личка по комментариям, на которые Private Reply не дошёл (например,
# был выключен доступ к сообщениям). Instagram принимает такой ответ 7 дней.
# dry_run=true — только показать, что было бы отправлено.
# ---------------------------------------------------------------------------
async def own_reply_exists(user_id: str) -> bool | None:
    """Есть ли в переписке с человеком сообщение от нас за последние 3 дня.
    None — переписку прочитать не удалось."""
    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            r = await client.get(f"{GRAPH_API_BASE}/me/conversations",
                                 params={"platform": "instagram", "user_id": user_id,
                                         "fields": "messages.limit(20){from,created_time}"}, headers=AUTH_HEADERS)
        if r.status_code != 200:
            logger.error("Переписка не прочитана: %s", r.text[:300])
            return None
        since = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 3 * 86400))
        for conv in r.json().get("data", []):
            for m in (conv.get("messages") or {}).get("data", []):
                if (m.get("from") or {}).get("id") != user_id and (m.get("created_time") or "") >= since:
                    return True
        return False
    except Exception as e:
        logger.error("Переписка не прочитана: %s", e)
        return None


@app.post("/admin/resend-comments")
async def resend_comments(request: Request):
    if not SITE_TRIAL_KEY or request.headers.get("X-Trial-Key") != SITE_TRIAL_KEY:
        return Response(status_code=403)
    d = await request.json()
    out, seen = [], set()
    for cid in d.get("ids", [])[:50]:
        item = {"id": cid}
        out.append(item)
        async with httpx.AsyncClient(timeout=15.0) as client:
            r = await client.get(f"{GRAPH_API_BASE}/{cid}", params={"fields": "text,username,from,media,timestamp"}, headers=AUTH_HEADERS)
        if r.status_code != 200:
            item["result"] = "нет комментария: " + r.text[:150]
            continue
        c = r.json()
        frm = c.get("from") or {}
        uid, un, text = frm.get("id"), frm.get("username") or c.get("username"), c.get("text") or ""
        group = match_trigger_group(text)
        item.update(user=un, uid=uid, text=text[:100], group=group, at=c.get("timestamp"))
        if not group or not uid:
            item["result"] = "пропуск: нет слова или человека"
            continue
        if (uid, group) in seen:
            item["result"] = "пропуск: повтор"
            continue
        seen.add((uid, group))
        if await _kv("EXISTS", f"resent:{cid}") == 1:
            item["result"] = "пропуск: уже отправлено повторно"
            continue
        if any([await already_sent_trigger_group(f"{uid}:{g}") for g in SAME_LINK_GROUPS if group in SAME_LINK_GROUPS and g != group]):
            item["result"] = "пропуск: эта ссылка уже приходила по другому слову"
            continue
        own = await own_reply_exists(uid)
        if own is not False:
            item["result"] = "пропуск: ему уже писали" if own else "пропуск: переписка не прочитана"
            continue
        if d.get("dry_run", True):
            item["result"] = "будет отправлено"
            continue
        if group in TRIAL_GROUPS:
            await trial_remember(uid, un, group)
        caption = await get_reel_caption((c.get("media") or {}).get("id")) if has_reel_text(group) else ""
        ok, err = await send_with_retry({"comment_id": cid}, build_dm_message(group, caption))
        if ok:
            await _kv("SET", f"resent:{cid}", int(time.time()))
            await mark_trigger_group_sent(f"{uid}:{group}")
        item["result"] = "отправлено" if ok else "ошибка: " + err
        await asyncio.sleep(2)
    return {"ok": True, "items": out}
