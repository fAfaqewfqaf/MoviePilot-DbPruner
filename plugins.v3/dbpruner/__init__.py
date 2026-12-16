from datetime import datetime, timedelta, timezone
import os
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
import pytz

from app.plugins import _PluginBase
from app.schemas.types import NotificationType
from app.sdk.config import settings
from app.sdk.logging import logger

MAX_HISTORY = 20
CHUNK_SIZE = 5000

_RUN_LOCK = threading.Lock()
_HISTORY_LOCK = threading.Lock()
_FAILSAFE_LOCK = threading.Lock()

# Ordered table prune definitions:
# (category, table_name, display_label, required_columns, where_sql, cutoff_format)
PRUNE_RULES: Tuple[Tuple[str, str, str, Tuple[str, ...], str, str], ...] = (
    (
        "hot",
        "subscribeactivity",
        "訂閱活動紀錄 (subscribeactivity)",
        ("started_at", "status"),
        "started_at < ? AND COALESCE(status, '') != 'running'",
        "iso_utc",
    ),
    (
        "hot",
        "outboxmessage",
        "外寄通知佇列 (outboxmessage)",
        ("created_at", "status"),
        "created_at < ? AND status IN ('completed', 'failed', 'dead', 'cancelled', 'expired')",
        "iso_utc",
    ),
    (
        "general",
        "message",
        "系統訊息紀錄 (message)",
        ("reg_time",),
        "reg_time < ?",
        "local_dt",
    ),
    (
        "general",
        "agentchat",
        "AI 對話紀錄 (agentchat)",
        ("updated_at",),
        "updated_at < ?",
        "local_dt",
    ),
    (
        "general",
        "subscriptionsearchbatch",
        "訂閱搜尋批次 (subscriptionsearchbatch)",
        ("created_at", "state"),
        "created_at < ? AND state IN ('completed', 'failed', 'cancelled', 'expired')",
        "iso_utc",
    ),
    (
        "general",
        "subscriptionsearchtask",
        "訂閱搜尋任務 (subscriptionsearchtask)",
        ("created_at", "state"),
        "created_at < ? AND state IN ('completed', 'failed', 'cancelled', 'expired')",
        "iso_utc",
    ),
    (
        "general",
        "transfersettlementreceipt",
        "整理結算收據 (transfersettlementreceipt)",
        ("created_at",),
        "created_at < ?",
        "iso_utc",
    ),
    (
        "general",
        "transferexecutionstep",
        "整理執行步驟 (transferexecutionstep)",
        ("updated_at", "state"),
        "updated_at < ? AND state IN ('succeeded', 'completed', 'failed', 'cancelled', 'skipped')",
        "local_dt",
    ),
    (
        "transfer_history",
        "transferhistory",
        "歷史整理紀錄 (transferhistory)",
        ("date",),
        "date < ?",
        "local_dt",
    ),
    (
        "site_userdata",
        "siteuserdata",
        "站點歷史統計 (siteuserdata)",
        ("updated_day",),
        "updated_day < ?",
        "local_day",
    ),
)


def _clamp_int(val: Any, default: int, low: int, high: int) -> int:
    try:
        if val is None or str(val).strip() == "":
            return default
        parsed = int(float(str(val).strip()))
    except (TypeError, ValueError):
        return default
    return max(low, min(high, parsed))


def _resolve_db_path() -> str:
    cfg_dir = str(getattr(settings, "CONFIG_PATH", "/config") or "/config")
    candidate = os.path.join(cfg_dir, "user.db")
    if os.path.exists(candidate):
        return candidate
    return "/config/user.db"


def _db_total_mb(db_path: str) -> float:
    total_bytes = 0
    for suffix in ("", "-wal", "-shm"):
        p = db_path + suffix
        if os.path.exists(p):
            try:
                total_bytes += os.path.getsize(p)
            except OSError:
                pass
    return round(total_bytes / (1024.0 * 1024.0), 1)


def _format_cutoff(days: int, fmt: str) -> str:
    if fmt == "iso_utc":
        dt = datetime.now(tz=timezone.utc) - timedelta(days=days)
        return dt.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    tz = pytz.timezone(settings.TZ)
    dt_local = datetime.now(tz=tz) - timedelta(days=days)
    if fmt == "local_day":
        return dt_local.strftime("%Y-%m-%d")
    return dt_local.strftime("%Y-%m-%d %H:%M:%S")


def _read_db_overview(db_path: str) -> Tuple[float, float, float, List[Tuple[str, int]]]:
    main_mb = round(os.path.getsize(db_path) / (1024.0 * 1024.0), 1) if os.path.exists(db_path) else 0.0
    wal_mb = round(os.path.getsize(db_path + "-wal") / (1024.0 * 1024.0), 1) if os.path.exists(db_path + "-wal") else 0.0
    free_mb = 0.0
    top_tables: List[Tuple[str, int]] = []
    if not os.path.exists(db_path):
        return main_mb, wal_mb, free_mb, top_tables
    conn: Optional[sqlite3.Connection] = None
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
        cur = conn.cursor()
        ps = cur.execute("PRAGMA page_size").fetchone()[0]
        fc = cur.execute("PRAGMA freelist_count").fetchone()[0]
        free_mb = round((ps * fc) / (1024.0 * 1024.0), 1)
        tables = [
            r[0]
            for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        ]
        counts: List[Tuple[int, str]] = []
        for t in tables:
            try:
                cnt = cur.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
                if cnt > 0:
                    counts.append((int(cnt), t))
            except Exception:
                pass
        counts.sort(reverse=True)
        top_tables = [(t, c) for c, t in counts[:5]]
    except Exception:
        pass
    finally:
        if conn is not None:
            conn.close()
    return main_mb, wal_mb, free_mb, top_tables


class DbPruner(_PluginBase):
    # 插件名稱
    plugin_name = "資料庫瘦身清理"
    # 插件描述
    plugin_desc = "定時與手動安全清理 MoviePilot SQLite 肥大日誌表（subscribeactivity／outboxmessage 等），並執行 WAL 檢查點、VACUUM 壓縮與 ANALYZE 最佳化。"
    # 插件圖標
    plugin_icon = "https://raw.githubusercontent.com/fAfaqewfqaf/MoviePilot-DbPruner/main/icons/dbpruner.png"
    # 插件版本
    plugin_version = "1.0.2"
    # 插件作者
    plugin_author = "fAfaqewfqaf"
    # 作者主頁
    author_url = "https://github.com/fAfaqewfqaf/MoviePilot-DbPruner"
    # 插件配置項 ID 前綴
    plugin_config_prefix = "dbpruner_"
    # 加載順序
    plugin_order = 25
    # 可使用的用戶級別
    auth_level = 1

    _enabled: bool = False
    _onlyonce: bool = False
    _dry_run: bool = False
    _cron: str = "30 4 * * 0"
    _prune_hot_logs: bool = True
    _hot_log_days: int = 7
    _prune_general_logs: bool = True
    _general_log_days: int = 30
    _prune_transfer_history: bool = False
    _prune_site_userdata: bool = False
    _history_days: int = 180
    _enable_vacuum: bool = True

    _scheduler: Optional[BackgroundScheduler] = None
    _stop_event: Optional[threading.Event] = None
    _failsafe_tripped: bool = False

    def _trigger_failsafe(self, reason: str) -> None:
        with _FAILSAFE_LOCK:
            if self._failsafe_tripped:
                return
            self._failsafe_tripped = True

        logger.error(f"[資料庫瘦身清理] {reason}，啟動 Fail-Safe 自動關閉插件。")
        self.stop_service()
        self._enabled = False
        self._onlyonce = False
        try:
            self.update_config(self._current_config())
        except Exception as err:
            logger.error(f"[資料庫瘦身清理] Fail-Safe 持久化開關狀態失敗：{err}")

        now_str = datetime.now(tz=pytz.timezone(settings.TZ)).strftime("%Y-%m-%d %H:%M:%S")
        self.save_data("last_error", f"{now_str}｜{reason}")
        try:
            self.post_message(
                mtype=NotificationType.Plugin,
                title=f"⚠️ {self.plugin_name} 已觸發 Fail-Safe 自動停用",
                text=(
                    f"原因：{reason}\n時間：{now_str}\n\n"
                    "已自動關閉插件並停止排程，以保護 MoviePilot 資料庫與本體正常運作。"
                    "請檢查資料庫或版本相容性後再手動重新啟用。"
                ),
            )
        except Exception as err:
            logger.warning(f"[資料庫瘦身清理] Fail-Safe 通知推播失敗：{err}")

    def init_plugin(self, config: Optional[dict] = None) -> None:
        self.stop_service()
        stop_event = threading.Event()
        self._stop_event = stop_event

        if config is not None:
            self._enabled = bool(config.get("enabled", False))
            self._onlyonce = bool(config.get("onlyonce", False))
            self._dry_run = bool(config.get("dry_run", False))
            self._cron = str(config.get("cron") or "30 4 * * 0").strip() or "30 4 * * 0"
            self._prune_hot_logs = bool(config.get("prune_hot_logs", True))
            self._hot_log_days = _clamp_int(config.get("hot_log_days"), 7, 1, 365)
            self._prune_general_logs = bool(config.get("prune_general_logs", True))
            self._general_log_days = _clamp_int(config.get("general_log_days"), 30, 1, 365)
            self._prune_transfer_history = bool(config.get("prune_transfer_history", False))
            self._prune_site_userdata = bool(config.get("prune_site_userdata", False))
            self._history_days = _clamp_int(config.get("history_days"), 180, 7, 3650)
            self._enable_vacuum = bool(config.get("enable_vacuum", True))

        if self._enabled:
            self._failsafe_tripped = False
            db_path = _resolve_db_path()
            if not os.path.exists(db_path):
                self._trigger_failsafe(f"找不到資料庫檔案：{db_path}")
                return
            probe_conn: Optional[sqlite3.Connection] = None
            try:
                probe_conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
                probe_conn.execute("SELECT name FROM sqlite_master LIMIT 1").fetchone()
            except (sqlite3.DatabaseError, sqlite3.OperationalError, OSError) as err:
                msg = str(err).lower()
                if "locked" not in msg and "busy" not in msg:
                    self._trigger_failsafe(f"資料庫啟動檢查失敗：{err}")
                    return
            finally:
                if probe_conn is not None:
                    probe_conn.close()
            self.save_data("last_error", "")

        if self._onlyonce:
            self._onlyonce = False
            self.update_config(self._current_config())
            if self._enabled:
                tz = pytz.timezone(settings.TZ)
                self._scheduler = BackgroundScheduler(timezone=tz)
                run_at = datetime.now(tz=tz) + timedelta(seconds=2)
                self._scheduler.add_job(
                    func=self._run_prune,
                    args=["手動立即執行", stop_event],
                    trigger="date",
                    run_date=run_at,
                    name="資料庫瘦身清理（手動立即執行）",
                )
                self._scheduler.start()
                logger.info(
                    f"[資料庫瘦身清理] 已排程於 2 秒後執行（{'試跑預覽' if self._dry_run else '實際清理'}）。"
                )
            else:
                logger.info("[資料庫瘦身清理] 插件目前未啟用，已重設「立即執行一次」並略過清理。")

    def _current_config(self) -> Dict[str, Any]:
        return {
            "enabled": self._enabled,
            "onlyonce": self._onlyonce,
            "dry_run": self._dry_run,
            "cron": self._cron,
            "prune_hot_logs": self._prune_hot_logs,
            "hot_log_days": self._hot_log_days,
            "prune_general_logs": self._prune_general_logs,
            "general_log_days": self._general_log_days,
            "prune_transfer_history": self._prune_transfer_history,
            "prune_site_userdata": self._prune_site_userdata,
            "history_days": self._history_days,
            "enable_vacuum": self._enable_vacuum,
        }

    def _category_days(self, category: str) -> Optional[int]:
        if category == "hot":
            return self._hot_log_days if self._prune_hot_logs else None
        if category == "general":
            return self._general_log_days if self._prune_general_logs else None
        if category == "transfer_history":
            return self._history_days if self._prune_transfer_history else None
        if category == "site_userdata":
            return self._history_days if self._prune_site_userdata else None
        return None

    @staticmethod
    def _stopped(stop_event: Optional[threading.Event]) -> bool:
        return stop_event is not None and stop_event.is_set()

    def _run_prune_cron(self) -> None:
        self._run_prune("定時排程", self._stop_event)

    def _run_prune(
        self,
        trigger_label: str = "定時排程",
        stop_event: Optional[threading.Event] = None,
    ) -> None:
        if not _RUN_LOCK.acquire(blocking=False):
            logger.info(f"[資料庫瘦身清理] 已有清理任務正在執行，略過本次觸發（{trigger_label}）。")
            return

        started = time.monotonic()
        db_path = _resolve_db_path()
        if not os.path.exists(db_path):
            logger.warning(f"[資料庫瘦身清理] 找不到資料庫檔案：{db_path}")
            _RUN_LOCK.release()
            return

        dry_run = self._dry_run
        mode_label = "試跑預覽 (Dry-Run)" if dry_run else "實際清理"
        before_mb = _db_total_mb(db_path)
        total_matched = 0
        total_deleted = 0
        table_details: List[str] = []
        vacuum_ran = False

        conn: Optional[sqlite3.Connection] = None
        compact_conn: Optional[sqlite3.Connection] = None
        try:
            logger.info(f"[資料庫瘦身清理] 開始執行（觸發：{trigger_label}，模式：{mode_label}，清理前體積：{before_mb} MB）...")

            conn = sqlite3.connect(db_path, timeout=60.0)
            try:
                conn.execute("PRAGMA busy_timeout = 60000")
                existing_tables = {
                    r[0]
                    for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                }

                for category, table, _, req_cols, where_sql, fmt in PRUNE_RULES:
                    if self._stopped(stop_event):
                        break
                    days = self._category_days(category)
                    if days is None or table not in existing_tables:
                        continue

                    cols = {r[1] for r in conn.execute(f'PRAGMA table_info("{table}")').fetchall()}
                    if not all(c in cols for c in req_cols):
                        logger.warning(f"[資料庫瘦身清理] 資料表 {table} 缺少預期欄位 {req_cols}，略過。")
                        continue

                    cutoff = _format_cutoff(days, fmt)
                    cnt = int(conn.execute(f'SELECT COUNT(*) FROM "{table}" WHERE {where_sql}', (cutoff,)).fetchone()[0])
                    if cnt <= 0:
                        continue

                    total_matched += cnt
                    if dry_run:
                        table_details.append(f"{table}: {cnt}")
                        continue

                    deleted_for_table = 0
                    while not self._stopped(stop_event):
                        cur = conn.execute(
                            f'DELETE FROM "{table}" WHERE rowid IN ('
                            f'SELECT rowid FROM "{table}" WHERE {where_sql} LIMIT ?'
                            f")",
                            (cutoff, CHUNK_SIZE),
                        )
                        affected = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
                        conn.commit()
                        deleted_for_table += affected
                        if affected < CHUNK_SIZE:
                            break
                        time.sleep(0.02)

                    total_deleted += deleted_for_table
                    if deleted_for_table > 0:
                        table_details.append(f"{table}: {deleted_for_table}")
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = None

            if not dry_run and not self._stopped(stop_event):
                compact_conn = sqlite3.connect(db_path, timeout=60.0, isolation_level=None)
                try:
                    compact_conn.execute("PRAGMA busy_timeout = 60000")
                    compact_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    freelist = int(compact_conn.execute("PRAGMA freelist_count").fetchone()[0])
                    if self._enable_vacuum and (total_deleted > 0 or freelist > 0):
                        compact_conn.execute("VACUUM")
                        compact_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                        compact_conn.execute("ANALYZE")
                        vacuum_ran = True
                    elif total_deleted > 0:
                        compact_conn.execute("ANALYZE")
                finally:
                    if compact_conn is not None:
                        try:
                            compact_conn.close()
                        except Exception:
                            pass
                        compact_conn = None

            after_mb = _db_total_mb(db_path)
            elapsed = round(time.monotonic() - started, 1)
            row_count = total_matched if dry_run else total_deleted
            summary = ", ".join(table_details) if table_details else "無需清理舊資料"

            self._record_history(
                trigger=trigger_label,
                mode=mode_label,
                rows=row_count,
                size_change=f"{before_mb} -> {after_mb} MB",
                summary=summary,
                elapsed_s=elapsed,
            )
            logger.info(
                f"[資料庫瘦身清理] 完成（{trigger_label}｜{mode_label}）："
                f"{'預估可刪' if dry_run else '已刪除'} {row_count} 筆（{summary}），"
                f"體積 {before_mb} MB -> {after_mb} MB"
                f"{'（已執行 VACUUM）' if vacuum_ran else ''}，耗時 {elapsed} 秒。"
            )
        except (sqlite3.DatabaseError, sqlite3.OperationalError, AttributeError, TypeError) as e:
            if conn is not None:
                try:
                    if conn.in_transaction:
                        conn.rollback()
                except Exception:
                    pass
                try:
                    conn.close()
                except Exception:
                    pass
            msg = str(e).lower()
            if "locked" in msg or "busy" in msg:
                logger.warning(f"[資料庫瘦身清理] 資料庫暫時忙碌或鎖定，略過本次清理：{e}")
            else:
                self._trigger_failsafe(f"資料庫執行異常：{e}")
        except Exception as e:
            logger.error(f"[資料庫瘦身清理] 執行失敗：{e}")
        finally:
            _RUN_LOCK.release()

    def _record_history(
        self,
        trigger: str,
        mode: str,
        rows: int,
        size_change: str,
        summary: str,
        elapsed_s: float,
    ) -> None:
        with _HISTORY_LOCK:
            history = self.get_data("history") or []
            if not isinstance(history, list):
                history = []
            now_str = datetime.now(tz=pytz.timezone(settings.TZ)).strftime("%Y-%m-%d %H:%M:%S")
            history.insert(
                0,
                {
                    "trigger": trigger,
                    "mode": mode,
                    "rows": rows,
                    "size_change": size_change,
                    "summary": summary,
                    "elapsed": f"{elapsed_s}s",
                    "time": now_str,
                },
            )
            self.save_data("history", history[:MAX_HISTORY])

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        if not self._enabled or not self._cron:
            return []
        try:
            trigger = CronTrigger.from_crontab(self._cron)
        except Exception as e:
            logger.warning(f"[資料庫瘦身清理] Cron 表達式「{self._cron}」無效（{e}），改用預設 30 4 * * 0。")
            trigger = CronTrigger.from_crontab("30 4 * * 0")
        return [
            {
                "id": "DbPruner",
                "name": "資料庫定時瘦身清理",
                "trigger": trigger,
                "func": self._run_prune_cron,
                "kwargs": {},
            }
        ]

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "enabled", "label": "啟用插件"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "onlyonce", "label": "立即執行一次"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "dry_run", "label": "試跑預覽 (Dry-Run，不實際刪除)"},
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "cron",
                                            "label": "定時排程（Cron，建議週日 04:30）",
                                            "placeholder": "30 4 * * 0",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "enable_vacuum",
                                            "label": "清理後執行 WAL 檢查點 + VACUUM 壓縮",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "prune_hot_logs",
                                            "label": "清理高成長日誌表 (subscribeactivity／outboxmessage)",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "hot_log_days",
                                            "label": "高成長日誌保留天數（1–365）",
                                            "type": "number",
                                            "placeholder": "7",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "prune_general_logs",
                                            "label": "清理一般日誌／稽核表 (訊息／搜尋批次／對話／執行步驟)",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "general_log_days",
                                            "label": "一般日誌保留天數（1–365）",
                                            "type": "number",
                                            "placeholder": "30",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "prune_transfer_history",
                                            "label": "清理舊整理歷史 (transferhistory)",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "prune_site_userdata",
                                            "label": "清理舊站點統計 (siteuserdata)",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "history_days",
                                            "label": "可選歷史表保留天數（7–3650）",
                                            "type": "number",
                                            "placeholder": "180",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": "預設僅清理肥大的訂閱活動／外寄佇列／搜尋與訊息日誌，絕不更動訂閱規則、系統設定、站點帳號與下載記錄；執行 VACUUM 時資料庫會短暫鎖定數秒，建議排程設於凌晨備份後。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "onlyonce": False,
            "dry_run": False,
            "cron": "30 4 * * 0",
            "prune_hot_logs": True,
            "hot_log_days": 7,
            "prune_general_logs": True,
            "general_log_days": 30,
            "prune_transfer_history": False,
            "prune_site_userdata": False,
            "history_days": 180,
            "enable_vacuum": True,
        }

    def get_page(self) -> List[dict]:
        db_path = _resolve_db_path()
        main_mb, wal_mb, free_mb, top_tables = _read_db_overview(db_path)
        top_str = " ｜ ".join(f"{name}: {cnt:,}" for name, cnt in top_tables) if top_tables else "無資料"
        last_error = str(self.get_data("last_error") or "")

        history = self.get_data("history") or []
        if not isinstance(history, list):
            history = []

        if not self._enabled:
            status_text = f"插件目前未啟用 ｜ user.db：{main_mb} MB（WAL {wal_mb} MB，閒置頁 {free_mb} MB）"
            alert_type = "warning"
        else:
            status_text = (
                f"user.db：{main_mb} MB（WAL {wal_mb} MB，閒置頁 {free_mb} MB）｜"
                f"高成長日誌保留 {self._hot_log_days} 天｜一般日誌保留 {self._general_log_days} 天｜"
                f"排程：{self._cron}"
            )
            alert_type = "success"

        rows = [
            {
                "component": "tr",
                "props": {"class": "text-sm"},
                "content": [
                    {"component": "td", "text": str(item.get("trigger", ""))},
                    {"component": "td", "text": str(item.get("mode", ""))},
                    {"component": "td", "text": str(item.get("rows", 0))},
                    {"component": "td", "text": str(item.get("size_change", ""))},
                    {"component": "td", "text": str(item.get("summary", ""))},
                    {"component": "td", "text": str(item.get("elapsed", ""))},
                    {"component": "td", "text": str(item.get("time", ""))},
                ],
            }
            for item in history
        ]

        content: List[dict] = []
        if last_error:
            content.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": "error",
                        "variant": "tonal",
                        "class": "mb-2",
                        "text": f"Fail-Safe 已觸發並自動關閉插件：{last_error}",
                    },
                }
            )
        content.extend(
            [
                {"component": "VAlert", "props": {"type": alert_type, "variant": "tonal", "text": status_text}},
                {
                    "component": "VAlert",
                    "props": {
                        "type": "info",
                        "variant": "text",
                        "class": "mt-2",
                        "text": f"目前筆數前 5 大資料表：{top_str}",
                    },
                },
            ]
        )
        if rows:
            content.append(
                {
                    "component": "VTable",
                    "props": {"hover": True, "class": "mt-3"},
                    "content": [
                        {
                            "component": "thead",
                            "content": [
                                {
                                    "component": "tr",
                                    "content": [
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "觸發方式"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "執行模式"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "清理／預覽筆數"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "體積變化"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "各表明細"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "耗時"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "完成時間"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": rows},
                    ],
                }
            )
        else:
            content.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": "info",
                        "variant": "text",
                        "class": "mt-2",
                        "text": "尚無資料庫清理執行紀錄。",
                    },
                }
            )
        return content

    def stop_service(self) -> None:
        try:
            if self._stop_event:
                self._stop_event.set()
            if self._scheduler:
                self._scheduler.remove_all_jobs()
                if self._scheduler.running:
                    self._scheduler.shutdown(wait=False)
                self._scheduler = None
        except Exception as e:
            logger.error(f"[資料庫瘦身清理] 停止服務失敗：{e}")
