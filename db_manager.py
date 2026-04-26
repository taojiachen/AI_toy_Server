import aiomysql
from typing import Dict, Any, Optional, List


class AsyncMySQLManager:
    """异步MySQL数据库管理器，提供连接池和完整的玩具数据操作"""

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.pool = None

    async def ensure_database(self):
        """连接MySQL服务器，自动创建数据库（如果不存在）"""
        # 先用不指定数据库的方式连接
        conn = await aiomysql.connect(
            host=self.config["host"],
            port=self.config["port"],
            user=self.config["user"],
            password=self.config["password"],
            charset=self.config["charset"],
            autocommit=True
        )
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"CREATE DATABASE IF NOT EXISTS `{self.config['db']}` "
                    f"CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
                )
            print(f"✅ 数据库 `{self.config['db']}` 已确保存在")
        finally:
            conn.close()

    async def create_pool(self):
        """创建数据库连接池"""
        self.pool = await aiomysql.create_pool(
            host=self.config["host"],
            port=self.config["port"],
            user=self.config["user"],
            password=self.config["password"],
            db=self.config["db"],
            minsize=self.config["minsize"],
            maxsize=self.config["maxsize"],
            charset=self.config["charset"],
            autocommit=True
        )
        print("✅ MySQL 连接池已创建")

    async def close_pool(self):
        """关闭连接池"""
        if self.pool:
            self.pool.close()
            await self.pool.wait_closed()
            print("🔴 MySQL 连接池已关闭")

    async def execute(self, sql: str, args: tuple = None) -> int:
        """执行增删改语句，返回影响行数"""
        async with self.pool.acquire() as conn:
            async with conn.cursor() as cur:
                affected = await cur.execute(sql, args)
                return affected

    async def fetchone(self, sql: str, args: tuple = None) -> Optional[Dict[str, Any]]:
        """查询单条记录，返回字典或None"""
        async with self.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(sql, args)
                return await cur.fetchone()

    async def fetchall(self, sql: str, args: tuple = None) -> List[Dict[str, Any]]:
        """查询多条记录，返回字典列表"""
        async with self.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(sql, args)
                return await cur.fetchall()

    # ==================== 建表 ====================
    async def init_tables(self):
        """创建所有需要的表（如果不存在）"""
        # 注意：多语句执行时，需拆分执行，aiomysql 的 execute 不支持一次多条
        statements = [
            """CREATE TABLE IF NOT EXISTS devices (
                id INT AUTO_INCREMENT PRIMARY KEY,
                mac_address VARCHAR(17) NOT NULL UNIQUE COMMENT 'MAC地址',
                name VARCHAR(100) COMMENT '设备名称',
                preset_photo_url VARCHAR(500) COMMENT '预设儿童照片URL',
                ai_generated_photo_url VARCHAR(500) COMMENT 'AI绘画图片URL',
                persona_description TEXT COMMENT 'AI总结的儿童人物画像',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;""",

            """CREATE TABLE IF NOT EXISTS device_status (
                id INT AUTO_INCREMENT PRIMARY KEY,
                device_id INT NOT NULL,
                health TINYINT UNSIGNED DEFAULT 100 COMMENT '健康度 0-100',
                satiety TINYINT UNSIGNED DEFAULT 100 COMMENT '饱食度 0-100',
                cleanliness TINYINT UNSIGNED DEFAULT 100 COMMENT '清洁度 0-100',
                recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (device_id) REFERENCES devices(id) ON DELETE CASCADE,
                INDEX idx_device_time (device_id, recorded_at)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;""",

            """CREATE TABLE IF NOT EXISTS conversations (
                id INT AUTO_INCREMENT PRIMARY KEY,
                device_id INT NOT NULL,
                started_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                ended_at TIMESTAMP NULL,
                summary_context TEXT COMMENT 'AI精简的对话上下文',
                FOREIGN KEY (device_id) REFERENCES devices(id) ON DELETE CASCADE,
                INDEX idx_device_start (device_id, started_at)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;""",

            """CREATE TABLE IF NOT EXISTS messages (
                id INT AUTO_INCREMENT PRIMARY KEY,
                conversation_id INT NOT NULL,
                role ENUM('user','AI','system') NOT NULL,
                content TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (conversation_id) REFERENCES conversations(id) ON DELETE CASCADE,
                INDEX idx_conv_time (conversation_id, created_at)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;"""
        ]
        for stmt in statements:
            await self.execute(stmt)
        print("✅ 数据库表初始化完成（devices, device_status, conversations, messages）")

        try:
            await self.execute(
                "ALTER TABLE devices ADD COLUMN last_analysis_count INT DEFAULT 0 COMMENT '上次触发分析时的总消息数'"
            )
            print("✅ 添加字段 last_analysis_count 成功")
        except Exception:
            # 字段已存在时会报错，忽略即可
            pass

    # ==================== 设备操作 ====================
    async def upsert_device(self, mac: str, name: str = None,
                            preset_photo_url: str = None,
                            ai_generated_photo_url: str = None,
                            persona_description: str = None):
        """
        插入或更新设备信息（以MAC地址为唯一键）
        更新时只更新传入的非 None 字段，避免意外覆盖已有数据
        """
        # 先查询设备是否存在
        device = await self.get_device_by_mac(mac)
        if device:
            # 更新操作：只更新传入的非 None 字段
            updates = []
            values = []
            if name is not None:
                updates.append("name = %s")
                values.append(name)
            if preset_photo_url is not None:
                updates.append("preset_photo_url = %s")
                values.append(preset_photo_url)
            if ai_generated_photo_url is not None:
                updates.append("ai_generated_photo_url = %s")
                values.append(ai_generated_photo_url)
            if persona_description is not None:
                updates.append("persona_description = %s")
                values.append(persona_description)
            if updates:
                sql = f"UPDATE devices SET {', '.join(updates)} WHERE mac_address = %s"
                values.append(mac)
                await self.execute(sql, tuple(values))
            # 如果 updates 为空，说明没有要更新的字段，直接跳过
        else:
            # 插入操作：需提供完整字段（缺失字段使用空字符串）
            sql = """
                INSERT INTO devices (mac_address, name, preset_photo_url, ai_generated_photo_url, persona_description)
                VALUES (%s, %s, %s, %s, %s)
            """
            await self.execute(sql, (mac, name or '', preset_photo_url or '',
                                    ai_generated_photo_url or '', persona_description or ''))
        

    async def get_device_by_mac(self, mac: str) -> Optional[Dict[str, Any]]:
        """根据MAC查询完整设备信息"""
        return await self.fetchone("SELECT * FROM devices WHERE mac_address = %s", (mac,))

    async def get_all_devices(self) -> List[Dict[str, Any]]:
        """获取所有设备列表"""
        return await self.fetchall("SELECT * FROM devices ORDER BY updated_at DESC")

    async def update_preset_photo(self, mac: str, photo_url: str):
        """单独更新预设照片（用户上传）"""
        await self.execute(
            "UPDATE devices SET preset_photo_url = %s WHERE mac_address = %s",
            (photo_url, mac)
        )

    async def update_ai_photo(self, mac: str, photo_url: str):
        """更新AI生成的图片"""
        await self.execute(
            "UPDATE devices SET ai_generated_photo_url = %s WHERE mac_address = %s",
            (photo_url, mac)
        )

    async def update_persona(self, mac: str, persona_text: str):
        """更新AI总结的儿童人物画像"""
        await self.execute(
            "UPDATE devices SET persona_description = %s WHERE mac_address = %s",
            (persona_text, mac)
        )

    # ==================== 状态操作 ====================
    async def record_status(self, mac: str, health: int, satiety: int, cleanliness: int):
        """记录一条新的状态数据"""
        device = await self.get_device_by_mac(mac)
        if not device:
            raise ValueError(f"设备 {mac} 不存在，请先创建设备")
        await self.execute(
            "INSERT INTO device_status (device_id, health, satiety, cleanliness) VALUES (%s, %s, %s, %s)",
            (device["id"], health, satiety, cleanliness)
        )

    async def get_latest_status(self, mac: str) -> Optional[Dict[str, Any]]:
        """获取设备最新状态"""
        sql = """
            SELECT ds.* FROM device_status ds
            JOIN devices d ON ds.device_id = d.id
            WHERE d.mac_address = %s
            ORDER BY ds.recorded_at DESC LIMIT 1
        """
        return await self.fetchone(sql, (mac,))

    async def get_status_history(self, mac: str, limit: int = 20) -> List[Dict[str, Any]]:
        """获取设备状态历史记录（最近N条）"""
        sql = """
            SELECT ds.health, ds.satiety, ds.cleanliness, ds.recorded_at
            FROM device_status ds
            JOIN devices d ON ds.device_id = d.id
            WHERE d.mac_address = %s
            ORDER BY ds.recorded_at DESC LIMIT %s
        """
        return await self.fetchall(sql, (mac, limit))

    # ==================== 对话操作 ====================
    async def create_conversation(self, mac: str) -> int:
        """为指定设备创建新会话，返回会话ID"""
        device = await self.get_device_by_mac(mac)
        if not device:
            raise ValueError(f"设备 {mac} 不存在")
        async with self.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    "INSERT INTO conversations (device_id) VALUES (%s)",
                    (device["id"],)
                )
                await conn.commit()
                return cur.lastrowid

    async def end_conversation(self, conversation_id: int):
        """标记会话结束"""
        await self.execute(
            "UPDATE conversations SET ended_at = NOW() WHERE id = %s",
            (conversation_id,)
        )

    async def add_message(self, conversation_id: int, role: str, content: str):
        """向会话添加一条消息"""
        if role not in ('user', 'AI', 'system'):
            raise ValueError("角色必须为 user / AI / system")
        await self.execute(
            "INSERT INTO messages (conversation_id, role, content) VALUES (%s, %s, %s)",
            (conversation_id, role, content)
        )

    async def get_conversation_messages(self, conversation_id: int, limit: int = 100) -> List[Dict[str, Any]]:
        """获取指定会话的消息列表（按时间正序）"""
        return await self.fetchall(
            "SELECT role, content, created_at FROM messages WHERE conversation_id = %s ORDER BY created_at ASC LIMIT %s",
            (conversation_id, limit)
        )

    async def update_conversation_summary(self, conversation_id: int, summary: str):
        """更新会话的精简上下文总结"""
        await self.execute(
            "UPDATE conversations SET summary_context = %s WHERE id = %s",
            (summary, conversation_id)
        )

    async def get_device_latest_conversation(self, mac: str) -> Optional[Dict[str, Any]]:
        """获取设备最近一次会话（若未结束）"""
        sql = """
            SELECT c.* FROM conversations c
            JOIN devices d ON c.device_id = d.id
            WHERE d.mac_address = %s
            ORDER BY c.started_at DESC LIMIT 1
        """
        return await self.fetchone(sql, (mac,))

    async def get_recent_messages_by_device(self, mac: str, limit: int = 100) -> List[Dict[str, Any]]:
        """获取指定设备最近 limit 条对话消息（跨会话，按时间倒序，但返回正序）"""
        sql = """
            SELECT m.role, m.content, m.created_at
            FROM messages m
            JOIN conversations c ON m.conversation_id = c.id
            JOIN devices d ON c.device_id = d.id
            WHERE d.mac_address = %s
            ORDER BY m.created_at DESC
            LIMIT %s
        """
        rows = await self.fetchall(sql, (mac, limit))
        # 倒过来变成正序
        rows.reverse()
        return rows

    async def get_task_statistics(self, mac: str, days: int = 30) -> Dict[str, Any]:
        """从 device_status 中提取简单的任务统计，用于模拟任务完成数据"""
        # 最近 days 天的平均健康、饱食、清洁度
        sql_avg = """
            SELECT 
                AVG(health) as avg_health,
                AVG(satiety) as avg_satiety,
                AVG(cleanliness) as avg_cleanliness,
                COUNT(*) as record_count
            FROM device_status ds
            JOIN devices d ON ds.device_id = d.id
            WHERE d.mac_address = %s
            AND ds.recorded_at >= DATE_SUB(NOW(), INTERVAL %s DAY)
        """
        avg_data = await self.fetchone(sql_avg, (mac, days))

        # 按时完成的模拟：假设健康度 > 80 表示按时喂养，饱食度 > 80 表示按时喂食...
        sql_on_time = """
            SELECT 
                SUM(CASE WHEN health > 80 THEN 1 ELSE 0 END) / COUNT(*) AS health_on_time,
                SUM(CASE WHEN satiety > 80 THEN 1 ELSE 0 END) / COUNT(*) AS satiety_on_time,
                SUM(CASE WHEN cleanliness > 80 THEN 1 ELSE 0 END) / COUNT(*) AS cleanliness_on_time
            FROM device_status ds
            JOIN devices d ON ds.device_id = d.id
            WHERE d.mac_address = %s
            AND ds.recorded_at >= DATE_SUB(NOW(), INTERVAL %s DAY)
        """
        on_time_data = await self.fetchone(sql_on_time, (mac, days))

        return {
            "avg_health": avg_data["avg_health"] if avg_data else 0,
            "avg_satiety": avg_data["avg_satiety"] if avg_data else 0,
            "avg_cleanliness": avg_data["avg_cleanliness"] if avg_data else 0,
            "record_count": avg_data["record_count"] if avg_data else 0,
            "health_on_time": on_time_data["health_on_time"] if on_time_data else 0,
            "satiety_on_time": on_time_data["satiety_on_time"] if on_time_data else 0,
            "cleanliness_on_time": on_time_data["cleanliness_on_time"] if on_time_data else 0,
        }
    
    async def get_total_message_count(self, mac: str) -> int:
        """获取指定设备的总消息数"""
        sql = """
            SELECT COUNT(*) as cnt FROM messages m
            JOIN conversations c ON m.conversation_id = c.id
            JOIN devices d ON c.device_id = d.id
            WHERE d.mac_address = %s
        """
        result = await self.fetchone(sql, (mac,))
        return result['cnt'] if result else 0

    async def get_last_analysis_count(self, mac: str) -> int:
        """获取上次分析时的消息总数"""
        device = await self.get_device_by_mac(mac)
        return device['last_analysis_count'] if device else 0

    async def set_last_analysis_count(self, mac: str, count: int):
        """更新上次分析时的消息总数"""
        await self.execute(
            "UPDATE devices SET last_analysis_count = %s WHERE mac_address = %s",
            (count, mac)
        )