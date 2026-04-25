import aiomysql
from typing import Dict, Any


class AsyncMySQLManager:
    """异步MySQL数据库管理器，提供连接池和增删改查操作"""

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.pool = None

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
            autocommit=True  # 自动提交，简化操作
        )
        print("✅ MySQL 连接池已创建")

    async def close_pool(self):
        """关闭连接池"""
        if self.pool:
            self.pool.close()
            await self.pool.wait_closed()
            print("🔴 MySQL 连接池已关闭")

    async def execute(self, sql: str, args: tuple = None) -> int:
        """
        执行增删改语句，返回影响行数
        :param sql: SQL语句（可使用 %s 占位符）
        :param args: 参数元组
        """
        async with self.pool.acquire() as conn:
            async with conn.cursor() as cur:
                affected = await cur.execute(sql, args)
                await conn.commit()  # autocommit=True 时可不显式提交，此处保留确保
                return affected

    async def fetchone(self, sql: str, args: tuple = None) -> dict:
        """
        查询单条记录，以字典形式返回
        """
        async with self.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(sql, args)
                return await cur.fetchone()

    async def fetchall(self, sql: str, args: tuple = None) -> list:
        """
        查询多条记录，返回字典列表
        """
        async with self.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(sql, args)
                return await cur.fetchall()

    # ---------- 示例业务方法 ----------
    async def create_device_table(self):
        """示例：创建设备信息表"""
        sql = """
        CREATE TABLE IF NOT EXISTS device_info (
            id INT AUTO_INCREMENT PRIMARY KEY,
            mac VARCHAR(17) UNIQUE COMMENT 'MAC地址',
            device_type VARCHAR(50) COMMENT '设备类型',
            firmware_version VARCHAR(20) COMMENT '固件版本',
            last_online TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '最后在线时间'
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """
        await self.execute(sql)
        print("✅ device_info 表已就绪")

    async def upsert_device(self, mac: str, device_type: str, firmware_version: str):
        """录入或更新设备信息"""
        sql = """
        INSERT INTO device_info (mac, device_type, firmware_version)
        VALUES (%s, %s, %s)
        ON DUPLICATE KEY UPDATE device_type=VALUES(device_type),
                                firmware_version=VALUES(firmware_version)
        """
        await self.execute(sql, (mac, device_type, firmware_version))

    async def get_device_by_mac(self, mac: str) -> dict:
        """根据MAC查询设备"""
        sql = "SELECT * FROM device_info WHERE mac=%s"
        return await self.fetchone(sql, (mac,))

    async def list_all_devices(self) -> list:
        """列出所有设备"""
        sql = "SELECT * FROM device_info ORDER BY last_online DESC"
        return await self.fetchall(sql)