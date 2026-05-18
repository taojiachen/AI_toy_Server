import os
import json
import asyncio
import aiofiles
from aiohttp import web, WSMsgType
from pathlib import Path

from db_manager import AsyncMySQLManager
from esp_websocket_server import ESPWebSocketServer

# 图片存储根目录（与 AI_toy_picture.py 中的 PICTURE_ROOT 保持一致）
PICTURE_ROOT = "picture"
# 预设照片存放的子目录
PRESET_PHOTO_SUBDIR = "src"
# 预设照片的文件名固定为 user.png
PRESET_PHOTO_FILENAME = "user.png"

class HTTPServer:
    """手机端 API 服务器，提供 HTTPS 接口和 WebSocket 推送服务"""
    
    def __init__(self, db_manager: AsyncMySQLManager, esp_server: ESPWebSocketServer):
        """
        初始化 HTTP 服务器
        :param db_manager: 数据库管理器实例，用于设备/对话/消息等操作
        :param esp_server: ESP WebSocket 服务器实例，用于向单片机发送紧急音频
        """
        self.db_manager = db_manager
        self.esp_server = esp_server
        self.app = web.Application()          # aiohttp 应用对象
        self.runner = None                    # AppRunner 实例，用于运行应用
        self.site = None                      # TCPSite 实例，绑定地址端口
        self.subscribers = {}                 # mac -> list of WebSocketResponse，存储每个设备的报警订阅者

        # 注册路由（URL 路径 -> 处理函数）
        self.app.router.add_get('/api/persona', self.get_persona)               # 获取人物画像
        self.app.router.add_post('/api/preset_photo', self.upload_preset_photo) # 上传预设照片
        self.app.router.add_get('/api/history', self.get_history)               # 获取对话历史
        self.app.router.add_post('/api/emergency', self.emergency_command)      # 紧急指令（音频）
        self.app.router.add_get('/api/alert/subscribe', self.subscribe_alerts)  # 异常报警订阅（WebSocket）
        self.app.router.add_static('/picture', 'picture')                       # 静态文件服务，允许访问 picture 目录下的图片

    async def get_persona(self, request):
        """
        GET /api/persona?mac=XX:XX:XX:XX:XX:XX
        返回该设备的儿童人物画像（Markdown格式）和 AI 生成的图片 URL
        """
        mac = request.query.get('mac')
        if not mac:
            return web.json_response({'error': 'missing mac'}, status=400)

        device = await self.db_manager.get_device_by_mac(mac)
        if not device:
            return web.json_response({'error': 'device not found'}, status=404)

        persona = device.get('persona_description', '')        # Markdown 文本
        ai_photo_url = device.get('ai_generated_photo_url', '') # AI 图片相对路径
        return web.json_response({
            'persona': persona,
            'ai_photo_url': ai_photo_url
        })

    async def upload_preset_photo(self, request):
        """
        POST /api/preset_photo
        multipart/form-data: fields: mac, photo (image file)
        保存预设儿童照片到 picture/{mac_safe}/src/user.png，并更新数据库中的 preset_photo_url
        """
        data = await request.post()
        mac = data.get('mac')
        photo_file = data.get('photo')
        if not mac or not photo_file:
            return web.json_response({'error': 'missing mac or photo'}, status=400)

        device = await self.db_manager.get_device_by_mac(mac)
        if not device:
            return web.json_response({'error': 'device not found'}, status=404)

        # 将 MAC 地址中的冒号替换为短横线，避免路径问题
        safe_mac = mac.replace(':', '-')
        device_dir = os.path.join(PICTURE_ROOT, safe_mac)
        src_dir = os.path.join(device_dir, PRESET_PHOTO_SUBDIR)
        os.makedirs(src_dir, exist_ok=True)          # 确保目录存在
        save_path = os.path.join(src_dir, PRESET_PHOTO_FILENAME)

        # 异步写入文件
        content = await photo_file.read()
        async with aiofiles.open(save_path, 'wb') as f:
            await f.write(content)

        # 存储相对路径到数据库（用于后续通过静态文件服务访问）
        rel_path = os.path.join(PICTURE_ROOT, safe_mac, PRESET_PHOTO_SUBDIR, PRESET_PHOTO_FILENAME)
        await self.db_manager.update_preset_photo(mac, rel_path)

        return web.json_response({'status': 'ok', 'path': rel_path})

    async def get_history(self, request):
        """
        GET /api/history?mac=XX:XX:XX:XX:XX:XX
        返回该设备的所有对话记录，按时间升序（旧在上，新在下）
        """
        mac = request.query.get('mac')
        if not mac:
            return web.json_response({'error': 'missing mac'}, status=400)

        device = await self.db_manager.get_device_by_mac(mac)
        if not device:
            return web.json_response({'error': 'device not found'}, status=404)

        # SQL 查询：关联 conversations 和 devices 表，获取该设备所有消息（按创建时间升序）
        sql = """
            SELECT m.role, m.content, m.created_at
            FROM messages m
            JOIN conversations c ON m.conversation_id = c.id
            JOIN devices d ON c.device_id = d.id
            WHERE d.mac_address = %s
            ORDER BY m.created_at ASC
        """
        rows = await self.db_manager.fetchall(sql, (mac,))
        return web.json_response(rows)

    async def emergency_command(self, request):
        """
        POST /api/emergency
        multipart/form-data: fields: mac, audio (audio/opus file, OGG container)
        接收紧急音频文件，高优先级转发给对应 MAC 的单片机，打断当前 AI 对话
        """
        data = await request.post()
        mac = data.get('mac')
        audio_file = data.get('audio')
        if not mac or not audio_file:
            return web.json_response({'error': 'missing mac or audio'}, status=400)

        device = await self.db_manager.get_device_by_mac(mac)
        if not device:
            return web.json_response({'error': 'device not found'}, status=404)

        # 读取完整的 OGG Opus 文件二进制内容
        ogg_opus_bytes = await audio_file.read()
        if len(ogg_opus_bytes) == 0:
            return web.json_response({'error': 'empty audio file'}, status=400)

        # 调用 ESP 服务器的方法发送紧急音频（内部会处理开始/结束通知和紧急模式）
        success = await self.esp_server.send_emergency_audio(mac, ogg_opus_bytes)
        if success:
            return web.json_response({'status': 'ok'})
        else:
            return web.json_response({'error': 'device not connected or send failed'}, status=503)

    async def subscribe_alerts(self, request):
        """
        WebSocket 端点：wss://host:8443/api/alert/subscribe?mac=XX:XX:XX:XX:XX:XX
        手机端通过此 WebSocket 长连接订阅异常报警消息。
        服务器会在检测到异常时主动推送 JSON 数据。
        """
        ws = web.WebSocketResponse()
        await ws.prepare(request)

        mac = request.query.get('mac')
        if not mac:
            await ws.close(code=1008, message=b'missing mac')
            return ws

        # 记录该设备的订阅者（支持多个手机端同时订阅）
        if mac not in self.subscribers:
            self.subscribers[mac] = []
        self.subscribers[mac].append(ws)

        try:
            # 持续监听 WebSocket 消息（主要处理心跳 ping/pong）
            async for msg in ws:
                if msg.type == WSMsgType.CLOSE:
                    break
                if msg.data == 'ping':          # 客户端发来的心跳
                    await ws.send_str('pong')
        finally:
            # 连接关闭时从订阅列表中移除
            if mac in self.subscribers:
                self.subscribers[mac].remove(ws)
                if not self.subscribers[mac]:
                    del self.subscribers[mac]
        return ws

    async def broadcast_alert(self, mac: str, alert_data: dict):
        """
        向指定 MAC 的所有订阅者广播异常报警数据
        :param mac: 设备 MAC 地址
        :param alert_data: 包含 type, mac, status, description 的字典
        """
        if mac not in self.subscribers:
            return
        to_remove = []
        for ws in self.subscribers[mac]:
            try:
                await ws.send_json(alert_data)
            except Exception:
                # 发送失败说明连接已断开，标记移除
                to_remove.append(ws)
        # 清理失效的连接
        for ws in to_remove:
            self.subscribers[mac].remove(ws)
        if not self.subscribers[mac]:
            del self.subscribers[mac]

    async def start(self, host='0.0.0.0', port=8443, ssl_context=None):
        """
        启动 HTTPS 服务器
        :param host: 监听地址，默认 0.0.0.0 表示所有网卡
        :param port: 监听端口，默认 8443
        :param ssl_context: SSL 上下文，若为 None 则启动 HTTP 服务器
        """
        self.runner = web.AppRunner(self.app)
        await self.runner.setup()
        # 使用 ssl_context 参数启用 HTTPS
        self.site = web.TCPSite(self.runner, host, port, ssl_context=ssl_context)
        await self.site.start()
        protocol = "https" if ssl_context else "http"
        print(f"✅ {protocol.upper()} 服务器已启动 on {protocol}://{host}:{port}")

    async def stop(self):
        """优雅关闭服务器"""
        if self.runner:
            await self.runner.shutdown()
            await self.runner.cleanup()