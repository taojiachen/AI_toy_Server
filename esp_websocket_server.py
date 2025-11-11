import asyncio
import websockets
import ssl
import os
from typing import Dict, Any, Set

class ESPWebSocketServer:
    def __init__(self, host: str = '0.0.0.0', port: int = 8765, use_ssl: bool = True, 
                 cert_file: str = 'server.crt', key_file: str = 'server.key'):
        """初始化ESP WebSocket服务器"""
        self.host = host
        self.port = port
        self.use_ssl = use_ssl
        self.cert_file = cert_file
        self.key_file = key_file
        self.server = None
        self.active_connections: Set[websockets.WebSocketServerProtocol] = set()
        self.dialog_session = None  # 将在启动时设置
    
    def _create_ssl_context(self):
        """创建SSL上下文"""
        ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        
        # 检查证书文件是否存在
        if not os.path.exists(self.cert_file):
            raise FileNotFoundError(f"证书文件不存在: {self.cert_file}")
        if not os.path.exists(self.key_file):
            raise FileNotFoundError(f"密钥文件不存在: {self.key_file}")
            
        try:
            # 加载证书和密钥
            ssl_context.load_cert_chain(certfile=self.cert_file, keyfile=self.key_file)
            
            # 对于自签名证书，通常需要放宽验证要求
            # 注意：这在生产环境中可能不安全，但对于开发和测试环境是可以接受的
            ssl_context.check_hostname = False
            ssl_context.verify_mode = ssl.CERT_NONE
            
            return ssl_context
        except Exception as e:
            raise RuntimeError(f"加载SSL证书失败: {e}")
    
    async def start(self, dialog_session = None) -> None:
        """启动WebSocket服务器"""
        self.dialog_session = dialog_session
        
        # 创建服务器配置
        server_kwargs = {
            'ws_handler': self.handle_connection,
            'host': self.host,
            'port': self.port
        }
        
        # 如果启用SSL，则添加SSL上下文
        if self.use_ssl:
            ssl_context = self._create_ssl_context()
            server_kwargs['ssl'] = ssl_context
            protocol = "wss"
        else:
            protocol = "ws"
        
        self.server = await websockets.serve(**server_kwargs)
        print(f"ESP WebSocket服务器已启动，监听地址: {protocol}://{self.host}:{self.port}")
        await self.server.wait_closed()
    
    async def handle_connection(self, websocket: websockets.WebSocketServerProtocol, path: str) -> None:
        """处理新的WebSocket连接"""
        # 添加连接到活跃连接集合
        self.active_connections.add(websocket)
        print(f"新的ESP设备已连接: {websocket.remote_address}")
        
        try:
            # 向ESP发送连接成功消息
            await websocket.send('{"status": "connected", "message": "成功连接到服务器"}')
            
            # 处理来自ESP的消息
            async for message in websocket:
                await self.handle_message(websocket, message)
        except websockets.ConnectionClosed as e:
            print(f"ESP设备断开连接: {websocket.remote_address}, 原因: {e}")
        except Exception as e:
            print(f"处理ESP连接时出错: {e}")
        finally:
            # 从活跃连接集合中移除
            self.active_connections.remove(websocket)
    
    async def handle_message(self, websocket: websockets.WebSocketServerProtocol, message: str) -> None:
        """处理来自ESP的消息"""
        try:
            # 在这里处理来自ESP的消息
            print(f"收到来自ESP的消息: {message}")
            
            # 示例：如果ESP发送了文本消息，可以将其转发给语言模型
            if self.dialog_session and hasattr(self.dialog_session, 'client') and hasattr(self.dialog_session.client, 'chat_text_query'):
                # 假设ESP发送的是纯文本或者JSON格式消息
                # 这里简单演示，实际应用中需要根据ESP发送的消息格式进行解析
                await self.dialog_session.client.chat_text_query(message)
                
                # 向ESP发送确认消息
                await websocket.send('{"status": "received", "message": "消息已转发给语言模型"}')
        except Exception as e:
            print(f"处理ESP消息时出错: {e}")
            await websocket.send('{"status": "error", "message": "处理消息时出错"}')
    
    async def broadcast_message(self, message: str) -> None:
        """向所有连接的ESP设备广播消息"""
        if not self.active_connections:
            return
        
        # 创建所有发送任务
        tasks = [connection.send(message) for connection in self.active_connections]
        
        # 等待所有任务完成
        await asyncio.gather(*tasks, return_exceptions=True)
    
    async def stop(self) -> None:
        """停止WebSocket服务器"""
        if self.server:
            print("正在关闭ESP WebSocket服务器...")
            self.server.close()
            await self.server.wait_closed()
            print("ESP WebSocket服务器已关闭")

    def get_active_connections_count(self) -> int:
        """获取当前活跃的ESP连接数量"""
        return len(self.active_connections)