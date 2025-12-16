import asyncio
import websockets
import ssl
import os
import sys
import pyaudio
import json
import gzip
from typing import Dict, Any, Set
import opuslib  # 导入opus库

# 导入协议相关模块
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
import protocol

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
        
        # 初始化音频播放相关配置
        self.pyaudio = pyaudio.PyAudio()
        self.audio_stream = None
        # Opus通常使用48000Hz采样率，单声道
        self.sample_rate = 48000
        self.format = pyaudio.paInt16
        self.channels = 1
        self.chunk_size = 960  # 建议的Opus帧大小（20ms @48kHz）
        self._init_opus_decoder()
        self._open_audio_stream()
    
    def _init_opus_decoder(self):
        """初始化Opus解码器"""
        try:
            # 创建Opus解码器（单声道，48000Hz采样率）
            self.opus_decoder = opuslib.Decoder(
                sample_rate=self.sample_rate,
                channels=self.channels
            )
            print("Opus解码器初始化成功")
        except Exception as e:
            print(f"Opus解码器初始化失败: {e}")
            self.opus_decoder = None
    
    def _open_audio_stream(self):
        """打开音频输出流"""
        try:
            self.audio_stream = self.pyaudio.open(
                format=self.format,
                channels=self.channels,
                rate=self.sample_rate,
                output=True,
                frames_per_buffer=self.chunk_size
            )
            print(f"音频输出流已打开: {self.sample_rate}Hz, 16bit, 单声道")
        except Exception as e:
            print(f"打开音频输出流失败: {e}")
    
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
        try:
            await self.server.wait_closed()
        finally:
            self._cleanup_audio()
    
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
            # 处理二进制音频数据（Opus编码）
            if isinstance(message, bytes):
                # 检查解码器是否就绪
                if not self.opus_decoder or not self.audio_stream:
                    print("音频解码器或输出流未就绪，无法处理音频数据")
                    return
                    
                try:
                    # 解码Opus数据为PCM
                    pcm_data = self.opus_decoder.decode(message, self.chunk_size * 2)  # 乘以2是因为16bit采样
                    
                    # 播放解码后的PCM数据
                    if self.audio_stream and self.audio_stream.is_active():
                        self.audio_stream.write(pcm_data)
                    
                    # 如果需要同时转发给大语言模型，保留以下代码
                    if self.dialog_session and hasattr(self.dialog_session, 'client'):
                        await self.dialog_session.client.task_request(pcm_data)
                        
                except Exception as e:
                    print(f"处理音频数据时出错: {e}")
                return
            
            # 处理文本消息（保持不变）
            print(f"收到来自ESP的消息: {message}")
            
            # 尝试解析JSON消息
            try:
                msg_data = json.loads(message)
                
                # 如果是设备信息消息，不需要转发给语言模型
                if isinstance(msg_data, dict) and msg_data.get('type') == 'device_info':
                    print(f"收到设备信息，MAC地址: {msg_data.get('mac')}")
                    await websocket.send('{"status": "received", "message": "设备信息已接收"}')
                    return
                
                # 处理wakeup消息，尝试重新连接大模型
                if isinstance(msg_data, dict) and msg_data.get('type') == 'wakeup':
                    print(f"收到唤醒消息，尝试重新连接大模型...")
                    if self.dialog_session and hasattr(self.dialog_session, 'client'):
                        try:
                            # 先关闭现有连接（如果存在）
                            if hasattr(self.dialog_session.client, 'close'):
                                await self.dialog_session.client.close()
                            # 重新连接
                            await self.dialog_session.client.connect()
                            # 确保restart_receive_loop方法存在并调用它
                            if hasattr(self.dialog_session, 'restart_receive_loop'):
                                await self.dialog_session.restart_receive_loop()
                            else:
                                # 如果方法不存在，直接重新发送say_hello并重启接收循环
                                await self.dialog_session.client.say_hello()
                                if hasattr(self.dialog_session, '_receive_loop_task') and not self.dialog_session._receive_loop_task.done():
                                    self.dialog_session._receive_loop_task.cancel()
                                self.dialog_session._receive_loop_task = asyncio.create_task(self.dialog_session.receive_loop())
                                # 重置会话状态
                                self.dialog_session.is_session_finished = False
                                self.dialog_session.is_user_querying = False
                                self.dialog_session.is_sending_chat_tts_text = False
                            print("大模型重新连接成功")
                            await websocket.send('{"status": "success", "message": "大模型重新连接成功"}')
                        except Exception as e:
                            print(f"大模型重新连接失败: {e}")
                            await websocket.send('{"status": "error", "message": "大模型重新连接失败"}')
                    return
            except json.JSONDecodeError:
                # 如果不是有效的JSON，继续处理
                pass
                
            # 如果是文本消息，可以将其转发给语言模型
            if self.dialog_session and hasattr(self.dialog_session, 'client') and hasattr(self.dialog_session.client, 'chat_text_query'):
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
            self._cleanup_audio()
    
    def _cleanup_audio(self):
        """清理音频资源"""
        if self.audio_stream:
            try:
                self.audio_stream.stop_stream()
                self.audio_stream.close()
            except Exception as e:
                print(f"关闭音频流时出错: {e}")
        if self.pyaudio:
            self.pyaudio.terminate()