import asyncio
import queue
import random
import signal
import sys
import threading
import time
import uuid
import wave
import json  # 添加json导入
from dataclasses import dataclass
from typing import Optional, Dict, Any

import pyaudio

import config
from realtime_dialog_client import RealtimeDialogClient


@dataclass
class AudioConfig:
    """音频配置数据类"""
    format: str
    bit_size: int
    channels: int
    sample_rate: int
    chunk: int


class AudioDeviceManager:
    """音频设备管理类，处理音频输入输出"""

    def __init__(self, input_config: AudioConfig, output_config: AudioConfig):
        self.input_config = input_config
        self.output_config = output_config
        self.pyaudio = pyaudio.PyAudio()
        self.input_stream: Optional[pyaudio.Stream] = None
        self.output_stream: Optional[pyaudio.Stream] = None

    def open_input_stream(self) -> pyaudio.Stream:
        """打开音频输入流"""
        # p = pyaudio.PyAudio()
        self.input_stream = self.pyaudio.open(
            format=self.input_config.bit_size,
            channels=self.input_config.channels,
            rate=self.input_config.sample_rate,
            input=True,
            frames_per_buffer=self.input_config.chunk
        )
        return self.input_stream

    def open_output_stream(self) -> pyaudio.Stream:
        """打开音频输出流"""
        self.output_stream = self.pyaudio.open(
            format=self.output_config.bit_size,
            channels=self.output_config.channels,
            rate=self.output_config.sample_rate,
            output=True,
            frames_per_buffer=self.output_config.chunk
        )
        return self.output_stream

    def cleanup(self) -> None:
        """清理音频设备资源"""
        for stream in [self.input_stream, self.output_stream]:
            if stream:
                stream.stop_stream()
                stream.close()
        self.pyaudio.terminate()


# 在DialogSession类的__init__方法中添加esp_server属性
class DialogSession:
    """对话会话管理类"""
    is_audio_file_input: bool
    mod: str

    def __init__(self, ws_config: Dict[str, Any], output_audio_format: str = "pcm", audio_file_path: str = "",
                 mod: str = "audio", recv_timeout: int = 10, use_microphone: bool = False):
        self.audio_file_path = audio_file_path
        self.recv_timeout = recv_timeout
        self.is_audio_file_input = self.audio_file_path != ""
        self.use_microphone = use_microphone  # 新增参数，标识是否使用电脑麦克风
        
        # 无论在什么模式下都初始化say_hello_over_event
        self.say_hello_over_event = asyncio.Event()
        
        if self.is_audio_file_input:
            mod = 'audio_file'
        elif not self.use_microphone:
            mod = 'esp_audio'  # 默认使用ESP音频输入
        
        self.mod = mod
        
        self.session_id = str(uuid.uuid4())
        self.client = RealtimeDialogClient(config=ws_config, session_id=self.session_id,
                                           output_audio_format=output_audio_format, mod=mod, recv_timeout=recv_timeout)
        if output_audio_format == "pcm_s16le":
            config.output_audio_config["format"] = "pcm_s16le"
            config.output_audio_config["bit_size"] = pyaudio.paInt16

        self.is_processing_audio = False
        self.current_audio_task = None
        self.audio_pending_queue = asyncio.Queue()

        self.is_running = True
        self.is_session_finished = False
        self.is_user_querying = False
        self.is_sending_chat_tts_text = False
        self.audio_buffer = b''
        self.esp_server = None  # 添加ESP服务器引用属性

        signal.signal(signal.SIGINT, self._keyboard_signal)
        self.audio_queue = queue.Queue()
        if not self.is_audio_file_input:
            self.audio_device = AudioDeviceManager(
                AudioConfig(**config.input_audio_config),
                AudioConfig(**config.output_audio_config)
            )
            # 初始化音频队列和输出流
            self.output_stream = self.audio_device.open_output_stream()
            # 启动播放线程
            self.is_recording = True
            self.is_playing = True
            self.player_thread = threading.Thread(target=self._audio_player_thread)
            self.player_thread.daemon = True
            self.player_thread.start()

    def _audio_player_thread(self):
        """音频播放线程"""
        while self.is_playing:
            try:
                # 从队列获取音频数据
                audio_data = self.audio_queue.get(timeout=1.0)
                if audio_data is not None:
                    # 添加播放日志
                    print(f"播放音频数据: {len(audio_data)} 字节")
                    self.output_stream.write(audio_data)
            except queue.Empty:
                # 队列为空时等待一小段时间
                time.sleep(0.1)
            except Exception as e:
                print(f"音频播放错误: {e}")
                time.sleep(0.1)

    def set_esp_server(self, esp_server):
        """设置ESP WebSocket服务器引用"""
        self.esp_server = esp_server
        print("ESP服务器引用已设置")

    async def handle_server_response(self, response):
        """处理服务器响应"""
        if response['message_type'] == 'SERVER_ACK' and isinstance(response.get('payload_msg'), bytes):
            # 添加详细日志，帮助调试
            print(f"\n接收到音频数据: {len(response['payload_msg'])} 字节")
            audio_data = response['payload_msg']
            # 确保所有音频数据都放入队列，不再检查is_sending_chat_tts_text状态
            if not self.is_audio_file_input:
                self.audio_queue.put(audio_data)
            self.audio_buffer += audio_data
            
            # 将音频数据转发给单片机
            if not self.is_audio_file_input and self.esp_server and hasattr(self.esp_server, 'active_connections'):
                # 先将音频数据放入待处理队列
                await self.audio_pending_queue.put(audio_data)
                # 如果当前没有处理任务在运行，启动一个
                if not self.is_processing_audio and (self.current_audio_task is None or self.current_audio_task.done()):
                    self.is_processing_audio = True
                    self.current_audio_task = asyncio.create_task(self.process_audio_queue())
            
        elif response['message_type'] == 'SERVER_FULL_RESPONSE':
            print(f"服务器响应: {response}")
            event = response.get('event')
            payload_msg = response.get('payload_msg', {})

            if event == 450:
                print(f"清空缓存音频: {response['session_id']}")
                # 只清空队列，保留音频缓冲区用于保存到文件
                while not self.audio_queue.empty():
                    try:
                        self.audio_queue.get_nowait()
                    except queue.Empty:
                        continue
                self.is_user_querying = False
    
            if event == 350 and payload_msg.get("tts_type") in ["chat_tts_text", "external_rag"]:
                # 修改：无论is_sending_chat_tts_text状态如何，都在tts_type匹配时重置标志
                while not self.audio_queue.empty():
                    try:
                        self.audio_queue.get_nowait()
                    except queue.Empty:
                        continue
                self.is_sending_chat_tts_text = False
    
            if event == 459:
                self.is_user_querying = False
                if random.randint(0, 100000)%1000 == 0:
                    self.is_sending_chat_tts_text = True
                    asyncio.create_task(self.trigger_chat_tts_text())
                    asyncio.create_task(self.trigger_chat_rag_text())
        elif response['message_type'] == 'SERVER_ERROR':
            print(f"服务器错误: {response['payload_msg']}")
            raise Exception("服务器错误")
        
    # 在文件顶部导入所需库
    import io
    from pydub import AudioSegment
    
    # 修改forward_audio_to_esp方法
    async def forward_audio_to_esp(self, audio_data):
        """将音频数据分块转发给连接的ESP设备，确保格式为24000Hz, 16bit, 单声道"""
        if not self.esp_server or not self.esp_server.active_connections:
            return
        
        try:
            # 转换音频格式
            converted_audio = self.convert_audio_format(audio_data)
            
            # 发送音频开始通知
            start_notification = {
                "type": "audio_start",
                "timestamp": int(time.time()),
                "message": "开始接收音频数据"
            }
            start_json = json.dumps(start_notification)
            await asyncio.gather(
                *[conn.send(start_json) for conn in self.esp_server.active_connections],
                return_exceptions=True
            )
            print("已发送音频开始通知")
            
            # 原来的音频信息头和分块发送代码不变
            audio_message = {
                "type": "audio_data",
                "format": "pcm",
                "sample_rate": 24000,
                "channels": 1,
                "bit_depth": 16,
                "chunk_size": 960,
                "total_size": len(converted_audio)
            }
            
            # 先发送音频信息头
            header_json = json.dumps(audio_message)
            await asyncio.gather(
                *[conn.send(header_json) for conn in self.esp_server.active_connections],
                return_exceptions=True
            )
            
            # 设置分块大小和延迟时间
            chunk_size = 960
            delay_time = 0.01  # 20毫秒，对应960字节在24000Hz/16bit/单声道的播放时间
            
            # 分块发送音频数据
            total_sent = 0
            total_chunks = (len(converted_audio) + chunk_size - 1) // chunk_size  # 向上取整计算总块数
            
            for i in range(0, len(converted_audio), chunk_size):
                chunk = converted_audio[i:i+chunk_size]
                
                # 发送当前块
                await asyncio.gather(
                    *[conn.send(chunk) for conn in self.esp_server.active_connections],
                    return_exceptions=True
                )
                
                total_sent += len(chunk)
                print(f"已发送音频块 {i//chunk_size + 1}/{total_chunks}, 大小: {len(chunk)} 字节, 累计: {total_sent}/{len(converted_audio)} 字节")
                
                # 如果不是最后一块，添加延迟
                if i + chunk_size < len(converted_audio):
                    await asyncio.sleep(delay_time)
            print(f"已将所有 {len(converted_audio)} 字节转换后的音频数据分块转发给 {len(self.esp_server.active_connections)} 个ESP设备")
            
            # 发送音频结束通知
            end_notification = {
                "type": "audio_end",
                "timestamp": int(time.time()),
                "message": "音频数据传输结束",
                "total_size": len(converted_audio),
                "total_chunks": total_chunks
            }
            end_json = json.dumps(end_notification)
            await asyncio.gather(
                *[conn.send(end_json) for conn in self.esp_server.active_connections],
                return_exceptions=True
            )
            print("已发送音频结束通知")
        except Exception as e:
            print(f"转发音频数据给ESP设备时出错: {e}")

    # 添加音频转换方法
    def convert_audio_format(self, audio_data: bytes) -> bytes:
        """将32位浮点格式音频转换为24000Hz, 16bit, 单声道格式"""
        try:
            import numpy as np
            
            # 1. 将bytes数据转换为numpy数组（假设输入是32位浮点格式）
            float_data = np.frombuffer(audio_data, dtype=np.float32)
            
            # 2. 归一化处理并转换为16位整数
            # 浮点PCM通常在-1.0到1.0之间，需要缩放到-32768到32767
            int_data = (float_data * 32767).astype(np.int16)
            
            # 3. 转换为bytes返回
            return int_data.tobytes()
        except Exception as e:
            print(f"音频格式转换出错: {e}")
            # 尝试备选方案：使用pydub处理
            try:
                # 尝试以32位浮点格式加载
                audio = AudioSegment.from_raw(
                    io.BytesIO(audio_data),
                    sample_width=4,  # 32位浮点 = 4字节
                    frame_rate=24000,
                    channels=1
                )
                
                # 转换为16位整数格式
                converted = audio.set_frame_rate(24000).set_channels(1).set_sample_width(2)
                
                buffer = io.BytesIO()
                converted.export(buffer, format="raw")
                return buffer.getvalue()
            except Exception as backup_e:
                print(f"备选转换方案也失败: {backup_e}")
                # 如果所有转换都失败，尝试直接缩放
                try:
                    import numpy as np
                    # 作为最后的尝试，直接处理字节数据
                    data = np.frombuffer(audio_data, dtype=np.uint8)
                    # 简单的缩放处理
                    scaled = (data / 255 * 65535 - 32768).astype(np.int16)
                    return scaled.tobytes()
                except:
                    return audio_data  # 所有尝试都失败，返回原始数据

    async def restart_receive_loop(self):
        """重启接收循环，用于esp_websocket_server.py调用"""
        print("重启接收循环...")
        
        # 1. 关闭现有的音频输出流
        if hasattr(self, 'output_stream') and self.output_stream:
            try:
                self.output_stream.stop_stream()
                self.output_stream.close()
                print("音频输出流已关闭")
            except Exception as e:
                print(f"关闭音频输出流时出错: {e}")
        
        # 2. 重新初始化音频设备管理器，确保使用正确的输出格式
        if not self.is_audio_file_input:
            try:
                # 检查是否需要使用pcm_s16le格式
                if hasattr(self, 'output_audio_format') and self.output_audio_format == 'pcm_s16le':
                    config.output_audio_config["format"] = "pcm_s16le"
                    config.output_audio_config["bit_size"] = pyaudio.paInt16
                else:
                    # 使用默认格式
                    config.output_audio_config["format"] = "pcm"
                    config.output_audio_config["bit_size"] = pyaudio.paFloat32
                    
                self.audio_device = AudioDeviceManager(
                    AudioConfig(**config.input_audio_config),
                    AudioConfig(**config.output_audio_config)
                )
                # 重新打开音频输出流
                self.output_stream = self.audio_device.open_output_stream()
                print(f"音频输出流已重新初始化，格式: {config.output_audio_config['bit_size']}")
            except Exception as e:
                print(f"重新初始化音频设备时出错: {e}")
        
        # 3. 取消现有接收循环任务（如果存在）
        if hasattr(self, '_receive_loop_task') and self._receive_loop_task and not self._receive_loop_task.done():
            self._receive_loop_task.cancel()
            try:
                await self._receive_loop_task
            except asyncio.CancelledError:
                pass
        
        # 4. 重置会话状态
        self.is_session_finished = False
        self.is_user_querying = False
        self.is_sending_chat_tts_text = False
        self.audio_buffer = b''
        
        # 5. 清空音频队列
        while not self.audio_queue.empty():
            try:
                self.audio_queue.get_nowait()
            except queue.Empty:
                break
        
        # 6. 确保播放线程仍在运行
        if not self.is_playing:
            self.is_playing = True
            self.player_thread = threading.Thread(target=self._audio_player_thread)
            self.player_thread.daemon = True
            self.player_thread.start()
            print("音频播放线程已重启")
        
        # 7. 创建新的接收循环任务
        self._receive_loop_task = asyncio.create_task(self.receive_loop())
        print("接收循环已重启")

    async def trigger_chat_tts_text(self):
        """概率触发发送ChatTTSText请求"""
        print("hit ChatTTSText event, start sending...")
        await self.client.chat_tts_text(
            is_user_querying=self.is_user_querying,
            start=True,
            end=False,
            content="这是查询到外部数据之前的安抚话术。",
        )
        await self.client.chat_tts_text(
            is_user_querying=self.is_user_querying,
            start=False,
            end=True,
            content="",
        )

    async def trigger_chat_rag_text(self):
        await asyncio.sleep(5) # 模拟查询外部RAG的耗时，这里为了不影响GTA安抚话术的播报，直接sleep 5秒
        print("hit ChatRAGText event, start sending...")
        await self.client.chat_rag_text(self.is_user_querying, external_rag='[{"title":"北京天气","content":"今天北京整体以晴到多云为主，但西部和北部地带可能会出现分散性雷阵雨，特别是午后至傍晚时段需注意突发降雨。\n💨 风况与湿度\n风力较弱，一般为 2–3 级南风或西南风\n白天湿度较高，早晚略凉爽"}]')

    def _keyboard_signal(self, sig, frame):
        print(f"receive keyboard Ctrl+C")
        self.stop()

    def stop(self):
        self.is_recording = False
        self.is_playing = False
        self.is_running = False

    async def receive_loop(self):
        try:
            while True:
                response = await self.client.receive_server_response()
                await self.handle_server_response(response)  # 添加await关键字
                if 'event' in response and (response['event'] == 152 or response['event'] == 153):
                    print(f"receive session finished event: {response['event']}")
                    self.is_session_finished = True
                    break
                if 'event' in response and response['event'] == 359:
                    if self.is_audio_file_input:
                        print(f"receive tts ended event")
                        self.is_session_finished = True
                        break
                    else:
                        if not self.say_hello_over_event.is_set():
                            print(f"receive tts sayhello ended event")
                            self.say_hello_over_event.set()
                        if self.mod == "text":
                            print("请输入内容：")

        except asyncio.CancelledError:
            print("接收任务已取消")
        except Exception as e:
            print(f"接收消息错误: {e}")
        finally:
            self.stop()
            self.is_session_finished = True

    async def process_audio_file(self) -> None:
        await self.process_audio_file_input(self.audio_file_path)

    async def process_text_input(self) -> None:
        await self.client.say_hello()
        await self.say_hello_over_event.wait()

        """主逻辑：处理文本输入和WebSocket通信"""
        # 确保连接最终关闭
        try:
            # 启动输入监听线程
            input_queue = queue.Queue()
            input_thread = threading.Thread(target=self.input_listener, args=(input_queue,), daemon=True)
            input_thread.start()
            # 主循环：处理输入和上下文结束
            while self.is_running:
                try:
                    # 检查是否有输入（非阻塞）
                    input_str = input_queue.get_nowait()
                    if input_str is None:
                        # 输入流关闭
                        print("Input channel closed")
                        break
                    if input_str:
                        # 发送输入内容
                        await self.client.chat_text_query(input_str)
                except queue.Empty:
                    # 无输入时短暂休眠
                    await asyncio.sleep(0.1)
                except Exception as e:
                    print(f"Main loop error: {e}")
                    break
        finally:
            print("exit text input")

    def input_listener(self, input_queue: queue.Queue) -> None:
        """在单独线程中监听标准输入"""
        print("Start listening for input")
        try:
            while True:
                # 读取标准输入（阻塞操作）
                line = sys.stdin.readline()
                if not line:
                    # 输入流关闭
                    input_queue.put(None)
                    break
                input_str = line.strip()
                input_queue.put(input_str)
        except Exception as e:
            print(f"Input listener error: {e}")
            input_queue.put(None)

    async def process_audio_file_input(self, audio_file_path: str) -> None:
        # 读取WAV文件
        with wave.open(audio_file_path, 'rb') as wf:
            framerate = wf.getframerate()  # 采样率（如16000Hz）
            # 时长 = chunkSize（帧数） ÷ 采样率（帧/秒）
            sleep_seconds = 0.02
            chunk_size = framerate * sleep_seconds
            print(f"开始处理音频文件: {audio_file_path}")

            # 分块读取并发送音频数据
            while True:
                audio_data = wf.readframes(int(chunk_size))
                if not audio_data:
                    break  # 文件读取完毕

                await self.client.task_request(audio_data)
                # sleep与chunk对应的音频时长一致，模拟实时输入
                await asyncio.sleep(sleep_seconds)

            print(f"音频文件处理完成，等待服务器响应...")

    async def process_silence_audio(self) -> None:
        """发送静音音频"""
        silence_data = b'\x00' * 320
        await self.client.task_request(silence_data)

    async def process_microphone_input(self) -> None:
        await self.client.say_hello()
        await self.say_hello_over_event.wait()
        await self.client.chat_text_query("你好，我也叫豆包")

        """处理麦克风输入"""
        stream = self.audio_device.open_input_stream()
        print("已打开麦克风，请讲话...")

        while self.is_recording:
            try:
                # 添加exception_on_overflow=False参数来忽略溢出错误
                audio_data = stream.read(config.input_audio_config["chunk"], exception_on_overflow=False)
                save_input_pcm_to_wav(audio_data, "input.pcm")
                await self.client.task_request(audio_data)
                await asyncio.sleep(0.01)  # 避免CPU过度使用
            except Exception as e:
                print(f"读取麦克风数据出错: {e}")
                await asyncio.sleep(0.1)  # 给系统一些恢复时间


    async def process_audio_queue(self):
        """按顺序处理音频队列中的数据"""
        try:
            while True:
                try:
                    # 获取队列中的音频数据
                    audio_data = await self.audio_pending_queue.get()
                    # 处理并转发音频
                    await self.forward_audio_to_esp(audio_data)
                    # 标记任务完成
                    self.audio_pending_queue.task_done()
                    # 短暂暂停，避免CPU占用过高
                    await asyncio.sleep(0.01)
                except asyncio.QueueEmpty:
                    # 队列为空时退出循环
                    break
        finally:
            self.is_processing_audio = False

    async def start(self) -> None:
        """启动对话会话"""
        try:
            await self.client.connect()

            if self.mod == "text":
                asyncio.create_task(self.process_text_input())
                # 使用_task属性存储receive_loop任务
                self._receive_loop_task = asyncio.create_task(self.receive_loop())
                while self.is_running:
                    await asyncio.sleep(0.1)
            else:
                if self.is_audio_file_input:
                    asyncio.create_task(self.process_audio_file())
                    # 直接等待receive_loop完成
                    await self.receive_loop()
                elif self.use_microphone:
                    # 只有明确指定使用麦克风时才启动麦克风
                    asyncio.create_task(self.process_microphone_input())
                    # 使用_task属性存储receive_loop任务
                    self._receive_loop_task = asyncio.create_task(self.receive_loop())
                    while self.is_running:
                        await asyncio.sleep(0.1)
                else:
                    # 默认使用ESP音频输入，不启动麦克风
                    await self.client.say_hello()
                    # 使用_task属性存储receive_loop任务
                    self._receive_loop_task = asyncio.create_task(self.receive_loop())
                    # 等待receive_loop完成或会话结束
                    while self.is_running:
                        await asyncio.sleep(0.1)

            await self.client.finish_session()
            while not self.is_session_finished:
                await asyncio.sleep(0.1)
            await self.client.finish_connection()
            await asyncio.sleep(0.1)
            await self.client.close()
            print(f"dialog request logid: {self.client.logid}, chat mod: {self.mod}")
            # save_output_to_file(self.audio_buffer, "output.pcm")
        except Exception as e:
            print(f"会话错误: {e}")
        finally:
            if not self.is_audio_file_input:
                self.audio_device.cleanup()


def save_input_pcm_to_wav(pcm_data: bytes, filename: str) -> None:
    """保存PCM数据为WAV文件"""
    with wave.open(filename, 'wb') as wf:
        wf.setnchannels(config.input_audio_config["channels"])
        wf.setsampwidth(2)  # paInt16 = 2 bytes
        wf.setframerate(config.input_audio_config["sample_rate"])
        wf.writeframes(pcm_data)


def save_output_to_file(audio_data: bytes, filename: str) -> None:
    """保存原始PCM音频数据到文件"""
    if not audio_data:
        print("No audio data to save.")
        return
    try:
        with open(filename, 'wb') as f:
            f.write(audio_data)
    except IOError as e:
        print(f"Failed to save pcm file: {e}")