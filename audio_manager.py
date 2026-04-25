import asyncio
import queue
import random
import signal
import sys
import threading
import time
import uuid
import wave
import json
from dataclasses import dataclass
from typing import Optional, Dict, Any

import pyaudio

# 注意：需确保config.py和realtime_dialog_client.py文件存在且可导入
import config
from realtime_dialog_client import RealtimeDialogClient

# from persona_generator import summarize_with_history, generate_persona_analysis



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

    def cleanup(self):
        """清理音频资源"""
        if self.input_stream:
            self.input_stream.stop_stream()
            self.input_stream.close()
        if self.output_stream:
            self.output_stream.stop_stream()
            self.output_stream.close()
        self.pyaudio.terminate()


class DialogSession:
    """对话会话管理类"""
    is_audio_file_input: bool
    mod: str

    def __init__(self, ws_config: Dict[str, Any], output_audio_format: str = "pcm", audio_file_path: str = "",
                 mod: str = "audio", recv_timeout: int = 10, use_microphone: bool = False):
        self.audio_file_path = audio_file_path
        self.recv_timeout = recv_timeout
        self.is_audio_file_input = self.audio_file_path != ""
        self.use_microphone = use_microphone  # 标识是否使用电脑麦克风
        self.db_manager = None
        self.mac_address = None
        self.conversation_id = None
        # self._analysis_in_progress = False   # 防止重复触发分析

        # 添加音频缓存相关属性
        self.current_audio_buffer = b''  # 缓存当前对话的所有音频数据
        self.is_audio_accumulating = False  # 标记是否正在累积音频数据
        self.audio_start_time = None  # 音频开始时间
        self.real_time_sending = False  # 标记是否正在实时发送音频
        self.audio_send_queue = asyncio.Queue()  # 实时音频发送队列
        self.send_task = None  # 发送任务引用
        self.accumulated_buffer = b''  # 累积缓冲区，用于确保每包达到480字节

        # 初始化say_hello_over_event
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
        self.esp_server = None  # ESP服务器引用属性

        # 删除OGG文件处理相关代码
        # 不再保存.opus音频文件

        signal.signal(signal.SIGINT, self._keyboard_signal)
        self.audio_queue = queue.Queue()
        if not self.is_audio_file_input:
            self.audio_device = AudioDeviceManager(
                AudioConfig(**config.input_audio_config),
                AudioConfig(**config.output_audio_config)
            )
            # 初始化音频队列和输出流
            self.output_stream = self.audio_device.open_output_stream()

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

        # 新增方法
    async def _ensure_conversation(self):
        """确保存在活跃会话，返回 conversation_id"""
        if self.conversation_id:
            return self.conversation_id
        if not self.db_manager or not self.mac_address:
            return None
        try:
            self.conversation_id = await self.db_manager.create_conversation(self.mac_address)
            print(f"创建新会话，conversation_id={self.conversation_id}")
            return self.conversation_id
        except Exception as e:
            print(f"创建会话失败: {e}")
            return None
        
    # async def _try_auto_analysis(self):
    #     """检查是否需要自动触发分析"""
    #     if self._analysis_in_progress or not self.db_manager or not self.mac_address:
    #         return
    #     try:
    #         self._analysis_in_progress = True
    #         total_msgs = await self.db_manager.get_total_message_count(self.mac_address)
    #         last_count = await self.db_manager.get_last_analysis_count(self.mac_address)

    #         # 首次触发：有消息且从未分析过
    #         if last_count == 0 and total_msgs > 0:
    #             print(f"🔔 首次自动分析：当前总消息数 {total_msgs}")
    #             await summarize_with_history(self.mac_address, 100, self.db_manager)
    #             await generate_persona_analysis(self.mac_address, self.db_manager)
    #             await self.db_manager.set_last_analysis_count(self.mac_address, total_msgs)

    #         # 增量触发：每增长50条
    #         elif total_msgs >= last_count + 50:
    #             print(f"🔔 增量自动分析：总消息 {total_msgs}，上次分析时 {last_count}")
    #             await summarize_with_history(self.mac_address, 100, self.db_manager)
    #             await generate_persona_analysis(self.mac_address, self.db_manager)
    #             await self.db_manager.set_last_analysis_count(self.mac_address, total_msgs)

    #     except Exception as e:
    #         print(f"自动分析失败: {e}")
    #     finally:
    #         self._analysis_in_progress = False

    async def handle_server_response(self, response):
        """处理服务器响应"""
        if response['message_type'] == 'SERVER_ACK' and isinstance(response.get('payload_msg'), bytes):
            # 添加详细日志，帮助调试
            print(f"\n接收到音频数据: {len(response['payload_msg'])} 字节")
            audio_data = response['payload_msg']

            # 累积音频数据到缓冲区
            if not self.is_audio_file_input:
                self.audio_queue.put(audio_data)
            self.audio_buffer += audio_data

            # 累积当前对话的音频数据
            if not self.is_audio_accumulating:
                self.is_audio_accumulating = True
                self.current_audio_buffer = b''
                self.audio_start_time = time.time()
                # 开始实时发送音频
                await self.start_real_time_sending()
            
            self.current_audio_buffer += audio_data

            # 实时发送音频数据到ESP设备
            if self.real_time_sending and self.esp_server and hasattr(self.esp_server, 'active_connections'):
                # 将音频数据添加到累积缓冲区
                self.accumulated_buffer += audio_data
                
                # 检查累积缓冲区是否达到480字节
                while len(self.accumulated_buffer) >= 960:
                    # 发送480字节的数据包
                    chunk = self.accumulated_buffer[:960]
                    self.accumulated_buffer = self.accumulated_buffer[960:]
                    
                    # 直接发送原始数据块给单片机
                    await asyncio.gather(
                        *[conn.send(chunk) for conn in self.esp_server.active_connections],
                        return_exceptions=True
                    )
                    await asyncio.sleep(0.2)  # 发送间隔
            
        elif response['message_type'] == 'SERVER_FULL_RESPONSE':
            print(f"服务器响应: {response}")
            event = response.get('event')
            payload_msg = response.get('payload_msg', {})

            if event == 450:
                print(f"清空缓存音频: {response['session_id']}")
                # 只清空队列，保留音频缓冲区
                while not self.audio_queue.empty():
                    try:
                        self.audio_queue.get_nowait()
                    except queue.Empty:
                        continue
                self.is_user_querying = False
                # 清空当前音频缓存
                self.current_audio_buffer = b''
                self.is_audio_accumulating = False
                # 停止实时发送音频
                await self.stop_real_time_sending()
                # 清空累积缓冲区
                self.accumulated_buffer = b''
                self.current_reply_text = ''

                # ✨ 新加：累积 AI 回复的流式文本
            if event == 550:
                content = payload_msg.get('content', '')
                if content:
                    self.current_reply_text += content

            if event == 350 and payload_msg.get("tts_type") in ["chat_tts_text", "external_rag"]:
                # 无论is_sending_chat_tts_text状态如何，都在tts_type匹配时重置标志
                while not self.audio_queue.empty():
                    try:
                        self.audio_queue.get_nowait()
                    except queue.Empty:
                        continue
                self.is_sending_chat_tts_text = False

            # ✨ 新增：保存用户的语音识别结果
            if event == 451:
                results = payload_msg.get('results', [])
                for result in results:
                    # 只保存最终结果（非临时结果），通常 is_interim == False
                    if not result.get('is_interim', True):   # 如果没有 is_interim 字段，默认当作临时，避免误存
                        user_text = result.get('text', '')
                        if user_text:
                            print(f"用户说: {user_text}")
                            await self._ensure_conversation()
                            if self.conversation_id and self.db_manager:
                                await self.db_manager.add_message(self.conversation_id, 'user', user_text)
                                # asyncio.create_task(self._try_auto_analysis())

            if event == 351:
                text = payload_msg.get('text', '')
                full_reply = text if text else self.current_reply_text
                if full_reply:
                    print(f"AI 回复: {full_reply}")
                    await self._ensure_conversation()
                    if self.conversation_id and self.db_manager:
                        await self.db_manager.add_message(self.conversation_id, 'AI', full_reply)
                        # asyncio.create_task(self._try_auto_analysis())
                    self.current_reply_text = ''   

            if event == 459:
                self.is_user_querying = False
                if random.randint(0, 100000)%1000 == 0:
                    self.is_sending_chat_tts_text = True
                    asyncio.create_task(self.trigger_chat_tts_text())
                    asyncio.create_task(self.trigger_chat_rag_text())

            # 当收到结束事件时，发送累积的完整音频数据（分块发送）
            if event == 359:
                # 保存可能残留的 AI 文本
                if self.current_reply_text:
                    await self._ensure_conversation()
                    if self.conversation_id and self.db_manager:
                        await self.db_manager.add_message(self.conversation_id, 'AI', self.current_reply_text)
                    self.current_reply_text = ''
                print("收到音频结束事件，发送剩余音频数据")
                # 发送累积缓冲区中剩余的数据（即使不足480字节）
                if len(self.accumulated_buffer) > 0:
                    # 直接发送剩余数据给单片机
                    await asyncio.gather(
                        *[conn.send(self.accumulated_buffer) for conn in self.esp_server.active_connections],
                        return_exceptions=True
                    )
                    self.accumulated_buffer = b''
                
                # 发送结束通知
                await self.send_audio_end_notification()
                
                # 重置累积状态
                self.current_audio_buffer = b''
                self.is_audio_accumulating = False

        elif response['message_type'] == 'SERVER_ERROR':
            print(f"服务器错误: {response['payload_msg']}")
            raise Exception("服务器错误")
        
    async def start_real_time_sending(self):
        """开始实时音频发送"""
        if self.real_time_sending:
            return
        
        self.real_time_sending = True
        # 发送音频开始通知
        await self.send_audio_start_notification()

    async def stop_real_time_sending(self):
        """停止实时音频发送"""
        if not self.real_time_sending:
            return
        
        self.real_time_sending = False

    async def send_audio_start_notification(self):
        """发送音频开始通知"""
        if not self.esp_server or not self.esp_server.active_connections:
            return
        
        start_notification = {
            "type": "audio_start",
            "timestamp": int(time.time()),
            "message": "开始实时接收音频数据"
        }
        start_json = json.dumps(start_notification)
        await asyncio.gather(
            *[conn.send(start_json) for conn in self.esp_server.active_connections],
            return_exceptions=True
        )
        print("已发送音频开始通知到单片机")

    async def send_audio_end_notification(self):
        """发送音频结束通知"""
        if not self.esp_server or not self.esp_server.active_connections:
            return
        
        end_notification = {
            "type": "audio_end",
            "timestamp": int(time.time()),
            "message": "音频数据接收完成"
        }
        end_json = json.dumps(end_notification)
        await asyncio.gather(
            *[conn.send(end_json) for conn in self.esp_server.active_connections],
            return_exceptions=True
        )
        print("已发送音频结束通知到单片机")

    async def restart_receive_loop(self):
        """重启接收循环，用于esp_websocket_server.py调用"""
        print("重启接收循环...")  
        # 取消现有接收循环任务（如果存在）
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
                continue
        
        # 6. 重启接收循环
        self._receive_loop_task = asyncio.create_task(self.receive_loop())
        print("接收循环已重启")

    def _keyboard_signal(self, sig, frame):
        print(f"receive keyboard Ctrl+C")
        self.stop()

# stop 方法改为异步
    async def stop(self):
        self.is_recording = False
        self.is_playing = False
        self.is_running = False
        # 结束会话
        if self.conversation_id and self.db_manager:
            try:
                await self.db_manager.end_conversation(self.conversation_id)
            except Exception as e:
                print(f"结束会话失败: {e}")

    async def receive_loop(self):
        try:
            while True:
                response = await self.client.receive_server_response()
                await self.handle_server_response(response)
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
                if 'event' in response and response['event'] == 350 and response['payload_msg'].get("tts_type") == "chat_tts_text":
                    content = response['payload_msg'].get("content", "")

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
            # 删除OGG文件关闭相关代码
            pass

    def input_listener(self, input_queue):
        """监听文本输入"""
        try:
            while True:
                # 读取输入（这会阻塞线程）
                user_input = input()
                # 将输入放入队列
                input_queue.put(user_input)
        except EOFError:
            # 输入流关闭
            input_queue.put(None)

    async def trigger_chat_tts_text(self):
        """触发chat_tts_text事件"""
        # 这里可以添加触发逻辑
        pass

    async def trigger_chat_rag_text(self):
        """触发chat_rag_text事件"""
        # 这里可以添加触发逻辑
        pass

    async def process_audio_file_input(self, audio_file_path: str):
        """处理音频文件输入"""
        if not audio_file_path:
            print("音频文件路径不能为空")
            return

        # 打开音频文件
        try:
            with wave.open(audio_file_path, 'rb') as wf:
                # 获取音频参数
                channels = wf.getnchannels()
                sample_width = wf.getsampwidth()
                sample_rate = wf.getframerate()
                num_frames = wf.getnframes()

                print(f"音频文件信息：通道数={channels}, 采样宽度={sample_width}, 采样率={sample_rate}, 总帧数={num_frames}")

                # 发送Hello消息
                await self.client.say_hello()
                await self.say_hello_over_event.wait()

                # 发送音频数据
                chunk_size = config.input_audio_config["chunk"]
                data = wf.readframes(chunk_size)
                while data:
                    await self.client.task_request(data)
                    await asyncio.sleep(0.01)  # 控制发送速度
                    data = wf.readframes(chunk_size)

                print(f"音频文件处理完成，等待服务器响应...")
        except Exception as e:
            print(f"处理音频文件时出错: {e}")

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
            # 删除OGG文件关闭相关代码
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
