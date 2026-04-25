import asyncio
import argparse

import config
from audio_manager import DialogSession
from esp_websocket_server import ESPWebSocketServer

from db_manager import AsyncMySQLManager   # 新增

async def main() -> None:
    parser = argparse.ArgumentParser(description="Real-time Dialog Client")
    parser.add_argument("--format", type=str, default="pcm", help="The audio format (e.g., pcm, pcm_s16le).")
    parser.add_argument("--audio", type=str, default="", help="audio file send to server, if not set, will use microphone input.")
    parser.add_argument("--mod",type=str,default="audio",help="Use mod to select plain text input mode or audio mode, the default is audio mode")
    parser.add_argument("--recv_timeout",type=int,default=10,help="Timeout for receiving messages,value range [10,120]")
    parser.add_argument("--use-microphone", action="store_true", help="Use computer microphone instead of ESP device audio")

    args = parser.parse_args()

    # ---------- 初始化数据库连接池 ----------
    db_manager = AsyncMySQLManager(config.db_config)
    await db_manager.ensure_database()
    await db_manager.create_pool()
    # 同步初始化（建表）
    await db_manager.init_tables()

    # 创建对话会话
    # 默认使用ESP音频输入，只有明确指定--use-microphone时才使用麦克风
    session = DialogSession(ws_config=config.ws_connect_config, output_audio_format=args.format, 
                          audio_file_path=args.audio, mod=args.mod, recv_timeout=args.recv_timeout,
                          use_microphone=args.use_microphone)  # 传递参数
    
    # 创建并启动ESP WebSocket服务器
    esp_server = ESPWebSocketServer(host='0.0.0.0', port=8765)

    esp_server.db_manager = db_manager   # 新增属性
    
    # 设置ESP服务器引用到会话中
    session.set_esp_server(esp_server)
    session.db_manager = db_manager   # 将数据库管理器注入到会话中，以便在需要时使用数据库功能

    # 将数据库管理器注入到需要数据库的组件（示例：session.db = db_manager）
    # 此处属于设计扩展，可按需传递
    
    # 定义服务器任务
    async def start_server():
        try:
            await esp_server.start(session)
        except Exception as e:
            print(f"ESP WebSocket服务器启动失败: {e}")
    
    # 定义客户端任务
    async def start_client():
        try:
            await session.start()
        except Exception as e:
            print(f"对话客户端启动失败: {e}")
    
    # 同时运行服务器和客户端任务
    # 使用gather来运行两个任务，并设置return_exceptions=True以便一个任务失败不会影响另一个
    # ---------- 并行运行 ----------
    try:
        await asyncio.gather(
            start_server(),
            start_client(),
            return_exceptions=True
        )
    finally:
        # 清理资源
        await db_manager.close_pool()

if __name__ == "__main__":
    asyncio.run(main())