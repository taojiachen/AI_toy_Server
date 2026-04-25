import os
import asyncio
import argparse
from volcenginesdkarkruntime import Ark
from dotenv import load_dotenv
import db_manager
from db_manager import AsyncMySQLManager
import config

load_dotenv()

# 从环境变量获取 API KEY（与 Chat 模型共用或单独配置）
CHAT_API_KEY = os.getenv('CHAT_API_KEY')
if not CHAT_API_KEY:
    raise RuntimeError("请在 .env 文件中设置 CHAT_API_KEY")

client = Ark(
    base_url='https://ark.cn-beijing.volces.com/api/v3',
    api_key=CHAT_API_KEY,
)

# ------------------- 对话上下文总结函数 -------------------
async def summarize_dialog_context(mac: str, limit: int, db: AsyncMySQLManager):
    """从数据库读取最近对话，调用大模型总结，存储到最新会话的 summary_context"""
    # 1. 获取对话记录
    dialog_lines = await db.get_recent_messages_by_device(mac, limit)
    if not dialog_lines:
        print("没有找到对话记录，无法生成总结。")
        return

    dialog_text = "\n".join([f"{msg['role']}: {msg['content']}" for msg in dialog_lines])

    # 2. 构建总结提示词
    summarize_prompt = f"""你是一个专业的对话摘要助手。下面是一个儿童与AI助手之间的一段连续对话记录。请仔细阅读所有消息，提取并总结出以下关键信息，以便未来AI能继续亲切、连贯地与孩子互动。

请务必包含（如果对话中出现了）：
- 孩子的姓名或昵称
- 年龄（或大概的年龄段）
- 性格特点（根据语气、问题类型、反应推断）
- 兴趣爱好（反复提到的话题，如恐龙、画画、宇宙等）
- 重要经历或事件（如生日、宠物、学校活动、家庭信息等）
- 常用表达方式或口头禅
- 其他任何有助于建立信任和延续感的细节

总结要求：
- 用第三人称，风格温暖自然，像一份小朋友的“熟人档案”
- 只输出总结内容，不要任何额外说明或标题
- 字数控制在 500 字以内
- 如果某项信息对话中没有提及，就跳过，不要编造

对话记录如下：
{dialog_text}"""

    # 3. 调用模型
    print("正在调用大模型生成对话上下文总结...")
    response = client.responses.create(
        model="deepseek-v3-2-251201",
        input=[{"role": "user", "content": summarize_prompt}],
    )

    summary_text = ""
    if response.output:
        for item in response.output:
            if hasattr(item, 'content'):
                for content_part in item.content:
                    if content_part.type == 'output_text':
                        summary_text += content_part.text

    if not summary_text.strip():
        print("❌ 生成总结失败，未得到有效文本。")
        return

    print(f"✅ 总结生成成功（前100字）：{summary_text.strip()[:100]}...")

    # 4. 存储到数据库（最新会话的 summary_context）
    # 获取或创建该设备的最新会话
    conversation = await db.get_device_latest_conversation(mac)
    if conversation:
        conv_id = conversation['id']
    else:
        # 如果设备没有任何会话，先创建一个
        print("设备尚无会话记录，正在创建新会话...")
        conv_id = await db.create_conversation(mac)

    await db.update_conversation_summary(conv_id, summary_text.strip())
    print(f"📝 总结已存入会话 ID {conv_id} 的 summary_context 字段。")

# ------------------- 人物画像生成函数 -------------------
def build_persona_prompt(dialog_lines: list, task_stats: dict) -> str:
    """构建完整的画像分析提示词，空数据时自动补默认值"""
    # 对话部分
    if dialog_lines:
        dialog_text = "\n".join([f"{msg['role']}: {msg['content']}" for msg in dialog_lines])
    else:
        dialog_text = "暂无对话记录（孩子刚刚开始使用）"

    # 任务数据部分，保证所有值非 None
    avg_health = task_stats.get("avg_health", 100) or 100
    avg_satiety = task_stats.get("avg_satiety", 100) or 100
    avg_cleanliness = task_stats.get("avg_cleanliness", 100) or 100

    overall_completion = round((avg_health + avg_satiety + avg_cleanliness) / 3, 1)

    health_on_time = task_stats.get("health_on_time", 0) or 0
    satiety_on_time = task_stats.get("satiety_on_time", 0) or 0
    cleanliness_on_time = task_stats.get("cleanliness_on_time", 0) or 0
    on_time_rate = round((health_on_time + satiety_on_time + cleanliness_on_time) / 3 * 100, 1)

    record_count = task_stats.get("record_count", 0) or 0

    # 任务偏好推理
    if avg_health < avg_satiety and avg_health < avg_cleanliness:
        pref = "更关注宠物健康"
    elif avg_satiety < avg_cleanliness:
        pref = "更关注宠物饱食"
    elif avg_cleanliness < avg_satiety:
        pref = "更关注宠物清洁"
    else:
        pref = "均衡照顾宠物"

    task_data_text = (
        f"- 整体完成率：{overall_completion}%（基于健康/饱食/清洁度平均值）\n"
        f"- 按时完成率：{on_time_rate}%（各指标按时维持率）\n"
        f"- 任务类型偏好：{pref}\n"
        f"- 近期状态记录次数：{record_count} 次"
    )

    prompt = f"""【角色设定】
你是一位擅长用童话意象解读儿童心理的发展心理学家。
【任务】
我会给你一份儿童的AI对话记录和任务完成数据。请你先自行分析出：高频情感词、高频话题、性格特征与行为模式，然后生成一份可用于AI绘画转化的“儿童人物画像”。画像必须用连续、生动、具象的语言写出，略带诗意，包含以下内容：
1. 核心性格（2-3个词 + 简短行为依据）
2. 情感底色（整体基调 + 反复出现的情绪关键词）
3. 兴趣宇宙（3-5个话题领域及其独特视角）
4. 行为风格（结合完成率/按时率/案例说明模式，如谨慎规划型、冲动探索型、完美主义型等）
5. 象征性视觉符号（最能代表孩子的3个具象象征物，如“一只抱着问号的机械狐狸”）
【对话记录】
{dialog_text}

【任务数据】
{task_data_text}
"""
    return prompt


async def main():
    parser = argparse.ArgumentParser(description="生成儿童人物画像或总结对话上下文")
    parser.add_argument("--mac", type=str, default=os.getenv("DEVICE_MAC", ""),
                        help="目标设备的 MAC 地址")
    parser.add_argument("--limit", type=int, default=100,
                        help="获取最近多少条对话记录")
    parser.add_argument("--summarize", action="store_true",
                        help="总结对话上下文并存储到数据库，而非生成人物画像")
    args = parser.parse_args()

    if not args.mac:
        raise RuntimeError("请通过 --mac 或环境变量 DEVICE_MAC 指定设备 MAC 地址")

    # 初始化数据库
    db = AsyncMySQLManager(config.db_config)
    await db.ensure_database()
    await db.create_pool()
    await db.init_tables()

    try:
        # ---- 总结模式 ----
        if args.summarize:
            await summarize_dialog_context(args.mac, args.limit, db)
            return

        # ---- 人物画像生成模式 ----
        dialog_lines = await db.get_recent_messages_by_device(args.mac, args.limit)
        print(f"已获取 {len(dialog_lines)} 条对话记录")
        task_stats = await db.get_task_statistics(args.mac)
        print(f"任务统计：{task_stats}")
        prompt = build_persona_prompt(dialog_lines, task_stats)
        print("提示词组装完成，准备调用模型...")
        response = client.responses.create(
            model="deepseek-v3-2-251201",
            input=[{"role": "user", "content": prompt}],
        )
        output_text = ""
        if response.output:
            for item in response.output:
                if hasattr(item, 'content'):
                    for content_part in item.content:
                        if content_part.type == 'output_text':
                            output_text += content_part.text
        if not output_text:
            print("未获取到有效文本")
            return
        print(f"生成的人物画像（前200字）: {output_text[:200]}...")
        device = await db.get_device_by_mac(args.mac)
        if device:
            await db.update_persona(args.mac, output_text)
            print(f"人物画像已存入设备 {args.mac}")
        else:
            print(f"设备 {args.mac} 不存在，请先注册设备")
    finally:
        await db.close_pool()

if __name__ == "__main__":
    asyncio.run(main())