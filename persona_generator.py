import os
from volcenginesdkarkruntime import Ark
from dotenv import load_dotenv

load_dotenv()  # 自动读取 .env 文件，加载到环境变量

# 从环境变量中获取您的API KEY，配置方法见：https://www.volcengine.com/docs/82379/1399008
api_key = os.getenv('CHAT_API_KEY')

client = Ark(
    base_url='https://ark.cn-beijing.volces.com/api/v3',
    api_key=api_key,
)

tools = [{
    # "type": "web_search",
    "max_keyword": 2,
}]

# 创建一个对话请求
response = client.responses.create(
    model="deepseek-v3-2-251201",
    input=[{"role": "user", "content": """【角色设定】
你是一位擅长用童话意象解读儿童心理的发展心理学家。
【任务】
我会给你一份儿童的AI对话记录和任务完成数据。请你先自行分析出：高频情感词、高频话题、性格特征与行为模式，然后生成一份可用于AI绘画转化的“儿童人物画像”。画像必须用连续、生动、具象的语言写出，略带诗意，包含以下内容：
1. 核心性格（2-3个词 + 简短行为依据）
2. 情感底色（整体基调 + 反复出现的情绪关键词）
3. 兴趣宇宙（3-5个话题领域及其独特视角）
4. 行为风格（结合完成率/按时率/案例说明模式，如谨慎规划型、冲动探索型、完美主义型等）
5. 象征性视觉符号（最能代表孩子的3个具象象征物，如“一只抱着问号的机械狐狸”）
【对话记录】

【任务数据】

"""}],
    # tools=tools,
)

print(response)