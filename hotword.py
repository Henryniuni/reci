#!/usr/bin/env python3
"""
抖音关键词热词分析工具 (Alify HotWord Pipeline)
用法: python3 hotword.py --keyword 百雀羚 [--max-videos 15] [--pages 1]
"""
import argparse, json, os, re, sys, time, urllib.request
from datetime import datetime
from pathlib import Path

# ── 配置 ──────────────────────────────────────────────────────────
import os
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass  # dotenv 未安装时直接读系统环境变量

DASHSCOPE_KEY = os.environ.get('DASHSCOPE_KEY', '')
KIMI_KEY      = os.environ.get('KIMI_KEY', '')
MC_DIR        = Path(os.environ.get('MC_DIR', ''))
OUTPUT_DIR    = Path(__file__).parent / 'output'
OUTPUT_DIR.mkdir(exist_ok=True)

# ── Step 1: 关键词搜索（MediaCrawler） ───────────────────────────
def crawl_keyword(keyword: str, pages: int = 1) -> list:
    """用 MediaCrawler 搜索关键词，返回 video 列表"""
    import subprocess

    config_path = MC_DIR / 'config' / 'base_config.py'
    content = config_path.read_text()
    content = re.sub(r'^KEYWORDS = ".*?"', f'KEYWORDS = "{keyword}"', content, flags=re.MULTILINE)
    content = re.sub(r'^SAVE_DATA_OPTION = ".*?"', 'SAVE_DATA_OPTION = "json"', content, flags=re.MULTILINE)
    content = re.sub(r'^LOGIN_TYPE = ".*?"', 'LOGIN_TYPE = "cookie"', content, flags=re.MULTILINE)
    content = re.sub(r'^CRAWLER_MAX_NOTES_COUNT = \d+', f'CRAWLER_MAX_NOTES_COUNT = {pages * 20}', content, flags=re.MULTILINE)
    config_path.write_text(content)

    result = subprocess.run(
        [sys.executable, 'main.py', '--platform', 'dy', '--lt', 'cookie', '--type', 'search'],
        cwd=MC_DIR, capture_output=True, text=True, timeout=300
    )

    today = datetime.now().strftime('%Y-%m-%d')
    data_file = MC_DIR / 'data' / 'douyin' / 'json' / f'search_contents_{today}.json'
    if data_file.exists():
        return json.loads(data_file.read_text(encoding='utf-8'))
    print(f'[crawl] Data file not found. stderr: {result.stderr[-500:]}')
    return []

# ── Step 2: 音频转写（Paraformer） ───────────────────────────────
def transcribe(audio_url: str) -> str | None:
    """提交 Paraformer 异步任务并等待结果"""
    req = urllib.request.Request(
        'https://dashscope.aliyuncs.com/api/v1/services/audio/asr/transcription',
        json.dumps({
            'model': 'paraformer-v2',
            'input': {'file_urls': [audio_url]},
            'parameters': {'language_hints': ['zh']}
        }).encode(),
        headers={'Authorization': f'Bearer {DASHSCOPE_KEY}',
                 'Content-Type': 'application/json',
                 'X-DashScope-Async': 'enable'}
    )
    resp = json.loads(urllib.request.urlopen(req, timeout=15).read())
    task_id = resp.get('output', {}).get('task_id')
    if not task_id:
        return None

    for _ in range(30):
        time.sleep(4)
        try:
            poll = urllib.request.Request(
                f'https://dashscope.aliyuncs.com/api/v1/tasks/{task_id}',
                headers={'Authorization': f'Bearer {DASHSCOPE_KEY}'}
            )
            out = json.loads(urllib.request.urlopen(poll, timeout=15).read()).get('output', {})
        except Exception:
            continue  # 网络抖动，重试
        if out.get('task_status') == 'SUCCEEDED':
            results = out.get('results', [])
            if results:
                t_url = results[0].get('transcription_url')
                if t_url:
                    try:
                        data = json.loads(urllib.request.urlopen(t_url, timeout=15).read())
                        sentences = data.get('transcripts', [{}])[0].get('sentences', [])
                        return ' '.join(s.get('text', '') for s in sentences)
                    except Exception:
                        return None
            return None
        elif out.get('task_status') in ('FAILED', 'CANCELLED'):
            return None
    return None

# ── Step 3: 热词分析（Kimi） ─────────────────────────────────────
def analyze(combined_text: str, keyword: str, n_videos: int) -> str:
    req = urllib.request.Request(
        'https://api.moonshot.cn/v1/chat/completions',
        json.dumps({
            'model': 'moonshot-v1-8k',
            'messages': [{
                'role': 'user',
                'content': f'''你是一名抖音内容营销分析师。

以下是抖音「{keyword}」关键词搜索到的 {n_videos} 条视频的语音字幕，请做深度营销情报分析。

{combined_text[:5500]}

输出格式：

## 一、TOP 20 高频热词
（词 / 出现频次，按频次排序）

## 二、TOP 10 钩子话术
（最能吸引点击/完播的开场、痛点、反转句型）

## 三、核心卖点词
（功效、成分、使用场景的高频词，说明出现频次）

## 四、情感共鸣词
（引发用户情感共鸣的表达，如"好好爱自己"）

## 五、营销套路总结
（3～5条，描述该品牌/话题在抖音的内容营销规律）'''
            }],
            'temperature': 0.3
        }).encode(),
        headers={'Authorization': f'Bearer {KIMI_KEY}', 'Content-Type': 'application/json'}
    )
    return json.loads(urllib.request.urlopen(req, timeout=60).read()) \
               .get('choices', [{}])[0].get('message', {}).get('content', '')

# ── Main ─────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description='抖音热词分析')
    parser.add_argument('--keyword', '-k', required=True, help='搜索关键词')
    parser.add_argument('--max-videos', '-n', type=int, default=15, help='最多分析视频数（默认15）')
    parser.add_argument('--pages', '-p', type=int, default=1, help='爬取页数（默认1）')
    parser.add_argument('--skip-crawl', action='store_true', help='跳过爬取，使用已有数据')
    args = parser.parse_args()

    keyword = args.keyword
    print(f'\n{"="*60}')
    print(f'  Alify 热词分析 | 关键词：{keyword}')
    print(f'{"="*60}\n')

    # Step 1
    if not args.skip_crawl:
        print(f'[1/3] 搜索抖音关键词「{keyword}」...')
        videos = crawl_keyword(keyword, args.pages)
        print(f'      抓取到 {len(videos)} 条视频')
    else:
        today = datetime.now().strftime('%Y-%m-%d')
        data_file = MC_DIR / 'data' / 'douyin' / 'json' / f'search_contents_{today}.json'
        videos = json.loads(data_file.read_text()) if data_file.exists() else []
        print(f'[1/3] 使用已有数据，{len(videos)} 条视频')

    if not videos:
        print('没有视频数据，退出')
        sys.exit(1)

    # Step 2
    print(f'\n[2/3] 转写音频（最多 {args.max_videos} 条）...')
    transcripts = []
    for i, video in enumerate(videos[:args.max_videos]):
        music_url = video.get('music_download_url', '')
        title = video.get('title', '').replace('\n', ' ')[:60]
        vid_id = video.get('aweme_id', '')
        if not music_url:
            print(f'  [{i+1:2d}] {vid_id} 无音频URL，跳过')
            continue
        print(f'  [{i+1:2d}] {title[:50]}')
        text = transcribe(music_url)
        if text and len(text) > 5:
            print(f'        ✓ {len(text)} 字')
            transcripts.append({'id': vid_id, 'title': title, 'transcript': text})
        else:
            print(f'        ✗ 转写失败')

    print(f'\n      成功转写：{len(transcripts)} 条')

    if not transcripts:
        print('无转写结果，退出')
        sys.exit(1)

    # Step 3
    print(f'\n[3/3] Kimi 热词分析...')
    combined = '\n\n'.join([f'===视频{i+1}「{t["title"]}」===\n{t["transcript"]}'
                             for i, t in enumerate(transcripts)])
    analysis = analyze(combined, keyword, len(transcripts))

    # Output
    print(f'\n{"="*60}')
    print(f'  热词分析结果')
    print(f'{"="*60}')
    print(analysis)

    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    out_file = OUTPUT_DIR / f'hotword_{keyword}_{ts}.json'
    out_file.write_text(json.dumps({
        'keyword': keyword,
        'crawled_at': ts,
        'videos_analyzed': len(transcripts),
        'transcripts': transcripts,
        'hotword_analysis': analysis
    }, ensure_ascii=False, indent=2), encoding='utf-8')
    print(f'\n结果已保存：{out_file}')

if __name__ == '__main__':
    main()
