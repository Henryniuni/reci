#!/usr/bin/env python3
"""Alify Web Server — 抖音热词分析 Web 界面"""

from flask import Flask, Response, request, jsonify, send_file
import threading, queue, json, uuid, time, re, io, sys, subprocess
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from hotword import transcribe, analyze, MC_DIR, OUTPUT_DIR
import db as DB

DB.init_db()

app = Flask(__name__, static_folder='static', static_url_path='')
jobs = {}  # job_id -> {queue, status, result, run_id}

# ── 停用词 ────────────────────────────────────────────────────────
STOPWORDS = {
    '的','了','在','是','我','有','和','就','不','人','都','一','一个',
    '上','也','很','到','说','要','去','你','会','着','没有','看','好',
    '自己','这','那','里','就是','但是','因为','所以','如果','虽然','还是',
    '对','我们','他们','她们','这个','那个','什么','怎么','为什么','可以',
    '这样','那样','一样','还','而且','但','或者','已经',
    '只','又','再','更','最','非常','真的','特别','超','好像','感觉',
    '然后','所以','但是','不过','况且','何况','可是','然而',
    '一下','一点','一些','有点','有些','这些','那些','其实','其中','之后',
    '之前','同时','一直','一定','一般','关于','通过','对于','由于',
    '虽然','即使','除了','除非','只要','只有','无论','不管',
    '它','他','她','不是','没有','可能','应该',
    '需要','希望','觉得','知道','以为','认为','想到','听说',
    '今天','明天','昨天','现在','以后','最近','平时',
    '哈哈','啊','哦','嗯','呢','吧','啦','哇','喔','诶',
    '大家','朋友','小姐姐','宝宝','宝贝','姐妹','妹子',
    '来','让','给','把','被','从','向','往','按','用','以',
    '比','跟','同','与','及','或','而','且','然','则',
    '产品','使用','效果','感觉','真的','这个','那个','已经','比较',
    '可以','需要','一定','非常','特别','超级','真的',
}

# ── 词频统计（jieba） ─────────────────────────────────────────────
def count_words_jieba(transcripts: list) -> list:
    try:
        import jieba
        jieba.setLogLevel(60)
    except ImportError:
        return []

    word_count = {}
    all_text = ' '.join(t['transcript'] for t in transcripts)
    for word in jieba.cut(all_text):
        word = word.strip()
        if (len(word) >= 2 and word not in STOPWORDS
                and not word.isdigit()
                and not re.match(r'^[a-zA-Z\s]+$', word)):
            word_count[word] = word_count.get(word, 0) + 1

    return sorted(
        [{'word': w, 'count': c} for w, c in word_count.items() if c >= 2],
        key=lambda x: -x['count']
    )[:50]

# ── 热门语句提取 ─────────────────────────────────────────────────
def extract_phrases(transcripts: list) -> list:
    # 统计每个语句出现的视频数（跨视频）
    phrase_videos: dict[str, set] = {}
    # 同时统计总出现次数（含同一视频重复）
    phrase_total: dict[str, int] = {}
    for t in transcripts:
        vid = t['id']
        seen = set()
        for s in re.split(r'[，。！？,.!?\s]+', t['transcript']):
            s = s.strip()
            if 8 <= len(s) <= 40:
                phrase_total[s] = phrase_total.get(s, 0) + 1
                if s not in seen:
                    seen.add(s)
                    phrase_videos.setdefault(s, set()).add(vid)

    # 优先返回跨多视频的，若不足则补充单视频高频的
    results = []
    for p, vids in phrase_videos.items():
        results.append({'phrase': p, 'count': len(vids), 'total': phrase_total[p]})

    # 先按跨视频数降序，相同则按总次数降序
    results.sort(key=lambda x: (-x['count'], -x['total']))

    # 至少返回 10 条（降低跨视频要求）
    top = [r for r in results if r['count'] >= 2]
    if len(top) < 10:
        singles = [r for r in results if r['count'] == 1 and r['total'] >= 1]
        singles.sort(key=lambda x: -x['total'])
        top = top + singles[:max(0, 15 - len(top))]

    return top[:25]

# ── 解析 Kimi 输出 ────────────────────────────────────────────────
def parse_kimi_sections(text: str) -> dict:
    def grab(pattern):
        m = re.search(pattern, text, re.DOTALL)
        return m.group(1).strip() if m else ''

    hooks_raw  = grab(r'##\s*二[、.].*?钩子话术(.*?)(?=##\s*三|$)')
    pattern_raw = grab(r'##\s*五[、.].*?营销套路(.*?)$')

    def parse_list(raw):
        items = []
        for line in raw.split('\n'):
            line = re.sub(r'^[\d\-\*\.\s「"\'【\(（]+', '', line)
            line = re.sub(r'[」"\'】\)）\s]+$', '', line).strip()
            if len(line) >= 5:
                items.append(line)
        return items

    return {
        'hooks':    parse_list(hooks_raw)[:10],
        'patterns': parse_list(pattern_raw)[:5],
    }

# ── Pipeline 线程 ────────────────────────────────────────────────
def run_pipeline(job_id: str, keyword: str, pages: int, max_videos: int):
    q = jobs[job_id]['queue']

    def emit(etype, **kw):
        q.put({'type': etype, **kw})

    def strip_ansi(s):
        return re.sub(r'\x1b\[[0-9;]*[mGKHF]', '', s)

    def crawl_stream(keyword, pages):
        """更新 config 并用 Popen 实时流式输出 MediaCrawler 日志"""
        config_path = MC_DIR / 'config' / 'base_config.py'
        content = config_path.read_text()
        content = re.sub(r'^KEYWORDS = ".*?"', f'KEYWORDS = "{keyword}"', content, flags=re.MULTILINE)
        content = re.sub(r'^SAVE_DATA_OPTION = ".*?"', 'SAVE_DATA_OPTION = "json"', content, flags=re.MULTILINE)
        content = re.sub(r'^LOGIN_TYPE = ".*?"', 'LOGIN_TYPE = "cookie"', content, flags=re.MULTILINE)
        content = re.sub(r'^CRAWLER_MAX_NOTES_COUNT = \d+', f'CRAWLER_MAX_NOTES_COUNT = {pages * 20}', content, flags=re.MULTILINE)
        config_path.write_text(content)

        # 把旧文件临时移走，让 MediaCrawler 从空白开始写入新关键词数据
        today = datetime.now().strftime('%Y-%m-%d')
        data_file = MC_DIR / 'data' / 'douyin' / 'json' / f'search_contents_{today}.json'
        backup_file = data_file.with_suffix('.bak')

        old_videos = []
        if data_file.exists():
            try:
                old_videos = json.loads(data_file.read_text(encoding='utf-8'))
            except Exception:
                pass
            data_file.rename(backup_file)  # 临时隐藏

        proc = subprocess.Popen(
            [sys.executable, '-u', 'main.py', '--platform', 'dy', '--lt', 'cookie', '--type', 'search'],
            cwd=str(MC_DIR),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, bufsize=1, encoding='utf-8', errors='replace'
        )

        # 关键词过滤：只展示有意义的行
        SHOW_KW = ['search', 'note', 'video', 'save', 'crawl', 'login', 'cookie',
                   '搜索', '抓取', '保存', '获取', '视频', '登录', '完成', '开始',
                   '数量', '成功', '失败', 'error', 'Error', '错误', 'warning']

        start = time.time()
        last_beat = start
        note_count = 0

        for raw in proc.stdout:
            line = strip_ansi(raw.rstrip())
            if not line:
                continue

            # 解析抖音视频数量
            m = re.search(r'(\d+)\s*(条|个|note|video)', line, re.IGNORECASE)
            if m:
                note_count = max(note_count, int(m.group(1)))

            is_err = any(w in line for w in ['error', 'Error', 'ERROR', 'Traceback', '错误', '失败'])
            is_rel = any(w in line for w in SHOW_KW)

            if is_err:
                emit('log', level='error', message=f'  {line[:200]}')
            elif is_rel:
                # aweme_list 行完整显示（含结果数量）
                limit = 200 if 'aweme_list' in line else 120
                short = line[:limit] + ('…' if len(line) > limit else '')
                emit('log', level='info', message=f'  {short}')

            # 心跳：每 12 秒输出一次等待提示
            now = time.time()
            if now - last_beat >= 12:
                elapsed = int(now - start)
                tip = f'⏳ 搜索进行中… 已运行 {elapsed}s'
                if note_count:
                    tip += f'，已采集约 {note_count} 条'
                emit('log', level='info', message=tip)
                last_beat = now

        proc.wait()

        # 读取本次新抓的数据
        new_videos = []
        if data_file.exists():
            try:
                new_videos = json.loads(data_file.read_text(encoding='utf-8'))
                emit('log', level='info', message=f'  数据文件读取：{len(new_videos)} 条原始记录')
            except Exception as e:
                emit('log', level='error', message=f'  数据文件读取失败：{e}')
        else:
            emit('log', level='warn', message=f'  数据文件未生成（MediaCrawler 未写入）')

        # 把旧数据合并回文件（旧 + 新，按 aweme_id 去重）
        merged = {v['aweme_id']: v for v in old_videos if isinstance(v, dict)}
        for v in new_videos:
            if isinstance(v, dict) and v.get('aweme_id'):
                merged[v['aweme_id']] = v
        try:
            data_file.write_text(json.dumps(list(merged.values()), ensure_ascii=False), encoding='utf-8')
        except Exception:
            pass
        if backup_file.exists():
            backup_file.unlink()

        return new_videos

    # 在数据库中创建本次 run 记录
    run_id = DB.create_run(keyword, pages)
    jobs[job_id]['run_id'] = run_id

    try:
        # Step 1
        emit('log', level='info', message=f'▶ 搜索关键词「{keyword}」，爬取 {pages} 页（约 {pages*20} 条）')
        emit('log', level='info', message=f'  启动 MediaCrawler，请稍等…')
        emit('progress', step=1, label='抓取视频')
        videos = crawl_stream(keyword, pages)
        # 按 aweme_id 去重
        seen_ids: set = set()
        unique_videos = []
        for v in videos:
            vid = v.get('aweme_id')
            if vid and vid not in seen_ids:
                seen_ids.add(vid)
                unique_videos.append(v)
        videos = unique_videos

        DB.update_run(run_id, videos_crawled=len(videos))
        emit('log', level='success', message=f'✓ 抓取完成，共 {len(videos)} 条视频（已去重）')
        if not videos:
            DB.update_run(run_id, status='error')
            emit('error', message='未找到视频，请检查抖音登录状态')
            return

        # Step 2
        emit('log', level='info', message=f'开始转写音频（目标 {min(max_videos, len(videos))} 条）...')
        emit('progress', step=2, label='音频转写')
        transcripts = []
        targets = videos[:max_videos]
        cached_count = 0
        for i, video in enumerate(targets):
            music_url = video.get('music_download_url', '')
            video_url = video.get('video_download_url', '')
            title = (video.get('title') or '').replace('\n', ' ').strip()
            vid_id = video.get('aweme_id', '')

            # 预先存视频元数据（含互动数据）
            def _int(v):
                try: return int(v)
                except: return None
            DB.upsert_video(
                vid_id, title, music_url,
                nickname=video.get('nickname'),
                create_time=_int(video.get('create_time')),
                liked_count=_int(video.get('liked_count')),
                comment_count=_int(video.get('comment_count')),
                share_count=_int(video.get('share_count')),
                collected_count=_int(video.get('collected_count')),
                aweme_url=video.get('aweme_url'),
            )

            emit('log', level='info', message=f'[{i+1}/{len(targets)}] {title[:45]}')
            emit('video_progress', current=i+1, total=len(targets))

            # 优先用音乐URL，没有则用视频URL（原声视频）
            audio_url = music_url or video_url
            if not audio_url:
                emit('log', level='warn', message='  → 无可用音频，跳过')
                continue
            if not music_url and video_url:
                emit('log', level='info', message='  → 无背景音乐，改用视频原声')

            # 命中缓存则跳过转写
            cached = DB.get_cached_transcript(vid_id)
            if cached:
                emit('log', level='success', message=f'  → 命中缓存 {len(cached)} 字 ⚡')
                transcripts.append({'id': vid_id, 'title': title, 'transcript': cached})
                DB.link_run_video(run_id, vid_id)
                cached_count += 1
            else:
                try:
                    text = transcribe(audio_url)
                except Exception as e:
                    emit('log', level='warn', message=f'  → 转写异常（{type(e).__name__}），跳过')
                    continue
                if text and len(text) > 5:
                    emit('log', level='success', message=f'  → 转写 {len(text)} 字')
                    DB.save_transcript(vid_id, text)
                    DB.link_run_video(run_id, vid_id)
                    transcripts.append({'id': vid_id, 'title': title, 'transcript': text})
                else:
                    emit('log', level='warn', message='  → 转写失败')

            # 每成功一条实时更新右侧热词
            if transcripts:
                hw = count_words_jieba(transcripts)
                hp = extract_phrases(transcripts)
                emit('partial_results', hot_words=hw[:30], hot_phrases=hp)

        cache_tip = f'（{cached_count} 条命中缓存）' if cached_count else ''
        emit('log', level='success', message=f'转写完成，成功 {len(transcripts)} 条 {cache_tip}')
        DB.update_run(run_id, videos_transcribed=len(transcripts))
        if not transcripts:
            DB.update_run(run_id, status='error')
            emit('error', message='无转写结果'); return

        hot_words   = count_words_jieba(transcripts)
        hot_phrases = extract_phrases(transcripts)
        DB.save_word_stats(run_id, hot_words)
        DB.save_phrase_stats(run_id, hot_phrases)

        # Step 3: Kimi
        emit('log', level='info', message='调用 Kimi 进行营销情报分析...')
        emit('progress', step=3, label='AI 营销分析')
        combined = '\n\n'.join(
            f'===视频{i+1}「{t["title"]}」===\n{t["transcript"]}'
            for i, t in enumerate(transcripts)
        )
        kimi_result = analyze(combined, keyword, len(transcripts))
        sections = parse_kimi_sections(kimi_result)
        DB.update_run(run_id, kimi_analysis=kimi_result, status='done')
        emit('log', level='success', message='分析完成！')

        # 保存 JSON（兼容旧流程）
        ts = datetime.now().strftime('%Y%m%d_%H%M%S')
        out_file = OUTPUT_DIR / f'hotword_{keyword}_{ts}.json'
        result = {
            'keyword': keyword, 'crawled_at': ts, 'run_id': run_id,
            'videos_analyzed': len(transcripts),
            'transcripts': transcripts,
            'hot_words': hot_words, 'hot_phrases': hot_phrases,
            'kimi_analysis': kimi_result, 'sections': sections,
        }
        out_file.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
        jobs[job_id].update({'result': result, 'status': 'done'})

        emit('done',
             hot_words=hot_words[:30], hot_phrases=hot_phrases,
             hooks=sections['hooks'], patterns=sections['patterns'],
             kimi_analysis=kimi_result, videos_analyzed=len(transcripts),
             run_id=run_id)

    except Exception as e:
        import traceback
        DB.update_run(run_id, status='error')
        emit('log', level='error', message=f'错误: {e}')
        emit('log', level='error', message=traceback.format_exc())
        emit('error', message=str(e))
        jobs[job_id]['status'] = 'error'

# ── Routes ────────────────────────────────────────────────────────
@app.route('/')
def index():
    return app.send_static_file('index.html')

@app.route('/api/analyze', methods=['POST'])
def start_analyze():
    data = request.json or {}
    keyword = data.get('keyword', '').strip()
    if not keyword:
        return jsonify({'error': '请输入关键词'}), 400
    pages      = max(1, min(int(data.get('pages', 2)), 10))
    max_videos = max(5, min(int(data.get('max_videos', 20)), 50))
    job_id = str(uuid.uuid4())
    jobs[job_id] = {'queue': queue.Queue(), 'status': 'running', 'result': None}
    threading.Thread(target=run_pipeline,
                     args=(job_id, keyword, pages, max_videos),
                     daemon=True).start()
    return jsonify({'job_id': job_id})

@app.route('/api/stream/<job_id>')
def stream(job_id):
    def generate():
        if job_id not in jobs:
            yield f"data: {json.dumps({'type':'error','message':'Not found'})}\n\n"
            return
        q = jobs[job_id]['queue']
        while True:
            try:
                ev = q.get(timeout=60)
                yield f"data: {json.dumps(ev, ensure_ascii=False)}\n\n"
                if ev.get('type') in ('done', 'error'):
                    break
            except queue.Empty:
                yield "data: {\"type\":\"ping\"}\n\n"

    return Response(generate(), mimetype='text/event-stream',
                    headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})

@app.route('/api/download/<job_id>')
def download(job_id):
    if job_id not in jobs or not jobs[job_id].get('result'):
        return jsonify({'error': '结果未就绪'}), 404
    result  = jobs[job_id]['result']
    keyword = result['keyword']
    fmt     = request.args.get('format', 'json')

    if fmt == 'txt':
        lines = [
            'Alify 热词分析报告',
            f'关键词：{keyword}',
            f'分析时间：{result["crawled_at"]}',
            f'分析视频数：{result["videos_analyzed"]}',
            '', '=' * 60, '【热词频次 TOP 30】', '',
        ]
        for item in result.get('hot_words', [])[:30]:
            lines.append(f'  {item["word"]:<12} {item["count"]} 次')
        lines += ['', '=' * 60, '【热门语句】', '']
        for i, item in enumerate(result.get('hot_phrases', []), 1):
            lines.append(f'  {i:2}. {item["phrase"]}  ({item["count"]} 条视频)')
        lines += ['', '=' * 60, '【Kimi 营销分析】', '', result.get('kimi_analysis', '')]
        lines += ['', '=' * 60, '【完整字幕文案】', '']
        for t in result.get('transcripts', []):
            lines += [f'\n--- {t["title"]} ---', t['transcript']]
        buf = io.BytesIO('\n'.join(lines).encode('utf-8'))
        buf.seek(0)
        return send_file(buf, as_attachment=True,
                         download_name=f'alify_{keyword}_{result["crawled_at"]}.txt',
                         mimetype='text/plain; charset=utf-8')
    else:
        buf = io.BytesIO(json.dumps(result, ensure_ascii=False, indent=2).encode('utf-8'))
        buf.seek(0)
        return send_file(buf, as_attachment=True,
                         download_name=f'alify_{keyword}_{result["crawled_at"]}.json',
                         mimetype='application/json')

@app.route('/api/history')
def api_history():
    return jsonify(DB.get_history())

@app.route('/api/keywords')
def api_keywords():
    return jsonify(DB.get_keywords())

@app.route('/api/runs/<keyword>')
def api_runs_for_keyword(keyword):
    return jsonify(DB.get_runs_for_keyword(keyword))

@app.route('/api/run/<int:run_id>')
def api_run_detail(run_id):
    detail = DB.get_run_detail(run_id)
    if not detail:
        return jsonify({'error': 'Not found'}), 404
    return jsonify(detail)

@app.route('/api/compare')
def api_compare():
    a = request.args.get('a', type=int)
    b = request.args.get('b', type=int)
    if not a or not b:
        return jsonify({'error': '需要 a 和 b 两个 run_id'}), 400
    return jsonify(DB.compare_runs(a, b))

@app.route('/api/download/run/<int:run_id>')
def download_run(run_id):
    detail = DB.get_run_detail(run_id)
    if not detail:
        return jsonify({'error': 'Not found'}), 404
    fmt = request.args.get('format', 'txt')
    keyword = detail['keyword']
    if fmt == 'txt':
        lines = [
            'Alify 热词分析报告',
            f'关键词：{keyword}',
            f'分析时间：{detail["run_at"]}',
            f'分析视频数：{detail["videos_transcribed"]}',
            '', '='*60, '【热词频次 TOP 30】', '',
        ]
        for item in detail.get('hot_words', [])[:30]:
            lines.append(f'  {item["word"]:<12} {item["count"]} 次')
        lines += ['', '='*60, '【热门语句】', '']
        for i, item in enumerate(detail.get('hot_phrases', []), 1):
            lines.append(f'  {i:2}. {item["phrase"]}  ({item["count"]} 条视频)')
        lines += ['', '='*60, '【Kimi 营销分析】', '', detail.get('kimi_analysis') or '']
        lines += ['', '='*60, '【完整字幕文案】', '']
        for t in detail.get('transcripts', []):
            lines += [f'\n--- {t["title"]} ---', t.get('transcript', '')]
        buf = io.BytesIO('\n'.join(lines).encode('utf-8'))
        buf.seek(0)
        ts = detail['run_at'][:10].replace('-', '')
        return send_file(buf, as_attachment=True,
                         download_name=f'alify_{keyword}_{ts}.txt',
                         mimetype='text/plain; charset=utf-8')
    else:
        buf = io.BytesIO(json.dumps(detail, ensure_ascii=False, indent=2).encode('utf-8'))
        buf.seek(0)
        return send_file(buf, as_attachment=True,
                         download_name=f'alify_{keyword}_{run_id}.json',
                         mimetype='application/json')

if __name__ == '__main__':
    print('\n' + '='*50)
    print('  Alify 热词分析服务器')
    print('  访问 http://localhost:8899')
    print('='*50 + '\n')
    app.run(host='0.0.0.0', port=8899, debug=False, threaded=True)
