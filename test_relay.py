import argparse, datetime, json, math, os, platform, time, urllib.request, urllib.error
from pathlib import Path

p=argparse.ArgumentParser()
p.add_argument('--config', required=True)
a=p.parse_args()
cfg={}
for line in Path(a.config).read_text(encoding='utf-8-sig').splitlines():
    if '=' in line and not line.lstrip().startswith('#'):
        k,v=line.split('=',1);cfg[k.strip()]=v.strip().strip('\"').strip("'")
key=cfg['TEST_API_KEY']
base=cfg['TEST_BASE_URL'].rstrip('/')
api=base if base.endswith('/v1') else base+'/v1'
model=cfg['TEST_MODEL']
if model.lower().replace(' ','-')=='gpt-6.3-astra':model='gpt-6.3-astra'
out=Path('results')/datetime.datetime.now().strftime('%Y%m%d-%H%M%S')
out.mkdir(parents=True,exist_ok=False)
records=[]

def clean(x):
    if isinstance(x,str):return x.replace(key,'[REDACTED]')
    if isinstance(x,list):return [clean(v) for v in x]
    if isinstance(x,dict):return {k:clean(v) for k,v in x.items()}
    return x

def save():
    (out/'requests.json').write_text(json.dumps(clean(records),ensure_ascii=False,indent=2),encoding='utf-8')

def call(kind,body,stream=False):
    endpoint='/responses' if kind.startswith('responses') else '/chat/completions'
    rec={'test':kind,'started_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'endpoint':endpoint,'request':body,'status':None,'first_text_s':None,'complete':False,'text':'','usage':None,'events':[]}
    start=time.perf_counter()
    request=urllib.request.Request(api+endpoint,data=json.dumps(body).encode(),headers={'Authorization':'Bearer '+key,'Content-Type':'application/json','Accept':'text/event-stream' if stream else 'application/json','User-Agent':'menghuan-api-test/1.0'})
    data=None
    try:
        with urllib.request.urlopen(request,timeout=45) as r:
            rec['status']=r.status
            if stream:
                done=False;finished=False
                for raw in r:
                    if time.perf_counter()-start>90:raise TimeoutError('Overall stream deadline exceeded')
                    line=raw.decode('utf-8').strip()
                    if not line.startswith('data:'):continue
                    payload=line[5:].strip()
                    if payload=='[DONE]':done=True;rec['events'].append({'elapsed_s':round(time.perf_counter()-start,6),'data':'[DONE]'});break
                    event=json.loads(payload)
                    rec['events'].append({'elapsed_s':round(time.perf_counter()-start,6),'data':event})
                    if event.get('error'):raise ValueError('Stream returned an error event')
                    if event.get('usage'):rec['usage']=event['usage']
                    for c in event.get('choices',[]):
                        text=c.get('delta',{}).get('content')
                        if isinstance(text,str) and text:
                            if rec['first_text_s'] is None:rec['first_text_s']=round(time.perf_counter()-start,6)
                            rec['text']+=text
                        if c.get('finish_reason') is not None:
                            rec['finish_reason']=c['finish_reason'];finished=True
                rec['complete']=done and finished
            else:
                data=json.load(r);rec['response']=data;rec['usage']=data.get('usage')
                rec['complete']=not bool(data.get('error'))
    except urllib.error.HTTPError as e:
        rec['status']=e.code;rec['error']=e.read(8192).decode('utf-8',errors='replace')
    except Exception as e:
        rec['error']=type(e).__name__+': '+str(e)
    rec['elapsed_s']=round(time.perf_counter()-start,6)
    records.append(rec);save()
    print(json.dumps({k:rec.get(k) for k in ('test','status','elapsed_s','first_text_s','complete','error')},ensure_ascii=False),flush=True)
    return rec,data

prompt='Compute 17 * 19. Reply with the integer only.'
for i in range(5):
    rec,_=call('chat_stream_'+str(i+1),{'model':model,'messages':[{'role':'user','content':prompt}],'stream':True,'max_tokens':128},True)
    rec['content_check_passed']=rec['text'].strip()=='323';save()
    if i==0 and not rec['complete']:break

r,d=call('responses_basic',{'model':model,'input':prompt,'max_output_tokens':128})
if d:
    texts=[c.get('text','') for item in d.get('output',[]) for c in item.get('content',[]) if c.get('type')=='output_text']
    r['content_check_passed']=''.join(texts).strip()=='323'
    r['complete']=d.get('status')=='completed';save()

messages=[{'role':'user','content':'Use the add tool to add 17 and 19. After receiving its result, reply with the integer only.'}]
tool={'type':'function','function':{'name':'add','description':'Add two integers.','parameters':{'type':'object','properties':{'a':{'type':'integer'},'b':{'type':'integer'}},'required':['a','b'],'additionalProperties':False}}}
r,d=call('chat_tool_request',{'model':model,'messages':messages,'tools':[tool],'tool_choice':{'type':'function','function':{'name':'add'}},'max_tokens':128})
tool_ok=False
if d:
    try:
        msg=d['choices'][0]['message'];calls=msg.get('tool_calls',[])
        assert len(calls)==1
        tc=calls[0];args=json.loads(tc['function']['arguments'])
        assert tc['function']['name']=='add' and args=={'a':17,'b':19}
        r['tool_arguments_valid']=True
        messages+=[msg,{'role':'tool','tool_call_id':tc['id'],'content':json.dumps({'result':args['a']+args['b']})}]
        follow,fd=call('chat_tool_followup',{'model':model,'messages':messages,'max_tokens':128})
        tool_ok=bool(fd) and fd['choices'][0]['message'].get('content','').strip()=='36'
        follow['content_check_passed']=tool_ok
    except (AssertionError,KeyError,IndexError,TypeError,ValueError) as e:
        r['tool_validation_error']=type(e).__name__
save()
streams=[r for r in records if r['test'].startswith('chat_stream')]
lat=sorted(r['first_text_s'] for r in streams if r['complete'] and r['first_text_s'] is not None)
def percentile(q):
    if not lat:return None
    ix=(len(lat)-1)*q;lo=math.floor(ix);hi=math.ceil(ix)
    return round(lat[lo]+(lat[hi]-lat[lo])*(ix-lo),4)
summary={'configured_model':cfg['TEST_MODEL'],'requested_model':model,'base_url':base,'started_at':records[0]['started_at'],'platform':platform.platform(),'python':platform.python_version(),'proxy_environment_present':any(os.environ.get(k) for k in ('HTTP_PROXY','HTTPS_PROXY','ALL_PROXY')),'network_region':'unverified','concurrency':1,'automatic_retries':0,'max_output_tokens_per_request':128,'generation_requests':len(records),'http_2xx':sum(r['status'] is not None and 200<=r['status']<300 for r in records),'http_429':sum(r['status']==429 for r in records),'http_5xx':sum(r['status'] is not None and r['status']>=500 for r in records),'stream_requests':len(streams),'stream_complete':sum(r['complete'] for r in streams),'stream_content_pass':sum(r.get('content_check_passed',False) for r in streams),'first_text_p50_s':percentile(.5),'first_text_p95_s':percentile(.95),'percentile_method':'linear interpolation, successful complete chat streams only','tool_roundtrip_pass':tool_ok,'tool_scenarios':1,'actual_cost':'not verified','client_tasks':'not tested','model_identity':'not verified'}
(out/'summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf-8')
rel=out.as_posix()
md=f'''# 国内直连 Claude Code / Codex 中转站实测：先把梦幻AI 也放上测试台

代码写到一半断，重试又扣费，出了问题还查不到原因。这些都是这轮测试想检查的事，不能把它们提前写成任何渠道的实测故障。

本文由 [梦幻AI](https://menghuan.si/) 运营方发起测试，含自营服务介绍。本轮只测试指定模型的 API，没有运行 Claude Code 或 Codex 客户端，也没有测试其他渠道。

## 本轮结果

| 项目 | 梦幻AI | 其他渠道 |
|---|---|---|
| 实际请求模型 ID | `{model}` | 未测 |
| 生成请求 HTTP 2xx | {summary['http_2xx']} / {len(records)} | 未测 |
| Chat Completions 流式完整结束 | {summary['stream_complete']} / {len(streams)} | 未测 |
| 流式内容校验通过 | {summary['stream_content_pass']} / {len(streams)} | 未测 |
| 首个非空文本增量 P50 / P95 | {summary['first_text_p50_s']} / {summary['first_text_p95_s']} 秒 | 未测 |
| 工具调用完整往返 | {'通过' if tool_ok else '未通过'}，1 个场景 | 未测 |
| 429 次数 | {summary['http_429']} / {len(records)} | 未测 |
| HTTP 5xx 次数 | {summary['http_5xx']} / {len(records)} | 未测 |
| 国内直连与晚高峰表现 | 网络地区与运营商未核实，不作结论 | 未测 |
| Claude Code / Codex 完整任务完成率 | 未测 | 未测 |
| 实际扣费与缓存计费 | 未核对账单 | 未测 |
| 模型真实来源 | 未核验 | 未测 |

小样本只适合检查连通性和基础协议行为，不能据此判断长期稳定性。工具调用是本地确定性加法函数，不能代表文件编辑或命令执行能力。

## 这轮怎么测

- 首次请求时间为 `{summary['started_at']}`，使用 UTC。
- 原配置填写 `{cfg['TEST_MODEL']}`。模型列表中没有这个精确 ID，存在 `{model}`，本轮使用后者，没有修改原配置文件。
- 串行运行，并发数为 1，没有自动重试。每次请求设置最多 128 个输出 token，实际用量以接口记录为准。
- Chat Completions 请求开启流式输出，从发出请求开始计时，到首个非空正文增量为止。结束判定同时要求 finish_reason 与 `[DONE]`。
- 百分位数只统计完整成功的流式请求，使用线性插值。样本少，P95 不能代表稳定的尾延迟。
- Responses 接口单独做基础检查。工具测试验证参数、执行本地函数、回传结果和最终回答。
- 未专门请求流式 usage 扩展，因此部分流式用量可能缺失。
- 没有检测到 HTTP_PROXY、HTTPS_PROXY 或 ALL_PROXY 环境变量，但这不足以排除系统代理、VPN 或透明代理。

## 自检脚本

在安装 Python 的环境运行，配置文件包含 TEST_BASE_URL、TEST_API_KEY 和 TEST_MODEL。密钥只从本地文件读取，不写入结果。

```bash
python test_relay.py --config "[本地配置文件路径]"
```

脚本会发起付费 API 请求，最多 8 次生成请求。请提前给测试密钥设置额度，输出 token 限制不能保证货币费用上限。

- [测试脚本](test_relay.py)
- [逐请求记录]({rel}/requests.json)
- [统计结果]({rel}/summary.json)

日志保存在本地，未自动上传或公开。公开前仍应人工检查。

## 几个容易踩的坑

- 别只用“你好”测试。基础接口通过后，还需要用真实客户端跑读文件、改代码和执行测试。
- 别只看单价。失败和重试的实际扣费，要与账单核对后再比较。
- 晚上再测一次。这轮没有覆盖可确认的晚高峰，也没有并发压测。
- 自检脚本不能给模型真假盖章。模型名称、模型自述和算术题都不是来源证明。

## 渠道透明

模型来源、映射与回退规则、计费及退款说明、日志保留策略仍需运营方补充。当前报告不替这些规则作保证，也不据此宣称梦幻AI 优于其他渠道。

## 找创作者一起复测

梦幻AI 为参与测试的创作者提供免费测试额度，不要求说好话，只要求真实数据。额度与发放方式报名时说明。

- 记录任务、环境、耗时、费用和失败样本，注明免费额度关系。
- 可以提交 PR 到 `results/` 目录，附脱敏日志和复现步骤。
- 报名走 [Issue 入口] 或 [联系邮箱]。
'''
(out/'report.md').write_text(md,encoding='utf-8')
print(json.dumps({'summary':summary,'results_directory':str(out),'report':str(out/'report.md')},ensure_ascii=False),flush=True)
