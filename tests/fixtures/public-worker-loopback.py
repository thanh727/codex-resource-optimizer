"""Local App Server wire fixture. It never loads authentication or opens sockets."""
import json
import sys
cwd = None



def emit(message):
    print(json.dumps(message),flush=True)

for line in sys.stdin:
    message = json.loads(line)
    method = message.get('method')
    if 'id' not in message:
        continue
    params = message.get('params',{})
    if method=='initialize':
        result = {'userAgent':'native-loopback'}
    elif method=='config/read':
        features = {sys.argv[i+1]:False for i,arg in enumerate(sys.argv[:-1]) if arg=='--disable'}
        result = {'config':{'features':features,'web_search':'disabled','agents':{'enabled':False},
                  'skills':{'bundled':{'enabled':False}},'default_permissions':'cro-public-text',
                  'permissions':{'cro-public-text':{'filesystem':{':minimal':'read'},'network':{'enabled':False}}}},
                  'origins':{}}
    elif method=='hooks/list':
        result = {'data':[{'cwd':params.get('cwds',[None])[0] or cwd,'hooks':[],'warnings':[],'errors':[]}]}
    elif method=='model/list':
        result = {'data':[{'model':'gpt-6.2-sol','supportedReasoningEfforts':[
                  {'reasoningEffort':value} for value in ('low','medium','high','xhigh')]}]}
    elif method=='thread/start':
        cwd = params['cwd']
        assert params['isolatedDynamicTools'] and not params['dynamicTools'] and not params['environments']
        assert params['modelProvider']=='openai' and params['permissions']=='cro-public-text'
        result = {'thread':{'id':'fixture-thread','ephemeral':True},'cwd':cwd,'model':params['model'],'modelProvider':'openai',
                  'reasoningEffort':params['config']['model_reasoning_effort'],'approvalPolicy':'never',
                  'sandbox':{'type':'readOnly','networkAccess':False},'activePermissionProfile':{'id':'cro-public-text'},
                  'isolatedDynamicTools':True,'instructionSources':[]}
    elif method=='turn/start':
        assert params['threadId']=='fixture-thread'
        assert params['model']=='gpt-6.2-sol' and params['effort'] in ('low','medium','high','xhigh')
        result = {'turn':{'id':'fixture-turn'}}
    elif method=='turn/interrupt':
        result = {}
    else:
        raise AssertionError(method)
    emit({'id':message['id'],'result':result})
    if method=='turn/start':
        common = {'threadId':'fixture-thread','turnId':'fixture-turn'}
        payload = json.loads(params['input'][0]['text'].split('\n\n###',1)[0])
        emit({'method':'item/completed','params':common|{'item':{'type':'agentMessage','text':json.dumps(payload)}}})
        emit({'method':'thread/tokenUsage/updated','params':common|{'tokenUsage':{'total':{
              'inputTokens':12,'cachedInputTokens':2,'outputTokens':4,'reasoningOutputTokens':1,'totalTokens':16}}}})
        emit({'method':'turn/completed','params':common|{'turn':{'id':'fixture-turn','status':'completed'}}})
