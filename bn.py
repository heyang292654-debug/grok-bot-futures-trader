"""Signed Binance spot read helper. Every call goes through binance_egress.

Importing this module does not touch the network. Running it as a script
reads API restrictions and spot balances; it does not place orders.
"""
import os,time,hmac,hashlib,urllib.parse,urllib.request,json,sys
import binance_egress
def get(path,params=None):
    K=os.environ.get('BINANCE_API_KEY');S=os.environ.get('BINANCE_API_SECRET')
    p=dict(params or {});p['timestamp']=int(time.time()*1000);p['recvWindow']=10000
    q=urllib.parse.urlencode(p);sig=hmac.new(S.encode(),q.encode(),hashlib.sha256).hexdigest()
    r=urllib.request.Request(f'https://api.binance.com{path}?{q}&signature={sig}',headers={'X-MBX-APIKEY':K})
    try:
        return json.loads(binance_egress.urlopen(r,timeout=20).read())
    except urllib.error.HTTPError as e:
        return {'http_error':e.code,'body':e.read().decode()[:300]}
    except binance_egress.BinanceEgressDown as e:
        return {'http_error':'egress_down','body':str(e)[:300]}
def main():
    K=os.environ.get('BINANCE_API_KEY');S=os.environ.get('BINANCE_API_SECRET')
    print('key set:',bool(K),'secret set:',bool(S))
    r=get('/sapi/v1/account/apiRestrictions');r.pop('apiKey',None) if isinstance(r,dict) else None
    print('restrictions:',json.dumps(r))
    a=get('/api/v3/account',{'omitZeroBalances':'true'})
    if 'balances' in a:
        print('canTrade',a.get('canTrade'),'balances',json.dumps(a['balances']))
    else: print('account:',json.dumps(a))
if __name__=='__main__':
    main()
