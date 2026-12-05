"""Signed Binance USDT-M client. Every call goes through binance_egress.

Importing this module does not touch the network. Running it as a script
only reads the account and exchangeInfo; it does not place orders.
"""
import os,time,hmac,hashlib,urllib.parse,urllib.request,json,sys
import binance_egress
B='https://fapi.binance.com'
def req(method,path,params=None,signed=True):
    K=os.environ['BINANCE_API_KEY'];S=os.environ['BINANCE_API_SECRET']
    p=dict(params or {})
    if signed:
        p['timestamp']=int(time.time()*1000);p['recvWindow']=10000
        q=urllib.parse.urlencode(p);q+='&signature='+hmac.new(S.encode(),q.encode(),hashlib.sha256).hexdigest()
    else: q=urllib.parse.urlencode(p)
    url=f'{B}{path}?{q}'
    r=urllib.request.Request(url,method=method,headers={'X-MBX-APIKEY':K})
    try: return json.loads(binance_egress.urlopen(r,timeout=20).read())
    except urllib.error.HTTPError as e: return {'http_error':e.code,'body':e.read().decode()[:400]}
    except binance_egress.BinanceEgressDown as e: return {'http_error':'egress_down','body':str(e)[:400]}
if __name__=='__main__':
    a=req('GET','/fapi/v3/account')
    if 'totalWalletBalance' in a:
        print({k:a[k] for k in ['totalWalletBalance','availableBalance','totalUnrealizedProfit']})
        print([x for x in a.get('assets',[]) if float(x['walletBalance'])!=0])
        print([x for x in a.get('positions',[]) if float(x['positionAmt'])!=0])
    else: print(a)
    info=req('GET','/fapi/v1/exchangeInfo',signed=False)
    syms=[s for s in info['symbols'] if s['status']=='TRADING' and s['contractType']=='PERPETUAL']
    print('perps',len(syms))
    tradfi=[s['symbol'] for s in syms if s.get('underlyingType') not in ('COIN',None) or 'TRADIFI' in str(s.get('underlyingSubType'))]
    print('non-coin:',tradfi[:80])
